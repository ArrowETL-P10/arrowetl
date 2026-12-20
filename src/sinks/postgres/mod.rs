mod connection;

use std::collections::HashMap;
use std::sync::Mutex;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::{cast, concat_batches};
use datafusion::arrow::datatypes::SchemaRef;

use self::connection::PostgresConnection;
use crate::table::Table;
use crate::traits::{DimensionReader, Result, Sink};
use crate::util::is_identifier;

#[derive(Clone, Debug)]
pub struct PostgresConfig {
    pub uri: String,
    pub db_schema: String,
    pub copy_batch_rows: usize,
}

impl PostgresConfig {
    pub fn new(uri: impl Into<String>, db_schema: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            db_schema: db_schema.into(),
            copy_batch_rows: 1_000_000,
        }
    }

    pub fn with_copy_batch_rows(mut self, rows: usize) -> Self {
        self.copy_batch_rows = rows.max(1);
        self
    }
}

struct PendingTable {
    batches: Vec<RecordBatch>,
    rows: usize,
}

impl Default for PendingTable {
    fn default() -> Self {
        Self {
            batches: Vec::new(),
            rows: 0,
        }
    }
}

/// PostgreSQL sink using ADBC bulk ingest (COPY).
/// Batches are buffered per table and concatenated up to `copy_batch_rows`
/// before a COPY is issued.
pub struct PostgresSink {
    connection: PostgresConnection,
    pending: Mutex<HashMap<String, PendingTable>>,
    target_schemas: Mutex<HashMap<String, SchemaRef>>,
    copy_batch_rows: usize,
}

impl PostgresSink {
    pub fn connect(config: PostgresConfig) -> Result<Self> {
        let connection = PostgresConnection::connect(&config.uri, &config.db_schema)?;
        Ok(Self {
            connection,
            pending: Mutex::new(HashMap::new()),
            target_schemas: Mutex::new(HashMap::new()),
            copy_batch_rows: config.copy_batch_rows.max(1),
        })
    }

    /// Read the target table's column layout once and cache it.
    fn target_schema(&self, table: &str) -> Result<SchemaRef> {
        if let Some(schema) = self
            .target_schemas
            .lock()
            .map_err(|_| "postgres schema lock poisoned")?
            .get(table)
            .cloned()
        {
            return Ok(schema);
        }

        let schema = self.connection.target_schema(table)?;
        self.target_schemas
            .lock()
            .map_err(|_| "postgres schema lock poisoned")?
            .insert(table.to_string(), schema.clone());
        Ok(schema)
    }

    /// Match the target table's column order and types (e.g. Arrow Int64
    /// keys to PostgreSQL `int4`, and SCD batch order to table order).
    fn project_batch(&self, table: &str, batch: &RecordBatch) -> Result<RecordBatch> {
        let target_schema = self.target_schema(table)?;
        let source_schema = batch.schema();
        let mut columns = Vec::with_capacity(target_schema.fields().len());

        for field in target_schema.fields() {
            let index = source_schema.index_of(field.name())?;
            let column = batch.column(index);
            if column.data_type() == field.data_type() {
                columns.push(column.clone());
            } else {
                columns.push(cast(column.as_ref(), field.data_type())?);
            }
        }

        Ok(RecordBatch::try_new(target_schema, columns)?)
    }

    fn flush_table(&self, table: &str) -> Result<()> {
        let pending = {
            let mut pending_map = self
                .pending
                .lock()
                .map_err(|_| "postgres pending lock poisoned")?;
            pending_map.remove(table)
        };
        let Some(pending) = pending else {
            return Ok(());
        };
        if pending.rows == 0 || pending.batches.is_empty() {
            return Ok(());
        }

        let combined = if pending.batches.len() == 1 {
            pending.batches.into_iter().next().expect("one batch")
        } else {
            let schema = pending.batches[0].schema();
            concat_batches(&schema, &pending.batches)?
        };
        self.connection.copy_append(table, &combined)
    }
}

impl Sink for PostgresSink {
    fn insert(&self, table: &Table, batch: RecordBatch) -> Result<()> {
        let name = table.name();
        if !is_identifier(name) {
            return Err(format!("invalid table name {name:?}").into());
        }

        let projected = self.project_batch(name, &batch)?;
        let should_flush = {
            let mut pending_map = self
                .pending
                .lock()
                .map_err(|_| "postgres pending lock poisoned")?;
            let pending = pending_map
                .entry(name.to_string())
                .or_insert_with(PendingTable::default);
            pending.rows += projected.num_rows();
            pending.batches.push(projected);
            pending.rows >= self.copy_batch_rows
        };

        if should_flush {
            self.flush_table(name)?;
        }
        Ok(())
    }

    fn update_valid_to(&self, table: &Table, batch: RecordBatch) -> Result<()> {
        let name = table.name();
        if !is_identifier(name) {
            return Err(format!("invalid table name {name:?}").into());
        }
        if batch.num_columns() < 2 {
            return Err("update_valid_to batch must have key and validto columns".into());
        }

        let key_col = batch.schema().field(0).name().clone();
        let valid_to_col = batch.schema().field(1).name().clone();
        if !is_identifier(&key_col) || !is_identifier(&valid_to_col) {
            return Err("invalid column name in update_valid_to batch".into());
        }

        self.flush_table(name)?;

        // Postgres has no bulk UPDATE from Arrow. Stage the (key, validto)
        // batch in a temporary table, apply one UPDATE ... FROM, then drop it.
        let staging = format!("_arrowetl_{name}_validto");
        let db_schema = self.connection.db_schema();
        self.connection
            .execute(&format!("DROP TABLE IF EXISTS {db_schema}.{staging}"))?;
        self.connection.execute(&format!(
            "CREATE TABLE {db_schema}.{staging} ({key_col} bigint, {valid_to_col} date)"
        ))?;
        self.connection.copy_append(&staging, &batch)?;
        self.connection.execute(&format!(
            "UPDATE {db_schema}.{name} AS t \
             SET {valid_to_col} = u.{valid_to_col} \
             FROM {db_schema}.{staging} AS u \
             WHERE t.{key_col} = u.{key_col}"
        ))?;
        self.connection
            .execute(&format!("DROP TABLE {db_schema}.{staging}"))?;
        Ok(())
    }

    fn commit(&self) -> Result<()> {
        let pending_tables: Vec<String> = {
            let pending_map = self
                .pending
                .lock()
                .map_err(|_| "postgres pending lock poisoned")?;
            let mut tables: Vec<_> = pending_map.keys().cloned().collect();
            tables.sort();
            tables
        };
        for table in pending_tables {
            self.flush_table(&table)?;
        }
        self.connection.commit()
    }
}

impl DimensionReader for PostgresSink {
    fn read_dimension(
        &self,
        table: &Table,
        lookup_cols: &[String],
        key_col: &str,
    ) -> Result<RecordBatch> {
        let name = table.name();
        if !is_identifier(name) || !is_identifier(key_col) {
            return Err("invalid table or key identifier".into());
        }
        if lookup_cols.iter().any(|col| !is_identifier(col)) {
            return Err("invalid lookup column identifier".into());
        }

        let mut columns = vec![format!("CAST({key_col} AS BIGINT) AS {key_col}")];
        columns.extend(lookup_cols.iter().cloned());
        let sql = format!(
            "SELECT {} FROM {}.{name}",
            columns.join(", "),
            self.connection.db_schema()
        );
        self.connection.query(&sql)
    }
}

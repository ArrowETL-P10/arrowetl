use std::sync::{Mutex, MutexGuard};

use adbc_core::options::{
    AdbcVersion, IngestMode, OptionConnection, OptionDatabase, OptionStatement, OptionValue,
};
use adbc_core::{Connection, Database, Driver, LOAD_FLAG_DEFAULT, Optionable, Statement};
use adbc_driver_manager::{ManagedConnection, ManagedDriver};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion_table_providers_common::arrow_bridge;

use crate::traits::Result;
use crate::util::is_identifier;

/// Thin wrapper around one ADBC PostgreSQL connection.
///
/// DataFusion uses Arrow 59 while the ADBC crates use Arrow 60. This wrapper
/// converts batches through the Arrow C Data Interface and keeps ADBC statement
/// setup in one place, so callers only deal with Arrow 59 `RecordBatch`es.
pub(super) struct PostgresConnection {
    db_schema: String,
    conn: Mutex<ManagedConnection>,
}

impl PostgresConnection {
    pub fn connect(uri: &str, db_schema: &str) -> Result<Self> {
        if !is_identifier(db_schema) {
            return Err(format!("invalid postgres schema {db_schema:?}").into());
        }

        let mut driver = ManagedDriver::load_from_name(
            "postgresql",
            None,
            AdbcVersion::V110,
            LOAD_FLAG_DEFAULT,
            None,
        )?;
        let database = driver.new_database_with_opts([(
            OptionDatabase::Uri,
            OptionValue::String(uri.to_string()),
        )])?;

        let mut connection = database.new_connection()?;
        connection.set_option(OptionConnection::AutoCommit, OptionValue::from(false))?;
        connection.set_option(
            OptionConnection::CurrentSchema,
            db_schema.to_string().into(),
        )?;

        Ok(Self {
            db_schema: db_schema.to_string(),
            conn: Mutex::new(connection),
        })
    }

    pub fn db_schema(&self) -> &str {
        &self.db_schema
    }

    fn lock(&self) -> Result<MutexGuard<'_, ManagedConnection>> {
        self.conn
            .lock()
            .map_err(|_| "postgres connection lock poisoned".into())
    }

    pub fn execute(&self, sql: &str) -> Result<()> {
        let mut conn = self.lock()?;
        let mut stmt = conn.new_statement()?;
        stmt.set_sql_query(sql)?;
        stmt.execute_update()?;
        Ok(())
    }

    pub fn query(&self, sql: &str) -> Result<RecordBatch> {
        let (schema, batches) = {
            let mut conn = self.lock()?;
            let mut stmt = conn.new_statement()?;
            stmt.set_sql_query(sql)?;
            let reader = stmt.execute()?;
            let schema = arrow_bridge::schema_ref_from_60(&reader.schema())?;
            let mut batches = Vec::new();
            for batch in reader {
                let batch = batch?;
                batches.push(arrow_bridge::record_batch_from_60(&batch)?);
            }
            (schema, batches)
        };

        if batches.is_empty() {
            Ok(RecordBatch::new_empty(schema))
        } else {
            Ok(concat_batches(&schema, &batches)?)
        }
    }

    /// Bulk-append an Arrow batch to `table` using the PostgreSQL COPY path.
    pub fn copy_append(&self, table: &str, batch: &RecordBatch) -> Result<()> {
        let batch60 = arrow_bridge::record_batch_to_60(batch)?;
        let mut conn = self.lock()?;
        let mut stmt = conn.new_statement()?;
        stmt.set_option(OptionStatement::TargetTable, table.to_string().into())?;
        stmt.set_option(
            OptionStatement::TargetDbSchema,
            self.db_schema.clone().into(),
        )?;
        stmt.set_option(OptionStatement::IngestMode, IngestMode::Append.into())?;
        stmt.bind(batch60)?;
        stmt.execute_update()?;
        Ok(())
    }

    /// Derive the schema from the db result
    pub fn target_schema(&self, table: &str) -> Result<SchemaRef> {
        let empty = self.query(&format!(
            "SELECT * FROM {}.{} LIMIT 0",
            self.db_schema, table
        ))?;
        Ok(empty.schema())
    }

    pub fn commit(&self) -> Result<()> {
        self.lock()?.commit()?;
        Ok(())
    }
}

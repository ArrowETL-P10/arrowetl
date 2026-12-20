use std::collections::{HashMap, hash_map::Entry};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use arrow_csv::Writer;
use datafusion::arrow::array::{Array, Date32Array, Int64Array, RecordBatch};
use datafusion::common::HashMap as ArrowHashMap;

use crate::table::Table;
use crate::traits::{Result, Sink};
use crate::util::apply_valid_to_updates;

struct BufferedTable {
    batches: Vec<RecordBatch>,
    updates: Vec<RecordBatch>,
}

enum TableState {
    Streaming(Writer<BufWriter<File>>),
    Buffered(BufferedTable),
}

pub struct CsvSink {
    directory: PathBuf,
    tables: Mutex<HashMap<String, TableState>>,
}

impl CsvSink {
    pub fn new(directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref().to_path_buf();
        fs::create_dir_all(&directory)?;
        Ok(Self {
            directory,
            tables: Mutex::new(HashMap::new()),
        })
    }

    fn table_path(&self, name: &str) -> Result<PathBuf> {
        if !name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
        {
            return Err(format!("invalid table name {name:?} for CSV sink").into());
        }
        Ok(self.directory.join(format!("{name}.csv")))
    }

    fn create_writer(&self, table: &Table) -> Result<Writer<BufWriter<File>>> {
        let file = File::create(self.table_path(table.name())?)?;
        Ok(Writer::new(BufWriter::new(file)))
    }

    fn write_table(&self, name: &str, batches: &[RecordBatch]) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let file = File::create(self.table_path(name)?)?;
        let mut writer = Writer::new(BufWriter::new(file));
        for batch in batches {
            writer.write(batch)?;
        }
        let mut inner = writer.into_inner();
        inner.flush()?;
        Ok(())
    }
}

impl Sink for CsvSink {
    fn insert(&self, table: &Table, batch: RecordBatch) -> Result<()> {
        let mut tables = self.tables.lock().map_err(|_| "CSV sink lock poisoned")?;
        match tables.entry(table.name().to_string()) {
            Entry::Vacant(entry) => {
                if table.is_streamable() {
                    let mut writer = self.create_writer(table)?;
                    writer.write(&batch)?;
                    entry.insert(TableState::Streaming(writer));
                } else {
                    entry.insert(TableState::Buffered(BufferedTable {
                        batches: vec![batch],
                        updates: Vec::new(),
                    }));
                }
            }
            Entry::Occupied(mut entry) => match entry.get_mut() {
                TableState::Streaming(writer) => writer.write(&batch)?,
                TableState::Buffered(buffered) => buffered.batches.push(batch),
            },
        }
        Ok(())
    }

    fn update_valid_to(&self, table: &Table, batch: RecordBatch) -> Result<()> {
        let mut tables = self.tables.lock().map_err(|_| "CSV sink lock poisoned")?;
        match tables.entry(table.name().to_string()) {
            Entry::Vacant(entry) => {
                if table.is_streamable() {
                    return Err(
                        format!("cannot update streamable CSV table {:?}", table.name()).into(),
                    );
                }
                entry.insert(TableState::Buffered(BufferedTable {
                    batches: Vec::new(),
                    updates: vec![batch],
                }));
            }
            Entry::Occupied(mut entry) => match entry.get_mut() {
                TableState::Buffered(buffered) => buffered.updates.push(batch),
                TableState::Streaming(_) => {
                    return Err(
                        format!("cannot update streamable CSV table {:?}", table.name()).into(),
                    );
                }
            },
        }
        Ok(())
    }

    fn commit(&self) -> Result<()> {
        let entries: Vec<_> = {
            let mut tables = self.tables.lock().map_err(|_| "CSV sink lock poisoned")?;
            tables.drain().collect()
        };

        for (name, state) in entries {
            match state {
                TableState::Streaming(writer) => {
                    let mut inner = writer.into_inner();
                    inner.flush()?;
                }
                TableState::Buffered(buffered) => {
                    let batches = finalize_batches(buffered.batches, buffered.updates)?;
                    self.write_table(&name, &batches)?;
                }
            }
        }
        Ok(())
    }
}

fn finalize_batches(
    batches: Vec<RecordBatch>,
    updates: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>> {
    if updates.is_empty() {
        return Ok(batches);
    }

    let update_schema = updates[0].schema();
    if update_schema.fields().len() < 2 {
        return Err("update batch must have key and validto columns".into());
    }
    let key_col = update_schema.field(0).name().clone();
    let valid_to_col = update_schema.field(1).name().clone();

    let mut map: ArrowHashMap<i64, i32> = ArrowHashMap::new();
    for update in updates {
        let keys = update
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("update key column must be Int64")?;
        let valid_tos = update
            .column(1)
            .as_any()
            .downcast_ref::<Date32Array>()
            .ok_or("update validto column must be Date32")?;
        for i in 0..keys.len() {
            if !keys.is_null(i) && !valid_tos.is_null(i) {
                map.insert(keys.value(i), valid_tos.value(i));
            }
        }
    }

    let mut finalized = Vec::with_capacity(batches.len());
    for batch in batches {
        finalized.push(apply_valid_to_updates(
            &batch,
            &key_col,
            &valid_to_col,
            &mut map,
        )?);
    }
    if !map.is_empty() {
        return Err(format!("{} unmatched update(s) for CSV table", map.len()).into());
    }
    Ok(finalized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use std::sync::Arc;

    fn temp_dir(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("arrowetl-csv-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        path
    }

    fn batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", datafusion::arrow::datatypes::DataType::Int64, false),
            Field::new("name", datafusion::arrow::datatypes::DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            ],
        )
        .unwrap()
    }

    #[test]
    fn streams_append_only_table_to_csv() {
        let dir = temp_dir("stream");
        let sink = CsvSink::new(&dir).unwrap();
        let table = Table::streamable("facts");
        sink.insert(&table, batch()).unwrap();
        sink.commit().unwrap();

        let text = fs::read_to_string(dir.join("facts.csv")).unwrap();
        assert_eq!(text, "id,name\n1,a\n2,b\n");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn buffers_and_applies_updates_for_buffered_table() {
        let dir = temp_dir("buffered");
        let sink = CsvSink::new(&dir).unwrap();
        let table = Table::buffered("page");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", datafusion::arrow::datatypes::DataType::Int64, false),
            Field::new("name", datafusion::arrow::datatypes::DataType::Utf8, false),
            Field::new(
                "validto",
                datafusion::arrow::datatypes::DataType::Date32,
                true,
            ),
        ]));
        let nulls = datafusion::arrow::array::new_null_array(
            &datafusion::arrow::datatypes::DataType::Date32,
            2,
        );
        let rows = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                nulls,
            ],
        )
        .unwrap();
        sink.insert(&table, rows).unwrap();

        let update = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", datafusion::arrow::datatypes::DataType::Int64, false),
                Field::new(
                    "validto",
                    datafusion::arrow::datatypes::DataType::Date32,
                    true,
                ),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(Date32Array::from(vec![200])) as ArrayRef,
            ],
        )
        .unwrap();
        sink.update_valid_to(&table, update).unwrap();
        sink.commit().unwrap();

        let text = fs::read_to_string(dir.join("page.csv")).unwrap();
        assert_eq!(text, "id,name,validto\n1,a,1970-07-20\n2,b,\n");
        let _ = fs::remove_dir_all(&dir);
    }
}

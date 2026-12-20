use std::sync::{Arc, Mutex, RwLock};

use datafusion::{
    arrow::{
        array::{Array, ArrayRef, Int64Array, Int64Builder, RecordBatch, UInt32Array},
        compute::take,
        datatypes::{DataType, Field, Schema},
        row::{RowConverter, SortField},
    },
    common::HashMap,
};

use crate::table::Table;
use crate::traits::{Dimension, DimensionReader, Result, Sink};

struct CacheState {
    entries: HashMap<Vec<u8>, i64>,
    next_key: i64,
}

pub struct CachedDimension {
    table: Table,
    row_converter: RowConverter,
    lookup_cols: Vec<String>,
    sink: Arc<dyn Sink>,
    cache: RwLock<CacheState>,
    buffer: Mutex<Vec<RecordBatch>>,
    default_id: Option<i64>,
    key_col: String,
}

impl CachedDimension {
    pub fn new(
        table: impl Into<String>,
        lookup_cols: Vec<String>,
        schema: &Schema,
        sink: Arc<dyn Sink>,
        default_id: Option<i64>,
        key_name: Option<String>,
    ) -> Result<Self> {
        let sort_fields: Vec<SortField> = lookup_cols
            .iter()
            .map(|name| {
                let field = schema.field_with_name(name)?;
                Ok(SortField::new(field.data_type().clone()))
            })
            .collect::<Result<_>>()?;

        let row_converter = RowConverter::new(sort_fields)?;
        let id = match key_name {
            Some(s) => s,
            None => "id".to_string(),
        };

        Ok(Self {
            table: Table::streamable(table),
            lookup_cols: lookup_cols,
            row_converter: row_converter,
            sink: sink,
            cache: RwLock::new(CacheState {
                entries: HashMap::new(),
                next_key: 1,
            }),
            buffer: Mutex::new(Vec::new()),
            default_id: default_id,
            key_col: id,
        })
    }

    /// Seed the cache with existing `(lookup values -> key)` mappings without
    /// buffering inserts.
    pub fn prefill(&self, batch: &RecordBatch) -> Result<()> {
        let cols: Vec<_> = self
            .lookup_cols
            .iter()
            .map(|name| {
                let idx = batch.schema().index_of(name)?;
                Ok(batch.column(idx).clone())
            })
            .collect::<Result<Vec<_>>>()?;

        let rows = self.row_converter.convert_columns(&cols)?;
        let keys = batch
            .column_by_name(&self.key_col)
            .ok_or_else(|| format!("missing key column {}", self.key_col))?
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("key column must be Int64")?;

        let mut cache = self.cache.write().map_err(|_| "Cache lock poisoned")?;
        for (row_idx, row) in rows.iter().enumerate() {
            if !keys.is_null(row_idx) {
                let key = keys.value(row_idx);
                cache.entries.insert(row.as_ref().to_vec(), key);
                if key >= 0 {
                    cache.next_key = cache.next_key.max(key + 1);
                }
            }
        }
        Ok(())
    }

    /// Load existing dimension rows from a reader and prefill the cache.
    pub fn prefill_from(&self, reader: &dyn DimensionReader) -> Result<()> {
        let batch = reader.read_dimension(&self.table, &self.lookup_cols, &self.key_col)?;
        if batch.num_rows() > 0 {
            self.prefill(&batch)?;
        }
        Ok(())
    }
}

impl Dimension for CachedDimension {
    fn lookup(&self, batch: &RecordBatch) -> Result<Int64Array> {
        let cols: Vec<_> = self
            .lookup_cols
            .iter()
            .map(|name| {
                let idx = batch.schema().index_of(name)?;
                Ok(batch.column(idx).clone())
            })
            .collect::<Result<Vec<_>>>()?;

        let rows = self.row_converter.convert_columns(&cols)?;

        let cache = self.cache.read().map_err(|_| "Cache lock poisoned")?;
        let mut keys = Int64Builder::with_capacity(batch.num_rows());

        for row in rows.iter() {
            match cache.entries.get(row.as_ref()) {
                Some(&id) => keys.append_value(id),
                None => match self.default_id {
                    Some(default) => keys.append_value(default),
                    None => keys.append_null(),
                },
            }
        }

        Ok(keys.finish())
    }

    fn insert(&self, batch: &RecordBatch) -> Result<Int64Array> {
        let cols: Vec<_> = self
            .lookup_cols
            .iter()
            .map(|name| {
                let idx = batch.schema().index_of(name)?;
                Ok(batch.column(idx).clone())
            })
            .collect::<Result<Vec<_>>>()?;

        let rows = self.row_converter.convert_columns(&cols)?;
        let mut keys = Int64Builder::with_capacity(batch.num_rows());

        let mut buffer = self.buffer.lock().map_err(|_| "Buffer lock poisoned")?;
        let mut cache = self.cache.write().map_err(|_| "Cache lock poisoned")?;

        for row in rows.iter() {
            let key = cache.next_key;
            cache.next_key += 1;
            cache.entries.insert(row.as_ref().to_vec(), key);
            keys.append_value(key);
        }

        let key_array = keys.finish();

        let mut fields = Vec::with_capacity(batch.num_columns() + 1);
        fields.push(Arc::new(Field::new(&self.key_col, DataType::Int64, false)));
        fields.extend(batch.schema().fields().iter().cloned());

        let mut columns = Vec::with_capacity(batch.num_columns() + 1);
        columns.push(Arc::new(key_array.clone()) as ArrayRef);
        columns.extend(batch.columns().iter().cloned());

        let out_schema = Arc::new(Schema::new(fields));
        let out_batch = RecordBatch::try_new(out_schema, columns)?;

        buffer.push(out_batch);
        Ok(key_array)
    }

    fn ensure(&self, batch: &RecordBatch) -> Result<Int64Array> {
        let cols: Vec<_> = self
            .lookup_cols
            .iter()
            .map(|name| Ok(batch.column(batch.schema().index_of(name)?).clone()))
            .collect::<Result<Vec<_>>>()?;

        let rows = self.row_converter.convert_columns(&cols)?;
        let mut keys = vec![0i64; batch.num_rows()];

        let mut pending_missed: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut unique_missed_indices: Vec<u32> = Vec::new();
        let mut missed_targets: Vec<(usize, usize)> = Vec::new();

        {
            let cache = self.cache.read().map_err(|_| "Cache lock poisoned")?;
            for (row_idx, row) in rows.iter().enumerate() {
                let bytes = row.as_ref();
                if let Some(&key) = cache.entries.get(bytes) {
                    keys[row_idx] = key;
                } else {
                    let slot = match pending_missed.get(bytes) {
                        Some(&s) => s,
                        None => {
                            let s = unique_missed_indices.len();
                            pending_missed.insert(bytes.to_vec(), s);
                            unique_missed_indices.push(row_idx as u32);
                            s
                        }
                    };
                    missed_targets.push((row_idx, slot));
                }
            }
        } // read lock drops here before calling insert

        if !unique_missed_indices.is_empty() {
            let take_indices = UInt32Array::from(unique_missed_indices);
            let missed_cols: Vec<_> = batch
                .columns()
                .iter()
                .map(|c| Ok(take(c.as_ref(), &take_indices, None)?))
                .collect::<Result<Vec<_>>>()?;
            let missed_batch = RecordBatch::try_new(batch.schema(), missed_cols)?;

            let new_keys = self.insert(&missed_batch)?;
            for (row_idx, slot) in missed_targets {
                keys[row_idx] = new_keys.value(slot);
            }
        }

        Ok(Int64Array::from(keys))
    }

    fn flush(&self) -> Result<()> {
        let mut buffer = self.buffer.lock().map_err(|_| "Cache lock poisoned")?;
        for batch in buffer.drain(..) {
            self.sink.insert(&self.table, batch)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    use crate::sinks::InMemorySink;

    use super::*;
    use datafusion::arrow::array::{Array, StringArray};

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("url", DataType::Utf8, false),
            Field::new("server", DataType::Utf8, false),
        ]))
    }

    fn make_batch(urls: Vec<&str>, servers: Vec<&str>) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(StringArray::from(urls)),
                Arc::new(StringArray::from(servers)),
            ],
        )
        .unwrap()
    }

    fn make_dim(
        default_id: Option<i64>,
        key_name: Option<&str>,
    ) -> (CachedDimension, Arc<InMemorySink>) {
        let sink = Arc::new(InMemorySink::new());
        let dim = CachedDimension::new(
            "pagedim",
            vec!["url".to_string()],
            &test_schema(),
            sink.clone(),
            default_id,
            key_name.map(String::from),
        )
        .unwrap();
        (dim, sink)
    }

    #[test]
    fn lookup_empty_returns_nulls() {
        let (dim, _) = make_dim(None, None);
        let batch = make_batch(vec!["/a", "/b"], vec!["s1", "s1"]);

        let keys = dim.lookup(&batch).unwrap();
        assert_eq!(keys.len(), 2);
        assert!(keys.is_null(0));
        assert!(keys.is_null(1));
    }

    #[test]
    fn lookup_empty_returns_default_id() {
        let (dim, _) = make_dim(Some(-1), None);
        let batch = make_batch(vec!["/a", "/b"], vec!["s1", "s1"]);

        let keys = dim.lookup(&batch).unwrap();
        assert_eq!(keys.values(), &[-1, -1]);
    }

    #[test]
    fn insert_and_flush_assigns_keys_and_prepends_column() {
        let (dim, sink) = make_dim(None, Some("pageid"));
        let batch = make_batch(vec!["/home", "/about"], vec!["s1", "s2"]);

        let keys = dim.insert(&batch).unwrap();
        assert_eq!(keys.values(), &[1, 2]);

        let found = dim.lookup(&batch).unwrap();
        assert_eq!(found.values(), &[1, 2]);

        dim.flush().unwrap();
        let flushed = sink.inserted_batches("pagedim");
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].num_rows(), 2);
        assert_eq!(flushed[0].schema().field(0).name(), "pageid");

        let flushed_keys = flushed[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(flushed_keys.values(), &[1, 2]);
    }

    #[test]
    fn ensure_all_hits_skips_insert() {
        let (dim, sink) = make_dim(None, None);
        let batch = make_batch(vec!["/a", "/b"], vec!["s1", "s2"]);

        let first = dim.ensure(&batch).unwrap();
        let second = dim.ensure(&batch).unwrap();
        dim.flush().unwrap();

        assert_eq!(first.values(), &[1, 2]);
        assert_eq!(second.values(), &[1, 2]);
        assert_eq!(sink.inserted_batches("pagedim").len(), 1);
    }

    #[test]
    fn prefill_seeds_cache_and_insert_starts_after_max_key() {
        let sink = Arc::new(InMemorySink::new());
        let dim = CachedDimension::new(
            "pagedim",
            vec!["url".to_string()],
            &test_schema(),
            sink,
            None,
            Some("pageid".to_string()),
        )
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("url", DataType::Utf8, false),
            Field::new("server", DataType::Utf8, false),
            Field::new("pageid", DataType::Int64, false),
        ]));
        let prefill_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["/home", "/about"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["s1", "s2"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![0, 5])) as ArrayRef,
            ],
        )
        .unwrap();
        dim.prefill(&prefill_batch).unwrap();

        let existing = make_batch(vec!["/home", "/about"], vec!["s1", "s2"]);
        assert_eq!(dim.lookup(&existing).unwrap().values(), &[0, 5]);

        let new_batch = make_batch(vec!["/blog"], vec!["s1"]);
        assert_eq!(dim.insert(&new_batch).unwrap().values(), &[6]);
    }

    #[test]
    fn ensure_deduplicates_misses_and_preserves_order() {
        let (dim, sink) = make_dim(None, Some("pageid"));

        // "/home" already cached; "/blog" uncached (appears twice);
        // "/docs" uncached (appears once)
        let seed = make_batch(vec!["/home"], vec!["s1"]);
        assert_eq!(dim.insert(&seed).unwrap().values(), &[1]);

        let batch = make_batch(
            vec!["/blog", "/home", "/blog", "/docs", "/home"],
            vec!["s1", "s1", "s1", "s2", "s1"],
        );
        assert_eq!(dim.ensure(&batch).unwrap().values(), &[2, 1, 2, 3, 1]);

        dim.flush().unwrap();
        let flushed = sink.inserted_batches("pagedim");
        let urls = flushed[1]
            .column_by_name("url")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(flushed.len(), 2);
        assert_eq!(flushed[0].num_rows(), 1);
        assert_eq!(flushed[1].num_rows(), 2);
        assert_eq!(urls.value(0), "/blog");
        assert_eq!(urls.value(1), "/docs");
    }
}

use std::sync::{Arc, Mutex, RwLock};

use datafusion::{
    arrow::{
        array::{
            Array, ArrayRef, Date32Array, Date32Builder, Int64Array, Int64Builder, RecordBatch,
            UInt32Array,
        },
        compute::take,
        datatypes::{DataType, Field, Schema},
        row::{RowConverter, SortField},
    },
    common::HashMap,
};

use crate::table::Table;
use crate::traits::{Result, SCD2, Sink};
use crate::util::apply_valid_to_updates;

struct ActiveEntry {
    key: i64,
    version: i64,
    attr_bytes: Vec<u8>,
    valid_from: i32,
}

struct ScdState {
    cache: HashMap<Vec<u8>, ActiveEntry>,
    next_key: i64,
}

struct PendingUpdates {
    old_keys: Int64Builder,
    valid_tos: Date32Builder,
}

impl PendingUpdates {
    fn new() -> Self {
        Self {
            old_keys: Int64Builder::new(),
            valid_tos: Date32Builder::new(),
        }
    }

    fn push(&mut self, old_key: i64, new_valid_from: i32) {
        self.old_keys.append_value(old_key);
        self.valid_tos.append_value(new_valid_from);
    }

    fn take_batch(&mut self, key_col: &str, valid_to_col: &str) -> Result<Option<RecordBatch>> {
        let keys = self.old_keys.finish();
        let valid_tos = self.valid_tos.finish();
        if keys.is_empty() {
            return Ok(None);
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new(key_col, DataType::Int64, false),
            Field::new(valid_to_col, DataType::Date32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(keys) as ArrayRef, Arc::new(valid_tos) as ArrayRef],
        )?;
        Ok(Some(batch))
    }
}

pub struct SlowlyChangingDimension {
    table: Table,
    lookup_converter: RowConverter,
    tracked_converter: RowConverter,
    lookup_cols: Vec<String>,
    tracked_cols: Vec<String>,
    key_col: String,
    valid_from_col: String,
    valid_to_col: String,
    version_col: String,
    sink: Arc<dyn Sink>,
    state: RwLock<ScdState>,
    insert_buffer: Mutex<Vec<RecordBatch>>,
    update_buffer: Mutex<PendingUpdates>,
}

impl SlowlyChangingDimension {
    pub fn new(
        table: impl Into<String>,
        lookup_cols: Vec<String>,
        tracked_cols: Vec<String>,
        valid_from_col: impl Into<String>,
        valid_to_col: impl Into<String>,
        version_col: impl Into<String>,
        schema: &Schema,
        sink: Arc<dyn Sink>,
        key_name: Option<String>,
    ) -> Result<Self> {
        let make_converter = |cols: &[String]| -> Result<RowConverter> {
            let sort_fields = cols
                .iter()
                .map(|name| {
                    let field = schema.field_with_name(name)?;
                    Ok(SortField::new(field.data_type().clone()))
                })
                .collect::<Result<_>>()?;
            Ok(RowConverter::new(sort_fields)?)
        };

        let lookup_converter = make_converter(&lookup_cols)?;
        let tracked_converter = make_converter(&tracked_cols)?;

        Ok(Self {
            table: Table::buffered(table),
            lookup_converter,
            tracked_converter,
            lookup_cols,
            tracked_cols,
            key_col: key_name.unwrap_or_else(|| "id".to_string()),
            valid_from_col: valid_from_col.into(),
            valid_to_col: valid_to_col.into(),
            version_col: version_col.into(),
            sink,
            state: RwLock::new(ScdState {
                cache: HashMap::new(),
                next_key: 1,
            }),
            insert_buffer: Mutex::new(Vec::new()),
            update_buffer: Mutex::new(PendingUpdates::new()),
        })
    }

    fn insert_changes(&self, batch: &RecordBatch) -> Result<Int64Array> {
        let lookup_cols: Vec<_> = self
            .lookup_cols
            .iter()
            .map(|name| Ok(batch.column(batch.schema().index_of(name)?).clone()))
            .collect::<Result<Vec<_>>>()?;
        let tracked_cols: Vec<_> = self
            .tracked_cols
            .iter()
            .map(|name| Ok(batch.column(batch.schema().index_of(name)?).clone()))
            .collect::<Result<Vec<_>>>()?;

        let lookup_rows = self.lookup_converter.convert_columns(&lookup_cols)?;
        let tracked_rows = self.tracked_converter.convert_columns(&tracked_cols)?;
        let valid_from_col = batch
            .column(batch.schema().index_of(&self.valid_from_col)?)
            .as_any()
            .downcast_ref::<Date32Array>()
            .ok_or("valid_from column must be Date32")?;

        let mut keys = Int64Builder::with_capacity(batch.num_rows());
        let mut versions = Int64Builder::with_capacity(batch.num_rows());
        let mut valid_tos = Date32Builder::with_capacity(batch.num_rows());

        let mut insert_buffer = self
            .insert_buffer
            .lock()
            .map_err(|_| "Insert buffer lock poisoned")?;
        let mut update_buffer = self
            .update_buffer
            .lock()
            .map_err(|_| "Update buffer lock poisoned")?;
        let mut state = self.state.write().map_err(|_| "Cache lock poisoned")?;

        for i in 0..batch.num_rows() {
            let l_bytes = lookup_rows.row(i);
            let t_bytes = tracked_rows.row(i);
            let valid_from = valid_from_col.value(i);

            let key = state.next_key;
            state.next_key += 1;

            let version = match state.cache.get(l_bytes.as_ref()) {
                Some(entry) => {
                    update_buffer.push(entry.key, valid_from);
                    entry.version + 1
                }
                None => 1,
            };

            state.cache.insert(
                l_bytes.as_ref().to_vec(),
                ActiveEntry {
                    key,
                    version,
                    attr_bytes: t_bytes.as_ref().to_vec(),
                    valid_from,
                },
            );

            keys.append_value(key);
            versions.append_value(version);
            valid_tos.append_null();
        }

        let key_array = keys.finish();
        let version_array = versions.finish();
        let valid_to_array = valid_tos.finish();

        let mut fields = Vec::with_capacity(batch.num_columns() + 3);
        fields.push(Arc::new(Field::new(&self.key_col, DataType::Int64, false)));
        fields.push(Arc::new(Field::new(
            &self.version_col,
            DataType::Int64,
            false,
        )));
        fields.push(Arc::new(Field::new(
            &self.valid_to_col,
            DataType::Date32,
            true,
        )));
        fields.extend(batch.schema().fields().iter().cloned());

        let mut columns = Vec::with_capacity(batch.num_columns() + 3);
        columns.push(Arc::new(key_array.clone()) as ArrayRef);
        columns.push(Arc::new(version_array) as ArrayRef);
        columns.push(Arc::new(valid_to_array) as ArrayRef);
        columns.extend(batch.columns().iter().cloned());

        let out_schema = Arc::new(Schema::new(fields));
        let out_batch = RecordBatch::try_new(out_schema, columns)?;
        insert_buffer.push(out_batch);

        Ok(key_array)
    }
}

impl SCD2 for SlowlyChangingDimension {
    fn ensure(&self, batch: &RecordBatch) -> Result<Int64Array> {
        let lookup_cols: Vec<_> = self
            .lookup_cols
            .iter()
            .map(|name| Ok(batch.column(batch.schema().index_of(name)?).clone()))
            .collect::<Result<Vec<_>>>()?;
        let tracked_cols: Vec<_> = self
            .tracked_cols
            .iter()
            .map(|name| Ok(batch.column(batch.schema().index_of(name)?).clone()))
            .collect::<Result<Vec<_>>>()?;

        let lookup_rows = self.lookup_converter.convert_columns(&lookup_cols)?;
        let tracked_rows = self.tracked_converter.convert_columns(&tracked_cols)?;
        let valid_from_col = batch
            .column(batch.schema().index_of(&self.valid_from_col)?)
            .as_any()
            .downcast_ref::<Date32Array>()
            .ok_or("valid_from column must be Date32")?;

        let mut keys = vec![0i64; batch.num_rows()];
        let mut pending_changes: HashMap<(Vec<u8>, Vec<u8>, i32), usize> = HashMap::new();
        let mut unique_change_indices: Vec<u32> = Vec::new();
        let mut change_targets: Vec<(usize, usize)> = Vec::new();

        {
            let state = self.state.read().map_err(|_| "Cache lock poisoned")?;
            for row_idx in 0..batch.num_rows() {
                let l_bytes = lookup_rows.row(row_idx);
                let t_bytes = tracked_rows.row(row_idx);
                let valid_from = valid_from_col.value(row_idx);

                let is_exact_hit = match state.cache.get(l_bytes.as_ref()) {
                    Some(entry)
                        if entry.attr_bytes == t_bytes.as_ref()
                            && entry.valid_from == valid_from =>
                    {
                        keys[row_idx] = entry.key;
                        true
                    }
                    _ => false,
                };

                if !is_exact_hit {
                    let pair = (
                        l_bytes.as_ref().to_vec(),
                        t_bytes.as_ref().to_vec(),
                        valid_from,
                    );
                    let slot = match pending_changes.get(&pair) {
                        Some(&s) => s,
                        None => {
                            let s = unique_change_indices.len();
                            pending_changes.insert(pair, s);
                            unique_change_indices.push(row_idx as u32);
                            s
                        }
                    };
                    change_targets.push((row_idx, slot));
                }
            }
        }

        if !unique_change_indices.is_empty() {
            let take_indices = UInt32Array::from(unique_change_indices);
            let change_cols: Vec<_> = batch
                .columns()
                .iter()
                .map(|c| Ok(take(c.as_ref(), &take_indices, None)?))
                .collect::<Result<Vec<_>>>()?;
            let change_batch = RecordBatch::try_new(batch.schema(), change_cols)?;

            let new_keys = self.insert_changes(&change_batch)?;
            for (row_idx, slot) in change_targets {
                keys[row_idx] = new_keys.value(slot);
            }
        }

        Ok(Int64Array::from(keys))
    }

    fn flush(&self) -> Result<()> {
        let updates_batch = {
            let mut update_buffer = self
                .update_buffer
                .lock()
                .map_err(|_| "Update buffer lock poisoned")?;
            update_buffer.take_batch(&self.key_col, &self.valid_to_col)?
        };

        let mut pending_updates = HashMap::new();
        if let Some(updates) = updates_batch {
            let keys = updates
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("update key column must be Int64")?;
            let valid_tos = updates
                .column(1)
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or("update validto column must be Date32")?;
            for i in 0..keys.len() {
                if !keys.is_null(i) && !valid_tos.is_null(i) {
                    pending_updates.insert(keys.value(i), valid_tos.value(i));
                }
            }
        }

        let mut insert_buffer = self
            .insert_buffer
            .lock()
            .map_err(|_| "Insert buffer lock poisoned")?;
        if pending_updates.is_empty() {
            for batch in insert_buffer.drain(..) {
                self.sink.insert(&self.table, batch)?;
            }
            return Ok(());
        }

        for batch in insert_buffer.drain(..) {
            let finalized = apply_valid_to_updates(
                &batch,
                &self.key_col,
                &self.valid_to_col,
                &mut pending_updates,
            )?;
            self.sink.insert(&self.table, finalized)?;
        }

        if !pending_updates.is_empty() {
            let mut keys = Int64Builder::with_capacity(pending_updates.len());
            let mut valid_tos = Date32Builder::with_capacity(pending_updates.len());
            for (key, valid_to) in pending_updates {
                keys.append_value(key);
                valid_tos.append_value(valid_to);
            }
            let schema = Arc::new(Schema::new(vec![
                Field::new(&self.key_col, DataType::Int64, false),
                Field::new(&self.valid_to_col, DataType::Date32, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(keys.finish()) as ArrayRef,
                    Arc::new(valid_tos.finish()) as ArrayRef,
                ],
            )?;
            self.sink.update_valid_to(&self.table, batch)?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sinks::InMemorySink;
    use datafusion::arrow::array::{Array, StringArray};

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("url", DataType::Utf8, false),
            Field::new("server", DataType::Utf8, false),
            Field::new("validfrom", DataType::Date32, false),
        ]))
    }

    fn make_batch(urls: Vec<&str>, servers: Vec<&str>, validfroms: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(StringArray::from(urls)),
                Arc::new(StringArray::from(servers)),
                Arc::new(Date32Array::from(validfroms)),
            ],
        )
        .unwrap()
    }

    fn make_dim(key_name: Option<&str>) -> (SlowlyChangingDimension, Arc<InMemorySink>) {
        let sink = Arc::new(InMemorySink::new());
        let dim = SlowlyChangingDimension::new(
            "pagedim",
            vec!["url".to_string()],
            vec!["server".to_string()],
            "validfrom",
            "validto",
            "version",
            &test_schema(),
            sink.clone(),
            key_name.map(String::from),
        )
        .unwrap();
        (dim, sink)
    }

    #[test]
    fn ensure_new_rows_assigns_version_one_and_null_valid_to() {
        let (dim, sink) = make_dim(Some("pageid"));
        let batch = make_batch(vec!["/home", "/about"], vec!["s1", "s2"], vec![100, 100]);

        let keys = dim.ensure(&batch).unwrap();
        assert_eq!(keys.values(), &[1, 2]);

        dim.flush().unwrap();
        let inserted = sink.inserted_batches("pagedim");
        assert_eq!(inserted.len(), 1);
        assert_eq!(inserted[0].num_rows(), 2);

        let versions = inserted[0]
            .column_by_name("version")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let valid_tos = inserted[0]
            .column_by_name("validto")
            .unwrap()
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();

        assert_eq!(versions.values(), &[1, 1]);
        assert!(valid_tos.is_null(0));
        assert!(valid_tos.is_null(1));
        assert!(sink.updated_batches("pagedim").is_empty());
    }

    #[test]
    fn ensure_all_hits_skips_insert_and_updates() {
        let (dim, sink) = make_dim(Some("pageid"));
        let batch = make_batch(vec!["/a", "/b"], vec!["s1", "s2"], vec![100, 100]);

        let first = dim.ensure(&batch).unwrap();
        let second = dim.ensure(&batch).unwrap();
        dim.flush().unwrap();

        assert_eq!(first.values(), &[1, 2]);
        assert_eq!(second.values(), &[1, 2]);
        assert_eq!(sink.inserted_batches("pagedim").len(), 1);
        assert!(sink.updated_batches("pagedim").is_empty());
    }

    #[test]
    fn ensure_tracked_change_creates_new_version_and_expires_old_key() {
        let (dim, sink) = make_dim(Some("pageid"));

        // Initial state: "/home" on "s1" from day 100 -> key 1, version 1
        let initial = make_batch(vec!["/home"], vec!["s1"], vec![100]);
        assert_eq!(dim.ensure(&initial).unwrap().values(), &[1]);

        // Incoming: "/home" moved to "s2" on day 200 -> key 2, version 2
        let updated = make_batch(vec!["/home"], vec!["s2"], vec![200]);
        assert_eq!(dim.ensure(&updated).unwrap().values(), &[2]);

        // Repeating the new version hits the cache without creating version 3
        assert_eq!(dim.ensure(&updated).unwrap().values(), &[2]);

        dim.flush().unwrap();

        // Version 1 is finalized in place with validto = 200; version 2 stays open
        let inserted = sink.inserted_batches("pagedim");
        assert_eq!(inserted.len(), 2);
        let v2_versions = inserted[1]
            .column_by_name("version")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let v2_valid_tos = inserted[1]
            .column_by_name("validto")
            .unwrap()
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(v2_versions.values(), &[2]);
        assert!(v2_valid_tos.is_null(0));

        let v1_valid_tos = inserted[0]
            .column_by_name("validto")
            .unwrap()
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(v1_valid_tos.values(), &[200]);
        assert!(sink.updated_batches("pagedim").is_empty());
    }

    #[test]
    fn ensure_validfrom_change_creates_new_version_even_when_attrs_match() {
        let (dim, sink) = make_dim(Some("pageid"));

        let initial = make_batch(vec!["/home"], vec!["s1"], vec![100]);
        assert_eq!(dim.ensure(&initial).unwrap().values(), &[1]);

        let updated = make_batch(vec!["/home"], vec!["s1"], vec![200]);
        assert_eq!(dim.ensure(&updated).unwrap().values(), &[2]);
        assert_eq!(dim.ensure(&updated).unwrap().values(), &[2]);

        dim.flush().unwrap();

        let inserted = sink.inserted_batches("pagedim");
        assert_eq!(inserted.len(), 2);
        let second_version = inserted[1]
            .column_by_name("version")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(second_version.values(), &[2]);

        let first_valid_tos = inserted[0]
            .column_by_name("validto")
            .unwrap()
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(first_valid_tos.values(), &[200]);
        assert!(sink.updated_batches("pagedim").is_empty());
    }

    #[test]
    fn flush_falls_back_to_update_for_rows_not_in_insert_buffer() {
        let (dim, sink) = make_dim(Some("pageid"));

        let initial = make_batch(vec!["/home"], vec!["s1"], vec![100]);
        assert_eq!(dim.ensure(&initial).unwrap().values(), &[1]);
        dim.flush().unwrap();

        let updated = make_batch(vec!["/home"], vec!["s2"], vec![200]);
        assert_eq!(dim.ensure(&updated).unwrap().values(), &[2]);
        dim.flush().unwrap();

        let inserted = sink.inserted_batches("pagedim");
        assert_eq!(inserted.len(), 2);

        let updates = sink.updated_batches("pagedim");
        assert_eq!(updates.len(), 1);
        let old_keys = updates[0]
            .column_by_name("pageid")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let closed_at = updates[0]
            .column_by_name("validto")
            .unwrap()
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(old_keys.values(), &[1]);
        assert_eq!(closed_at.values(), &[200]);
    }

    #[test]
    fn ensure_deduplicates_within_batch_and_preserves_order() {
        let (dim, sink) = make_dim(Some("pageid"));

        // "/home" already cached on "s1" as key 1
        let seed = make_batch(vec!["/home"], vec!["s1"], vec![100]);
        assert_eq!(dim.ensure(&seed).unwrap().values(), &[1]);

        // "/blog" uncached (appears twice with same server);
        // "/home" unchanged (hit); "/docs" uncached (appears once)
        let batch = make_batch(
            vec!["/blog", "/home", "/blog", "/docs", "/home"],
            vec!["s1", "s1", "s1", "s2", "s1"],
            vec![100, 100, 100, 100, 100],
        );
        assert_eq!(dim.ensure(&batch).unwrap().values(), &[2, 1, 2, 3, 1]);

        dim.flush().unwrap();
        let inserted = sink.inserted_batches("pagedim");
        assert_eq!(inserted.len(), 2);
        assert_eq!(inserted[1].num_rows(), 2);

        let urls = inserted[1]
            .column_by_name("url")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(urls.value(0), "/blog");
        assert_eq!(urls.value(1), "/docs");
        assert!(sink.updated_batches("pagedim").is_empty());
    }
}

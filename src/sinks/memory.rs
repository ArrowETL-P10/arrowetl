use std::{collections::HashMap, sync::Mutex};

use crate::table::Table;
use crate::traits::{Result, Sink};
use datafusion::arrow::array::{Array, Date32Array, Int64Array, RecordBatch};
use datafusion::arrow::compute::concat_batches;

pub struct InMemorySink {
    tables: Mutex<HashMap<String, Vec<RecordBatch>>>,
    updates: Mutex<HashMap<String, Vec<RecordBatch>>>,
}

impl InMemorySink {
    pub fn new() -> Self {
        Self {
            tables: Mutex::new(HashMap::new()),
            updates: Mutex::new(HashMap::new()),
        }
    }

    pub fn inserted_batches(&self, table: &str) -> Vec<RecordBatch> {
        self.tables
            .lock()
            .expect("tables lock poisoned")
            .get(table)
            .cloned()
            .unwrap_or_default()
    }

    pub fn updated_batches(&self, table: &str) -> Vec<RecordBatch> {
        self.updates
            .lock()
            .expect("updates lock poisoned")
            .get(table)
            .cloned()
            .unwrap_or_default()
    }

    /// Returns a map of `surrogate_key -> latest validto` for quick test assertions.
    /// Expects each update batch to have `[surrogate_key: Int64, validto: Date32]`.
    pub fn materialized_valid_to(
        &self,
        table: &str,
        key_col: &str,
        valid_to_col: &str,
    ) -> Result<HashMap<i64, Option<i32>>> {
        let updates = self.updated_batches(table);
        if updates.is_empty() {
            return Ok(HashMap::new());
        }

        let merged = concat_batches(&updates[0].schema(), &updates)?;
        let keys = merged
            .column_by_name(key_col)
            .ok_or("Missing key column in update batch")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("Expected Int64 key column")?;

        let valid_to = merged
            .column_by_name(valid_to_col)
            .ok_or("Missing valid_to column in update batch")?
            .as_any()
            .downcast_ref::<Date32Array>()
            .ok_or("Expected Date32 valid_to column")?;

        let mut latest = HashMap::new();
        for row_idx in 0..keys.len() {
            if !keys.is_null(row_idx) {
                let date = if valid_to.is_null(row_idx) {
                    None
                } else {
                    Some(valid_to.value(row_idx))
                };
                latest.insert(keys.value(row_idx), date);
            }
        }

        Ok(latest)
    }
}

impl Sink for InMemorySink {
    fn insert(&self, table: &Table, batch: RecordBatch) -> Result<()> {
        let mut table_map = self
            .tables
            .lock()
            .map_err(|e| format!("Failed to acquire lock: {e}"))?;

        table_map
            .entry(table.name().to_string())
            .or_default()
            .push(batch);
        Ok(())
    }

    fn update_valid_to(&self, table: &Table, batch: RecordBatch) -> Result<()> {
        let mut table_map = self
            .updates
            .lock()
            .map_err(|e| format!("Failed to acquire lock: {e}"))?;

        table_map
            .entry(table.name().to_string())
            .or_default()
            .push(batch);
        Ok(())
    }

    fn commit(&self) -> Result<()> {
        Ok({})
    }
}

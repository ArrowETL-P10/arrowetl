use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Date32Array, Date32Builder, Int64Array, RecordBatch};

use crate::traits::Result;
use datafusion::common::HashMap;

/// SQL/table identifiers used by the ETL are simple lowercase names.
/// Reject anything else before interpolating into SQL or file paths.
pub(crate) fn is_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

/// Apply `key -> validto` updates to a batch's `validto` column.
/// Keys consumed from `updates` are removed; unmatched keys remain in the map.
pub(crate) fn apply_valid_to_updates(
    batch: &RecordBatch,
    key_col: &str,
    valid_to_col: &str,
    updates: &mut HashMap<i64, i32>,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let key_idx = schema.index_of(key_col)?;
    let valid_to_idx = schema.index_of(valid_to_col)?;

    let keys = batch
        .column(key_idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("key column must be Int64")?;
    let existing = batch
        .column(valid_to_idx)
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or("validto column must be Date32")?;

    let mut valid_tos = Date32Builder::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let updated = if keys.is_null(i) {
            None
        } else {
            updates.remove(&keys.value(i))
        };
        match updated {
            Some(valid_to) => valid_tos.append_value(valid_to),
            None if existing.is_null(i) => valid_tos.append_null(),
            None => valid_tos.append_value(existing.value(i)),
        }
    }

    let mut columns = batch.columns().to_vec();
    columns[valid_to_idx] = Arc::new(valid_tos.finish()) as ArrayRef;
    Ok(RecordBatch::try_new(schema, columns)?)
}

use std::cmp::Ordering;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, UInt32Array, new_null_array};
use datafusion::arrow::compute::{concat_batches, take};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::row::{Row, RowConverter, Rows, SortField};
use datafusion::execution::SendableRecordBatchStream;
use futures::StreamExt;
use futures::stream::{self, Stream};

use crate::traits::Result;

const OUTPUT_BATCH_ROWS: usize = 8_192;

/// Join mode for [`merge_join`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
}

/// Join key columns and join mode for [`merge_join`].
///
/// `left_keys` and `right_keys` are column names in the corresponding input
/// schemas. Keys are compared left-to-right.
#[derive(Clone, Debug)]
pub struct MergeJoinSpec {
    pub left_keys: Vec<String>,
    pub right_keys: Vec<String>,
    pub join_type: JoinType,
}

impl MergeJoinSpec {
    /// Builds a spec from key columns and join mode.
    fn new(left_keys: Vec<String>, right_keys: Vec<String>, join_type: JoinType) -> Self {
        Self {
            left_keys,
            right_keys,
            join_type,
        }
    }

    /// Creates an inner join specification.
    pub fn inner<L, R, I, J>(left_keys: I, right_keys: J) -> Self
    where
        I: IntoIterator<Item = L>,
        L: Into<String>,
        J: IntoIterator<Item = R>,
        R: Into<String>,
    {
        Self::new(
            left_keys.into_iter().map(Into::into).collect(),
            right_keys.into_iter().map(Into::into).collect(),
            JoinType::Inner,
        )
    }

    /// Creates a left outer join specification.
    pub fn left<L, R, I, J>(left_keys: I, right_keys: J) -> Self
    where
        I: IntoIterator<Item = L>,
        L: Into<String>,
        J: IntoIterator<Item = R>,
        R: Into<String>,
    {
        Self::new(
            left_keys.into_iter().map(Into::into).collect(),
            right_keys.into_iter().map(Into::into).collect(),
            JoinType::Left,
        )
    }

    /// Creates a right outer join specification.
    pub fn right<L, R, I, J>(left_keys: I, right_keys: J) -> Self
    where
        I: IntoIterator<Item = L>,
        L: Into<String>,
        J: IntoIterator<Item = R>,
        R: Into<String>,
    {
        Self::new(
            left_keys.into_iter().map(Into::into).collect(),
            right_keys.into_iter().map(Into::into).collect(),
            JoinType::Right,
        )
    }

    /// Creates a full outer join specification.
    pub fn full<L, R, I, J>(left_keys: I, right_keys: J) -> Self
    where
        I: IntoIterator<Item = L>,
        L: Into<String>,
        J: IntoIterator<Item = R>,
        R: Into<String>,
    {
        Self::new(
            left_keys.into_iter().map(Into::into).collect(),
            right_keys.into_iter().map(Into::into).collect(),
            JoinType::Full,
        )
    }
}

/// Row cursor over a stream sorted ascending by its key columns.
struct KeyedCursor {
    stream: SendableRecordBatchStream,
    converter: RowConverter,
    key_indices: Vec<usize>,
    batch: Option<Arc<RecordBatch>>,
    rows: Option<Rows>,
    row: usize,
    last_key: Option<Vec<u8>>,
}

impl KeyedCursor {
    /// Creates a cursor and key converter from the stream schema and key names.
    fn new(stream: SendableRecordBatchStream, key_cols: &[String]) -> Result<Self> {
        if key_cols.is_empty() {
            return Err("merge join requires at least one key column".into());
        }
        let schema = stream.schema();
        let mut key_indices = Vec::with_capacity(key_cols.len());
        let mut sort_fields = Vec::with_capacity(key_cols.len());
        for name in key_cols {
            let index = schema.index_of(name)?;
            key_indices.push(index);
            sort_fields.push(SortField::new(schema.field(index).data_type().clone()));
        }
        Ok(Self {
            stream,
            converter: RowConverter::new(sort_fields)?,
            key_indices,
            batch: None,
            rows: None,
            row: 0,
            last_key: None,
        })
    }

    /// Ensures the cursor points at a row, loading the next batch when needed.
    /// Returns `false` at end of stream and errors if keys are out of order.
    async fn ensure(&mut self) -> Result<bool> {
        loop {
            if let (Some(batch), Some(_)) = (&self.batch, &self.rows) {
                if self.row < batch.num_rows() {
                    return Ok(true);
                }
            }
            self.batch = None;
            self.rows = None;
            self.row = 0;

            match self.stream.next().await {
                Some(Err(error)) => return Err(error.into()),
                None => return Ok(false),
                Some(Ok(batch)) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let key_columns: Vec<ArrayRef> = self
                        .key_indices
                        .iter()
                        .map(|&index| batch.column(index).clone())
                        .collect();
                    let rows = self.converter.convert_columns(&key_columns)?;
                    if let Some(previous) = &self.last_key {
                        if rows.row(0).as_ref() < previous.as_slice() {
                            return Err("merge join input is not sorted by its key".into());
                        }
                    }
                    for i in 1..rows.num_rows() {
                        if rows.row(i) < rows.row(i - 1) {
                            return Err("merge join input is not sorted by its key".into());
                        }
                    }
                    self.last_key =
                        Some(rows.row(rows.num_rows() - 1).as_ref().to_vec());
                    self.batch = Some(Arc::new(batch));
                    self.rows = Some(rows);
                    self.row = 0;
                    return Ok(true);
                }
            }
        }
    }

    /// Returns the encoded key of the row under the cursor.
    fn current_key(&self) -> Row<'_> {
        self.rows
            .as_ref()
            .expect("cursor has current rows")
            .row(self.row)
    }

    /// Copies the current key so it can outlive the cursor position.
    fn current_key_bytes(&self) -> Vec<u8> {
        self.current_key().as_ref().to_vec()
    }

    /// Reports whether any key column is null for the current row.
    fn current_key_has_null(&self) -> bool {
        let batch = self.batch.as_ref().expect("cursor has current batch");
        self.key_indices
            .iter()
            .any(|&index| batch.column(index).is_null(self.row))
    }

    /// Consumes all rows with `key` and returns lightweight `(batch, row)` refs,
    /// including groups spanning multiple batches.
    async fn take_group(&mut self, key: &[u8]) -> Result<Vec<(Arc<RecordBatch>, u32)>> {
        let mut rows = Vec::new();
        loop {
            if !self.ensure().await? {
                break;
            }
            if self.current_key().as_ref() != key {
                break;
            }
            let batch = self
                .batch
                .as_ref()
                .expect("cursor has current batch")
                .clone();
            let key_rows = self.rows.as_ref().expect("cursor has current rows");
            let num_rows = batch.num_rows();
            let mut row = self.row;
            while row < num_rows && key_rows.row(row).as_ref() == key {
                rows.push((batch.clone(), row as u32));
                row += 1;
            }
            self.row = row;
            if row < num_rows {
                break;
            }
        }
        Ok(rows)
    }
}

type RowRef = (Arc<RecordBatch>, u32);

/// Materializes buffered row refs into one output batch.
/// Fields on the nullable outer side are forced nullable.
fn materialize_output(
    output: &[(Option<RowRef>, Option<RowRef>)],
    left_schema: &SchemaRef,
    right_schema: &SchemaRef,
    join_type: JoinType,
) -> Result<RecordBatch> {
    let num_rows = output.len();
    let left_refs = output.iter().map(|(left, _)| left.as_ref());
    let right_refs = output.iter().map(|(_, right)| right.as_ref());
    let mut columns = build_side_columns(left_refs, left_schema, num_rows)?;
    columns.extend(build_side_columns(right_refs, right_schema, num_rows)?);

    let left_nullable = matches!(join_type, JoinType::Right | JoinType::Full);
    let right_nullable = matches!(join_type, JoinType::Left | JoinType::Full);
    let fields: Vec<Arc<Field>> = left_schema
        .fields()
        .iter()
        .map(|field| make_field(field, left_nullable))
        .chain(
            right_schema
                .fields()
                .iter()
                .map(|field| make_field(field, right_nullable)),
        )
        .collect();
    let schema = Arc::new(Schema::new(fields));
    Ok(RecordBatch::try_new(schema, columns)?)
}

/// Returns the field, making it nullable when an outer join can pad it with nulls.
fn make_field(field: &Field, force_nullable: bool) -> Arc<Field> {
    if force_nullable && !field.is_nullable() {
        Arc::new(Field::new(field.name(), field.data_type().clone(), true))
    } else {
        Arc::new(field.clone())
    }
}

/// Builds output columns for one side of the join from row refs.
/// Source batches are concatenated if a flush spans more than one, then `take`
/// gathers rows in output order; `None` refs become null index entries.
fn build_side_columns<'a>(
    refs: impl Iterator<Item = Option<&'a RowRef>>,
    schema: &SchemaRef,
    num_rows: usize,
) -> Result<Vec<ArrayRef>> {
    let mut batches: Vec<Arc<RecordBatch>> = Vec::new();
    let mut batch_slots: HashMap<usize, usize> = HashMap::new();
    let mut selections: Vec<Option<(usize, u32)>> = Vec::with_capacity(num_rows);

    for row_ref in refs {
        match row_ref {
            None => selections.push(None),
            Some((batch, row)) => {
                let pointer = Arc::as_ptr(batch) as usize;
                let slot = *batch_slots.entry(pointer).or_insert_with(|| {
                    batches.push(batch.clone());
                    batches.len() - 1
                });
                selections.push(Some((slot, *row)));
            }
        }
    }

    if batches.is_empty() {
        return Ok(schema
            .fields()
            .iter()
            .map(|field| new_null_array(field.data_type(), num_rows))
            .collect());
    }

    let mut offsets = Vec::with_capacity(batches.len());
    let mut total = 0usize;
    for batch in &batches {
        offsets.push(total);
        total += batch.num_rows();
    }
    let selections: Vec<Option<(usize, u32)>> = selections;
    let indices: Vec<Option<u32>> = selections
        .into_iter()
        .map(|selection| {
            selection
                .map(|(slot, row)| {
                    u32::try_from(offsets[slot] + row as usize)
                        .map_err(|_| "merge join output batch exceeds u32 row index".into())
                })
                .transpose()
        })
        .collect::<Result<Vec<_>>>()?;

    let base = if batches.len() == 1 {
        batches.remove(0)
    } else {
        let schema = batches[0].schema();
        Arc::new(concat_batches(
            &schema,
            batches.iter().map(|batch| batch.as_ref()),
        )?)
    };
    let indices = UInt32Array::from(indices);
    Ok(base
        .columns()
        .iter()
        .map(|column| Ok(take(column.as_ref(), &indices, None)?))
        .collect::<Result<Vec<_>>>()?)
}

struct MergeJoinState {
    left: KeyedCursor,
    right: KeyedCursor,
    left_schema: SchemaRef,
    right_schema: SchemaRef,
    join_type: JoinType,
    emits_left: bool,
    emits_right: bool,
    left_ok: bool,
    right_ok: bool,
    started: bool,
    finished: bool,
    output: Vec<(Option<RowRef>, Option<RowRef>)>,
}

impl MergeJoinState {
    fn new(
        left_stream: SendableRecordBatchStream,
        right_stream: SendableRecordBatchStream,
        spec: &MergeJoinSpec,
    ) -> Result<Self> {
        if spec.left_keys.len() != spec.right_keys.len() {
            return Err("merge join requires the same number of left and right keys".into());
        }
        let left_schema = left_stream.schema();
        let right_schema = right_stream.schema();
        let left = KeyedCursor::new(left_stream, &spec.left_keys)?;
        let right = KeyedCursor::new(right_stream, &spec.right_keys)?;
        Ok(Self {
            left,
            right,
            left_schema,
            right_schema,
            join_type: spec.join_type,
            emits_left: matches!(spec.join_type, JoinType::Left | JoinType::Full),
            emits_right: matches!(spec.join_type, JoinType::Right | JoinType::Full),
            left_ok: false,
            right_ok: false,
            started: false,
            finished: false,
            output: Vec::new(),
        })
    }

    fn push_row(&mut self, left: Option<RowRef>, right: Option<RowRef>) {
        self.output.push((left, right));
    }

    fn maybe_flush(&mut self) -> Result<Option<RecordBatch>> {
        if self.output.len() >= OUTPUT_BATCH_ROWS {
            self.flush_output()
        } else {
            Ok(None)
        }
    }

    fn flush_output(&mut self) -> Result<Option<RecordBatch>> {
        if self.output.is_empty() {
            return Ok(None);
        }
        let batch = materialize_output(
            &self.output,
            &self.left_schema,
            &self.right_schema,
            self.join_type,
        )?;
        self.output.clear();
        Ok(Some(batch))
    }

    /// Advances the merge state until one output batch is ready or the join ends.
    async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.finished {
            return Ok(None);
        }
        if !self.started {
            self.left_ok = self.left.ensure().await?;
            self.right_ok = self.right.ensure().await?;
            self.started = true;
        }

        while self.left_ok || self.right_ok {
            if let Some(batch) = self.maybe_flush()? {
                return Ok(Some(batch));
            }

            if !self.left_ok {
                if self.emits_right {
                    while self.right_ok {
                        let key = self.right.current_key_bytes();
                        for row in self.right.take_group(&key).await? {
                            self.push_row(None, Some(row));
                        }
                        self.right_ok = self.right.ensure().await?;
                        if let Some(batch) = self.maybe_flush()? {
                            return Ok(Some(batch));
                        }
                    }
                }
                self.finished = true;
                return self.flush_output();
            }

            if !self.right_ok {
                if self.emits_left {
                    while self.left_ok {
                        let key = self.left.current_key_bytes();
                        for row in self.left.take_group(&key).await? {
                            self.push_row(Some(row), None);
                        }
                        self.left_ok = self.left.ensure().await?;
                        if let Some(batch) = self.maybe_flush()? {
                            return Ok(Some(batch));
                        }
                    }
                }
                self.finished = true;
                return self.flush_output();
            }

            let ordering = {
                let left_key = self.left.current_key();
                let right_key = self.right.current_key();
                left_key.cmp(&right_key)
            };

            match ordering {
                Ordering::Less => {
                    let key = self.left.current_key_bytes();
                    let group = self.left.take_group(&key).await?;
                    if self.emits_left {
                        for row in group {
                            self.push_row(Some(row), None);
                        }
                    }
                    self.left_ok = self.left.ensure().await?;
                }
                Ordering::Greater => {
                    let key = self.right.current_key_bytes();
                    let group = self.right.take_group(&key).await?;
                    if self.emits_right {
                        for row in group {
                            self.push_row(None, Some(row));
                        }
                    }
                    self.right_ok = self.right.ensure().await?;
                }
                Ordering::Equal => {
                    let left_null = self.left.current_key_has_null();
                    let right_null = self.right.current_key_has_null();
                    if left_null || right_null {
                        if left_null {
                            let key = self.left.current_key_bytes();
                            let group = self.left.take_group(&key).await?;
                            if self.emits_left {
                                for row in group {
                                    self.push_row(Some(row), None);
                                }
                            }
                            self.left_ok = self.left.ensure().await?;
                        } else {
                            let key = self.right.current_key_bytes();
                            let group = self.right.take_group(&key).await?;
                            if self.emits_right {
                                for row in group {
                                    self.push_row(None, Some(row));
                                }
                            }
                            self.right_ok = self.right.ensure().await?;
                        }
                        continue;
                    }

                    let key = self.left.current_key_bytes();
                    let left_group = self.left.take_group(&key).await?;
                    let right_group = self.right.take_group(&key).await?;
                    for left_row in left_group {
                        for right_row in &right_group {
                            self.push_row(Some(left_row.clone()), Some(right_row.clone()));
                        }
                    }
                    self.left_ok = self.left.ensure().await?;
                    self.right_ok = self.right.ensure().await?;
                }
            }
        }

        self.finished = true;
        self.flush_output()
    }
}

/// Streaming merge join over two streams sorted ascending by their key columns.
///
/// Compares the current keys from both cursors, consumes matching key groups
/// (including duplicates) as a cross product, and emits unmatched rows for outer
/// joins. Inputs are validated as sorted while consumed. Output contains all
/// left columns followed by all right columns.
pub fn merge_join(
    left_stream: SendableRecordBatchStream,
    right_stream: SendableRecordBatchStream,
    spec: &MergeJoinSpec,
) -> Result<Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>>> {
    let state = MergeJoinState::new(left_stream, right_stream, spec)?;
    Ok(Box::pin(stream::try_unfold(state, |mut state| async move {
        match state.next_batch().await? {
            Some(batch) => Ok(Some((batch, state))),
            None => Ok(None),
        }
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::{StreamExt, stream};

    fn schema(prefix: &str) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new(format!("{prefix}_value"), DataType::Int32, false),
        ]))
    }

    fn batch(keys: Vec<&str>, values: Vec<i32>, schema: SchemaRef) -> RecordBatch {
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)) as ArrayRef,
                Arc::new(Int32Array::from(values)) as ArrayRef,
            ],
        )
        .unwrap()
    }

    fn stream(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> SendableRecordBatchStream {
        let iter = batches
            .into_iter()
            .map(Ok::<RecordBatch, datafusion::error::DataFusionError>);
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            stream::iter(iter),
        ))
    }

    async fn collect_join(
        left: SendableRecordBatchStream,
        right: SendableRecordBatchStream,
        spec: &MergeJoinSpec,
    ) -> Result<Vec<RecordBatch>> {
        let mut joined = merge_join(left, right, spec)?;
        let mut out = Vec::new();
        while let Some(batch) = joined.next().await {
            out.push(batch?);
        }
        Ok(out)
    }

    type JoinedRows = (
        Vec<Option<String>>,
        Vec<Option<i32>>,
        Vec<Option<String>>,
        Vec<Option<i32>>,
    );

    fn collect_rows(batches: Vec<RecordBatch>) -> JoinedRows {
        let mut keys = Vec::new();
        let mut left_values = Vec::new();
        let mut right_keys = Vec::new();
        let mut right_values = Vec::new();
        for batch in batches {
            let key = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let value = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let rkey = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let rvalue = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                keys.push((!key.is_null(i)).then(|| key.value(i).to_string()));
                left_values.push((!value.is_null(i)).then(|| value.value(i)));
                right_keys.push((!rkey.is_null(i)).then(|| rkey.value(i).to_string()));
                right_values.push((!rvalue.is_null(i)).then(|| rvalue.value(i)));
            }
        }
        (keys, left_values, right_keys, right_values)
    }

    #[tokio::test]
    async fn inner_join_handles_duplicate_groups_and_batch_boundaries() {
        let left_schema = schema("left");
        let right_schema = schema("right");
        let left = stream(
            left_schema.clone(),
            vec![
                batch(vec!["a", "a"], vec![1, 2], left_schema.clone()),
                batch(vec!["b", "d"], vec![3, 4], left_schema.clone()),
            ],
        );
        let right = stream(
            right_schema.clone(),
            vec![
                batch(vec!["a"], vec![10], right_schema.clone()),
                batch(vec!["c", "c"], vec![20, 21], right_schema.clone()),
                batch(vec!["d", "d"], vec![30, 31], right_schema.clone()),
            ],
        );
        let spec = MergeJoinSpec::inner(["key"], ["key"]);
        let out = collect_join(left, right, &spec).await.unwrap();
        let (keys, left_values, right_keys, right_values) = collect_rows(out);
        assert_eq!(
            keys,
            vec![
                Some("a".to_string()),
                Some("a".to_string()),
                Some("d".to_string()),
                Some("d".to_string())
            ]
        );
        assert_eq!(left_values, vec![Some(1), Some(2), Some(4), Some(4)]);
        assert_eq!(
            right_keys,
            vec![Some("a".to_string()), Some("a".to_string()), Some("d".to_string()), Some("d".to_string())]
        );
        assert_eq!(right_values, vec![Some(10), Some(10), Some(30), Some(31)]);
    }

    #[tokio::test]
    async fn full_join_emits_unmatched_rows_with_null_padding() {
        let left_schema = schema("left");
        let right_schema = schema("right");
        let left = stream(
            left_schema.clone(),
            vec![batch(vec!["a", "b"], vec![1, 2], left_schema.clone())],
        );
        let right = stream(
            right_schema.clone(),
            vec![batch(vec!["b", "c"], vec![20, 30], right_schema.clone())],
        );
        let spec = MergeJoinSpec::full(["key"], ["key"]);
        let out = collect_join(left, right, &spec).await.unwrap();
        let (keys, left_values, right_keys, right_values) = collect_rows(out);
        assert_eq!(
            keys,
            vec![
                Some("a".to_string()),
                Some("b".to_string()),
                None
            ]
        );
        assert_eq!(left_values, vec![Some(1), Some(2), None]);
        assert_eq!(
            right_keys,
            vec![None, Some("b".to_string()), Some("c".to_string())]
        );
        assert_eq!(right_values, vec![None, Some(20), Some(30)]);
    }

    #[tokio::test]
    async fn rejects_unsorted_input_streams() {
        let left_schema = schema("left");
        let right_schema = schema("right");
        let left = stream(
            left_schema.clone(),
            vec![batch(vec!["b", "a"], vec![1, 2], left_schema.clone())],
        );
        let right = stream(
            right_schema.clone(),
            vec![batch(vec!["a"], vec![10], right_schema.clone())],
        );
        let spec = MergeJoinSpec::inner(["key"], ["key"]);
        let mut joined = merge_join(left, right, &spec).unwrap();
        let mut saw_error = false;
        while let Some(batch) = joined.next().await {
            if batch.is_err() {
                saw_error = true;
                break;
            }
        }
        assert!(saw_error);
    }
}

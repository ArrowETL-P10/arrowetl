use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Date32Array, Date32Builder, Int32Array, Int32Builder, Int64Array,
    Int64Builder, RecordBatch, StringArray, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, SchemaRef};

use crate::traits::Result;

/// Typed column accessors that remove repeated lookup and downcast boilerplate.
pub trait RecordBatchExt {
    /// Return a column by name with a helpful error if it is missing.
    fn array_column(&self, name: &str) -> Result<&ArrayRef>;
    /// Return a `Utf8` column by name.
    fn str_column(&self, name: &str) -> Result<&StringArray>;
    /// Return an `Int32` column by name.
    fn i32_column(&self, name: &str) -> Result<&Int32Array>;
    /// Return an `Int64` column by name.
    fn i64_column(&self, name: &str) -> Result<&Int64Array>;
    /// Return a `Date32` column by name.
    fn date32_column(&self, name: &str) -> Result<&Date32Array>;
}

fn downcast_column<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
    expected: &str,
) -> Result<&'a T> {
    batch
        .array_column(name)?
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| format!("column {name} must be {expected}").into())
}

impl RecordBatchExt for RecordBatch {
    fn array_column(&self, name: &str) -> Result<&ArrayRef> {
        self.column_by_name(name)
            .ok_or_else(|| format!("missing column {name}").into())
    }

    fn str_column(&self, name: &str) -> Result<&StringArray> {
        downcast_column(self, name, "Utf8")
    }

    fn i32_column(&self, name: &str) -> Result<&Int32Array> {
        downcast_column(self, name, "Int32")
    }

    fn i64_column(&self, name: &str) -> Result<&Int64Array> {
        downcast_column(self, name, "Int64")
    }

    fn date32_column(&self, name: &str) -> Result<&Date32Array> {
        downcast_column(self, name, "Date32")
    }
}

enum ColumnBuilder {
    Utf8(StringBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Date32(Date32Builder),
    /// Column supplied as a completed Arrow array instead of appended row-wise.
    Fixed(Option<ArrayRef>),
}

impl ColumnBuilder {
    fn new(data_type: &DataType, capacity: usize) -> Self {
        match data_type {
            DataType::Utf8 => {
                ColumnBuilder::Utf8(StringBuilder::with_capacity(capacity, capacity * 16))
            }
            DataType::Int32 => ColumnBuilder::Int32(Int32Builder::with_capacity(capacity)),
            DataType::Int64 => ColumnBuilder::Int64(Int64Builder::with_capacity(capacity)),
            DataType::Date32 => ColumnBuilder::Date32(Date32Builder::with_capacity(capacity)),
            _ => ColumnBuilder::Fixed(None),
        }
    }

    fn finish(self) -> Result<Option<ArrayRef>> {
        match self {
            ColumnBuilder::Utf8(mut builder) => Ok(Some(Arc::new(builder.finish()) as ArrayRef)),
            ColumnBuilder::Int32(mut builder) => Ok(Some(Arc::new(builder.finish()) as ArrayRef)),
            ColumnBuilder::Int64(mut builder) => Ok(Some(Arc::new(builder.finish()) as ArrayRef)),
            ColumnBuilder::Date32(mut builder) => Ok(Some(Arc::new(builder.finish()) as ArrayRef)),
            ColumnBuilder::Fixed(array) => Ok(array),
        }
    }
}

/// Schema-aware builder for constructing `RecordBatch`es without managing
/// separate Arrow builders, vectors, and array casts by hand.
///
/// Columns may be built row-wise with `append_*` or supplied whole with
/// `set_column`; `finish` validates that all columns have the same row count.
pub struct BatchBuilder {
    schema: SchemaRef,
    columns: Vec<ColumnBuilder>,
}

impl BatchBuilder {
    pub fn new(schema: SchemaRef) -> Result<Self> {
        Self::with_row_capacity(schema, 0)
    }

    pub fn with_row_capacity(schema: SchemaRef, rows: usize) -> Result<Self> {
        let columns = schema
            .fields()
            .iter()
            .map(|field| ColumnBuilder::new(field.data_type(), rows))
            .collect();
        Ok(Self { schema, columns })
    }

    fn builder_mut(&mut self, name: &str) -> Result<&mut ColumnBuilder> {
        let index = self.schema.index_of(name)?;
        Ok(&mut self.columns[index])
    }

    /// Supply a column that was already built (for example, a projected input column).
    pub fn set_column(&mut self, name: &str, array: ArrayRef) -> Result<()> {
        let index = self.schema.index_of(name)?;
        let expected = self.schema.field(index).data_type();
        if array.data_type() != expected {
            return Err(format!(
                "column {name} has type {}, expected {expected}",
                array.data_type()
            )
            .into());
        }
        self.columns[index] = ColumnBuilder::Fixed(Some(array));
        Ok(())
    }

    /// Supply a `Utf8` column from an iterator of non-null strings.
    pub fn set_str_values<I, S>(&mut self, name: &str, values: I) -> Result<()>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.set_column(name, Arc::new(StringArray::from_iter_values(values)))
    }

    /// Supply an `Int32` column from an iterator of non-null values.
    pub fn set_i32_values<I>(&mut self, name: &str, values: I) -> Result<()>
    where
        I: IntoIterator<Item = i32>,
    {
        self.set_column(name, Arc::new(Int32Array::from_iter_values(values)))
    }

    /// Supply an `Int64` column from an iterator of non-null values.
    pub fn set_i64_values<I>(&mut self, name: &str, values: I) -> Result<()>
    where
        I: IntoIterator<Item = i64>,
    {
        self.set_column(name, Arc::new(Int64Array::from_iter_values(values)))
    }

    /// Supply a `Date32` column from an iterator of days since the Unix epoch.
    pub fn set_date32_values<I>(&mut self, name: &str, values: I) -> Result<()>
    where
        I: IntoIterator<Item = i32>,
    {
        self.set_column(name, Arc::new(Date32Array::from_iter_values(values)))
    }

    /// Append one value to a `Utf8` column.
    pub fn append_str(&mut self, name: &str, value: &str) -> Result<()> {
        match self.builder_mut(name)? {
            ColumnBuilder::Utf8(builder) => {
                builder.append_value(value);
                Ok(())
            }
            _ => Err(format!("column {name} is not a row-built Utf8 column").into()),
        }
    }

    /// Append an optional value to a `Utf8` column.
    pub fn append_opt_str(&mut self, name: &str, value: Option<&str>) -> Result<()> {
        match self.builder_mut(name)? {
            ColumnBuilder::Utf8(builder) => {
                match value {
                    Some(value) => builder.append_value(value),
                    None => builder.append_null(),
                }
                Ok(())
            }
            _ => Err(format!("column {name} is not a row-built Utf8 column").into()),
        }
    }

    /// Append one value to an `Int32` column.
    pub fn append_i32(&mut self, name: &str, value: i32) -> Result<()> {
        match self.builder_mut(name)? {
            ColumnBuilder::Int32(builder) => {
                builder.append_value(value);
                Ok(())
            }
            _ => Err(format!("column {name} is not a row-built Int32 column").into()),
        }
    }

    /// Append one value to an `Int64` column.
    pub fn append_i64(&mut self, name: &str, value: i64) -> Result<()> {
        match self.builder_mut(name)? {
            ColumnBuilder::Int64(builder) => {
                builder.append_value(value);
                Ok(())
            }
            _ => Err(format!("column {name} is not a row-built Int64 column").into()),
        }
    }

    /// Append one value to a `Date32` column.
    pub fn append_date32(&mut self, name: &str, days: i32) -> Result<()> {
        match self.builder_mut(name)? {
            ColumnBuilder::Date32(builder) => {
                builder.append_value(days);
                Ok(())
            }
            _ => Err(format!("column {name} is not a row-built Date32 column").into()),
        }
    }

    /// Finish the batch, verifying that every column has the same length.
    pub fn finish(self) -> Result<RecordBatch> {
        let mut columns = Vec::with_capacity(self.columns.len());
        for (field, builder) in self.schema.fields().iter().zip(self.columns) {
            let array = builder
                .finish()?
                .ok_or_else(|| format!("column {} was not provided", field.name()))?;
            columns.push(array);
        }

        if let Some(first) = columns.first() {
            let expected = first.len();
            for (field, column) in self.schema.fields().iter().zip(&columns).skip(1) {
                if column.len() != expected {
                    return Err(format!(
                        "column {} has {} rows, expected {expected}",
                        field.name(),
                        column.len()
                    )
                    .into());
                }
            }
        }

        Ok(RecordBatch::try_new(self.schema, columns)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, Schema};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("day", DataType::Int32, false),
            Field::new("date", DataType::Date32, false),
        ]))
    }

    #[test]
    fn builds_mixed_fixed_and_row_columns() {
        let mut builder = BatchBuilder::new(schema()).unwrap();
        builder
            .set_column("id", Arc::new(Int64Array::from(vec![10, 20])))
            .unwrap();
        builder.append_str("name", "alpha").unwrap();
        builder.append_i32("day", 1).unwrap();
        builder.append_date32("date", 100).unwrap();
        builder.append_str("name", "beta").unwrap();
        builder.append_i32("day", 2).unwrap();
        builder.append_date32("date", 200).unwrap();

        let batch = builder.finish().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.i64_column("id").unwrap().values(), &[10, 20]);
        assert_eq!(
            batch.str_column("name").unwrap().iter().collect::<Vec<_>>(),
            vec![Some("alpha"), Some("beta")]
        );
        assert_eq!(batch.i32_column("day").unwrap().values(), &[1, 2]);
        assert_eq!(batch.date32_column("date").unwrap().values(), &[100, 200]);
    }

    #[test]
    fn rejects_mismatched_column_lengths() {
        let mut builder = BatchBuilder::new(schema()).unwrap();
        builder
            .set_column("id", Arc::new(Int64Array::from(vec![10, 20])))
            .unwrap();
        builder.append_str("name", "only-one").unwrap();
        builder.append_i32("day", 1).unwrap();
        builder.append_date32("date", 100).unwrap();

        let error = builder.finish().unwrap_err().to_string();
        assert!(error.contains("has 1 rows, expected 2"), "{error}");
    }

    #[test]
    fn rejects_wrong_append_type() {
        let mut builder = BatchBuilder::new(schema()).unwrap();
        let error = builder.append_i32("name", 1).unwrap_err().to_string();
        assert!(error.contains("not a row-built Int32 column"), "{error}");
    }

    #[test]
    fn builds_columns_from_iterators() {
        let mut builder = BatchBuilder::new(schema()).unwrap();
        builder.set_i64_values("id", [1, 2]).unwrap();
        builder.set_str_values("name", ["a", "b"]).unwrap();
        builder.set_i32_values("day", [3, 4]).unwrap();
        builder.set_date32_values("date", [5, 6]).unwrap();

        let batch = builder.finish().unwrap();
        assert_eq!(batch.i64_column("id").unwrap().values(), &[1, 2]);
        assert_eq!(batch.i32_column("day").unwrap().values(), &[3, 4]);
        assert_eq!(batch.date32_column("date").unwrap().values(), &[5, 6]);
    }
}

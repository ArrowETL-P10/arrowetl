use std::path::Path;
use std::sync::Arc;

use ::arrowetl::dimensions::{CachedDimension, SlowlyChangingDimension};
use ::arrowetl::facts::BulkFactTable;
use ::arrowetl::sinks::{CsvSink, InMemorySink, PostgresConfig, PostgresSink, ThreadedSink};
use ::arrowetl::traits::{
    Dimension as DimensionTrait, DimensionReader, FactTable as FactTableTrait, Result as EtlResult,
    SCD2 as Scd2Trait, Sink,
};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion_table_providers_common::arrow_bridge;
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyTypeError};
use pyo3::prelude::*;
use pyo3_arrow::{PyArray, PyRecordBatch, PySchema};

create_exception!(
    arrowetl,
    ArrowEtlError,
    PyException,
    "Error raised by the ArrowETL Rust runtime."
);

fn to_py_err(error: Box<dyn std::error::Error + Send + Sync>) -> PyErr {
    ArrowEtlError::new_err(error.to_string())
}

fn extract_batch(obj: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    let py_batch: PyRecordBatch = obj.extract()?;
    let batch60 = py_batch.into_inner();
    arrow_bridge::record_batch_from_60(&batch60)
        .map_err(|error| ArrowEtlError::new_err(error.to_string()))
}

fn extract_schema(obj: &Bound<'_, PyAny>) -> PyResult<SchemaRef> {
    let py_schema: PySchema = obj.extract()?;
    let schema60 = py_schema.into_inner();
    arrow_bridge::schema_ref_from_60(&schema60)
        .map_err(|error| ArrowEtlError::new_err(error.to_string()))
}

/// Select the columns needed by a dimension from a wider transformed batch.
fn project_to_schema(batch: RecordBatch, schema: &SchemaRef) -> EtlResult<RecordBatch> {
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let index = batch.schema().index_of(field.name())?;
        let column = batch.column(index);
        if column.data_type() == field.data_type() {
            columns.push(column.clone());
        } else {
            columns.push(cast(column.as_ref(), field.data_type())?);
        }
    }
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

fn export_int64_array<'py>(py: Python<'py>, keys: Int64Array) -> PyResult<Bound<'py, PyAny>> {
    let array: ArrayRef = Arc::new(keys);
    let array60 = arrow_bridge::array_to_60(array.as_ref())
        .map_err(|error| ArrowEtlError::new_err(error.to_string()))?;
    let py_array = Bound::new(py, PyArray::from_array_ref(array60))?;
    let pyarrow = py.import("pyarrow")?;
    let result = pyarrow.getattr("array")?.call1((py_array,))?;
    Ok(result)
}

fn wrap_threaded_sink(base: Arc<dyn Sink>) -> PyResult<Arc<dyn Sink>> {
    let threaded = ThreadedSink::new(base).map_err(to_py_err)?;
    Ok(Arc::new(threaded))
}

fn extract_sink(
    obj: &Bound<'_, PyAny>,
) -> PyResult<(Arc<dyn Sink>, Option<Arc<dyn DimensionReader>>)> {
    if let Ok(postgres) = obj.cast::<PyPostgresSink>() {
        let postgres = postgres.borrow();
        let reader: Arc<dyn DimensionReader> = postgres.base.clone();
        return Ok((postgres.sink.clone(), Some(reader)));
    }
    if let Ok(csv) = obj.cast::<PyCsvSink>() {
        let csv = csv.borrow();
        return Ok((csv.sink.clone(), None));
    }
    if let Ok(memory) = obj.cast::<PyInMemorySink>() {
        let memory = memory.borrow();
        return Ok((memory.sink.clone(), None));
    }
    Err(PyTypeError::new_err(
        "expected a PostgresSink, CsvSink, or InMemorySink instance",
    ))
}

#[pyclass(name = "PostgresSink")]
struct PyPostgresSink {
    base: Arc<PostgresSink>,
    sink: Arc<dyn Sink>,
}

#[pymethods]
impl PyPostgresSink {
    #[staticmethod]
    #[pyo3(signature = (uri, schema="pygrametlexa"))]
    fn connect(uri: String, schema: &str) -> PyResult<Self> {
        let base =
            Arc::new(PostgresSink::connect(PostgresConfig::new(uri, schema)).map_err(to_py_err)?);
        let base_sink: Arc<dyn Sink> = base.clone();
        Ok(Self {
            base,
            sink: wrap_threaded_sink(base_sink)?,
        })
    }

    /// Commit all queued dimension/fact writes and the Postgres transaction.
    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        let sink = self.sink.clone();
        py.detach(move || sink.commit()).map_err(to_py_err)
    }
}

#[pyclass(name = "CsvSink")]
struct PyCsvSink {
    sink: Arc<dyn Sink>,
}

#[pymethods]
impl PyCsvSink {
    #[new]
    fn new(directory: String) -> PyResult<Self> {
        let base = Arc::new(CsvSink::new(Path::new(&directory)).map_err(to_py_err)?);
        let base_sink: Arc<dyn Sink> = base;
        Ok(Self {
            sink: wrap_threaded_sink(base_sink)?,
        })
    }

    /// Commit/flush all queued writes to the CSV files.
    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        let sink = self.sink.clone();
        py.detach(move || sink.commit()).map_err(to_py_err)
    }
}

#[pyclass(name = "InMemorySink")]
struct PyInMemorySink {
    sink: Arc<dyn Sink>,
}

#[pymethods]
impl PyInMemorySink {
    #[new]
    fn new() -> PyResult<Self> {
        let base = Arc::new(InMemorySink::new());
        let base_sink: Arc<dyn Sink> = base;
        Ok(Self {
            sink: wrap_threaded_sink(base_sink)?,
        })
    }

    /// Wait for all queued writes to finish.
    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        let sink = self.sink.clone();
        py.detach(move || sink.commit()).map_err(to_py_err)
    }
}

#[pyclass(name = "CachedDimension")]
struct PyCachedDimension {
    inner: Arc<CachedDimension>,
    schema: SchemaRef,
}

#[pymethods]
impl PyCachedDimension {
    #[new]
    #[pyo3(signature = (name, lookup_cols, schema, sink, *, key=None, default_id=None))]
    fn new(
        name: String,
        lookup_cols: Vec<String>,
        schema: &Bound<'_, PyAny>,
        sink: &Bound<'_, PyAny>,
        key: Option<String>,
        default_id: Option<i64>,
    ) -> PyResult<Self> {
        let schema = extract_schema(schema)?;
        let (sink, _) = extract_sink(sink)?;
        let dimension =
            CachedDimension::new(name, lookup_cols, schema.as_ref(), sink, default_id, key)
                .map_err(to_py_err)?;
        Ok(Self {
            inner: Arc::new(dimension),
            schema,
        })
    }

    fn lookup<'py>(
        &self,
        py: Python<'py>,
        batch: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let batch = project_to_schema(extract_batch(batch)?, &self.schema).map_err(to_py_err)?;
        let inner = self.inner.clone();
        let keys = py.detach(move || inner.lookup(&batch)).map_err(to_py_err)?;
        export_int64_array(py, keys)
    }

    fn insert<'py>(
        &self,
        py: Python<'py>,
        batch: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let batch = project_to_schema(extract_batch(batch)?, &self.schema).map_err(to_py_err)?;
        let inner = self.inner.clone();
        let keys = py.detach(move || inner.insert(&batch)).map_err(to_py_err)?;
        export_int64_array(py, keys)
    }

    fn ensure<'py>(
        &self,
        py: Python<'py>,
        batch: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let batch = project_to_schema(extract_batch(batch)?, &self.schema).map_err(to_py_err)?;
        let inner = self.inner.clone();
        let keys = py.detach(move || inner.ensure(&batch)).map_err(to_py_err)?;
        export_int64_array(py, keys)
    }

    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || inner.flush()).map_err(to_py_err)
    }

    /// Seed the dimension cache from a batch containing lookup columns and the surrogate key.
    fn prefill(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<()> {
        let batch = extract_batch(batch)?;
        let inner = self.inner.clone();
        py.detach(move || inner.prefill(&batch)).map_err(to_py_err)
    }

    /// Seed the dimension cache from an existing warehouse table via a sink reader.
    fn prefill_from(&self, py: Python<'_>, sink: &Bound<'_, PyAny>) -> PyResult<()> {
        let (_, reader) = extract_sink(sink)?;
        let reader = reader.ok_or_else(|| {
            ArrowEtlError::new_err("this sink does not support dimension prefill")
        })?;
        let inner = self.inner.clone();
        py.detach(move || inner.prefill_from(reader.as_ref()))
            .map_err(to_py_err)
    }
}

#[pyclass(name = "SlowlyChangingDimension")]
struct PySlowlyChangingDimension {
    inner: Arc<SlowlyChangingDimension>,
    schema: SchemaRef,
}

#[pymethods]
impl PySlowlyChangingDimension {
    #[new]
    #[pyo3(signature = (name, lookup_cols, tracked_cols, valid_from, valid_to, version, schema, sink, *, key=None))]
    fn new(
        name: String,
        lookup_cols: Vec<String>,
        tracked_cols: Vec<String>,
        valid_from: String,
        valid_to: String,
        version: String,
        schema: &Bound<'_, PyAny>,
        sink: &Bound<'_, PyAny>,
        key: Option<String>,
    ) -> PyResult<Self> {
        let schema = extract_schema(schema)?;
        let (sink, _) = extract_sink(sink)?;
        let dimension = SlowlyChangingDimension::new(
            name,
            lookup_cols,
            tracked_cols,
            valid_from,
            valid_to,
            version,
            schema.as_ref(),
            sink,
            key,
        )
        .map_err(to_py_err)?;
        Ok(Self {
            inner: Arc::new(dimension),
            schema,
        })
    }

    fn ensure<'py>(
        &self,
        py: Python<'py>,
        batch: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let batch = project_to_schema(extract_batch(batch)?, &self.schema).map_err(to_py_err)?;
        let inner = self.inner.clone();
        let keys = py.detach(move || inner.ensure(&batch)).map_err(to_py_err)?;
        export_int64_array(py, keys)
    }

    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || inner.flush()).map_err(to_py_err)
    }
}

#[pyclass(name = "BulkFactTable")]
struct PyBulkFactTable {
    inner: Arc<BulkFactTable>,
}

#[pymethods]
impl PyBulkFactTable {
    #[new]
    #[pyo3(signature = (name, sink, *, batch_rows=250_000))]
    fn new(name: String, sink: &Bound<'_, PyAny>, batch_rows: usize) -> PyResult<Self> {
        let (sink, _) = extract_sink(sink)?;
        Ok(Self {
            inner: Arc::new(BulkFactTable::new(name, sink, batch_rows)),
        })
    }

    fn insert(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<()> {
        let batch = extract_batch(batch)?;
        let inner = self.inner.clone();
        py.detach(move || inner.insert(batch)).map_err(to_py_err)
    }

    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let inner = self.inner.clone();
        py.detach(move || inner.flush()).map_err(to_py_err)
    }
}

#[pymodule]
#[pyo3(name = "arrowetl")]
fn arrowetl_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("ArrowEtlError", m.py().get_type::<ArrowEtlError>())?;
    m.add_class::<PyPostgresSink>()?;
    m.add_class::<PyCsvSink>()?;
    m.add_class::<PyInMemorySink>()?;
    m.add_class::<PyCachedDimension>()?;
    m.add_class::<PySlowlyChangingDimension>()?;
    m.add_class::<PyBulkFactTable>()?;
    Ok(())
}

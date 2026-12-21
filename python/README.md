# ArrowETL Python bindings

Python bindings expose ArrowETL's stateful warehouse operations — cached
dimensions, slowly changing dimensions, bulk fact tables, and sinks — over
PyArrow batches. General transformations remain in Polars, PyArrow, or plain
Python.

## Development setup

```bash
cd python
uv sync
uv run python -m pytest
```

Rebuild the native extension after Rust changes:

```bash
.venv/bin/maturin develop --release
```

## Example

```python
import pyarrow as pa
import arrowetl

test_schema = pa.schema([("testname", pa.string(), False)])
sink = arrowetl.CsvSink("output")
tests = arrowetl.CachedDimension(
    "test", ["testname"], test_schema, sink, key="testid", default_id=-1
)

batch = pa.record_batch([pa.array(["Test0", "Test1", "Test0"])], schema=test_schema)
test_ids = tests.ensure(batch)      # pa.Int64Array([1, 2, 1])
tests.flush()
sink.commit()
```

Run the full Polars workflow against the generated Parquet inputs:

```bash
.venv/bin/python examples/polars_workflow.py --sink csv --output-dir /tmp/arrowetl-csv
.venv/bin/python examples/polars_workflow.py --sink memory
.venv/bin/python examples/polars_workflow.py --sink postgres
```

## Python API

- `PostgresSink.connect(uri, schema="pygrametlexa")`
- `CsvSink(directory)`
- `InMemorySink()`
- `CachedDimension(name, lookup_cols, schema, sink, *, key=None, default_id=None)`
  - `lookup(batch)`, `insert(batch)`, `ensure(batch)` return a PyArrow `Int64Array`
  - `flush()`, `prefill(batch)`, `prefill_from(sink)`
- `SlowlyChangingDimension(name, lookup_cols, tracked_cols, valid_from, valid_to, version, schema, sink, *, key=None)`
  - `ensure(batch)` returns a PyArrow `Int64Array`; `flush()`
- `BulkFactTable(name, sink, *, batch_rows=250_000)`
  - `insert(batch)`, `flush()`
- `Workflow(sink)` context manager:
  - `cached_dimension(...)`, `slowly_changing_dimension(...)`, `bulk_fact_table(...)`
  - flushes registered tables in creation order and commits the sink on normal exit; does not commit on exception.

Dimension methods accept a wider transformed `pyarrow.RecordBatch` and select
their configured schema columns internally (casting compatible Arrow types such
as Polars `LargeUtf8` to the schema's `Utf8`). Sinks are wrapped in a background
writer thread. `Workflow` flushes and commits automatically on normal exit; when
using raw dimension/fact objects directly, call `flush()` on each and then
`sink.commit()`.

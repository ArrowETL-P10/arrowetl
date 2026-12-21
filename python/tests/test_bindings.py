from pathlib import Path

import pyarrow as pa
import pytest

import arrowetl


def test_csv_sink_cached_dimension_and_facts(tmp_path: Path):
    sink = arrowetl.CsvSink(str(tmp_path))
    dim_schema = pa.schema([pa.field("testname", pa.string(), nullable=False)])
    dim = arrowetl.CachedDimension(
        "test",
        ["testname"],
        dim_schema,
        sink,
        key="testid",
        default_id=-1,
    )

    batch = pa.record_batch(
        [
            pa.array(["t1", "t2", "t1"]),
            pa.array([1, 2, 3], type=pa.int64()),
        ],
        names=["testname", "errors"],
    )

    assert dim.lookup(batch).to_pylist() == [-1, -1, -1]
    test_ids = dim.ensure(batch)
    assert test_ids.to_pylist() == [1, 2, 1]
    assert dim.lookup(batch).to_pylist() == [1, 2, 1]
    dim.flush()

    fact_schema = pa.schema(
        [
            pa.field("testid", pa.int64(), nullable=False),
            pa.field("errors", pa.int64(), nullable=True),
        ]
    )
    facts = arrowetl.BulkFactTable("facts", sink, batch_rows=2)
    fact_batch = pa.RecordBatch.from_arrays(
        [test_ids, batch.column("errors")], schema=fact_schema
    )
    facts.insert(fact_batch)
    facts.flush()
    sink.commit()

    assert (tmp_path / "test.csv").read_text() == "testid,testname\n1,t1\n2,t2\n"
    assert (tmp_path / "facts.csv").read_text() == (
        "testid,errors\n1,1\n2,2\n1,3\n"
    )


def test_scd2_ensure_with_projected_columns(tmp_path: Path):
    sink = arrowetl.CsvSink(str(tmp_path))
    schema = pa.schema(
        [
            pa.field("url", pa.string(), nullable=False),
            pa.field("size", pa.int64(), nullable=False),
            pa.field("validfrom", pa.date32(), nullable=False),
        ]
    )
    dim = arrowetl.SlowlyChangingDimension(
        "page",
        ["url"],
        ["size"],
        "validfrom",
        "validto",
        "version",
        schema,
        sink,
        key="pageid",
    )

    first = pa.record_batch(
        [
            pa.array(["u1", "u2"]),
            pa.array([10, 20], type=pa.int64()),
            pa.array([1, 2], type=pa.date32()),
            pa.array(["extra", "extra"]),
        ],
        names=["url", "size", "validfrom", "unused"],
    )
    second = pa.record_batch(
        [
            pa.array(["u1"]),
            pa.array([11], type=pa.int64()),
            pa.array([3], type=pa.date32()),
        ],
        names=["url", "size", "validfrom"],
    )

    assert dim.ensure(first).to_pylist() == [1, 2]
    assert dim.ensure(second).to_pylist() == [3]
    dim.flush()
    sink.commit()

    assert (tmp_path / "page.csv").read_text() == (
        "pageid,version,validto,url,size,validfrom\n"
        "1,1,1970-01-04,u1,10,1970-01-02\n"
        "2,1,,u2,20,1970-01-03\n"
        "3,2,,u1,11,1970-01-04\n"
    )


def test_memory_sink_runs_with_threaded_writer():
    sink = arrowetl.InMemorySink()
    schema = pa.schema([pa.field("testname", pa.string(), nullable=False)])
    dim = arrowetl.CachedDimension("test", ["testname"], schema, sink, key="testid")
    batch = pa.record_batch([pa.array(["t1"])], schema=schema)

    assert dim.ensure(batch).to_pylist() == [1]
    dim.flush()
    sink.commit()


def test_workflow_flushes_and_commits_on_exit(tmp_path: Path):
    sink = arrowetl.CsvSink(str(tmp_path))
    dim_schema = pa.schema([pa.field("testname", pa.string(), nullable=False)])

    with arrowetl.Workflow(sink) as workflow:
        dim = workflow.cached_dimension("test", ["testname"], dim_schema, key="testid")
        batch = pa.record_batch([pa.array(["t1"])], schema=dim_schema)
        assert dim.ensure(batch).to_pylist() == [1]

    assert (tmp_path / "test.csv").read_text() == "testid,testname\n1,t1\n"


def test_workflow_does_not_commit_on_exception(tmp_path: Path):
    sink = arrowetl.CsvSink(str(tmp_path))
    dim_schema = pa.schema([pa.field("testname", pa.string(), nullable=False)])

    with pytest.raises(RuntimeError):
        with arrowetl.Workflow(sink) as workflow:
            dim = workflow.cached_dimension("test", ["testname"], dim_schema)
            batch = pa.record_batch([pa.array(["t1"])], schema=dim_schema)
            dim.ensure(batch)
            raise RuntimeError("boom")

    assert not (tmp_path / "test.csv").exists()


def test_errors_are_reported_as_arrowetl_error(tmp_path: Path):
    sink = arrowetl.CsvSink(str(tmp_path))
    schema = pa.schema([pa.field("testname", pa.string(), nullable=False)])
    dim = arrowetl.CachedDimension("test", ["testname"], schema, sink)
    batch = pa.record_batch([pa.array(["t1"])], names=["wrong_name"])

    with pytest.raises(arrowetl.ArrowEtlError, match="wrong_name"):
        dim.lookup(batch)

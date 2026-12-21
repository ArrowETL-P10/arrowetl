"""Run the example warehouse workflow with Polars transforms and ArrowETL loading."""

import argparse
import os
from pathlib import Path

import polars as pl
import pyarrow as pa

import arrowetl

PAGE_SCHEMA = pa.schema(
    [
        pa.field("url", pa.string(), nullable=False),
        pa.field("size", pa.int64(), nullable=False),
        pa.field("domain", pa.string(), nullable=False),
        pa.field("topleveldomain", pa.string(), nullable=False),
        pa.field("serverversion", pa.string(), nullable=False),
        pa.field("server", pa.string(), nullable=False),
        pa.field("validfrom", pa.date32(), nullable=False),
    ]
)

DATE_SCHEMA = pa.schema(
    [
        pa.field("date", pa.date32(), nullable=False),
        pa.field("day", pa.int32(), nullable=False),
        pa.field("month", pa.int32(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("week", pa.int32(), nullable=False),
        pa.field("weekyear", pa.int32(), nullable=False),
    ]
)

TEST_SCHEMA = pa.schema([pa.field("testname", pa.string(), nullable=False)])

FACT_SCHEMA = pa.schema(
    [
        pa.field("pageid", pa.int64(), nullable=False),
        pa.field("testid", pa.int64(), nullable=False),
        pa.field("dateid", pa.int64(), nullable=False),
        pa.field("errors", pa.int64(), nullable=True),
    ]
)


def postgres_uri() -> str:
    host = os.environ.get("DW_HOST", "127.0.0.1")
    port = os.environ.get("DW_PORT", "55433")
    database = os.environ.get("DW_DATABASE", "pygrametl_dw")
    user = os.environ.get("USERNAME") or os.environ.get("USER", "postgres")
    return f"postgresql://{user}@{host}:{port}/{database}"


def transform(data_dir: Path) -> pl.LazyFrame:
    downloads = pl.scan_parquet(data_dir / "downloadlog.parquet").select(
        ["localfile", "url", "serverversion", "size", "downloaddate", "lastmoddate"]
    )
    tests = pl.scan_parquet(data_dir / "testresults.parquet").select(
        ["localfile", pl.col("test").alias("testname"), "errors"]
    )

    return (
        downloads.join(tests, on="localfile", how="inner", maintain_order="left")
        .with_columns(
            pl.col("url").str.split("/").list.get(-2).alias("domain"),
            pl.col("serverversion").str.split("/").list.first().alias("server"),
            pl.col("lastmoddate").str.strptime(pl.Date, "%Y-%m-%d").alias("validfrom"),
            pl.col("downloaddate").str.strptime(pl.Date, "%Y-%m-%d").alias("date"),
        )
        .with_columns(
            pl.col("domain").str.split(".").list.last().alias("topleveldomain"),
            pl.col("date").dt.day().cast(pl.Int32).alias("day"),
            pl.col("date").dt.month().cast(pl.Int32).alias("month"),
            pl.col("date").dt.year().cast(pl.Int32).alias("year"),
            pl.col("date").dt.week().cast(pl.Int32).alias("week"),
            pl.col("date").dt.iso_year().cast(pl.Int32).alias("weekyear"),
        )
        .drop(["localfile", "downloaddate", "lastmoddate"])
    )


def run(data_dir: Path, sink_kind: str, output_dir: Path, batch_size: int) -> None:
    if sink_kind == "postgres":
        sink = arrowetl.PostgresSink.connect(postgres_uri(), schema="pygrametlexa")
    elif sink_kind == "csv":
        output_dir.mkdir(parents=True, exist_ok=True)
        sink = arrowetl.CsvSink(str(output_dir))
    elif sink_kind == "memory":
        sink = arrowetl.InMemorySink()
    else:
        raise ValueError(f"unsupported sink {sink_kind!r}")

    with arrowetl.Workflow(sink) as w:
        page = w.slowly_changing_dimension(
            "page",
            ["url"],
            ["size", "domain", "topleveldomain", "serverversion", "server"],
            "validfrom",
            "validto",
            "version",
            PAGE_SCHEMA,
            key="pageid",
        )
        dates = w.cached_dimension("date", ["date"], DATE_SCHEMA, key="dateid")
        tests = w.cached_dimension(
            "test",
            ["testname"],
            TEST_SCHEMA,
            key="testid",
            default_id=-1,
        )
        facts = w.bulk_fact_table("testresults", batch_rows=250_000)

        if sink_kind == "postgres":
            dates.prefill_from(sink)
            tests.prefill_from(sink)

        for frame in transform(data_dir).collect_batches(
            chunk_size=batch_size,
            maintain_order=True,
            engine="streaming",
        ):
            for batch in frame.to_arrow().to_batches():
                page_ids = page.ensure(batch)
                date_ids = dates.ensure(batch)
                test_ids = tests.lookup(batch)

                fact_batch = pa.RecordBatch.from_arrays(
                    [page_ids, test_ids, date_ids, batch.column("errors")],
                    schema=FACT_SCHEMA,
                )
                facts.insert(fact_batch)


class CliArgs(argparse.Namespace):
    data_dir: Path = Path("../data")
    sink: str = "csv"
    output_dir: Path = Path("../output/python")
    batch_size: int = 8192


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path)
    parser.add_argument("--sink", choices=["postgres", "csv", "memory"])
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--batch-size", type=int)
    args = parser.parse_args(namespace=CliArgs())
    run(args.data_dir, args.sink, args.output_dir, args.batch_size)


if __name__ == "__main__":
    main()

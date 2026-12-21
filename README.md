# ArrowETL

Arrow-native ETL library in Rust, built on Apache Arrow.
Python bindings are the primary interface and are available in [`python/`](python/README.md).

## Overview

ArrowETL keeps dimension, fact, and source data in columnar `RecordBatch` form end-to-end. The core library provides:

- `Dimension` / `CachedDimension` — cached dimension lookups and key assignment
- `SCD2` / `SlowlyChangingDimension` — type 2 slowly changing dimension versioning
- `FactTable` / `BulkFactTable` — buffered fact batching
- `Sink` / `InMemorySink` / `CsvSink` / `PostgresSink` — pluggable storage targets
- `DimensionReader` — optional read-side prefill for existing dimension state

## Example

The Python workflow in `python/examples/polars_workflow.py` uses Polars for transformations and ArrowETL for dimensions, SCD2, facts, and sinks.

A Rust reference workflow is available in `examples/rust_workflow/`. It reads generated parquet inputs (`data/downloadlog.parquet` and `data/testresults.parquet`), joins them with DataFusion, computes the page/date/test dimensions, and loads facts into the selected sink. DataFusion is only a dependency of this example, not of the ArrowETL library.

```bash
cargo run --release --example rust_workflow

# CSV output
ETL_SINK=csv ETL_OUTPUT_DIR=output cargo run --release --example rust_workflow

# PostgreSQL (DW_HOST, DW_PORT, DW_DATABASE, USERNAME; pygrametlexa schema)
ETL_SINK=postgres cargo run --release --example rust_workflow
```

## Tests

```bash
cargo test
```

Tests run without external services.

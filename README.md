# ArrowETL

Arrow-native ETL in Rust, built on Apache Arrow and DataFusion.
Python bindings are available in [`python/`](python/README.md).

## Overview

ArrowETL keeps dimension, fact, and source data in columnar `RecordBatch` form end-to-end. The core library provides:

- `Dimension` / `CachedDimension` — cached dimension lookups and key assignment
- `SCD2` / `SlowlyChangingDimension` — type 2 slowly changing dimension versioning
- `FactTable` / `BulkFactTable` — buffered fact batching
- `Sink` / `InMemorySink` / `CsvSink` / `PostgresSink` — pluggable storage targets
- `DimensionReader` — optional read-side prefill for existing dimension state

## Example

The example reads generated parquet inputs (`data/downloadlog.parquet` and `data/testresults.parquet`), joins them with DataFusion, computes the page/date/test dimensions, and loads facts into the selected sink. The default is `InMemorySink`.

```bash
cargo run --release

# CSV output
ETL_SINK=csv ETL_OUTPUT_DIR=output cargo run --release

# PostgreSQL (DW_HOST, DW_PORT, DW_DATABASE, USERNAME; pygrametlexa schema)
ETL_SINK=postgres cargo run --release
```

## Tests

```bash
cargo test
```

Tests run without external services.

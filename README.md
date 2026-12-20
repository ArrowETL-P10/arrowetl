# ArrowETL

Arrow-native ETL in Rust, built on Apache Arrow and DataFusion.

## Overview

ArrowETL keeps dimension, fact, and source data in columnar `RecordBatch` form end-to-end. The core library provides:

- `Dimension` / `CachedDimension` — cached dimension lookups and key assignment
- `SCD2` / `SlowlyChangingDimension` — type 2 slowly changing dimension versioning
- `FactTable` / `BulkFactTable` — buffered fact batching
- `Sink` / `InMemorySink` — storage abstraction and in-memory sink

## Example

The current example reads generated parquet inputs (`data/downloadlog.parquet` and `data/testresults.parquet`), joins them with DataFusion, computes the page/date/test dimensions, and buffers fact rows into `InMemorySink`.

```bash
cargo run --release
```

## Tests

```bash
cargo test
```

The tests use in-memory batches and sinks; no database is required.

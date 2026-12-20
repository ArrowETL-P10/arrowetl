use datafusion::arrow::array::Int64Array;
use datafusion::arrow::record_batch::RecordBatch;

use crate::table::Table;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Read access to existing dimension rows for cache prefill.
pub trait DimensionReader: Send + Sync {
    /// The returned batch must contain `lookup_cols` and `key_col` as Int64.
    fn read_dimension(
        &self,
        table: &Table,
        lookup_cols: &[String],
        key_col: &str,
    ) -> Result<RecordBatch>;
}

/// Storage backend abstraction (e.g., InMemorySink, AdbcSink).
/// Takes `&self` so implementations can use interior mutability (`Mutex` or an
/// `mpsc` channel to a dedicated writer thread) and be shared via `Arc<dyn Sink>`.
pub trait Sink: Send + Sync {
    /// Append new dimension or fact rows to `table`.
    fn insert(&self, table: &Table, batch: RecordBatch) -> Result<()>;

    /// Expire existing SCD Type 2 rows by updating their `validto` column.
    /// Expected batch columns: surrogate key (e.g. `pageid`) + new `validto`.
    fn update_valid_to(&self, table: &Table, batch: RecordBatch) -> Result<()>;

    /// Commit pending writes on the underlying connection.
    fn commit(&self) -> Result<()>;
}

/// Standard Type 1 / cached dimension (e.g., `testdim`, `datedim`).
pub trait Dimension: Send + Sync {
    /// Look up surrogate keys for the lookup attributes in `batch`.
    /// Misses return `NULL` (or the struct's configured default ID, e.g., `-1`).
    fn lookup(&self, batch: &RecordBatch) -> Result<Int64Array>;

    /// Insert rows into the dimension buffer and return their assigned surrogate keys.
    fn insert(&self, batch: &RecordBatch) -> Result<Int64Array>;

    /// Return existing surrogate keys for matches, insert misses, and return all keys.
    fn ensure(&self, batch: &RecordBatch) -> Result<Int64Array>;

    /// Flush any remaining buffered dimension rows to the sink.
    fn flush(&self) -> Result<()>;
}

/// SlowlyChangingDimension Type 2 dimension (e.g., `pagedim`).
/// Tracks natural key, versioned attributes, and effective date (`lastmoddate`).
pub trait SCD2: Send + Sync {
    /// Compare incoming rows against active versions.
    /// Unchanged rows return existing keys; changed/new rows buffer a new version
    /// (and an expiration update for the previous active row) and return new keys.
    fn ensure(&self, batch: &RecordBatch) -> Result<Int64Array>;

    /// Flush any remaining buffered inserts and `validto` expiration updates.
    fn flush(&self) -> Result<()>;
}

/// Bulk fact table sink (e.g., `testresults`).
pub trait FactTable: Send + Sync {
    /// Buffer resolved fact rows, auto-flushing to the sink when the threshold is hit.
    fn insert(&self, batch: RecordBatch) -> Result<()>;

    /// Flush any remaining buffered fact rows to the sink.
    fn flush(&self) -> Result<()>;
}

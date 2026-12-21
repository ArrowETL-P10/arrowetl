from types import TracebackType
from typing import Sequence, TypeAlias

import pyarrow as pa

_Sink: TypeAlias = "PostgresSink | CsvSink | InMemorySink"

class ArrowEtlError(Exception): ...

class PostgresSink:
    @staticmethod
    def connect(uri: str, schema: str = "pygrametlexa") -> PostgresSink: ...
    def commit(self) -> None: ...

class CsvSink:
    def __init__(self, directory: str) -> None: ...
    def commit(self) -> None: ...

class InMemorySink:
    def __init__(self) -> None: ...
    def commit(self) -> None: ...

class CachedDimension:
    def __init__(
        self,
        name: str,
        lookup_cols: Sequence[str],
        schema: pa.Schema,
        sink: _Sink,
        *,
        key: str | None = None,
        default_id: int | None = None,
    ) -> None: ...
    def lookup(self, batch: pa.RecordBatch) -> pa.Int64Array: ...
    def insert(self, batch: pa.RecordBatch) -> pa.Int64Array: ...
    def ensure(self, batch: pa.RecordBatch) -> pa.Int64Array: ...
    def flush(self) -> None: ...
    def prefill(self, batch: pa.RecordBatch) -> None: ...
    def prefill_from(self, sink: _Sink) -> None: ...

class SlowlyChangingDimension:
    def __init__(
        self,
        name: str,
        lookup_cols: Sequence[str],
        tracked_cols: Sequence[str],
        valid_from: str,
        valid_to: str,
        version: str,
        schema: pa.Schema,
        sink: _Sink,
        *,
        key: str | None = None,
    ) -> None: ...
    def ensure(self, batch: pa.RecordBatch) -> pa.Int64Array: ...
    def flush(self) -> None: ...

class BulkFactTable:
    def __init__(
        self,
        name: str,
        sink: _Sink,
        *,
        batch_rows: int = 250_000,
    ) -> None: ...
    def insert(self, batch: pa.RecordBatch) -> None: ...
    def flush(self) -> None: ...

class Workflow:
    def __init__(self, sink: _Sink) -> None: ...
    def __enter__(self) -> Workflow: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool: ...
    def cached_dimension(
        self,
        name: str,
        lookup_cols: Sequence[str],
        schema: pa.Schema,
        *,
        key: str | None = None,
        default_id: int | None = None,
    ) -> CachedDimension: ...
    def slowly_changing_dimension(
        self,
        name: str,
        lookup_cols: Sequence[str],
        tracked_cols: Sequence[str],
        valid_from: str,
        valid_to: str,
        version: str,
        schema: pa.Schema,
        *,
        key: str | None = None,
    ) -> SlowlyChangingDimension: ...
    def bulk_fact_table(
        self, name: str, *, batch_rows: int = 250_000
    ) -> BulkFactTable: ...

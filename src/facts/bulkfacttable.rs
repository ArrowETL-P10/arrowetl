use std::sync::{Arc, Mutex};

use datafusion::arrow::array::RecordBatch;

use crate::table::Table;
use crate::traits::{FactTable, Result, Sink};

struct FactBuffer {
    batches: Vec<RecordBatch>,
    rows: usize,
}

pub struct BulkFactTable {
    table: Table,
    sink: Arc<dyn Sink>,
    bulk_size: usize,
    buffer: Mutex<FactBuffer>,
}

impl BulkFactTable {
    pub fn new(table: impl Into<String>, sink: Arc<dyn Sink>, bulk_size: usize) -> Self {
        Self {
            table: Table::streamable(table),
            sink,
            bulk_size: bulk_size.max(1),
            buffer: Mutex::new(FactBuffer {
                batches: Vec::new(),
                rows: 0,
            }),
        }
    }

    fn flush_buffer(&self, buffer: &mut FactBuffer) -> Result<()> {
        if buffer.rows == 0 {
            return Ok(());
        }
        buffer.rows = 0;
        for batch in buffer.batches.drain(..) {
            self.sink.insert(&self.table, batch)?;
        }
        Ok(())
    }
}

impl FactTable for BulkFactTable {
    fn insert(&self, batch: RecordBatch) -> Result<()> {
        let mut buffer = self
            .buffer
            .lock()
            .map_err(|_| "fact buffer lock poisoned")?;
        buffer.rows += batch.num_rows();
        buffer.batches.push(batch);
        if buffer.rows >= self.bulk_size {
            self.flush_buffer(&mut buffer)?;
        }
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        let mut buffer = self
            .buffer
            .lock()
            .map_err(|_| "fact buffer lock poisoned")?;
        self.flush_buffer(&mut buffer)
    }
}

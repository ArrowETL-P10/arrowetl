use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use datafusion::arrow::array::RecordBatch;

use crate::table::Table;
use crate::traits::{Result, Sink};

enum Command {
    Insert {
        table: Table,
        batch: RecordBatch,
    },
    UpdateValidTo {
        table: Table,
        batch: RecordBatch,
    },
    Commit {
        reply: Sender<Result<()>>,
    },
}

/// Sink wrapper that executes all sink operations on one dedicated writer thread.
///
/// Commands are queued in FIFO order, preserving the single-connection ordering
/// and transaction semantics of the wrapped sink.
pub struct ThreadedSink {
    tx: Mutex<Option<Sender<Command>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl ThreadedSink {
    pub fn new(inner: Arc<dyn Sink>) -> Result<Self> {
        let (tx, rx) = mpsc::channel::<Command>();
        let worker = thread::Builder::new()
            .name("sink-writer".to_string())
            .spawn(move || {
                let mut failed: Option<String> = None;
                for command in rx {
                    match command {
                        Command::Insert { table, batch } => {
                            if failed.is_none() {
                                if let Err(error) = inner.insert(&table, batch) {
                                    failed = Some(error.to_string());
                                }
                            }
                        }
                        Command::UpdateValidTo { table, batch } => {
                            if failed.is_none() {
                                if let Err(error) = inner.update_valid_to(&table, batch) {
                                    failed = Some(error.to_string());
                                }
                            }
                        }
                        Command::Commit { reply } => {
                            let result = match failed.take() {
                                Some(error) => Err(error.into()),
                                None => inner.commit(),
                            };
                            let _ = reply.send(result);
                        }
                    }
                }
            })?;

        Ok(Self {
            tx: Mutex::new(Some(tx)),
            worker: Mutex::new(Some(worker)),
        })
    }

    fn send(&self, command: Command) -> Result<()> {
        let tx = self
            .tx
            .lock()
            .map_err(|_| "threaded sink sender lock poisoned")?
            .as_ref()
            .cloned()
            .ok_or("threaded sink is closed")?;
        tx.send(command)
            .map_err(|_| "threaded sink writer stopped".into())
    }
}

impl Sink for ThreadedSink {
    fn insert(&self, table: &Table, batch: RecordBatch) -> Result<()> {
        self.send(Command::Insert {
            table: table.clone(),
            batch,
        })
    }

    fn update_valid_to(&self, table: &Table, batch: RecordBatch) -> Result<()> {
        self.send(Command::UpdateValidTo {
            table: table.clone(),
            batch,
        })
    }

    fn commit(&self) -> Result<()> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.send(Command::Commit { reply: reply_tx })?;
        match reply_rx.recv() {
            Ok(result) => result,
            Err(_) => Err("threaded sink writer stopped before commit".into()),
        }
    }
}

impl Drop for ThreadedSink {
    fn drop(&mut self) {
        if let Ok(mut tx) = self.tx.lock() {
            tx.take();
        }
        if let Ok(mut worker) = self.worker.lock() {
            if let Some(handle) = worker.take() {
                let _ = handle.join();
            }
        }
    }
}

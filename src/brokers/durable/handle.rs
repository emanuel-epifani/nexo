//! Submitter side of the durable engine: `EngineHandle` owns the writer thread
//! with its channel, admission and lifecycle; `PendingReply` completes once
//! the writer commits the command's transaction.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot};

use crate::brokers::BrokerError;
use crate::brokers::durable::engine::{spawn_writer, Command, Domain};
use crate::brokers::durable::storage::Store;
use crate::brokers::durable::types::{Admission, Stats};

/// Shared submit-path state: command channel, admission budget, watch
/// registry, writer stats and the closed flag.
pub struct EngineHandle<D: Domain> {
    /// Broker kind used in error messages and the thread name.
    label: &'static str,
    tx: mpsc::Sender<Command<D>>,
    admission: Arc<Admission>,
    watches: Arc<D::Watches>,
    stats: Arc<Stats>,
    closed: AtomicBool,
    writer: Mutex<Option<JoinHandle<()>>>,
}

impl<D: Domain> EngineHandle<D> {
    /// Start the writer thread of `store`. `unfinished` is the work that
    /// recovery found interrupted (paged inits, deleted-resource GC).
    pub fn start(
        label: &'static str,
        domain: D,
        store: Store,
        unfinished: Vec<D::Continuation>,
        capacity: usize,
        max_bytes: usize,
    ) -> Self {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let admission = Arc::new(Admission::new(max_bytes));
        let watches = Arc::new(D::Watches::default());
        let stats = Arc::new(Stats::default());
        let writer = spawn_writer(
            label,
            domain,
            store,
            rx,
            unfinished,
            Arc::clone(&watches),
            Arc::clone(&admission),
            Arc::clone(&stats),
        );
        Self {
            label,
            tx,
            admission,
            watches,
            stats,
            closed: AtomicBool::new(false),
            writer: Mutex::new(Some(writer)),
        }
    }

    pub fn sender(&self) -> mpsc::Sender<Command<D>> {
        self.tx.clone()
    }

    pub fn watches(&self) -> &Arc<D::Watches> {
        &self.watches
    }

    pub fn stats(&self) -> &Arc<Stats> {
        &self.stats
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Refuse new work, let the writer finish what was admitted, checkpoint
    /// and exit. `request` is the domain's shutdown command.
    pub async fn shutdown(&self, request: D::Request) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let (tx, rx) = oneshot::channel();
        let command = Command {
            op: request,
            bytes: 0,
            reply: Some(tx),
        };
        if self.tx.send(command).await.is_ok() {
            let _ = rx.await;
        }
        let writer = self.writer.lock().take();
        if let Some(writer) = writer {
            let _ = tokio::task::spawn_blocking(move || writer.join()).await;
        }
    }

    /// Admit + enqueue. Returns once the command is queued; the reply
    /// arrives on `PendingReply` after the commit.
    pub async fn submit(
        &self,
        op: D::Request,
        bytes: usize,
    ) -> Result<PendingReply<D>, BrokerError> {
        if self.is_closed() {
            return Err(BrokerError::storage(format!(
                "The {} storage is shut down",
                self.label
            )));
        }
        self.admission.acquire(bytes).await;
        let (tx, rx) = oneshot::channel();
        match self
            .tx
            .send(Command {
                op,
                bytes,
                reply: Some(tx),
            })
            .await
        {
            Ok(()) => Ok(PendingReply {
                rx,
                label: self.label,
            }),
            Err(_) => {
                self.admission.release(bytes);
                Err(BrokerError::storage(format!(
                    "The {} storage is unavailable",
                    self.label
                )))
            }
        }
    }
}

/// Completion handle for a submitted command.
pub struct PendingReply<D: Domain> {
    rx: oneshot::Receiver<Result<D::Reply, BrokerError>>,
    label: &'static str,
}

impl<D: Domain> PendingReply<D> {
    pub async fn wait(self) -> Result<D::Reply, BrokerError> {
        self.rx.await.map_err(|_| {
            BrokerError::storage(format!("The {} storage is unavailable", self.label))
        })?
    }
}

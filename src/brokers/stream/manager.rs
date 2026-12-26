//! StreamManager: the public, transport-agnostic API of the stream engine.
//!
//! Structure: submitters enqueue `StreamRequest`s on a bounded channel with a
//! byte-budget admission gate; a dedicated writer thread (`worker.rs`) owns
//! the shared SQLite database and replies over oneshot channels after commit.
//! Runtime memory holds only watches (long-poll wakeups), the closed flag and
//! timers — all durable state lives in SQLite.
//!
//! Key flow: `submit()` validates, charges admission, sends the command, and
//! returns a `PendingReply`; convenience methods (`publish`, `fetch`, ...)
//! build requests on top of the same path. `fetch` additionally implements
//! the long-poll loop: an empty page waits for a stream publish or a group change.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::brokers::stream::config::SystemStreamConfig;
use crate::brokers::stream::domain::definition::{StreamConfig, StreamDefinition};
use crate::brokers::stream::domain::message::{
    BatchUpdate, ConsumerIdentity, DlsEntry, FetchLimits, FetchPage, Message, PubItem,
};
use crate::brokers::stream::domain::ops::{Command, StreamDomain, StreamReply, StreamRequest};
use crate::brokers::stream::domain::storage::{self, SPEC};
use crate::brokers::stream::domain::types::{
    event_logical_bytes, fetch_batch_header_bytes, fetch_event_encoded_bytes,
    FETCH_PAGE_HEADER_BYTES, STREAM_MAX_FETCH_BATCH_SIZE, STREAM_MAX_KEY_BATCH_SIZE,
    STREAM_MAX_KEY_BYTES, STREAM_MAX_PUBLISH_BATCH,
};
use crate::brokers::stream::options::{SeekTarget, StreamCreateOptions};
use crate::brokers::{
    validate_resource_name, BrokerError, BrokerErrorKind, ProvisionResult,
};
use crate::brokers::stream::durable::{now_millis, EngineHandle, Store};

/// Absolute per-record storage bound (defense in depth; the effective fetch
/// budget is usually much tighter).
const MAX_STREAM_RECORD_BYTES: u64 = 64 * 1024 * 1024;
/// Lease-expiry sweep cadence. Deadlines are evaluated against durable
/// `deadline_ms` values inside the writer transaction, so this only bounds
/// redelivery latency.
const LEASE_SWEEP_MS: u64 = 50;

#[derive(Debug)]
pub struct JoinGroupResult {
    pub ack_floor: u64,
    pub consumer_id: String,
    pub epoch: [u8; 16],
}

/// Completion handle for a submitted command. Unwraps the worker's
/// internal envelope: an empty page that stopped mid-scan carries a chained
/// resubmission, driven here so the public `StreamRequest`/`StreamReply`
/// keep their V2 shape. Zero-wait chains pin to the tail snapshot of the
/// first slice (`through`) so they cannot chase live appends forever.
pub struct PendingReply {
    pending: crate::brokers::stream::durable::PendingReply<StreamDomain>,
    tx: Option<mpsc::WeakSender<Command>>,
}

impl PendingReply {
    pub async fn wait(self) -> Result<StreamReply, BrokerError> {
        self.wait_until(None).await
    }

    async fn wait_until(self, deadline: Option<Instant>) -> Result<StreamReply, BrokerError> {
        let mut out = self.pending.wait().await?;
        let mut through = None;
        while let Some(more) = out.more.take() {
            let (op, scanned, tail) = *more;
            if deadline.map_or_else(|| scanned >= *through.get_or_insert(tail), |d| {
                Instant::now() >= d
            }) {
                break;
            }
            let tx = self
                .tx
                .as_ref()
                .and_then(|tx| tx.upgrade())
                .ok_or_else(|| BrokerError::storage("Stream storage unavailable"))?;
            let (reply, rx) = oneshot::channel();
            tx.send(Command {
                op,
                bytes: 0,
                reply: Some(reply),
            })
            .await
            .map_err(|_| BrokerError::storage("Stream storage unavailable"))?;
            drop(tx);
            out = rx
                .await
                .map_err(|_| BrokerError::storage("Stream storage unavailable"))??;
        }
        Ok(out.reply)
    }
}

pub struct StreamManager {
    engine: EngineHandle<StreamDomain>,
    config: Arc<SystemStreamConfig>,
    cancel: CancellationToken,
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl StreamManager {
    /// Open the shared database (fail-closed on any layout/schema error),
    /// recover, and start the writer + maintenance timers.
    pub async fn new(config: Arc<SystemStreamConfig>) -> Result<Self, BrokerError> {
        let root = PathBuf::from(&config.persistence_path);
        let (store, continuations) = tokio::task::spawn_blocking(move || {
            let mut store = Store::open(&root, SPEC)?;
            let conts = storage::recover(&mut store)?;
            Ok::<_, BrokerError>((store, conts))
        })
        .await
        .map_err(|e| BrokerError::storage(format!("Stream storage startup failed: {e}")))??;

        let (cmd_tx, rx) = mpsc::channel(config.storage_queue_capacity.max(1));
        let engine =
            EngineHandle::<StreamDomain>::new("Stream", cmd_tx, config.storage_queue_max_bytes);
        let handle = crate::brokers::stream::durable::spawn(
            "stream",
            StreamDomain(config.fetch_response_bytes as u64),
            store,
            rx,
            continuations,
            &engine,
        );

        let manager = Self {
            engine,
            config,
            cancel: CancellationToken::new(),
            worker: Mutex::new(Some(handle)),
        };
        manager.spawn_timers();
        Ok(manager)
    }

    pub fn config(&self) -> &SystemStreamConfig {
        &self.config
    }

    /// Diagnostics for benchmarks: `(sql statements, writer batches, exec ns,
    /// commit ns)` for this engine. Snapshot and diff around a workload.
    #[doc(hidden)]
    pub fn sql_stats(&self) -> (u64, u64, u64, u64) {
        let stats = self.engine.stats();
        (
            stats.sql_stmts.load(Ordering::Relaxed),
            stats.batches.load(Ordering::Relaxed),
            stats.exec_ns.load(Ordering::Relaxed),
            stats.commit_ns.load(Ordering::Relaxed),
        )
    }

    fn spawn_timers(&self) {
        let tx = self.engine.sender();
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(LEASE_SWEEP_MS));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        let _ = tx.try_send(Command {
                            op: StreamRequest::ExpireLeases { now_ms: now_millis() },
                            bytes: 0,
                            reply: None,
                        });
                    }
                    _ = cancel.cancelled() => break,
                }
            }
        });
        let tx = self.engine.sender();
        let cancel = self.cancel.clone();
        let interval_ms = self.config.retention_check_interval_ms.max(100);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(interval_ms));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        let _ = tx.try_send(Command {
                            op: StreamRequest::RetentionTick,
                            bytes: 0,
                            reply: None,
                        });
                    }
                    _ = cancel.cancelled() => break,
                }
            }
        });
    }

    // ------------------------------------------------------------------
    // Submission path
    // ------------------------------------------------------------------

    /// Validate + admit + enqueue. Returns once the command is queued;
    /// the reply arrives on `PendingReply` after the commit.
    pub async fn submit(&self, request: StreamRequest) -> Result<PendingReply, BrokerError> {
        if self.engine.is_closed() {
            return Err(BrokerError::storage("Stream storage is shut down"));
        }
        self.validate(&request)?;
        let bytes = Self::admission_bytes(&request);
        let tx = matches!(request, StreamRequest::Fetch { .. })
            .then(|| self.engine.sender().downgrade());
        let pending = self.engine.submit(request, bytes).await?;
        Ok(PendingReply { pending, tx })
    }

    /// Pre-queue validation: cheap checks that must fail before the command
    /// consumes queue space (names, publish item limits, fetch encodability).
    fn validate(&self, request: &StreamRequest) -> Result<(), BrokerError> {
        match request {
            StreamRequest::CreateStream { name, .. }
            | StreamRequest::DeleteStream { name }
            | StreamRequest::StreamExists { name }
            | StreamRequest::DescribeStream { name }
            | StreamRequest::Read { name, .. } => validate_resource_name("stream", name),
            StreamRequest::Publish { name, items } => {
                validate_resource_name("stream", name)?;
                if items.len() > STREAM_MAX_PUBLISH_BATCH {
                    return Err(BrokerError::invalid_argument(format!(
                        "Publish batch too large: {} items (max: {})",
                        items.len(),
                        STREAM_MAX_PUBLISH_BATCH
                    )));
                }
                for item in items {
                    if item.key.len() > STREAM_MAX_KEY_BYTES {
                        return Err(BrokerError::invalid_argument(format!(
                            "Stream key exceeds {} bytes",
                            STREAM_MAX_KEY_BYTES
                        )));
                    }
                    let record = event_logical_bytes(item.key.len(), item.payload.len());
                    if record > MAX_STREAM_RECORD_BYTES {
                        return Err(BrokerError::invalid_argument(format!(
                            "Stream record too large: {} bytes (max: {})",
                            record, MAX_STREAM_RECORD_BYTES
                        )));
                    }
                    let encoded = FETCH_PAGE_HEADER_BYTES
                        + fetch_batch_header_bytes(item.key.len())
                        + fetch_event_encoded_bytes(item.payload.len());
                    if encoded > self.config.fetch_response_bytes as u64 {
                        return Err(BrokerError::invalid_argument(format!(
                            "Stream record can never be fetched: {} bytes exceeds the fetch \
                             response budget of {} bytes",
                            encoded, self.config.fetch_response_bytes
                        )));
                    }
                }
                Ok(())
            }
            StreamRequest::Fetch {
                name, limits, ..
            } => {
                validate_resource_name("stream", name)?;
                if limits.max_messages > STREAM_MAX_FETCH_BATCH_SIZE
                    || limits.max_key_messages == 0
                    || limits.max_key_messages > STREAM_MAX_KEY_BATCH_SIZE
                    || limits.max_key_batches > limits.max_messages
                    || (limits.max_bytes as u64) < FETCH_PAGE_HEADER_BYTES
                {
                    return Err(BrokerError::invalid_argument(
                        "Fetch limits out of range",
                    ));
                }
                Ok(())
            }
            StreamRequest::Join { name, .. }
            | StreamRequest::UpdateBatch { name, .. }
            | StreamRequest::UpdateBatches { name, .. }
            | StreamRequest::Leave { name, .. }
            | StreamRequest::Seek { name, .. }
            | StreamRequest::PeekDls { name, .. }
            | StreamRequest::ReplayDls { name, .. }
            | StreamRequest::DeleteDls { name, .. }
            | StreamRequest::PurgeDls { name, .. } => validate_resource_name("stream", name),
            _ => Ok(()),
        }
    }

    fn admission_bytes(request: &StreamRequest) -> usize {
        match request {
            StreamRequest::Publish { items, .. } => items
                .iter()
                .map(|i| 38usize + i.key.len() + i.payload.len())
                .sum(),
            _ => 0,
        }
    }

    fn unexpected(reply: StreamReply) -> BrokerError {
        BrokerError::new(
            BrokerErrorKind::Internal,
            format!("Unexpected stream reply variant: {reply:?}"),
        )
    }

    /// `(published, group)` receivers for one stream entry. Subscribing
    /// marks the current version as seen, so a later `changed()` observes
    /// every commit signal — including ones sent before the wait starts.
    fn group_watcher(&self, stream: &str, group: &str) -> (watch::Receiver<u64>, watch::Receiver<u64>) {
        let entry = self.engine.watches().entry(stream.to_string()).or_default();
        let published = entry.published.subscribe();
        let group_rx = entry
            .groups
            .entry(group.to_string())
            .or_insert_with(|| watch::channel(0u64).0)
            .subscribe();
        (published, group_rx)
    }

    // ------------------------------------------------------------------
    // Public API — thin wrappers over submit()
    // ------------------------------------------------------------------

    pub async fn create_stream(
        &self,
        name: String,
        options: StreamCreateOptions,
    ) -> Result<ProvisionResult<StreamDefinition>, BrokerError> {
        let requested = StreamConfig::from_options(options, &self.config);
        let reply = self
            .submit(StreamRequest::CreateStream { name, requested })
            .await?
            .wait()
            .await?;
        match reply {
            StreamReply::Provision(result) => Ok(*result),
            other => Err(Self::unexpected(other)),
        }
    }

    /// Idempotent: deleting a missing stream succeeds.
    pub async fn delete_stream(&self, name: String) -> Result<(), BrokerError> {
        match self
            .submit(StreamRequest::DeleteStream { name })
            .await?
            .wait()
            .await?
        {
            StreamReply::Unit => Ok(()),
            other => Err(Self::unexpected(other)),
        }
    }

    /// Invalid names report `false` (the resource cannot exist); storage
    /// failures propagate.
    pub async fn exists(&self, name: &str) -> Result<bool, BrokerError> {
        if validate_resource_name("stream", name).is_err() {
            return Ok(false);
        }
        match self
            .submit(StreamRequest::StreamExists {
                name: name.to_string(),
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Bool(found) => Ok(found),
            other => Err(Self::unexpected(other)),
        }
    }

    pub async fn describe(&self, name: &str) -> Result<StreamDefinition, BrokerError> {
        match self
            .submit(StreamRequest::DescribeStream {
                name: name.to_string(),
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Definition(def) => Ok(*def),
            other => Err(Self::unexpected(other)),
        }
    }

    /// Publish one record. `key` empty means keyless.
    pub async fn publish(
        &self,
        name: &str,
        key: Bytes,
        payload: Bytes,
    ) -> Result<u64, BrokerError> {
        let seqs = self
            .publish_batch(name, vec![PubItem { key, payload }])
            .await?;
        seqs.first()
            .copied()
            .ok_or_else(|| BrokerError::storage("Publish returned no sequence"))
    }

    /// Atomic batch publish: sequences are contiguous and the batch commits
    /// or fails as a unit.
    pub async fn publish_batch(
        &self,
        name: &str,
        items: Vec<PubItem>,
    ) -> Result<Vec<u64>, BrokerError> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        match self
            .submit(StreamRequest::Publish {
                name: name.to_string(),
                items,
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Published(seqs) => Ok(seqs),
            other => Err(Self::unexpected(other)),
        }
    }

    /// Read stored messages without delivery semantics (no leases, no
    /// receipts). `from_seq` is inclusive.
    pub async fn read(
        &self,
        name: &str,
        from_seq: u64,
        limit: usize,
    ) -> Result<Vec<Message>, BrokerError> {
        match self
            .submit(StreamRequest::Read {
                name: name.to_string(),
                from_seq,
                limit,
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Read(messages) => Ok(messages),
            other => Err(Self::unexpected(other)),
        }
    }

    pub async fn join_group(
        &self,
        name: &str,
        group: &str,
        connection_id: &str,
    ) -> Result<JoinGroupResult, BrokerError> {
        match self
            .submit(StreamRequest::Join {
                name: name.to_string(),
                group: group.to_string(),
                connection_id: connection_id.to_string(),
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Join {
                ack_floor,
                consumer_id,
                epoch,
            } => Ok(JoinGroupResult {
                ack_floor,
                consumer_id,
                epoch,
            }),
            other => Err(Self::unexpected(other)),
        }
    }

    /// Fetch with long-poll: an empty page parks on the group's watch until a
    /// post-commit wakeup or `wait_ms` elapses. Membership/fencing errors
    /// propagate (the SDK rejoins).
    pub async fn fetch(
        &self,
        name: &str,
        group: &str,
        identity: &ConsumerIdentity,
        limits: FetchLimits,
        wait_ms: u64,
    ) -> Result<FetchPage, BrokerError> {
        let deadline = (wait_ms > 0).then(|| Instant::now() + Duration::from_millis(wait_ms));
        let mut empty: FetchPage;
        loop {
            // Subscribe BEFORE submitting so a commit landing between the two
            // is observed as a version bump instead of a missed wakeup.
            // `changed()` remembers every bump since the subscription, so no
            // manual version comparison is needed before parking. Zero-wait
            // fetches never park and skip the watch allocation entirely.
            let watchers = deadline.map(|_| self.group_watcher(name, group));
            let reply = self
                .submit(StreamRequest::Fetch {
                    name: name.to_string(),
                    group: group.to_string(),
                    identity: identity.clone(),
                    limits,
                })
                .await?
                .wait_until(deadline)
                .await?;
            match reply {
                StreamReply::Fetch(page) if !page.batches.is_empty() => return Ok(page),
                StreamReply::Fetch(page) => {
                    empty = page;
                }
                other => return Err(Self::unexpected(other)),
            }
            let (Some(deadline), Some((mut published, mut watcher))) = (deadline, watchers)
            else {
                return Ok(empty);
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(empty);
            }
            tokio::select! {
                // Sender dropped (stream deleted) also resolves the wait:
                // the resubmission then fails NOT_FOUND.
                _ = published.changed() => continue,
                _ = watcher.changed() => continue,
                _ = tokio::time::sleep(remaining) => return Ok(empty),
            }
        }
    }

    /// Apply one cumulative batch update (checkpoint / retry / release).
    /// Stale receipts/epochs and invalid counts are FENCED / INVALID_ARGUMENT;
    /// unknown members are NOT_MEMBER.
    pub async fn update_batch(
        &self,
        name: &str,
        group: &str,
        identity: &ConsumerIdentity,
        update: BatchUpdate,
    ) -> Result<(), BrokerError> {
        match self
            .submit(StreamRequest::UpdateBatch {
                name: name.to_string(),
                group: group.to_string(),
                identity: identity.clone(),
                update,
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Unit => Ok(()),
            other => Err(Self::unexpected(other)),
        }
    }

    pub async fn update_batches(
        &self,
        name: &str,
        group: &str,
        identity: &ConsumerIdentity,
        updates: Vec<BatchUpdate>,
    ) -> Result<Vec<([u8; 16], BrokerErrorKind)>, BrokerError> {
        match self
            .submit(StreamRequest::UpdateBatches {
                name: name.to_string(),
                group: group.to_string(),
                identity: identity.clone(),
                updates,
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::BatchOutcome(failures) => Ok(failures),
            other => Err(Self::unexpected(other)),
        }
    }

    pub async fn leave_group(
        &self,
        name: &str,
        group: &str,
        identity: &ConsumerIdentity,
    ) -> Result<(), BrokerError> {
        match self
            .submit(StreamRequest::Leave {
                name: name.to_string(),
                group: group.to_string(),
                identity: identity.clone(),
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Unit => Ok(()),
            other => Err(Self::unexpected(other)),
        }
    }

    pub async fn seek(
        &self,
        name: &str,
        group: &str,
        target: SeekTarget,
    ) -> Result<(), BrokerError> {
        match self
            .submit(StreamRequest::Seek {
                name: name.to_string(),
                group: group.to_string(),
                target,
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Unit => Ok(()),
            other => Err(Self::unexpected(other)),
        }
    }

    pub async fn peek_dls(
        &self,
        name: &str,
        group: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<DlsEntry>, BrokerError> {
        match self
            .submit(StreamRequest::PeekDls {
                name: name.to_string(),
                group: group.to_string(),
                limit,
                offset,
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::DlsEntries(entries) => Ok(entries),
            other => Err(Self::unexpected(other)),
        }
    }

    /// Move a parked entry back to the live stream of deliveries for `group`.
    pub async fn move_to_stream(
        &self,
        name: &str,
        group: &str,
        seq: u64,
    ) -> Result<(), BrokerError> {
        match self
            .submit(StreamRequest::ReplayDls {
                name: name.to_string(),
                group: group.to_string(),
                seq,
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Unit => Ok(()),
            other => Err(Self::unexpected(other)),
        }
    }

    pub async fn delete_dls(
        &self,
        name: &str,
        group: &str,
        seq: u64,
    ) -> Result<(), BrokerError> {
        match self
            .submit(StreamRequest::DeleteDls {
                name: name.to_string(),
                group: group.to_string(),
                seq,
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Unit => Ok(()),
            other => Err(Self::unexpected(other)),
        }
    }

    /// Remove every parked membership for the group. Returns the number of
    /// retained parked entries that were resolved.
    pub async fn purge_dls(&self, name: &str, group: &str) -> Result<usize, BrokerError> {
        match self
            .submit(StreamRequest::PurgeDls {
                name: name.to_string(),
                group: group.to_string(),
            })
            .await?
            .wait()
            .await?
        {
            StreamReply::Count(n) => Ok(n),
            other => Err(Self::unexpected(other)),
        }
    }

    /// Release all leases/memberships owned by a connection (teardown path).
    pub async fn disconnect(&self, connection_id: &str) {
        if self.engine.is_closed() {
            return;
        }
        if let Ok(pending) = self
            .submit(StreamRequest::Disconnect {
                connection_id: connection_id.to_string(),
            })
            .await
        {
            if let Err(e) = pending.wait().await {
                warn!("Stream disconnect cleanup failed for {connection_id}: {e}");
            }
        }
    }

    /// Stop timers, drain admitted work, checkpoint the WAL and join the
    /// writer thread. `closed` is set first so no new work is admitted while
    /// the barrier command is in flight; the shutdown itself bypasses
    /// `submit` (which rejects once closed).
    pub async fn shutdown(&self) {
        if self.engine.mark_closed() {
            return;
        }
        self.cancel.cancel();
        let (tx, rx) = oneshot::channel();
        if self
            .engine
            .sender()
            .send(Command {
                op: StreamRequest::Shutdown,
                bytes: 0,
                reply: Some(tx),
            })
            .await
            .is_ok()
        {
            let _ = rx.await;
        }
        let handle = self.worker.lock().ok().and_then(|mut h| h.take());
        if let Some(handle) = handle {
            let _ = tokio::task::spawn_blocking(move || handle.join()).await;
        }
    }
}

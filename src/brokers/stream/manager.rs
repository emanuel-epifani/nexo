//! StreamManager: the public, transport-agnostic API of the stream broker.
//!
//! Consumers never wait for the database: fetches and acks work on the
//! group's state in memory, on the caller's task. Whatever must be durable
//! (publishes, acks, catalog changes) is then submitted to a writer thread
//! (`worker.rs`) and answered after its commit. Streams are split over a few
//! shards by name, each with its own database and writer.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use futures_util::future::join_all;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::brokers::durable::{Command, EngineHandle, SHARDS, Stats, Store, shard_dirs, shard_of};
use crate::brokers::stream::config::SystemStreamConfig;
use crate::brokers::stream::domain::block::LaneId;
use crate::brokers::stream::domain::catalog::{Catalog, Stream};
use crate::brokers::stream::domain::definition::{StreamConfig, StreamDefinition};
use crate::brokers::stream::domain::delivery::Delivery;
use crate::brokers::stream::domain::group::Group;
use crate::brokers::stream::domain::log::{BlockCache, Reader};
use crate::brokers::stream::domain::message::{
    BatchUpdate, ConsumerIdentity, DlsEntry, FetchLimits, FetchPage, Message, PubItem,
};
use crate::brokers::stream::domain::storage::{self, SPEC};
use crate::brokers::stream::domain::types::{
    FETCH_PAGE_HEADER_BYTES, STREAM_MAX_FETCH_BATCH_SIZE, STREAM_MAX_KEY_BATCH_SIZE,
    STREAM_MAX_KEY_BYTES, STREAM_MAX_PUBLISH_BATCH, event_logical_bytes, fetch_batch_header_bytes,
    fetch_event_encoded_bytes,
};
use crate::brokers::stream::options::{SeekTarget, StreamCreateOptions};
use crate::brokers::stream::worker::{Reclaim, StreamDomain, StreamReply, StreamRequest};
use crate::brokers::{BrokerError, BrokerErrorKind, ProvisionResult, validate_resource_name};

/// Absolute per-record storage bound (defense in depth; the effective fetch
/// budget is usually much tighter).
const MAX_STREAM_RECORD_BYTES: u64 = 64 * 1024 * 1024;
/// How late an expired lease or a due retry can be noticed.
const DEADLINE_SWEEP: Duration = Duration::from_millis(50);

#[derive(Debug)]
pub struct JoinGroupResult {
    pub ack_floor: u64,
    pub consumer_id: String,
    pub epoch: [u8; 16],
}

pub struct StreamManager {
    shards: Vec<Shard>,
    config: Arc<SystemStreamConfig>,
    /// Groups joined by each connection, by stream and group name.
    connections: DashMap<String, HashMap<(String, String), Arc<Group>>>,
    cancel: CancellationToken,
}

struct Shard {
    engine: EngineHandle<StreamDomain>,
    catalog: Arc<Catalog>,
}

impl StreamManager {
    /// Open every shard (fail-closed on any layout/schema error), load their
    /// catalogs, and start the writers + maintenance timers.
    pub async fn new(config: Arc<SystemStreamConfig>) -> Result<Self, BrokerError> {
        let root = PathBuf::from(&config.persistence_path);
        let cache = Arc::new(BlockCache::new(config.block_cache_bytes));
        let opened = tokio::task::spawn_blocking(move || {
            shard_dirs(&root, SPEC.kind)?
                .iter()
                .map(|dir| open(dir, Arc::clone(&cache)))
                .collect::<Result<Vec<_>, BrokerError>>()
        })
        .await
        .map_err(|e| BrokerError::storage(format!("Stream storage startup failed: {e}")))??;

        let shards = opened.into_iter().map(|(store, domain, reclaims)| Shard {
            catalog: Arc::clone(&domain.catalog),
            engine: EngineHandle::start(
                SPEC.kind,
                domain,
                store,
                reclaims,
                config.storage_queue_capacity,
                config.storage_queue_max_bytes / SHARDS,
            ),
        });
        let manager = Self {
            shards: shards.collect(),
            config,
            connections: DashMap::new(),
            cancel: CancellationToken::new(),
        };
        manager.spawn_timers();
        Ok(manager)
    }

    pub fn config(&self) -> &SystemStreamConfig {
        &self.config
    }

    /// Diagnostics for benchmarks: `(sql statements, writer batches, exec ns,
    /// commit ns)` over all shards. Snapshot and diff around a workload.
    #[doc(hidden)]
    pub fn sql_stats(&self) -> (u64, u64, u64, u64) {
        Stats::sum(self.shards.iter().map(|shard| shard.engine.stats()))
    }

    fn spawn_timers(&self) {
        let retention = Duration::from_millis(self.config.retention_check_interval_ms.max(100));
        for shard in &self.shards {
            let (tx, catalog) = (shard.engine.sender(), Arc::clone(&shard.catalog));
            self.spawn_timer(DEADLINE_SWEEP, move || {
                for group in catalog.iter().flat_map(|stream| groups_of(&stream)) {
                    let failed = group.with_loaded(|delivery| {
                        delivery
                            .sweep_deadlines(Instant::now())
                            .then(|| delivery.epoch())
                    });
                    if let Some(epoch) = failed.flatten() {
                        group.notify();
                        let _ = tx.try_send(unanswered(StreamRequest::Save { group, epoch }));
                    }
                }
            });
            let tx = shard.engine.sender();
            self.spawn_timer(retention, move || {
                let _ = tx.try_send(unanswered(StreamRequest::Retain));
            });
        }
    }

    fn spawn_timer(&self, period: Duration, mut tick: impl FnMut() + Send + 'static) {
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(period);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => tick(),
                    _ = cancel.cancelled() => break,
                }
            }
        });
    }

    fn shard(&self, stream: &str) -> &Shard {
        &self.shards[shard_of(stream)]
    }

    async fn write(
        &self,
        stream: &str,
        request: StreamRequest,
        bytes: usize,
    ) -> Result<StreamReply, BrokerError> {
        let engine = &self.shard(stream).engine;
        engine.submit(request, bytes).await?.wait().await
    }

    fn stream(&self, name: &str) -> Result<Arc<Stream>, BrokerError> {
        validate_resource_name("stream", name)?;
        self.check_open()?;
        let stream = self
            .shard(name)
            .catalog
            .get(name)
            .map(|stream| Arc::clone(&stream));
        stream.ok_or_else(|| BrokerError::not_found(format!("Stream '{name}' not found")))
    }

    fn group(&self, stream: &str, name: &str) -> Result<(Arc<Stream>, Arc<Group>), BrokerError> {
        let stream = self.stream(stream)?;
        let group = stream.groups.get(name).map(|group| Arc::clone(&group));
        let not_found = || BrokerError::not_found(format!("Group '{name}' not found"));
        Ok((stream, group.ok_or_else(not_found)?))
    }

    fn check_open(&self) -> Result<(), BrokerError> {
        if self.cancel.is_cancelled() {
            return Err(BrokerError::storage("Stream storage is shut down"));
        }
        Ok(())
    }

    /// Change a group in memory, then answer once the change is on disk. A
    /// change that fails has not touched anything.
    async fn change<T>(
        &self,
        stream: &str,
        group: Arc<Group>,
        change: impl FnOnce(&mut Delivery) -> Result<T, BrokerError>,
    ) -> Result<T, BrokerError> {
        let changed = group.with(|delivery| change(delivery).map(|out| (out, delivery.epoch())));
        let (out, epoch) = changed.await??;
        group.notify();
        self.write(stream, StreamRequest::Save { group, epoch }, 0)
            .await?;
        Ok(out)
    }

    // ------------------------------------------------------------------
    // Streams
    // ------------------------------------------------------------------

    pub async fn create_stream(
        &self,
        name: String,
        options: StreamCreateOptions,
    ) -> Result<ProvisionResult<StreamDefinition>, BrokerError> {
        validate_resource_name("stream", &name)?;
        let config = StreamConfig::from_options(options, &self.config);
        if config.max_ack_pending_bytes == 0 || config.max_ack_pending_bytes > i64::MAX as u64 {
            return Err(BrokerError::invalid_argument(format!(
                "maxAckPendingBytes must be in 1..={}",
                i64::MAX
            )));
        }
        let request = StreamRequest::CreateStream {
            name: name.clone(),
            config,
        };
        match self.write(&name, request, 0).await? {
            StreamReply::Provisioned(result) => Ok(result),
            _ => Err(unexpected_reply()),
        }
    }

    /// Idempotent: deleting a missing stream succeeds.
    pub async fn delete_stream(&self, name: String) -> Result<(), BrokerError> {
        validate_resource_name("stream", &name)?;
        let request = StreamRequest::DeleteStream { name: name.clone() };
        self.write(&name, request, 0).await?;
        Ok(())
    }

    /// Invalid names report `false` (the resource cannot exist).
    pub async fn exists(&self, name: &str) -> Result<bool, BrokerError> {
        self.check_open()?;
        Ok(self.shard(name).catalog.contains_key(name))
    }

    pub async fn describe(&self, name: &str) -> Result<StreamDefinition, BrokerError> {
        let stream = self.stream(name)?;
        Ok(StreamDefinition {
            name: stream.name.clone(),
            config: stream.config.clone(),
        })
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
        seqs.first().copied().ok_or_else(unexpected_reply)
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
        self.validate_items(&items)?;
        let stream = self.stream(name)?;
        let bytes = items
            .iter()
            .map(|item| 38 + item.key.len() + item.payload.len())
            .sum();
        match self
            .write(name, StreamRequest::Publish { stream, items }, bytes)
            .await?
        {
            StreamReply::Published(seqs) => Ok(seqs.collect()),
            _ => Err(unexpected_reply()),
        }
    }

    fn validate_items(&self, items: &[PubItem]) -> Result<(), BrokerError> {
        if items.len() > STREAM_MAX_PUBLISH_BATCH {
            return Err(BrokerError::invalid_argument(format!(
                "Publish batch too large: {} items (max: {STREAM_MAX_PUBLISH_BATCH})",
                items.len(),
            )));
        }
        for item in items {
            if item.key.len() > STREAM_MAX_KEY_BYTES {
                return Err(BrokerError::invalid_argument(format!(
                    "Stream key exceeds {STREAM_MAX_KEY_BYTES} bytes"
                )));
            }
            let record = event_logical_bytes(item.key.len(), item.payload.len());
            if record > MAX_STREAM_RECORD_BYTES {
                return Err(BrokerError::invalid_argument(format!(
                    "Stream record too large: {record} bytes (max: {MAX_STREAM_RECORD_BYTES})"
                )));
            }
            let encoded = FETCH_PAGE_HEADER_BYTES
                + fetch_batch_header_bytes(item.key.len())
                + fetch_event_encoded_bytes(item.payload.len());
            if encoded > self.config.fetch_response_bytes as u64 {
                return Err(BrokerError::invalid_argument(format!(
                    "Stream record can never be fetched: {encoded} bytes exceeds the fetch \
                     response budget of {} bytes",
                    self.config.fetch_response_bytes
                )));
            }
        }
        Ok(())
    }

    /// Read stored messages without delivery semantics (no leases, no
    /// receipts). `from_seq` is inclusive.
    pub async fn read(
        &self,
        name: &str,
        from_seq: u64,
        limit: usize,
    ) -> Result<Vec<Message>, BrokerError> {
        let log = Arc::clone(&self.stream(name)?.log);
        let mut messages = Vec::new();
        let mut next = from_seq;
        while messages.len() < limit {
            next = next.max(log.retained_after() + 1);
            if next > log.last_seq() {
                break;
            }
            let Some(block) = log.block_ahead(next).await? else {
                continue;
            };
            let last = block
                .last_seq()
                .min(next + (limit - messages.len()) as u64 - 1);
            messages.extend((next..=last).map(|seq| block.message(seq)));
            next = last + 1;
        }
        Ok(messages)
    }

    // ------------------------------------------------------------------
    // Consumer groups
    // ------------------------------------------------------------------

    async fn create_group(&self, stream: &str, group: &str) -> Result<(), BrokerError> {
        let request = StreamRequest::CreateGroup {
            stream: stream.to_string(),
            name: group.to_string(),
        };
        self.write(stream, request, 0).await?;
        Ok(())
    }

    pub async fn join_group(
        &self,
        name: &str,
        group: &str,
        connection_id: &str,
    ) -> Result<JoinGroupResult, BrokerError> {
        if !self.stream(name)?.groups.contains_key(group) {
            self.create_group(name, group).await?;
        }
        let (_, joined) = self.group(name, group)?;
        let result = joined
            .with(|delivery| JoinGroupResult {
                ack_floor: delivery.ack_floor(),
                consumer_id: delivery.join(connection_id).to_string(),
                epoch: delivery.epoch(),
            })
            .await?;
        let mut groups = self
            .connections
            .entry(connection_id.to_string())
            .or_default();
        groups.insert((name.to_string(), group.to_string()), joined);
        Ok(result)
    }

    /// Fetch with long-poll: an empty page waits for a publish or a change in
    /// the group until `wait_ms` elapses. Membership/fencing errors propagate
    /// (the SDK rejoins).
    pub async fn fetch(
        &self,
        name: &str,
        group: &str,
        identity: &ConsumerIdentity,
        limits: FetchLimits,
        wait_ms: u64,
    ) -> Result<FetchPage, BrokerError> {
        if limits.max_messages > STREAM_MAX_FETCH_BATCH_SIZE
            || limits.max_key_messages == 0
            || limits.max_key_messages > STREAM_MAX_KEY_BATCH_SIZE
            || limits.max_key_batches > limits.max_messages
            || (limits.max_bytes as u64) < FETCH_PAGE_HEADER_BYTES
        {
            return Err(BrokerError::invalid_argument("Fetch limits out of range"));
        }
        let limits = FetchLimits {
            max_bytes: limits.max_bytes.min(self.config.fetch_response_bytes),
            ..limits
        };
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        loop {
            let (stream, group) = self.group(name, group)?;
            // Subscribed before looking, so nothing can change unnoticed
            // between an empty page and the wait.
            let (mut published, mut changed) = (stream.log.subscribe(), group.subscribe());
            let batches = group.fetch(identity, &limits).await?;
            if !batches.is_empty() || Instant::now() >= deadline {
                return Ok(FetchPage {
                    lease_ms: stream.config.ack_wait_ms,
                    batches,
                });
            }
            tokio::select! {
                _ = published.changed() => {}
                _ = changed.changed() => {}
                _ = tokio::time::sleep_until(deadline.into()) => {}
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
        let (_, group) = self.group(name, group)?;
        self.change(name, group, |delivery| {
            let consumer = delivery.member(identity)?;
            let updated = delivery.update(consumer, &update, Instant::now());
            updated.map_err(|kind| BrokerError::new(kind, "Batch update rejected"))
        })
        .await
    }

    /// Each update stands alone: returns the rejected ones.
    pub async fn update_batches(
        &self,
        name: &str,
        group: &str,
        identity: &ConsumerIdentity,
        updates: Vec<BatchUpdate>,
    ) -> Result<Vec<([u8; 16], BrokerErrorKind)>, BrokerError> {
        let (_, group) = self.group(name, group)?;
        self.change(name, group, |delivery| {
            let consumer = delivery.member(identity)?;
            let now = Instant::now();
            let rejected = updates.iter().filter_map(|update| {
                let outcome = delivery.update(consumer, update, now);
                outcome.err().map(|kind| (update.receipt, kind))
            });
            Ok(rejected.collect())
        })
        .await
    }

    pub async fn leave_group(
        &self,
        name: &str,
        group: &str,
        identity: &ConsumerIdentity,
    ) -> Result<(), BrokerError> {
        let (_, group) = self.group(name, group)?;
        self.change(name, group, |delivery| {
            let consumer = delivery.member(identity)?;
            delivery.leave(consumer);
            Ok(())
        })
        .await
    }

    /// Restart the group from either end of the log. Creates it if missing.
    pub async fn seek(
        &self,
        name: &str,
        group: &str,
        target: SeekTarget,
    ) -> Result<(), BrokerError> {
        if !self.stream(name)?.groups.contains_key(group) {
            self.create_group(name, group).await?;
        }
        let (stream, group) = self.group(name, group)?;
        self.change(name, group, |delivery| {
            delivery.seek(match target {
                SeekTarget::Beginning => stream.log.retained_after(),
                SeekTarget::End => stream.log.last_seq(),
            });
            Ok(())
        })
        .await
    }

    /// Release all leases/memberships owned by a connection (teardown path).
    pub async fn disconnect(&self, connection_id: &str) {
        let Some((_, groups)) = self.connections.remove(connection_id) else {
            return;
        };
        for ((stream, _), group) in groups {
            let left = group.with_loaded(|delivery| {
                delivery.disconnect(connection_id).then(|| delivery.epoch())
            });
            let Some(epoch) = left.flatten() else {
                continue;
            };
            group.notify();
            if let Err(e) = self
                .write(&stream, StreamRequest::Save { group, epoch }, 0)
                .await
            {
                warn!("Stream disconnect cleanup failed for {connection_id}: {e}");
            }
        }
    }

    // ------------------------------------------------------------------
    // Dead-letter store
    // ------------------------------------------------------------------

    pub async fn peek_dls(
        &self,
        name: &str,
        group: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<DlsEntry>, BrokerError> {
        let (stream, group) = self.group(name, group)?;
        let parked = group
            .with(|delivery| delivery.parked_events(limit, offset))
            .await?;
        let mut entries = Vec::with_capacity(parked.len());
        for event in parked {
            let Some(block) = stream.log.block(event.seq).await? else {
                continue;
            };
            entries.push(DlsEntry {
                seq: event.seq,
                reason: if event.failures > 0 {
                    format!("max_deliveries exceeded ({})", stream.config.max_deliveries)
                } else {
                    "auto-parked (poisoned key)".to_string()
                },
                attempts: event.failures,
                key: block.key(block.event(event.seq)),
            });
        }
        Ok(entries)
    }

    /// Move a parked entry back to the live stream of deliveries for `group`.
    pub async fn move_to_stream(
        &self,
        name: &str,
        group: &str,
        seq: u64,
    ) -> Result<(), BrokerError> {
        self.settle_parked(name, group, seq, Delivery::replay_parked)
            .await
    }

    pub async fn delete_dls(&self, name: &str, group: &str, seq: u64) -> Result<(), BrokerError> {
        self.settle_parked(name, group, seq, Delivery::delete_parked)
            .await
    }

    async fn settle_parked(
        &self,
        name: &str,
        group: &str,
        seq: u64,
        settle: impl FnOnce(&mut Delivery, LaneId, u64) -> bool,
    ) -> Result<(), BrokerError> {
        let not_parked =
            || BrokerError::not_found(format!("Sequence {seq} is not in the dead-letter store"));
        let (stream, group) = self.group(name, group)?;
        let block = stream.log.block(seq).await?.ok_or_else(not_parked)?;
        let lane = block.event(seq).lane;
        self.change(name, group, |delivery| {
            settle(delivery, lane, seq)
                .then_some(())
                .ok_or_else(not_parked)
        })
        .await
    }

    /// Remove every parked event of the group. Returns how many there were.
    pub async fn purge_dls(&self, name: &str, group: &str) -> Result<usize, BrokerError> {
        let (_, group) = self.group(name, group)?;
        self.change(name, group, |delivery| Ok(delivery.purge_parked()))
            .await
    }

    // ------------------------------------------------------------------
    // Shutdown
    // ------------------------------------------------------------------

    pub async fn shutdown(&self) {
        self.cancel.cancel();
        let shutdowns = self
            .shards
            .iter()
            .map(|shard| shard.engine.shutdown(StreamRequest::Shutdown));
        join_all(shutdowns).await;
    }
}

fn open(
    root: &std::path::Path,
    cache: Arc<BlockCache>,
) -> Result<(Store, StreamDomain, Vec<Reclaim>), BrokerError> {
    let store = Store::open(root, SPEC)?;
    let domain = StreamDomain {
        catalog: Arc::default(),
        cache,
        reader: Reader::new(Store::open_reader(root, SPEC)?),
    };
    let stored = storage::load_streams(&store.conn).map_err(|e| e.into_error())?;
    for stored in stored {
        let log = domain.log(stored.id, stored.position);
        let stream = Stream::new(stored.name.clone(), stored.config, log);
        for (id, name) in stored.groups {
            stream.add_group(id, name);
        }
        domain.catalog.insert(stored.name, Arc::new(stream));
    }
    let reclaims = storage::reclaimable_streams(&store.conn).map_err(|e| e.into_error())?;
    Ok((store, domain, reclaims.into_iter().map(Reclaim).collect()))
}

fn groups_of(stream: &Stream) -> Vec<Arc<Group>> {
    stream
        .groups
        .iter()
        .map(|group| Arc::clone(&group))
        .collect()
}

fn unanswered(op: StreamRequest) -> Command<StreamDomain> {
    Command {
        op,
        bytes: 0,
        reply: None,
    }
}

fn unexpected_reply() -> BrokerError {
    BrokerError::new(BrokerErrorKind::Internal, "Unexpected stream reply")
}

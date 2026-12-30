//! One consumer group: its delivery state behind a lock, and the fetch path
//! that joins it with the log.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use rusqlite::Connection;
use tokio::sync::watch;

use crate::brokers::BrokerError;
use crate::brokers::durable::CmdError;
use crate::brokers::stream::domain::block::Block;
use crate::brokers::stream::domain::definition::StreamConfig;
use crate::brokers::stream::domain::delivery::{Delivery, Grant, Policy};
use crate::brokers::stream::domain::log::Log;
use crate::brokers::stream::domain::message::{ConsumerIdentity, DeliveryBatch, FetchLimits};
use crate::brokers::stream::domain::progress;

pub struct Group {
    pub id: i64,
    policy: Policy,
    log: Arc<Log>,
    /// `None` until first used, and again after a failed commit: the state is
    /// then rebuilt from disk.
    delivery: Mutex<Option<Delivery>>,
    changed: watch::Sender<()>,
}

/// Events examined per turn under the group lock.
const SCAN_SLICE: usize = 1024;
/// Events a fetch may examine to fill its page when some are already ready.
const MAX_SCAN: usize = 16_384;

enum Step {
    Page(Vec<Grant>),
    KeepScanning,
    ReadBlock(u64),
}

/// Progress of one fetch through the log.
struct Scan {
    tail: u64,
    events: usize,
    /// Read from disk for the next step, in case the cache drops it.
    block: Option<Arc<Block>>,
}

impl Group {
    pub fn new(id: i64, config: &StreamConfig, log: Arc<Log>) -> Self {
        Self {
            id,
            policy: Policy::from(config),
            log,
            delivery: Mutex::new(None),
            changed: watch::channel(()).0,
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }

    /// Wake waiting fetches: there may be new credit or ready lanes.
    pub fn notify(&self) {
        self.changed.send_replace(());
    }

    pub async fn with<T>(
        self: &Arc<Self>,
        act: impl FnOnce(&mut Delivery) -> T,
    ) -> Result<T, BrokerError> {
        loop {
            if let Some(delivery) = self.delivery.lock().as_mut() {
                return Ok(act(delivery));
            }
            let group = Arc::clone(self);
            self.log.reader.run(move |conn| group.load(conn)).await?;
        }
    }

    /// Skips groups with no state in memory: nobody can be using them.
    pub fn with_loaded<T>(&self, act: impl FnOnce(&mut Delivery) -> T) -> Option<T> {
        self.delivery.lock().as_mut().map(act)
    }

    /// Writer thread. Nobody else unloads groups, so once loaded it stays.
    pub fn with_blocking<T>(&self, act: impl FnOnce(&mut Delivery) -> T) -> Result<T, CmdError> {
        self.log.reader.run_blocking(|conn| self.load(conn))?;
        let mut delivery = self.delivery.lock();
        Ok(act(delivery.as_mut().expect("group was just loaded")))
    }

    /// Writer thread, when the state in memory is ahead of a failed commit.
    pub fn unload(&self) {
        *self.delivery.lock() = None;
        self.notify();
    }

    /// Loads run one at a time, serialized by the reader connection.
    fn load(&self, conn: &Connection) -> Result<(), CmdError> {
        if self.delivery.lock().is_some() {
            return Ok(());
        }
        let retained_after = self.log.retained_after();
        let loaded = progress::load(
            conn,
            self.log.stream_id,
            self.id,
            self.policy,
            retained_after,
        )?;
        let not_found = || CmdError::Expected(BrokerError::not_found("Group not found"));
        *self.delivery.lock() = Some(loaded.ok_or_else(not_found)?);
        Ok(())
    }

    // ------------------------------------------------------------------
    // Fetch
    // ------------------------------------------------------------------

    /// Lease the next page, or nothing if no event is deliverable now.
    pub async fn fetch(
        self: &Arc<Self>,
        identity: &ConsumerIdentity,
        limits: &FetchLimits,
    ) -> Result<Vec<DeliveryBatch>, BrokerError> {
        let mut scan = Scan {
            tail: self.log.last_seq(),
            events: 0,
            block: None,
        };
        loop {
            let step = self.with(|delivery| self.step(delivery, identity, limits, &mut scan));
            match step.await?? {
                Step::ReadBlock(seq) => {
                    scan.block = self.log.block_ahead(seq).await?;
                }
                Step::KeepScanning => tokio::task::yield_now().await,
                Step::Page(grants) => match self.read(&grants).await {
                    Ok(Some(batches)) => return Ok(batches),
                    unread => {
                        self.with_loaded(|delivery| delivery.abandon(&grants));
                        self.notify();
                        unread?;
                    }
                },
            }
        }
    }

    fn step(
        &self,
        delivery: &mut Delivery,
        identity: &ConsumerIdentity,
        limits: &FetchLimits,
        scan: &mut Scan,
    ) -> Result<Step, BrokerError> {
        let consumer = delivery.member(identity)?;
        if !delivery.has_credit() {
            return Ok(Step::Page(Vec::new()));
        }
        let mut slice = SCAN_SLICE;
        while delivery.watermark() < scan.tail && delivery.wants_events(limits) {
            if scan.events >= MAX_SCAN && delivery.has_ready() {
                break;
            }
            if slice == 0 {
                return Ok(Step::KeepScanning);
            }
            let next = delivery.watermark() + 1;
            let read = scan.block.take().filter(|block| block.contains(next));
            let Some(block) = read.or_else(|| self.log.cached(next)) else {
                return Ok(Step::ReadBlock(next));
            };
            let events = block.events_from(next);
            let events = &events[..events.len().min(slice)];
            delivery.scan(events);
            slice -= events.len();
            scan.events += events.len();
            scan.block = Some(block);
        }
        Ok(Step::Page(delivery.lease(consumer, limits, Instant::now())))
    }

    /// `None` when retention took an event before it could be read.
    async fn read(&self, grants: &[Grant]) -> Result<Option<Vec<DeliveryBatch>>, BrokerError> {
        let mut blocks: BTreeMap<u64, Arc<Block>> = BTreeMap::new();
        let mut batches = Vec::with_capacity(grants.len());
        for grant in grants {
            let mut messages = Vec::with_capacity(grant.seqs.len());
            for seq in &grant.seqs {
                let known = blocks.range(..=seq).next_back().map(|(_, block)| block);
                if let Some(block) = known.filter(|block| block.contains(*seq)) {
                    messages.push(block.message(*seq));
                    continue;
                }
                let Some(block) = self.log.block(*seq).await? else {
                    return Ok(None);
                };
                messages.push(block.message(*seq));
                blocks.insert(block.first_seq, block);
            }
            batches.push(DeliveryBatch {
                receipt: grant.receipt,
                messages,
            });
        }
        Ok(Some(batches))
    }
}

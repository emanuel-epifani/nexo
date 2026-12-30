//! Delivery state of one consumer group, entirely in memory: no SQL, no I/O.
//!
//! `scan` moves log events into lanes: one lane per key, one per keyless
//! event. A lane is leased to one consumer at a time, which is what orders a
//! key and lets the others run in parallel. What must survive a restart
//! leaves through `take_snapshot` and comes back through `Recovery`.

mod parked;
mod ready;
mod snapshot;
#[cfg(test)]
mod tests;

pub use snapshot::{Fault, Recovery, Saved, Snapshot};

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::brokers::stream::domain::block::{EventMeta, LaneId};
use crate::brokers::stream::domain::definition::StreamConfig;
use crate::brokers::stream::domain::message::{
    BatchDisposition, BatchUpdate, ConsumerIdentity, FetchLimits,
};
use crate::brokers::stream::domain::types::{
    FETCH_PAGE_HEADER_BYTES, event_logical_bytes, fetch_batch_header_bytes,
    fetch_event_encoded_bytes,
};
use crate::brokers::{BrokerError, BrokerErrorKind};
use ready::ReadyQueue;

/// Keys with unresolved events a group may track before it stops scanning.
const MAX_OPEN_LANES: usize = 65_536;
/// Ready events held while looking for deeper per-key batches. They must fit in
/// the block cache with room for other groups, or every page is read again.
const READ_AHEAD_BYTES: u64 = 8 << 20;
/// Least an event counts for in the read-ahead, however small.
const MIN_READ_AHEAD_COST: u64 = 512;
/// Share of the read-ahead one lane can fill, so a key with a huge backlog
/// cannot stop the scan and starve the others.
const LANE_READ_AHEAD: usize = 32;
/// First pass depth of a page: several events per key, so keys with a backlog
/// need fewer round trips, but not so many that few keys fill the page.
const MIN_KEY_DEPTH: usize = 8;

#[derive(Default)]
struct LaneHasher(u64);

/// Lane ids are already hashes or sequence numbers: spreading them is enough.
impl Hasher for LaneHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.write_u64(u64::from(*byte));
        }
    }
    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0 ^ value).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
}

type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<LaneHasher>>;

struct PendingEvent {
    seq: u64,
    payload_len: u32,
    /// Member of the dead-letter store.
    parked: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Ready,
    Leased,
    Retrying,
}

struct Lane {
    phase: Phase,
    key_len: u16,
    /// Failed deliveries of the oldest event.
    failures: u32,
    /// Unresolved events, oldest first.
    events: VecDeque<PendingEvent>,
    parked_events: usize,
    /// Up to here the lane is saved event by event, because it has gaps left
    /// by dead-letter operations. 0 for ordinary lanes.
    listed_through: u64,
    fault_id: Option<u64>,
}

impl Lane {
    fn new(key_len: u16) -> Self {
        Self {
            phase: Phase::Ready,
            key_len,
            failures: 0,
            events: VecDeque::new(),
            parked_events: 0,
            listed_through: 0,
            fault_id: None,
        }
    }

    fn logical_bytes(&self, event: &PendingEvent) -> u64 {
        event_logical_bytes(self.key_len as usize, event.payload_len as usize)
    }

    fn read_ahead(&self) -> u64 {
        let ahead = self.events.iter().take(LANE_READ_AHEAD);
        ahead.map(|event| self.read_ahead_cost(event)).sum()
    }

    fn read_ahead_cost(&self, event: &PendingEvent) -> u64 {
        self.logical_bytes(event).max(MIN_READ_AHEAD_COST)
    }

    fn first_seq(&self) -> u64 {
        self.events.front().map_or(u64::MAX, |event| event.seq)
    }

    /// Returns whether anything expired: failures belong to the oldest event,
    /// so they go with it.
    fn expire_through(&mut self, seq: u64) -> bool {
        let before = self.events.len();
        while let Some(event) = self.events.pop_front_if(|event| event.seq <= seq) {
            self.parked_events -= usize::from(event.parked);
            self.failures = 0;
        }
        self.events.len() < before
    }
}

struct Lease {
    lane: LaneId,
    consumer: u64,
    count: usize,
    confirmed: usize,
    bytes: u64,
    deadline: Instant,
}

/// One leased batch: consecutive unresolved events of a single lane.
#[derive(Debug, PartialEq, Eq)]
pub struct Grant {
    pub receipt: [u8; 16],
    pub seqs: Vec<u64>,
}

#[derive(Clone, Copy)]
pub struct Policy {
    pub ack_wait: Duration,
    pub max_deliveries: u32,
    pub max_ack_pending: usize,
    pub max_ack_pending_bytes: u64,
}

impl From<&StreamConfig> for Policy {
    fn from(config: &StreamConfig) -> Self {
        Self {
            ack_wait: Duration::from_millis(config.ack_wait_ms),
            max_deliveries: config.max_deliveries,
            max_ack_pending: config.max_ack_pending,
            max_ack_pending_bytes: config.max_ack_pending_bytes,
        }
    }
}

pub struct Delivery {
    policy: Policy,
    /// Changes whenever the state restarts, fencing every earlier consumer.
    epoch: [u8; 16],
    watermark: u64,
    expired_through: u64,
    open: FastMap<LaneId, Lane>,
    parked: FastMap<LaneId, Lane>,
    ready: ReadyQueue,
    ready_bytes: u64,
    leases: FastMap<u64, Lease>,
    pending_events: usize,
    pending_bytes: u64,
    retries: Vec<(Instant, LaneId)>,
    /// No lease or retry is due before this.
    next_deadline: Option<Instant>,
    /// Consumer id → connection id.
    members: FastMap<u64, String>,
    last_id: u64,
    changed_faults: Vec<LaneId>,
    resolved_faults: Vec<u64>,
}

impl Delivery {
    pub fn new(policy: Policy, watermark: u64) -> Self {
        Self {
            policy,
            epoch: Uuid::new_v4().into_bytes(),
            watermark,
            expired_through: 0,
            open: FastMap::default(),
            parked: FastMap::default(),
            ready: ReadyQueue::default(),
            ready_bytes: 0,
            leases: FastMap::default(),
            pending_events: 0,
            pending_bytes: 0,
            retries: Vec::new(),
            next_deadline: None,
            members: FastMap::default(),
            last_id: 0,
            changed_faults: Vec::new(),
            resolved_faults: Vec::new(),
        }
    }

    /// Restart from `watermark` with nothing pending, parked or joined.
    pub fn seek(&mut self, watermark: u64) {
        let mut resolved_faults = std::mem::take(&mut self.resolved_faults);
        let lanes = self.open.values().chain(self.parked.values());
        resolved_faults.extend(lanes.filter_map(|lane| lane.fault_id));
        *self = Self {
            resolved_faults,
            ..Self::new(self.policy, watermark)
        };
    }

    pub fn epoch(&self) -> [u8; 16] {
        self.epoch
    }

    pub fn watermark(&self) -> u64 {
        self.watermark
    }

    /// Last event before the first one still to be resolved.
    pub fn ack_floor(&self) -> u64 {
        let first_open = self.open.values().map(Lane::first_seq).min();
        first_open.map_or(self.watermark, |seq| (seq - 1).max(self.expired_through))
    }

    // ------------------------------------------------------------------
    // Members
    // ------------------------------------------------------------------

    pub fn join(&mut self, connection_id: &str) -> u64 {
        self.last_id += 1;
        self.members.insert(self.last_id, connection_id.to_string());
        self.last_id
    }

    pub fn member(&self, identity: &ConsumerIdentity) -> Result<u64, BrokerError> {
        if identity.epoch != self.epoch {
            return Err(BrokerError::fenced());
        }
        let consumer = identity.consumer_id.parse().ok();
        consumer
            .filter(|id| self.members.get(id) == Some(&identity.connection_id))
            .ok_or_else(BrokerError::not_member)
    }

    /// Remove a consumer. Its leases count as failed deliveries.
    pub fn leave(&mut self, consumer: u64) {
        self.members.remove(&consumer);
        self.fail_leases(|lease| lease.consumer == consumer);
    }

    /// Returns false when the connection has no member here.
    pub fn disconnect(&mut self, connection_id: &str) -> bool {
        let members = self.members.iter();
        let consumers: Vec<u64> = members
            .filter(|(_, connection)| *connection == connection_id)
            .map(|(consumer, _)| *consumer)
            .collect();
        for consumer in &consumers {
            self.leave(*consumer);
        }
        !consumers.is_empty()
    }

    // ------------------------------------------------------------------
    // Fetch
    // ------------------------------------------------------------------

    pub fn has_credit(&self) -> bool {
        self.pending_events < self.policy.max_ack_pending
            && self.pending_bytes < self.policy.max_ack_pending_bytes
    }

    pub fn has_ready(&self) -> bool {
        self.ready_bytes > 0
    }

    /// Whether scanning further could improve the next page.
    pub fn wants_events(&self, limits: &FetchLimits) -> bool {
        if self.open.len() >= MAX_OPEN_LANES || self.ready_bytes >= READ_AHEAD_BYTES {
            return false;
        }
        let keyed: usize = self
            .ready
            .keyed()
            .take(limits.max_key_batches)
            .map(|id| self.open[&id].events.len().min(limits.max_key_messages))
            .sum();
        keyed + self.ready.keyless_len() < limits.max_messages
    }

    /// Take the next events of the log: they must follow the watermark.
    pub fn scan(&mut self, events: &[EventMeta]) {
        for event in events {
            debug_assert_eq!(event.seq, self.watermark + 1);
            self.watermark = event.seq;
            self.enqueue(event);
        }
    }

    fn enqueue(&mut self, event: &EventMeta) {
        let mut pending = PendingEvent {
            seq: event.seq,
            payload_len: event.payload_len,
            parked: false,
        };
        if let Some(lane) = self.parked.get_mut(&event.lane) {
            pending.parked = true;
            lane.parked_events += 1;
            lane.events.push_back(pending);
            return;
        }
        let lane = self.open.entry(event.lane).or_insert_with(|| {
            self.ready.push_back(event.lane);
            Lane::new(event.key_len)
        });
        if lane.phase == Phase::Ready && lane.events.len() < LANE_READ_AHEAD {
            self.ready_bytes += lane.read_ahead_cost(&pending);
        }
        lane.events.push_back(pending);
    }

    /// Lease the next page to `consumer`.
    pub fn lease(&mut self, consumer: u64, limits: &FetchLimits, now: Instant) -> Vec<Grant> {
        if !self.has_credit() {
            return Vec::new();
        }
        let mut budget = PageBudget {
            events: limits
                .max_messages
                .min(self.policy.max_ack_pending - self.pending_events),
            response_bytes: (limits.max_bytes as u64).saturating_sub(FETCH_PAGE_HEADER_BYTES),
            credit_bytes: self.policy.max_ack_pending_bytes - self.pending_bytes,
        };
        // An event above the whole byte credit goes out alone, or never.
        let mut unlimited_credit = self.pending_events == 0;
        let depth = limits
            .max_messages
            .div_ceil(limits.max_key_batches.max(1))
            .clamp(
                MIN_KEY_DEPTH.min(limits.max_key_messages),
                limits.max_key_messages,
            );
        let mut key_slots = limits.max_key_batches;
        let mut page: Vec<(LaneId, usize)> = Vec::new();
        let mut skipped = Vec::new();

        while budget.events > 0 {
            let Some(id) = self.ready.pop(key_slots > 0) else {
                break;
            };
            let lane = &self.open[&id];
            if unlimited_credit {
                let first = lane
                    .events
                    .front()
                    .map_or(0, |event| lane.logical_bytes(event));
                budget.credit_bytes = budget.credit_bytes.max(first);
            }
            let count = budget.take(lane, 0, depth);
            if count == 0 {
                skipped.push(id);
                // Only an event larger than the whole response is worth
                // stepping over; anything else waits for the next page.
                if page.is_empty() && !budget.lacks_credit(lane) {
                    continue;
                }
                break;
            }
            unlimited_credit = false;
            key_slots -= usize::from(id.is_keyed());
            self.ready_bytes -= lane.read_ahead();
            page.push((id, count));
        }
        for id in skipped.into_iter().rev() {
            self.ready.push_front(id);
        }
        page.into_iter()
            .map(|(id, count)| {
                let room = limits.max_key_messages.saturating_sub(count);
                let count = count + budget.take(&self.open[&id], count, room);
                self.grant(id, count, consumer, now)
            })
            .collect()
    }

    fn grant(&mut self, id: LaneId, count: usize, consumer: u64, now: Instant) -> Grant {
        self.last_id += 1;
        let deadline = now + self.policy.ack_wait;
        let lane = self.open.get_mut(&id).expect("granted lane is open");
        lane.phase = Phase::Leased;
        let mut seqs = Vec::with_capacity(count);
        let mut bytes = 0;
        for event in lane.events.iter().take(count) {
            seqs.push(event.seq);
            bytes += lane.logical_bytes(event);
        }
        self.pending_events += count;
        self.pending_bytes += bytes;
        self.leases.insert(
            self.last_id,
            Lease {
                lane: id,
                consumer,
                count,
                confirmed: 0,
                bytes,
                deadline,
            },
        );
        self.wake_at(deadline);
        Grant {
            receipt: self.receipt(self.last_id),
            seqs,
        }
    }

    /// Half epoch, half lease id: never the same twice, not even after the
    /// ids restart with a new epoch.
    fn receipt(&self, lease: u64) -> [u8; 16] {
        let mut receipt = self.epoch;
        receipt[8..].copy_from_slice(&lease.to_be_bytes());
        receipt
    }

    fn lease_id(&self, receipt: [u8; 16]) -> Option<u64> {
        let (_, id) = receipt.split_last_chunk()?;
        let id = u64::from_be_bytes(*id);
        (self.receipt(id) == receipt).then_some(id)
    }

    // ------------------------------------------------------------------
    // Lease outcomes
    // ------------------------------------------------------------------

    pub fn update(
        &mut self,
        consumer: u64,
        update: &BatchUpdate,
        now: Instant,
    ) -> Result<(), BrokerErrorKind> {
        let id = self
            .lease_id(update.receipt)
            .ok_or(BrokerErrorKind::Fenced)?;
        let completed = update.completed as usize;
        let lease = self
            .leases
            .get(&id)
            .filter(|lease| lease.consumer == consumer && now < lease.deadline)
            .ok_or(BrokerErrorKind::Fenced)?;
        let retry = update.disposition == BatchDisposition::Retry;
        if completed < lease.confirmed
            || completed > lease.count
            || (retry && completed == lease.count)
        {
            return Err(BrokerErrorKind::InvalidArgument);
        }
        let finished = completed == lease.count;
        self.confirm(id, completed);
        match update.disposition {
            BatchDisposition::Checkpoint if !finished => {
                let deadline = now + self.policy.ack_wait;
                if let Some(lease) = self.leases.get_mut(&id) {
                    lease.deadline = deadline;
                }
                self.wake_at(deadline);
            }
            BatchDisposition::Checkpoint | BatchDisposition::Release => {
                let lane = self.end_lease(id);
                self.requeue(lane, !finished);
            }
            BatchDisposition::Retry => {
                let lane = self.end_lease(id);
                if self.fail(lane) {
                    let due = now + self.policy.ack_wait;
                    if let Some(lane) = self.open.get_mut(&lane) {
                        lane.phase = Phase::Retrying;
                    }
                    self.retries.push((due, lane));
                    self.wake_at(due);
                }
            }
        }
        Ok(())
    }

    /// Resolve the lease's events up to `completed`, counted from its start.
    fn confirm(&mut self, lease: u64, completed: usize) {
        let lease = self.leases.get_mut(&lease).expect("lease was checked");
        let newly = completed - lease.confirmed;
        if newly == 0 {
            return;
        }
        let lane = self.open.get_mut(&lease.lane).expect("leased lane is open");
        let confirmed = lane.events.drain(..newly);
        let bytes = confirmed
            .map(|event| event_logical_bytes(lane.key_len as usize, event.payload_len as usize))
            .sum::<u64>();
        lease.confirmed = completed;
        lease.bytes -= bytes;
        self.pending_events -= newly;
        self.pending_bytes -= bytes;
        lane.failures = 0;
        if lane.fault_id.is_some() {
            self.changed_faults.push(lease.lane);
        }
    }

    fn end_lease(&mut self, lease: u64) -> LaneId {
        let lease = self.leases.remove(&lease).expect("lease was checked");
        self.pending_events -= lease.count - lease.confirmed;
        self.pending_bytes -= lease.bytes;
        lease.lane
    }

    /// Give a lane back to the group: behind the others after a success, in
    /// front of them when its events were already due.
    fn requeue(&mut self, id: LaneId, first: bool) {
        let lane = self.open.get_mut(&id).expect("requeued lane is open");
        if lane.expire_through(self.expired_through) {
            self.changed_faults.push(id);
        }
        if lane.events.is_empty() {
            self.close(id);
            return;
        }
        lane.phase = Phase::Ready;
        self.ready_bytes += lane.read_ahead();
        if first {
            self.ready.push_front(id);
        } else {
            self.ready.push_back(id);
        }
    }

    fn close(&mut self, id: LaneId) {
        let lane = self.open.remove(&id);
        self.resolved_faults
            .extend(lane.and_then(|lane| lane.fault_id));
    }

    /// Count a failed delivery. Returns false when nothing is left to deliver:
    /// the lane got parked, or retention took its events meanwhile.
    fn fail(&mut self, id: LaneId) -> bool {
        self.changed_faults.push(id);
        let lane = self.open.get_mut(&id).expect("failed lane is open");
        if lane.expire_through(self.expired_through) {
            if lane.events.is_empty() {
                self.close(id);
                return false;
            }
            return true;
        }
        lane.failures += 1;
        if lane.failures < self.policy.max_deliveries {
            return true;
        }
        if let Some(mut lane) = self.open.remove(&id) {
            lane.events.iter_mut().for_each(|event| event.parked = true);
            lane.parked_events = lane.events.len();
            self.parked.insert(id, lane);
        }
        false
    }

    fn fail_leases(&mut self, failed: impl Fn(&Lease) -> bool) {
        let leases = self.leases.iter();
        let ids: Vec<u64> = leases
            .filter(|(_, lease)| failed(lease))
            .map(|(id, _)| *id)
            .collect();
        let mut lanes: Vec<LaneId> = Vec::with_capacity(ids.len());
        for id in ids {
            let lane = self.end_lease(id);
            if self.fail(lane) {
                lanes.push(lane);
            }
        }
        self.return_oldest_first(lanes);
    }

    fn return_oldest_first(&mut self, mut lanes: Vec<LaneId>) {
        lanes.sort_unstable_by_key(|id| self.open[id].first_seq());
        for id in lanes.into_iter().rev() {
            self.requeue(id, true);
        }
    }

    fn wake_at(&mut self, deadline: Instant) {
        self.next_deadline = Some(
            self.next_deadline
                .map_or(deadline, |next| next.min(deadline)),
        );
    }

    /// Fail expired leases and release due retries. Returns whether any was.
    pub fn sweep_deadlines(&mut self, now: Instant) -> bool {
        if self.next_deadline.is_none_or(|next| now < next) {
            return false;
        }
        let due_leases = self.leases.values().filter(|lease| lease.deadline <= now);
        let mut any = due_leases.count() > 0;
        self.fail_leases(|lease| lease.deadline <= now);
        let due = self.retries.extract_if(.., |(due, _)| *due <= now);
        let lanes: Vec<LaneId> = due.map(|(_, id)| id).collect();
        any |= !lanes.is_empty();
        self.return_oldest_first(lanes);

        let leases = self.leases.values().map(|lease| lease.deadline);
        let retries = self.retries.iter().map(|(due, _)| *due);
        self.next_deadline = leases.chain(retries).min();
        any
    }

    /// Put leases back untouched: their events never reached the consumer.
    pub fn abandon(&mut self, grants: &[Grant]) {
        let mut lanes = Vec::with_capacity(grants.len());
        for grant in grants {
            let id = self.lease_id(grant.receipt);
            if let Some(id) = id.filter(|id| self.leases.contains_key(id)) {
                lanes.push(self.end_lease(id));
            }
        }
        self.return_oldest_first(lanes);
    }

    // ------------------------------------------------------------------
    // Retention
    // ------------------------------------------------------------------

    /// Forget events up to `seq`. A lease keeps the ones it already holds.
    pub fn expire_through(&mut self, seq: u64) {
        self.expired_through = seq;
        self.watermark = self.watermark.max(seq);

        let mut trimmed = Vec::new();
        let waiting = self
            .open
            .iter_mut()
            .filter(|(_, lane)| lane.phase != Phase::Leased);
        for (id, lane) in self.parked.iter_mut().chain(waiting) {
            if lane.expire_through(seq) {
                trimmed.push(*id);
            }
        }
        for id in &trimmed {
            self.reopen_if_clear(*id);
            if self.open.get(id).is_some_and(|lane| lane.events.is_empty()) {
                self.close(*id);
            }
        }
        let faulty = self.open.iter().filter(|(_, lane)| lane.fault_id.is_some());
        trimmed.extend(faulty.map(|(id, _)| *id));
        self.changed_faults.extend(trimmed);

        self.retries.retain(|(_, id)| self.open.contains_key(id));
        self.ready.retain(|id| self.open.contains_key(&id));
        let ready = self.open.values().filter(|lane| lane.phase == Phase::Ready);
        self.ready_bytes = ready.map(Lane::read_ahead).sum();
    }
}

struct PageBudget {
    events: usize,
    response_bytes: u64,
    credit_bytes: u64,
}

impl PageBudget {
    /// Reserve up to `max` more events of `lane` after its first `taken`.
    fn take(&mut self, lane: &Lane, taken: usize, max: usize) -> usize {
        let mut header = 0;
        if taken == 0 {
            header = fetch_batch_header_bytes(lane.key_len as usize);
        }
        let mut count = 0;
        for event in lane.events.iter().skip(taken).take(max.min(self.events)) {
            let encoded = header + fetch_event_encoded_bytes(event.payload_len as usize);
            let logical = lane.logical_bytes(event);
            if encoded > self.response_bytes || logical > self.credit_bytes {
                break;
            }
            self.response_bytes -= encoded;
            self.credit_bytes -= logical;
            header = 0;
            count += 1;
        }
        self.events -= count;
        count
    }

    fn lacks_credit(&self, lane: &Lane) -> bool {
        let first = lane.events.front();
        first.is_some_and(|event| lane.logical_bytes(event) > self.credit_bytes)
    }
}

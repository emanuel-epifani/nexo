//! The durable side of a group: what `Delivery` saves and how it is rebuilt.

use std::collections::HashSet;

use super::{Delivery, FastMap, Lane, LaneId, PendingEvent, Policy};
use crate::brokers::stream::domain::block::EventMeta;

/// What a group writes to disk. An event up to `watermark` is unresolved iff
/// one of `heads` has the same key and is not after it, or a fault says so.
#[derive(Debug, Default)]
pub struct Snapshot {
    pub watermark: u64,
    /// First unresolved event of every ordinary lane, in no order.
    pub heads: Vec<u64>,
    pub changed_faults: Vec<Fault>,
    pub resolved_faults: Vec<u64>,
}

/// A group as found on disk.
#[derive(Debug, Default)]
pub struct Saved {
    pub watermark: u64,
    pub heads: Vec<u64>,
    pub faults: Vec<Fault>,
}

/// Everything about a lane that its head alone cannot say. After
/// `listed_through` a lane follows the normal rule: all parked if it has
/// parked events, otherwise pending from its head on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Fault {
    pub id: u64,
    pub failures: u32,
    pub listed_through: u64,
    pub parked: Vec<u64>,
    pub pending: Vec<u64>,
}

impl Fault {
    fn first_listed(&self) -> Option<u64> {
        self.parked.iter().chain(&self.pending).min().copied()
    }
}

impl Delivery {
    /// Everything the disk needs since the previous snapshot. If it cannot be
    /// committed the whole state must be reloaded.
    pub fn take_snapshot(&mut self) -> Snapshot {
        let mut changed = std::mem::take(&mut self.changed_faults);
        changed.sort_unstable();
        changed.dedup();
        let changed_faults = changed
            .into_iter()
            .filter_map(|id| self.fault_of(id))
            .collect();
        let heads = self.open.values().filter_map(|lane| {
            let after = lane.listed_through.max(self.expired_through);
            let first = lane.events.partition_point(|event| event.seq <= after);
            lane.events.get(first).map(|event| event.seq)
        });
        Snapshot {
            watermark: self.watermark,
            heads: heads.collect(),
            changed_faults,
            resolved_faults: std::mem::take(&mut self.resolved_faults),
        }
    }

    fn fault_of(&mut self, id: LaneId) -> Option<Fault> {
        let is_parked = self.parked.contains_key(&id);
        let lane = self
            .parked
            .get_mut(&id)
            .or_else(|| self.open.get_mut(&id))?;
        let first_seq = lane.first_seq();
        if is_parked {
            lane.listed_through = self.watermark;
        } else if first_seq > lane.listed_through {
            lane.listed_through = 0;
            if lane.failures == 0 {
                self.resolved_faults.extend(lane.fault_id.take());
                return None;
            }
        }
        let mut fault = Fault {
            id: *lane.fault_id.get_or_insert(first_seq),
            failures: lane.failures,
            listed_through: lane.listed_through,
            ..Fault::default()
        };
        let last_listed = lane.listed_through.max(first_seq);
        for event in lane
            .events
            .iter()
            .take_while(|event| event.seq <= last_listed)
        {
            if event.parked {
                fault.parked.push(event.seq);
            } else {
                fault.pending.push(event.seq);
            }
        }
        Some(fault)
    }
}

#[derive(Clone, Copy)]
enum Mark {
    Head,
    Parked { fault: usize },
    Pending { fault: usize },
}

/// Rebuilds the lanes of a saved group by replaying the keys of the log from
/// its first unresolved event up to its watermark.
pub struct Recovery {
    delivery: Delivery,
    faults: Vec<Fault>,
    marks: FastMap<u64, Mark>,
    next_seq: u64,
}

impl Recovery {
    pub fn new(policy: Policy, expired_through: u64, saved: Saved) -> Self {
        let mut delivery = Delivery::new(policy, saved.watermark.max(expired_through));
        delivery.expired_through = expired_through;
        let mut marks = FastMap::default();
        marks.extend(saved.heads.iter().map(|seq| (*seq, Mark::Head)));
        for (fault, saved) in saved.faults.iter().enumerate() {
            marks.extend(
                saved
                    .parked
                    .iter()
                    .map(|seq| (*seq, Mark::Parked { fault })),
            );
            marks.extend(
                saved
                    .pending
                    .iter()
                    .map(|seq| (*seq, Mark::Pending { fault })),
            );
        }
        let first_unresolved = marks.keys().min().copied();
        Self {
            next_seq: first_unresolved
                .unwrap_or(delivery.watermark + 1)
                .max(expired_through + 1),
            delivery,
            faults: saved.faults,
            marks,
        }
    }

    /// First event still to replay, `None` once done.
    pub fn next_seq(&self) -> Option<u64> {
        (self.next_seq <= self.delivery.watermark).then_some(self.next_seq)
    }

    pub fn replay(&mut self, events: &[EventMeta]) {
        for event in events {
            if (self.next_seq..=self.delivery.watermark).contains(&event.seq) {
                self.next_seq = event.seq + 1;
                self.replay_event(event);
            }
        }
    }

    fn replay_event(&mut self, event: &EventMeta) {
        let mark = self.marks.get(&event.seq).copied();
        match mark {
            Some(Mark::Head) => {
                let lane = self.delivery.open.entry(event.lane);
                lane.or_insert_with(|| Lane::new(event.key_len));
            }
            Some(Mark::Parked { fault } | Mark::Pending { fault }) => self.adopt(fault, event),
            None => {}
        }
        let parked_lane = self.delivery.parked.get_mut(&event.lane);
        let is_parked = parked_lane.is_some();
        let Some(lane) = parked_lane.or_else(|| self.delivery.open.get_mut(&event.lane)) else {
            return;
        };
        let parked = match mark {
            Some(Mark::Parked { .. }) => true,
            Some(Mark::Pending { .. }) => false,
            _ if event.seq > lane.listed_through => is_parked,
            _ => return,
        };
        lane.parked_events += usize::from(parked);
        lane.events.push_back(PendingEvent {
            seq: event.seq,
            payload_len: event.payload_len,
            parked,
        });
    }

    fn adopt(&mut self, fault: usize, event: &EventMeta) {
        let fault = &self.faults[fault];
        let lanes = if fault.parked.is_empty() {
            &mut self.delivery.open
        } else {
            &mut self.delivery.parked
        };
        lanes.entry(event.lane).or_insert_with(|| {
            // Failures belong to the oldest event, which may have expired.
            let is_oldest = fault.first_listed() == Some(event.seq);
            Lane {
                failures: if is_oldest { fault.failures } else { 0 },
                listed_through: fault.listed_through,
                fault_id: Some(fault.id),
                ..Lane::new(event.key_len)
            }
        });
    }

    pub fn finish(self) -> Delivery {
        let mut delivery = self.delivery;
        let open = delivery.open.iter();
        let mut lanes: Vec<(u64, LaneId)> =
            open.map(|(id, lane)| (lane.first_seq(), *id)).collect();
        lanes.sort_unstable_by_key(|(first_seq, _)| *first_seq);
        for (_, id) in lanes {
            delivery.ready_bytes += delivery.open[&id].read_ahead();
            delivery.ready.push_back(id);
        }
        let lanes = delivery.open.values().chain(delivery.parked.values());
        let adopted: HashSet<u64> = lanes.filter_map(|lane| lane.fault_id).collect();
        let faults = self.faults.iter().map(|fault| fault.id);
        delivery.resolved_faults = faults.filter(|id| !adopted.contains(id)).collect();
        delivery
    }
}

//! Dead-letter store: lanes parked after too many failed deliveries.

use super::{Delivery, Lane, LaneId};

#[derive(Debug, PartialEq, Eq)]
pub struct ParkedEvent {
    pub seq: u64,
    /// 0 when the event is only parked behind a poisoned one.
    pub failures: u32,
}

impl Delivery {
    pub fn parked_events(&self, limit: usize, offset: usize) -> Vec<ParkedEvent> {
        let mut parked: Vec<ParkedEvent> = Vec::new();
        for lane in self.parked.values() {
            for (index, event) in lane.events.iter().enumerate() {
                if event.parked {
                    parked.push(ParkedEvent {
                        seq: event.seq,
                        failures: if index == 0 { lane.failures } else { 0 },
                    });
                }
            }
        }
        parked.sort_unstable_by_key(|event| event.seq);
        parked.into_iter().skip(offset).take(limit).collect()
    }

    /// Return a parked event to the group. The lane stays blocked until no
    /// event of its key is parked, so replays keep their order.
    pub fn replay_parked(&mut self, id: LaneId, seq: u64) -> bool {
        self.settle_parked(id, seq, |lane, index| lane.events[index].parked = false)
    }

    pub fn delete_parked(&mut self, id: LaneId, seq: u64) -> bool {
        self.settle_parked(id, seq, |lane, index| {
            lane.events.remove(index);
        })
    }

    fn settle_parked(
        &mut self,
        id: LaneId,
        seq: u64,
        settle: impl FnOnce(&mut Lane, usize),
    ) -> bool {
        let Some(lane) = self.parked.get_mut(&id) else {
            return false;
        };
        let Ok(index) = lane.events.binary_search_by_key(&seq, |event| event.seq) else {
            return false;
        };
        if !lane.events[index].parked {
            return false;
        }
        settle(lane, index);
        lane.parked_events -= 1;
        if index == 0 {
            lane.failures = 0;
        }
        self.changed_faults.push(id);
        self.reopen_if_clear(id);
        true
    }

    pub fn purge_parked(&mut self) -> usize {
        let ids: Vec<LaneId> = self.parked.keys().copied().collect();
        let mut purged = 0;
        for id in ids {
            if let Some(lane) = self.parked.get_mut(&id) {
                purged += lane.parked_events;
                lane.events.retain(|event| !event.parked);
                lane.parked_events = 0;
            }
            self.changed_faults.push(id);
            self.reopen_if_clear(id);
        }
        purged
    }

    pub(super) fn reopen_if_clear(&mut self, id: LaneId) {
        if self
            .parked
            .get(&id)
            .is_none_or(|lane| lane.parked_events > 0)
        {
            return;
        }
        if let Some(mut lane) = self.parked.remove(&id) {
            lane.failures = 0;
            lane.listed_through = self.watermark;
            self.open.insert(id, lane);
            self.requeue(id, false);
        }
    }
}

//! Lanes waiting for a consumer, first come first served.
//!
//! Keyless events take no key slot, so they queue apart: a fetch whose key
//! slots are all taken still reaches them.

use std::collections::VecDeque;

use crate::brokers::stream::domain::block::LaneId;

#[derive(Default)]
pub struct ReadyQueue {
    keyed: VecDeque<(i64, LaneId)>,
    keyless: VecDeque<(i64, LaneId)>,
    first_turn: i64,
    last_turn: i64,
}

impl ReadyQueue {
    pub fn push_back(&mut self, lane: LaneId) {
        self.last_turn += 1;
        let turn = self.last_turn;
        self.queue_of(lane).push_back((turn, lane));
    }

    pub fn push_front(&mut self, lane: LaneId) {
        self.first_turn -= 1;
        let turn = self.first_turn;
        self.queue_of(lane).push_front((turn, lane));
    }

    pub fn pop(&mut self, key_slot_available: bool) -> Option<LaneId> {
        let keyed = self.keyed.front().filter(|_| key_slot_available);
        let queue = match (keyed, self.keyless.front()) {
            (Some(keyed), Some(keyless)) if keyless.0 < keyed.0 => &mut self.keyless,
            (Some(_), _) => &mut self.keyed,
            (None, _) => &mut self.keyless,
        };
        queue.pop_front().map(|(_, lane)| lane)
    }

    pub fn keyed(&self) -> impl Iterator<Item = LaneId> + '_ {
        self.keyed.iter().map(|(_, lane)| *lane)
    }

    pub fn keyless_len(&self) -> usize {
        self.keyless.len()
    }

    pub fn retain(&mut self, keep: impl Fn(LaneId) -> bool) {
        self.keyed.retain(|(_, lane)| keep(*lane));
        self.keyless.retain(|(_, lane)| keep(*lane));
    }

    fn queue_of(&mut self, lane: LaneId) -> &mut VecDeque<(i64, LaneId)> {
        if lane.is_keyed() {
            &mut self.keyed
        } else {
            &mut self.keyless
        }
    }
}

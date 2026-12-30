//! A block is the storage unit of the log: the consecutive events of one
//! stream that shared a commit, whatever their keys.
//!
//! On disk it is two blobs, so key metadata can be scanned without touching
//! payloads: `events` holds `[key_len u16][payload_len u32][key]` per event,
//! `payloads` their concatenated payloads.

use std::hash::{BuildHasher, RandomState};
use std::sync::LazyLock;

use bytes::Bytes;

use crate::brokers::BrokerError;
use crate::brokers::stream::domain::message::{Message, PubItem};
use crate::brokers::stream::domain::types::event_logical_bytes;

const EVENT_HEADER_BYTES: usize = 6;
/// A commit larger than this is split, so a cold read stays bounded.
const MAX_BLOCK_BYTES: usize = 1 << 20;

/// Delivery lane of an event: one per key, one per keyless event. Lanes never
/// leave this process, so keys are hashed with a per-process secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LaneId(u64);

impl LaneId {
    const KEYED: u64 = 1 << 63;

    pub fn new(key: &[u8], seq: u64) -> Self {
        static HASHER: LazyLock<RandomState> = LazyLock::new(RandomState::new);
        if key.is_empty() {
            Self(seq)
        } else {
            Self(HASHER.hash_one(key) | Self::KEYED)
        }
    }

    pub fn is_keyed(self) -> bool {
        self.0 & Self::KEYED != 0
    }
}

#[derive(Debug, Clone, Copy)]
pub struct EventMeta {
    pub seq: u64,
    pub lane: LaneId,
    pub key_len: u16,
    pub payload_len: u32,
    key_at: u32,
    payload_at: u32,
}

impl EventMeta {
    pub fn logical_bytes(&self) -> u64 {
        event_logical_bytes(self.key_len as usize, self.payload_len as usize)
    }
}

#[derive(Debug)]
pub struct Block {
    pub first_seq: u64,
    pub committed_ms: u64,
    events: Vec<EventMeta>,
    keys: Bytes,
    payloads: Bytes,
}

impl Block {
    pub fn decode(
        first_seq: u64,
        committed_ms: u64,
        keys: Bytes,
        payloads: Bytes,
    ) -> Result<Self, BrokerError> {
        let events = decode_events(first_seq, &keys)?;
        let payload_bytes: usize = events.iter().map(|e| e.payload_len as usize).sum();
        if events.is_empty() || payload_bytes != payloads.len() {
            return Err(corrupt());
        }
        Ok(Self {
            first_seq,
            committed_ms,
            events,
            keys,
            payloads,
        })
    }

    pub fn last_seq(&self) -> u64 {
        self.first_seq + self.events.len() as u64 - 1
    }

    pub fn contains(&self, seq: u64) -> bool {
        (self.first_seq..=self.last_seq()).contains(&seq)
    }

    pub fn event(&self, seq: u64) -> &EventMeta {
        &self.events[(seq - self.first_seq) as usize]
    }

    pub fn events_from(&self, seq: u64) -> &[EventMeta] {
        &self.events[(seq - self.first_seq) as usize..]
    }

    pub fn key(&self, event: &EventMeta) -> Bytes {
        let at = event.key_at as usize;
        self.keys.slice(at..at + event.key_len as usize)
    }

    pub fn message(&self, seq: u64) -> Message {
        let event = self.event(seq);
        let at = event.payload_at as usize;
        Message {
            seq,
            timestamp: self.committed_ms,
            key: self.key(event),
            payload: self.payloads.slice(at..at + event.payload_len as usize),
        }
    }

    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.events.len() * size_of::<EventMeta>()
            + self.keys.len()
            + self.payloads.len()
    }
}

pub fn decode_events(first_seq: u64, keys: &[u8]) -> Result<Vec<EventMeta>, BrokerError> {
    let mut events = Vec::with_capacity(keys.len() / EVENT_HEADER_BYTES);
    let (mut at, mut payload_at) = (0usize, 0u32);
    while at < keys.len() {
        let key_at = at + EVENT_HEADER_BYTES;
        let header = keys.get(at..key_at).ok_or_else(corrupt)?;
        let key_len = u16::from_le_bytes([header[0], header[1]]);
        let payload_len = u32::from_le_bytes([header[2], header[3], header[4], header[5]]);
        let key = keys
            .get(key_at..key_at + key_len as usize)
            .ok_or_else(corrupt)?;
        let seq = first_seq + events.len() as u64;
        events.push(EventMeta {
            seq,
            lane: LaneId::new(key, seq),
            key_len,
            payload_len,
            key_at: key_at as u32,
            payload_at,
        });
        payload_at = payload_at.checked_add(payload_len).ok_or_else(corrupt)?;
        at = key_at + key_len as usize;
    }
    Ok(events)
}

fn corrupt() -> BrokerError {
    BrokerError::storage("Corrupt storage: malformed stream block")
}

/// Encoded form of a block being filled by the writer.
#[derive(Default)]
pub struct BlockBuilder {
    pub keys: Vec<u8>,
    pub payloads: Vec<u8>,
    pub events: u64,
    pub logical_bytes: u64,
}

impl BlockBuilder {
    pub fn push(&mut self, item: &PubItem) {
        self.keys
            .extend_from_slice(&(item.key.len() as u16).to_le_bytes());
        self.keys
            .extend_from_slice(&(item.payload.len() as u32).to_le_bytes());
        self.keys.extend_from_slice(&item.key);
        self.payloads.extend_from_slice(&item.payload);
        self.events += 1;
        self.logical_bytes += event_logical_bytes(item.key.len(), item.payload.len());
    }

    pub fn is_full(&self) -> bool {
        self.keys.len() + self.payloads.len() >= MAX_BLOCK_BYTES
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub fn block(first_seq: u64, items: &[(&str, &str)]) -> Block {
        let mut builder = BlockBuilder::default();
        for (key, payload) in items {
            builder.push(&PubItem {
                key: Bytes::copy_from_slice(key.as_bytes()),
                payload: Bytes::copy_from_slice(payload.as_bytes()),
            });
        }
        Block::decode(first_seq, 7, builder.keys.into(), builder.payloads.into()).unwrap()
    }

    #[test]
    fn block_round_trips_keys_payloads_and_lanes() {
        let block = block(
            10,
            &[("a", "one"), ("", ""), ("bb", "three"), ("a", "four")],
        );
        assert_eq!((block.first_seq, block.last_seq()), (10, 13));
        assert!(!block.contains(9) && block.contains(13) && !block.contains(14));
        let read: Vec<_> = (10..=13)
            .map(|seq| block.message(seq))
            .map(|m| (m.seq, m.timestamp, m.key, m.payload))
            .collect();
        let expect = |seq, key: &'static str, payload: &'static str| {
            (seq, 7, Bytes::from(key), Bytes::from(payload))
        };
        assert_eq!(
            read,
            vec![
                expect(10, "a", "one"),
                expect(11, "", ""),
                expect(12, "bb", "three"),
                expect(13, "a", "four"),
            ]
        );
        assert_eq!(block.event(10).lane, block.event(13).lane);
        assert_ne!(block.event(10).lane, block.event(12).lane);
        assert!(!block.event(11).lane.is_keyed());
    }

    #[test]
    fn truncated_blocks_are_rejected() {
        let mut builder = BlockBuilder::default();
        builder.push(&PubItem {
            key: Bytes::from("key"),
            payload: Bytes::from("payload"),
        });
        let (keys, payloads) = (Bytes::from(builder.keys), Bytes::from(builder.payloads));
        for cut in 0..keys.len() {
            assert!(Block::decode(1, 0, keys.slice(..cut), payloads.clone()).is_err());
        }
        assert!(Block::decode(1, 0, keys.clone(), payloads.slice(1..)).is_err());
        assert!(Block::decode(1, 0, keys, payloads).is_ok());
    }
}

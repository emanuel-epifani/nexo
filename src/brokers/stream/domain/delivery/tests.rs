use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::brokers::stream::domain::block::Block;
use crate::brokers::stream::domain::block::tests::block;

const LIMITS: FetchLimits = FetchLimits {
    max_messages: 100,
    max_key_messages: 1,
    max_key_batches: 100,
    max_bytes: 1 << 20,
};

fn policy() -> Policy {
    Policy {
        ack_wait: Duration::from_secs(30),
        max_deliveries: 3,
        max_ack_pending: 1000,
        max_ack_pending_bytes: 1 << 20,
    }
}

fn group(keys: &[&str]) -> (Delivery, u64) {
    let items: Vec<_> = keys.iter().map(|key| (*key, "x")).collect();
    let mut delivery = Delivery::new(policy(), 0);
    delivery.scan(block(1, &items).events_from(1));
    let consumer = delivery.join("c");
    (delivery, consumer)
}

fn seqs(page: &[Grant]) -> Vec<Vec<u64>> {
    page.iter().map(|grant| grant.seqs.clone()).collect()
}

fn update(grant: &Grant, completed: u32, disposition: BatchDisposition) -> BatchUpdate {
    BatchUpdate {
        receipt: grant.receipt,
        completed,
        disposition,
    }
}

#[test]
fn page_prefers_depth_then_fills_with_other_keys() {
    let (mut delivery, consumer) = group(&["a", "a", "a", "b", "", "b"]);
    let limits = FetchLimits {
        max_messages: 5,
        max_key_messages: 4,
        max_key_batches: 1,
        ..LIMITS
    };
    let page = delivery.lease(consumer, &limits, Instant::now());
    assert_eq!(
        seqs(&page),
        vec![vec![1, 2, 3], vec![5]],
        "one key slot, keyless is free"
    );
    let page = delivery.lease(consumer, &limits, Instant::now());
    assert_eq!(seqs(&page), vec![vec![4, 6]]);
}

#[test]
fn an_event_above_the_byte_credit_is_delivered_alone() {
    let (mut delivery, consumer) = group(&["a", "b"]);
    delivery.policy.max_ack_pending_bytes = 10;
    let now = Instant::now();
    let page = delivery.lease(consumer, &LIMITS, now);
    assert_eq!(seqs(&page), vec![vec![1]]);
    assert!(!delivery.has_credit());
    let ack = update(&page[0], 1, BatchDisposition::Checkpoint);
    delivery.update(consumer, &ack, now).unwrap();
    assert_eq!(seqs(&delivery.lease(consumer, &LIMITS, now)), vec![vec![2]]);
}

#[test]
fn a_huge_key_does_not_stop_the_scan() {
    let mut delivery = Delivery::new(policy(), 0);
    let hot = vec![("hot", ""); 32_768];
    delivery.scan(block(1, &hot).events_from(1));
    let limits = FetchLimits {
        max_messages: 2,
        ..LIMITS
    };
    assert!(delivery.wants_events(&limits), "other keys may follow");
}

/// Reading ahead more than the block cache holds would read it all again.
#[test]
fn large_events_stop_the_scan_early() {
    let payload = "x".repeat(64 * 1024);
    let keys: Vec<String> = (0..200).map(|key| key.to_string()).collect();
    let events: Vec<_> = keys.iter().map(|key| (key.as_str(), &*payload)).collect();
    let mut delivery = Delivery::new(policy(), 0);
    delivery.scan(block(1, &events).events_from(1));
    let one_key = FetchLimits {
        max_key_batches: 1,
        ..LIMITS
    };
    assert!(!delivery.wants_events(&one_key));
}

/// Clients track assignments by receipt, also while they change epoch.
#[test]
fn receipts_differ_between_epochs() {
    let (mut delivery, consumer) = group(&["a"]);
    let now = Instant::now();
    let before = delivery.lease(consumer, &LIMITS, now);
    delivery.seek(0);
    delivery.scan(block(1, &[("a", "x")]).events_from(1));
    let consumer = delivery.join("c");
    let after = delivery.lease(consumer, &LIMITS, now);
    assert_ne!(before[0].receipt, after[0].receipt);

    delivery.abandon(&before);
    let stale = update(&before[0], 1, BatchDisposition::Checkpoint);
    assert_eq!(
        delivery.update(consumer, &stale, now),
        Err(BrokerErrorKind::Fenced)
    );
    let ack = update(&after[0], 1, BatchDisposition::Checkpoint);
    assert_eq!(delivery.update(consumer, &ack, now), Ok(()));
}

/// Small deterministic generator: a failing seed is reproducible.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

/// Database double: a snapshot overwrites progress and patches fault rows.
#[derive(Default)]
struct Disk {
    watermark: u64,
    heads: Vec<u64>,
    faults: BTreeMap<u64, Fault>,
}

impl Disk {
    fn save(&mut self, snapshot: Snapshot) {
        self.watermark = snapshot.watermark;
        self.heads = snapshot.heads;
        for id in snapshot.resolved_faults {
            self.faults.remove(&id);
        }
        for fault in snapshot.changed_faults {
            self.faults.insert(fault.id, fault);
        }
    }

    fn recover(&self, policy: Policy, expired_through: u64, log: &Block) -> Delivery {
        let saved = Saved {
            watermark: self.watermark,
            heads: self.heads.clone(),
            faults: self.faults.values().cloned().collect(),
        };
        let mut recovery = Recovery::new(policy, expired_through, saved);
        while let Some(seq) = recovery.next_seq() {
            recovery.replay(log.events_from(seq));
        }
        recovery.finish()
    }
}

/// `(seq, parked, failures)` of every unresolved event still retained.
fn unresolved(delivery: &Delivery) -> BTreeSet<(u64, bool, u32)> {
    let lanes = delivery.open.values().chain(delivery.parked.values());
    let mut all = BTreeSet::new();
    for lane in lanes {
        let expired = lane.first_seq() <= delivery.expired_through;
        let mut failures = if expired { 0 } else { lane.failures };
        for event in lane
            .events
            .iter()
            .filter(|event| event.seq > delivery.expired_through)
        {
            all.insert((event.seq, event.parked, failures));
            failures = 0;
        }
    }
    all
}

#[test]
fn random_operations_keep_order_and_survive_recovery() {
    const EVENTS: usize = 400;
    for seed in 1..=50u64 {
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let names = ["", "a", "b", "c", "d"];
        let items: Vec<_> = (0..EVENTS).map(|_| (names[random.below(5)], "x")).collect();
        let log = block(1, &items);
        let policy = Policy {
            max_deliveries: 2,
            max_ack_pending: 40,
            ..policy()
        };

        let mut now = Instant::now();
        let mut disk = Disk::default();
        let mut delivery = Delivery::new(policy, 0);
        let mut consumer = delivery.join("c");
        let mut pending: BTreeSet<u64> = BTreeSet::new();
        let mut leased: Vec<Grant> = Vec::new();

        for step in 0..300 {
            let context = format!("seed {seed} step {step}");
            match random.below(12) {
                0..=2 => {
                    let from = delivery.watermark() + 1;
                    if from <= EVENTS as u64 {
                        let count = (1 + random.below(20)).min(log.events_from(from).len());
                        delivery.scan(&log.events_from(from)[..count]);
                        pending.extend(from..from + count as u64);
                    }
                }
                3..=5 => {
                    let limits = FetchLimits {
                        max_messages: 1 + random.below(20),
                        max_key_messages: 1 + random.below(5),
                        max_key_batches: 1 + random.below(3),
                        ..LIMITS
                    };
                    for grant in delivery.lease(consumer, &limits, now) {
                        let first = log.event(grant.seqs[0]);
                        for seq in &grant.seqs {
                            assert!(pending.contains(seq), "{context}: {seq} was resolved");
                        }
                        if first.lane.is_keyed() {
                            let older = pending.iter().take_while(|seq| **seq < first.seq);
                            let mut same_key =
                                older.filter(|seq| log.event(**seq).lane == first.lane);
                            assert_eq!(same_key.next(), None, "{context}: overtaken");
                        }
                        leased.push(grant);
                    }
                }
                6..=8 if !leased.is_empty() => {
                    let grant = leased.swap_remove(random.below(leased.len()));
                    let completed = random.below(grant.seqs.len() + 1);
                    let disposition = match random.below(3) {
                        0 if completed < grant.seqs.len() => BatchDisposition::Retry,
                        1 => BatchDisposition::Release,
                        _ => BatchDisposition::Checkpoint,
                    };
                    let request = update(&grant, completed as u32, disposition);
                    if delivery.update(consumer, &request, now).is_ok() {
                        for seq in &grant.seqs[..completed] {
                            pending.remove(seq);
                        }
                    }
                }
                9 => {
                    let parked = delivery.parked_events(usize::MAX, 0);
                    match random.below(6) {
                        0 => {
                            assert_eq!(delivery.purge_parked(), parked.len(), "{context}");
                            for event in &parked {
                                pending.remove(&event.seq);
                            }
                        }
                        choice if !parked.is_empty() => {
                            let seq = parked[random.below(parked.len())].seq;
                            let lane = log.event(seq).lane;
                            if choice < 4 {
                                assert!(delivery.replay_parked(lane, seq), "{context}");
                            } else {
                                assert!(delivery.delete_parked(lane, seq), "{context}");
                                pending.remove(&seq);
                            }
                        }
                        _ => {}
                    }
                }
                10 => {
                    now += Duration::from_secs(random.below(40) as u64);
                    delivery.sweep_deadlines(now);
                }
                11 if random.below(4) == 0 => {
                    let expired = delivery.expired_through + random.below(30) as u64;
                    let expired = expired.min(EVENTS as u64);
                    delivery.expire_through(expired);
                    pending.retain(|seq| *seq > expired);
                    disk.save(delivery.take_snapshot());
                }
                11 if random.below(4) == 0 => {
                    delivery.leave(consumer);
                    consumer = delivery.join("c");
                }
                _ => disk.save(delivery.take_snapshot()),
            }

            let actual = unresolved(&delivery);
            let actual_seqs: BTreeSet<u64> = actual.iter().map(|(seq, ..)| *seq).collect();
            assert_eq!(actual_seqs, pending, "{context}: lost or resurrected");

            if random.below(4) == 0 {
                disk.save(delivery.take_snapshot());
                let recovered = disk.recover(policy, delivery.expired_through, &log);
                assert_eq!(
                    unresolved(&recovered),
                    actual,
                    "{context}: recovery differs"
                );
                assert_eq!(recovered.watermark(), delivery.watermark());
                if random.below(4) == 0 {
                    delivery = recovered;
                    consumer = delivery.join("c");
                    leased.clear();
                }
            }
        }
    }
}

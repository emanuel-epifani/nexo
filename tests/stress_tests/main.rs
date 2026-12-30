//! NEXO Native Manager Performance Tests
//!
//! Full suite: `cargo test --release --test stress_tests bench_ -- --test-threads=1 --nocapture`
//! Queue depth: `cargo test --release --test stress_tests bench_queue_depth -- --ignored --nocapture`
//! Stream: `cargo test --release --test stress_tests stream::bench_stream_ -- --test-threads=1 --nocapture`
//!
//! Calls managers directly; no TCP, SDK or container is part of the measured path.
//! Queue, 2026-12-19, release medians of 3 runs, UUIDv4 → UUIDv7 with contiguous IDs (msg/s):
//! sequential 20,549 → 30,772, concurrent x16 86,327 → 157,153, batch 100 83,018 → 463,647.
//! Refreshed 2026-12-20 (rust 1.100 + upgraded deps, medians of 3 runs): sequential 32,879,
//! concurrent x16 175,523, batch 100 637,377.
//! Queue, 2026-12-30, medians of 3 runs, one queue (so one of the four shards): sequential
//! 38,297, concurrent x16 225,624, batch 100 694,247.
//! Pubsub, 2026-12-30, medians of 3 runs, every message delivered (msg/s): exact match
//! 5,476,989, wildcard 4,831,346, fan-out to 100 subscribers 219,365.
//! Stream, 2026-12-30, single run, source events/s, b81095f -> block log with group state
//! in memory: concurrent publish x16 211,094 -> 531,783; batch 100, 20,000 keys, 4 groups
//! 238,973 -> 2,046,306; pipeline 64 keys, 4 groups 13,971 -> 98,728; keyless, 4 groups
//! 17,384 -> 96,554; drain 64 keys, 32 per batch 997,828 -> 13,988,052 (nothing is copied
//! in process). TCP and SDK numbers: STREAM_REFACTOR.md §13.
//! This file measures operations and timings. Only API-error, progress and expected
//! total-count guards remain; payload/order/identity/DLS/recovery assertions belong
//! in the broker's functional test file.
//! STREAM_MANAGER_PERF reports source events/s separately from completed deliveries/s,
//! actual assignment sizes, manager calls and writer SQL/timing counters. Setup and
//! prefill are outside drain/pipeline timing; final update confirmations are inside.
//! No per-event latency samples are collected for these workload records.

#[path = "../common/mod.rs"]
mod common;
use bytes::Bytes;
use common::{setup_pubsub_manager, setup_queue_manager, setup_store_manager};
use std::time::{Duration, Instant};
use uuid::Uuid;

use nexo::brokers::pub_sub::PushQueue;
use nexo::brokers::queue::options::QueueCreateOptions;
use nexo::config::Config;
use std::sync::Arc;

// ==========================================
// BENCHMARK UTILITY
// ==========================================

pub(crate) struct Benchmark {
    pub(crate) name: String,
    pub(crate) start: Instant,
    pub(crate) count: usize,
    pub(crate) samples: Vec<Duration>,
}

impl Benchmark {
    pub(crate) fn start(name: &str, count: usize) -> Self {
        Self {
            name: name.to_string(),
            start: Instant::now(),
            count,
            samples: Vec::with_capacity(count),
        }
    }

    pub(crate) fn record(&mut self, duration: Duration) {
        self.samples.push(duration);
    }

    pub(crate) fn stop(mut self) {
        let total_duration = self.start.elapsed();
        let secs = total_duration.as_secs_f64();
        let ops_sec = self.count as f64 / secs;

        self.samples.sort();
        let len = self.samples.len();

        let p50 = self
            .samples
            .get(len * 50 / 100)
            .unwrap_or(&Duration::ZERO)
            .as_micros();
        let p95 = self
            .samples
            .get(len * 95 / 100)
            .unwrap_or(&Duration::ZERO)
            .as_micros();
        let p99 = self
            .samples
            .get(len * 99 / 100)
            .unwrap_or(&Duration::ZERO)
            .as_micros();
        let max = self.samples.last().unwrap_or(&Duration::ZERO).as_micros();
        let avg = if len > 0 {
            self.samples.iter().sum::<Duration>().as_micros() as u64 / len as u64
        } else {
            0
        };

        println!("\n📊 {}", self.name);
        println!("   Throughput:  {:.0} ops/sec", ops_sec);
        println!("   Total Time:  {:.2?}", total_duration);
        println!(
            "   Latency:     Avg: {}µs | p50: {}µs | p95: {}µs | p99: {}µs | Max: {}µs",
            avg, p50, p95, p99, max
        );
        println!("   Count:       {}\n", self.count);
    }
}

mod pubsub;
mod queue;
mod store;
mod stream;

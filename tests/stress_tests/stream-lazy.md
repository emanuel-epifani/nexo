# Stream: eager vs lazy delivery state

The tables below predate depth-first pages and shared fetch commits, and use
512 key slots per fetch. See the last section for official SDK limits.

Local release builds, macOS arm64, V2 `8638f32` vs modello D. Both use
one SQLite writer, WAL, synchronous NORMAL, automatic checkpoints and the
bounded channel. These are workload comparisons, not capacity estimates.

## TCP

Medians of three trials per binary with alternating order, fresh database
per trial, loopback, eight publishers, batches of 100, 512-byte JSON events.
Fetch limits: 512 messages, 512 keys, 512 per key, 10 MiB. Unless noted:
one stream, 64 round-robin keys, two active groups, one member per group.
The client checks payload, key, sequence ranges, duplicates, missing events
and successful batch confirmations. Rates count each source event once,
not once per group. Live timing includes the last confirmed ACK.

| Workload | Events | V2 events/s | Lazy events/s | Change |
| --- | ---: | ---: | ---: | ---: |
| Publish only, no groups | 64,000 | 172,364 | 239,347 | +38.9% |
| Publish only, 1,000 dormant groups | 64,000 | 8,573 | 224,547 | +2,519% |
| Live, 1 key | 128,000 | 213,179 | 212,685 | -0.2% |
| Live, 64 keys | 128,000 | 70,707 | 79,309 | +12.2% |
| Live, 65,536 keys | 128,000 | 20,976 | 27,001 | +28.7% |
| Live, 70% on 16 keys, 30% on 4,096 | 320,000 | 30,284 | 38,189 | +26.1% |
| Live, 1 group | 64,000 | 112,818 | 126,372 | +12.0% |
| Live, 16 groups | 64,000 | 13,875 | 14,246 | +2.7% |
| Live, 1 group with 4 members | 64,000 | 102,363 | 108,579 | +6.1% |
| Live, 64 streams | 128,000 | 19,947 | 21,416 | +7.4% |
| Live, long run | 1,280,000 | 62,056 | 72,788 | +17.3% |
| Drain prefilled log, including join | 320,000 | 134,280 | 127,026 | -5.4% |

Publish-only trials attach a validation reader **after** timing. All 36 lazy
trials ended with zero `key_lanes` after consumption and zero pending events.
With 65,536 keys, V2 retained 131,072 lanes. This does not count event history
or the per-stream key dictionary, which remain until retention.

## Where the work moved

One separate instrumented TCP trial per build for the mixed workload above.
Milliseconds accumulated on the writer, not per-message latencies. Selection
includes member validation, discovery, ready-state writes and batch planning;
loads include key bytes; assignment includes lease writes and page assembly.
Commit includes automatic checkpoint work. WAL counts are frame deltas after
each commit, resetting the baseline when the WAL salt changes, including
setup. They are not the WAL file size.

| Writer work | V2 | Lazy |
| --- | ---: | ---: |
| Publish (ms) | 2,029 | 806 |
| Selection (ms) | 889 | 2,831 |
| Payload and key loads (ms) | 602 | 617 |
| Assignment (ms) | 909 | 780 |
| Updates (ms) | 1,366 | 1,219 |
| Commit (ms) | 4,303 | 2,178 |
| WAL frames | 646,339 | 324,874 |

The mixed run gains mainly from cheaper publish and fewer WAL writes.
Discovery is now more expensive. A prefilled drain excludes the publish
savings, and every active group still does independent work.

## Edge cases

- **Blocked prefix**: one member holds A1. After 1,000,000 further A events
  and B1, a second member fetches one message without waiting. Median first
  B fetch: V2 0.246 ms, initial lazy scan 249 ms, lazy with a proven
  contiguous span 0.458 ms. A subsequent B fetch took 0.248 ms on lazy;
  confirming A1 resumed at A2. Three trials, one-byte payloads. Interleaved
  keys that fail the span check still require a linear scan in bounded slices.
- **Maintenance**: 4,096 distinct keys, 128-byte payloads, 16 dormant groups
  and one group with 32 outstanding leases. Median of three local recipe
  trials. After reopening, lease recovery alone took 0.551 vs 0.448 ms and
  retained 69,632 vs 32 lanes. Expiring all events and finishing key pruning
  took 627 vs 62 ms; the longest transaction per trial had a median of
  123 vs 2.94 ms. Startup schema validation is not included.
- **Restricted key slots**: the in-process `bench_stream_drain_keyed_batches`
  case with 24,000 events, 64 keys, 16 key slots and 32 events per key dropped
  from 612k to 309k events/s with one slice of lookahead. Allowing two slices
  when key slots limit the page restored 48 fetches instead of 70 and reached
  508k events/s, still below V2. Single runs, not TCP medians. The TCP trials
  used equal message and key-slot limits, so this adjustment does not apply.

Run the manager workload with
`cargo test --release --test stress_tests stream::bench_stream_ -- --test-threads=1 --nocapture`.
The SDK stress files record separate client-side measurements. Neither the
manager nor SDK suites reproduce the TCP matrix by themselves.

## Official SDK limits

Second pass, 2026-12-27: batches cover the whole key backlog, pages favour
backlog depth over key count, and up to 16 fetches share one commit. Medians
of three TCP trials, fresh database per trial, 512-byte payloads. Orders have
six events per key and 5,000 open keys. Fetch limits match the SDK defaults
(100 messages, 32 per key, 16 key slots) unless noted. "Lazy" is `2ce3afb`.

| Workload | V2 events/s | Lazy events/s | Current events/s | vs V2 |
| --- | ---: | ---: | ---: | ---: |
| Orders, 3 groups | 13,880 | 9,077 | 16,191 | +16.6% |
| Orders, 10 groups | 4,814 | 3,030 | 6,302 | +30.9% |
| Orders, 20 groups | 1,973 | 1,578 | 2,912 | +47.6% |
| Orders, 3 groups with 4 members | 7,734 | 8,726 | 12,594 | +62.8% |
| Orders backlog, 16 slots | 88,942 | 28,426 | 80,381 | -9.6% |
| Orders backlog, 64 slots | 40,677 | 42,601 | 75,909 | +86.6% |
| Live, 1 group, 64 keys, 512 slots | 112,288 | 129,318 | 119,109 | +6.1% |

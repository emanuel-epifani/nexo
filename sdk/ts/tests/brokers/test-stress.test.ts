/**
 * Nexo TS SDK — Stress / Benchmark Suite
 *
 * Last full run: 2026-09-12 (direct-reader transport + writer batching)
 * MacBook Pro M4 Pro | Battery High Performance
 * Stream rows refreshed 2026-10-03: local release server, protocol 10.
 * Queue rows refreshed 2026-12-19 with UUIDv7 on a local release server.
 * Each queue row shows the run with median throughput out of three.
 * Other rows retain the historical full run. Queue and stream batch latency samples
 * are amortized per event, not atomic-call or end-to-end latency.
 * Stream consumption uses batchSize=100 and concurrency=10.
 *
 * THROUGHPUT (50k ops, 50 concurrent workers):
 *   STORE SET            251,252 ops/sec | p50: 0.16ms | p99: 0.98ms | MAX: 1.77ms
 *   STORE GET            290,500 ops/sec | p50: 0.15ms | p99: 0.95ms | MAX: 1.33ms
 *   QUEUE PUSH           158,794 ops/sec | p50: 0.27ms | p99: 1.68ms | MAX: 3.12ms
 *   QUEUE PUSH BATCH     373,979 ops/sec | p50: 0.13ms | p99: 0.15ms | MAX: 0.15ms
 *   STREAM PUBLISH       157,892 ops/sec | p50: 0.26ms | p99: 2.77ms | MAX: 12.03ms
 *   STREAM PUB BATCH     464,659 ops/sec | p50: 0.11ms | p99: 0.12ms | MAX: 0.12ms
 *   PUBSUB PUBLISH       205,920 ops/sec | p50: 0.23ms | p99: 1.06ms | MAX: 1.37ms
 *   QUEUE CONSUME+ACK     82,946 ops/sec
 *   STREAM SUB+ACK        90,497 ops/sec
 *
 * LATENCY (100k sequential ops):
 *   STORE SET             44,289 ops/sec | p50: 0.02ms | p99: 0.06ms | MAX: 1.00ms  (hand-written codec)
 *   STORE SET             ~8,900 ops/sec | p50: 0.10ms | p99: 0.46ms                (gRPC/connect-node)
 *   STORE SET            ~43,600 ops/sec seq / ~183,000-210,000 ops/sec conc       (generated positional codec)
 *   STORE GET             48,647 ops/sec | p50: 0.02ms | p99: 0.04ms | MAX: 0.80ms
 *   QUEUE PUSH            15,644 ops/sec | p50: 0.06ms | p99: 0.10ms | MAX: 3.22ms
 *   STREAM PUBLISH        13,511 ops/sec | p50: 0.07ms | p99: 0.11ms | MAX: 7.60ms
 *   PUBSUB PUBLISH        39,393 ops/sec | p50: 0.02ms | p99: 0.06ms | MAX: 0.64ms
 *
 * UTILS:
 *   runConcurrent     26,987,523 ops/sec
 */
import { describe, expect, it } from "vitest";
import { BenchmarkProbe } from "../utils/benchmark-misure";
import { createQueue, createStream, nexo } from "../nexo";
import { runConcurrent } from "../../src/utils/concurrent";


describe('Stress test', () => {

    describe('THROUGHPUT', () => {
        it('STORE - SET - concurrent workers', async () => {
            const TOTAL = 50_000;
            const WORKERS = 50;
            const OPS_PER_WORKER = TOTAL / WORKERS;

            const probe = new BenchmarkProbe('STORE SET', TOTAL);
            probe.startTimer();

            const worker = async (workerId: number) => {
                for (let i = 0; i < OPS_PER_WORKER; i++) {
                    const t0 = performance.now();
                    await nexo.store.map.set(`bench-${workerId}-${i}`, `value-${i}`);
                    probe.record(performance.now() - t0);
                }
            };

            await Promise.all(Array.from({ length: WORKERS }, (_, i) => worker(i)));
            const stats = probe.printResult();
            expect(stats.throughput).toBeGreaterThan(8_000);
        });
        it('STORE - GET - concurrent workers', async () => {
            const TOTAL = 50_000;
            const WORKERS = 50;
            const OPS_PER_WORKER = TOTAL / WORKERS;

            // Pre-populate keys
            for (let w = 0; w < WORKERS; w++)
                for (let i = 0; i < OPS_PER_WORKER; i++)
                    await nexo.store.map.set(`get-${w}-${i}`, `value-${i}`);

            const probe = new BenchmarkProbe('STORE GET', TOTAL);
            probe.startTimer();

            const worker = async (workerId: number) => {
                for (let i = 0; i < OPS_PER_WORKER; i++) {
                    const t0 = performance.now();
                    await nexo.store.map.get(`get-${workerId}-${i}`);
                    probe.record(performance.now() - t0);
                }
            };

            await Promise.all(Array.from({ length: WORKERS }, (_, i) => worker(i)));
            probe.printResult();
        });
        it('QUEUE - PUSH - concurrent workers', async () => {
            const qName = 'bench-queue-throughput';
            const q = await createQueue(qName);

            const TOTAL = 50_000;
            const WORKERS = 50;
            const OPS_PER_WORKER = TOTAL / WORKERS;
            const payload = { op: 'job', data: 'x', t: Date.now() };

            const probe = new BenchmarkProbe('QUEUE PUSH', TOTAL);
            probe.startTimer();

            const worker = async (workerId: number) => {
                for (let i = 0; i < OPS_PER_WORKER; i++) {
                    const t0 = performance.now();
                    await q.push(payload);
                    probe.record(performance.now() - t0);
                }
            };

            await Promise.all(Array.from({ length: WORKERS }, (_, i) => worker(i)));
            probe.printResult();

            await nexo.queue.delete(qName);
        });
        it('QUEUE - PUSH BATCH - concurrent workers', async () => {
            const qName = 'bench-queue-batch-throughput';
            const q = await createQueue(qName);

            const TOTAL = 50_000;
            const WORKERS = 50;
            const BATCH_SIZE = 100;
            const BATCHES_PER_WORKER = TOTAL / WORKERS / BATCH_SIZE;
            const payload = { op: 'job', data: 'x', t: Date.now() };

            const probe = new BenchmarkProbe('QUEUE PUSH BATCH', TOTAL);
            probe.startTimer();

            const worker = async (workerId: number) => {
                const batch = Array.from({ length: BATCH_SIZE }, () => ({ data: payload }));
                for (let i = 0; i < BATCHES_PER_WORKER; i++) {
                    const t0 = performance.now();
                    await q.pushBatch(batch);
                    probe.recordBatch(BATCH_SIZE, performance.now() - t0);
                }
            };

            await Promise.all(Array.from({ length: WORKERS }, (_, i) => worker(i)));
            probe.printResult();

            await nexo.queue.delete(qName);
        });
        it('STREAM - PUBLISH - concurrent workers', async () => {
            const name = 'bench-stream-throughput';
            const stream = await createStream(name);

            const TOTAL = 50_000;
            const WORKERS = 50;
            const OPS_PER_WORKER = TOTAL / WORKERS;
            const payload = { op: 'event', data: 'x', t: Date.now() };

            const probe = new BenchmarkProbe('STREAM PUBLISH', TOTAL);
            probe.startTimer();

            const worker = async (workerId: number) => {
                for (let i = 0; i < OPS_PER_WORKER; i++) {
                    const t0 = performance.now();
                    await stream.publish(payload);
                    probe.record(performance.now() - t0);
                }
            };

            await Promise.all(Array.from({ length: WORKERS }, (_, i) => worker(i)));
            probe.printResult();

            await nexo.stream.delete(name);
        });
        it('STREAM - PUBLISH BATCH - concurrent workers', async () => {
            const name = 'bench-stream-batch-throughput';
            const stream = await createStream(name);

            const TOTAL = 50_000;
            const WORKERS = 50;
            const BATCH_SIZE = 100;
            const BATCHES_PER_WORKER = TOTAL / WORKERS / BATCH_SIZE;
            const payload = { op: 'event', data: 'x', t: Date.now() };

            const probe = new BenchmarkProbe('STREAM PUBLISH BATCH', TOTAL);
            probe.startTimer();

            const worker = async (workerId: number) => {
                const batch = Array.from({ length: BATCH_SIZE }, () => ({ data: payload }));
                for (let i = 0; i < BATCHES_PER_WORKER; i++) {
                    const t0 = performance.now();
                    await stream.publishBatch(batch);
                    probe.recordBatch(BATCH_SIZE, performance.now() - t0);
                }
            };

            await Promise.all(Array.from({ length: WORKERS }, (_, i) => worker(i)));
            probe.printResult();

            await nexo.stream.delete(name);
        });
        it('PUBSUB - PUBLISH - concurrent workers', async () => {
            const topic = nexo.pubsub.topic('bench/pubsub-throughput');
            const payload = { op: 'ping', data: 'x', t: Date.now() };

            const TOTAL = 50_000;
            const WORKERS = 50;
            const OPS_PER_WORKER = TOTAL / WORKERS;

            const probe = new BenchmarkProbe('PUBSUB PUBLISH', TOTAL);
            probe.startTimer();

            const worker = async (workerId: number) => {
                for (let i = 0; i < OPS_PER_WORKER; i++) {
                    const t0 = performance.now();
                    await topic.publish(payload);
                    probe.record(performance.now() - t0);
                }
            };

            await Promise.all(Array.from({ length: WORKERS }, (_, i) => worker(i)));
            probe.printResult();
        });
        it('QUEUE - CONSUME+ACK - subscriber throughput', async () => {
            const qName = 'bench-queue-consume';
            const q = await createQueue(qName);

            const TOTAL = 50_000;
            const payload = { op: 'job', data: 'x', t: Date.now() };

            // Pre-fill queue
            for (let i = 0; i < TOTAL; i++) await q.push(payload);

            const probe = new BenchmarkProbe('QUEUE CONSUME+ACK', TOTAL);
            let consumed = 0;
            probe.startTimer();

            const sub = await q.subscribe(async () => {
                consumed++;
            }, { batchSize: 50, waitMs: 100, concurrency: 10 });

            while (consumed < TOTAL) await new Promise(r => setTimeout(r, 50));
            await sub.stop();
            probe.printResult();

            await nexo.queue.delete(qName);
        });
        it('STREAM - SUBSCRIBE+ACK - subscriber throughput', async () => {
            const name = 'bench-stream-subscribe';
            const stream = await createStream(name);

            const TOTAL = 50_000;
            const payload = { op: 'event', data: 'x', t: Date.now() };

            // Pre-fill stream
            for (let i = 0; i < TOTAL; i++) await stream.publish(payload);

            const probe = new BenchmarkProbe('STREAM SUBSCRIBE+ACK', TOTAL);
            let consumed = 0;
            probe.startTimer();

            const sub = await stream.group('bench-group').subscribe(async () => {
                consumed++;
            }, { batchSize: 100, waitMs: 100, concurrency: 10 });

            while (consumed < TOTAL) await new Promise(r => setTimeout(r, 50));
            await sub.stop();
            probe.printResult();

            await nexo.stream.delete(name);
        });
    })

    describe('LATENCY', () => {
        it('STORE - SET - sequential', async () => {
            const ITERATIONS = 100_000;
            const probe = new BenchmarkProbe('STORE SET LATENCY', ITERATIONS);
            probe.startTimer();

            for (let i = 0; i < ITERATIONS; i++) {
                const t0 = performance.now();
                await nexo.store.map.set(`latency-${i}`, 'v');
                probe.record(performance.now() - t0);
            }

            probe.printResult();
        });
        it('STORE - GET - sequential', async () => {
            const ITERATIONS = 100_000;

            for (let i = 0; i < ITERATIONS; i++) await nexo.store.map.set(`lat-get-${i}`, `val-${i}`);

            const probe = new BenchmarkProbe('STORE GET LATENCY', ITERATIONS);
            probe.startTimer();

            for (let i = 0; i < ITERATIONS; i++) {
                const t0 = performance.now();
                await nexo.store.map.get(`lat-get-${i}`);
                probe.record(performance.now() - t0);
            }

            probe.printResult();
        });
        it('QUEUE - PUSH - sequential', async () => {
            const qName = 'bench-queue-latency';
            const q = await createQueue(qName);

            const ITERATIONS = 100_000;
            const payload = { op: 'job', data: 'x', t: Date.now() };
            const probe = new BenchmarkProbe('QUEUE PUSH LATENCY', ITERATIONS);
            probe.startTimer();

            for (let i = 0; i < ITERATIONS; i++) {
                const t0 = performance.now();
                await q.push(payload);
                probe.record(performance.now() - t0);
            }

            probe.printResult();

            await nexo.queue.delete(qName);
        });
        it('STREAM - PUBLISH - sequential', async () => {
            const name = 'bench-stream-latency';
            const stream = await createStream(name);

            const ITERATIONS = 100_000;
            const payload = { op: 'event', data: 'x', t: Date.now() };
            const probe = new BenchmarkProbe('STREAM PUBLISH LATENCY', ITERATIONS);
            probe.startTimer();

            for (let i = 0; i < ITERATIONS; i++) {
                const t0 = performance.now();
                await stream.publish(payload);
                probe.record(performance.now() - t0);
            }

            probe.printResult();

            await nexo.stream.delete(name);
        });
        it('PUBSUB -PUBLISH - sequential', async () => {
            const topic = nexo.pubsub.topic('bench/pubsub-latency');
            const payload = { op: 'ping', data: 'x', t: Date.now() };

            const ITERATIONS = 100_000;
            const probe = new BenchmarkProbe('PUBSUB PUBLISH LATENCY', ITERATIONS);
            probe.startTimer();

            for (let i = 0; i < ITERATIONS; i++) {
                const t0 = performance.now();
                await topic.publish(payload);
                probe.record(performance.now() - t0);
            }

            probe.printResult();
        });
    })

    describe('UTILS', () => {
        it('runConcurrent - correctness (all items processed, no duplicates)', async () => {
            const items = Array.from({ length: 1000 }, (_, i) => i);
            const processed: number[] = [];
            let maxConcurrent = 0;
            let current = 0;

            await runConcurrent(items, 10, async (item) => {
                current++;
                maxConcurrent = Math.max(maxConcurrent, current);
                await new Promise(r => setTimeout(r, 0));
                processed.push(item);
                current--;
            });

            expect(processed.length).toBe(1000);
            expect(new Set(processed).size).toBe(1000);
            expect(maxConcurrent).toBeLessThanOrEqual(10);
        });

        it('runConcurrent - performance (100k items, concurrency 10)', async () => {
            const items = Array.from({ length: 100_000 }, (_, i) => i);
            const probe = new BenchmarkProbe('runConcurrent', items.length);
            probe.startTimer();

            await runConcurrent(items, 10, async () => {
                probe.record(0);
            });

            probe.printResult();
        });
    })

});

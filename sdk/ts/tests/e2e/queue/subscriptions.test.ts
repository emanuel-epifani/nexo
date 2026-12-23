import { it, expect } from 'vitest';
import { createQueue, nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

import { ResourceNotFoundError } from '../../../src/errors';

// @scenario queue_reject_batch_size_zero
it('should reject batchSize=0 in subscribe', async () => {
    const qName = `queue-batch-zero-${randomUUID()}`;
    const q = await createQueue(qName);

    await expect(q.subscribe(async () => { }, { batchSize: 0 })).rejects.toThrow(/batchSize must be >= 1/);
    await nexo.queue.delete(qName);
});

// @scenario queue_reject_concurrency_zero
it('should reject concurrency=0 in subscribe', async () => {
    const qName = `queue-conc-zero-${randomUUID()}`;
    const q = await createQueue(qName);

    await expect(q.subscribe(async () => { }, { concurrency: 0 })).rejects.toThrow(/concurrency must be >= 1/);
    await nexo.queue.delete(qName);
});

// @scenario queue_stop_on_delete
it('should stop consumer when queue is deleted during subscribe', async () => {
    const qName = `queue-deleted-${randomUUID()}`;
    const q = await createQueue(qName);

    await q.push('msg1');

    const sub = await q.subscribe(async () => {
        await new Promise(r => setTimeout(r, 500));
    }, { batchSize: 1, waitMs: 500, concurrency: 1 });

    // Wait for consumer to be active
    await new Promise(r => setTimeout(r, 200));

    // Delete queue while consumer is running
    await nexo.queue.delete(qName);

    // Wait for consumer to detect the error and break
    await new Promise(r => setTimeout(r, 2000));

    // Consumer should have stopped — no infinite loop
    // We verify by checking that no errors are thrown (loop exited cleanly)
    await sub.stop();
});

// @scenario queue_subscribe_missing
it('should fail fast when subscribing to a missing queue', async () => {
    const qName = `queue-nonexist-${randomUUID()}`;
    const q = await createQueue(qName);
    await nexo.queue.delete(qName);

    await expect(
        q.subscribe(async () => { }, { batchSize: 1, waitMs: 100, concurrency: 1 })
    ).rejects.toBeInstanceOf(ResourceNotFoundError);
});

// @scenario queue_concurrency_serial
it('should serialize callbacks with concurrency=1', async () => {
    const qName = `queue-conc1-${randomUUID()}`;
    const q = await createQueue(qName);

    const COUNT = 10;
    const CALLBACK_DELAY = 50;

    let inFlight = 0;
    let maxInFlight = 0;
    const received: number[] = [];

    const sub = await q.subscribe(async (msg: any) => {
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        await new Promise(r => setTimeout(r, CALLBACK_DELAY));
        received.push(msg.i);
        inFlight--;
    }, { batchSize: COUNT, concurrency: 1 });

    for (let i = 0; i < COUNT; i++) await q.push({ i });

    await waitFor(() => expect(received.length).toBe(COUNT));
    await sub.stop();

    expect(maxInFlight).toBe(1);
    expect(new Set(received).size).toBe(COUNT);
});

// @scenario queue_concurrency_parallel
it('should process messages in parallel with concurrency > 1', async () => {
    const qName = `queue-conc-${randomUUID()}`;
    const q = await createQueue(qName);

    const COUNT = 20;
    const CALLBACK_DELAY = 100;
    const CONCURRENCY = 10;

    let inFlight = 0;
    let maxInFlight = 0;
    const received: number[] = [];

    const sub = await q.subscribe(async (msg: any) => {
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        await new Promise(r => setTimeout(r, CALLBACK_DELAY));
        received.push(msg.i);
        inFlight--;
    }, { batchSize: COUNT, concurrency: CONCURRENCY });

    for (let i = 0; i < COUNT; i++) await q.push({ i });

    const start = Date.now();
    await waitFor(() => expect(received.length).toBe(COUNT), { timeout: 10000 });
    const elapsed = Date.now() - start;

    await sub.stop();

    expect(new Set(received).size).toBe(COUNT);
    expect(maxInFlight).toBeGreaterThan(1);
    expect(elapsed).toBeLessThan(COUNT * CALLBACK_DELAY * 0.6);
});

// @scenario queue_multiple_subscribers
it('should allow multiple parallel subscribers on the same queue (in-process scaling)', async () => {
    const qName = `queue-multi-sub-${randomUUID()}`;
    const q = await createQueue(qName);

    const COUNT = 20;
    const received: number[] = [];

    // Two independent consume loops on the same queue handle.
    // The server reserves each msg via visibility timeout so it can never be delivered twice.
    // batchSize=1 forces per-message reservation so either loop can pick up any message.
    const subA = await q.subscribe(async (msg: any) => { received.push(msg.i); }, { batchSize: 1, waitMs: 200, concurrency: 1 });
    const subB = await q.subscribe(async (msg: any) => { received.push(msg.i); }, { batchSize: 1, waitMs: 200, concurrency: 1 });

    for (let i = 0; i < COUNT; i++) await q.push({ i });

    await waitFor(() => expect(received.length).toBe(COUNT));
    subA.stop();
    subB.stop();

    // Every message processed exactly once across both subscribers (no duplication).
    const sorted = [...received].sort((a, b) => a - b);
    expect(sorted).toEqual(Array.from({ length: COUNT }, (_, i) => i));
});

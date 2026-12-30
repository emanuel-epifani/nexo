import { it, expect } from 'vitest';
import { NexoClient } from '../../../src';
import { createQueue, nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

import { ResourceNotFoundError } from '../../../src/errors';

it('queue_invalid_concurrency', async () => {
    const qName = `queue-invalid-concurrency-${randomUUID()}`;
    const q = await createQueue(qName);
    for (const concurrency of [0, -1, 1.5, NaN, Infinity]) {
        await expect(q.subscribe(async () => { }, { concurrency })).rejects.toThrow('concurrency must be an integer');
    }
    await nexo.queue.delete(qName);
});

it('queue_stop_on_delete', async () => {
    const qName = `queue-deleted-${randomUUID()}`;
    const q = await createQueue(qName);

    await q.push('msg1');

    const sub = await q.subscribe(async () => {
        await new Promise(r => setTimeout(r, 500));
    }, { concurrency: 1 });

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

it('queue_subscribe_missing', async () => {
    const qName = `queue-nonexist-${randomUUID()}`;
    const q = await createQueue(qName);
    await nexo.queue.delete(qName);

    await expect(
        q.subscribe(async () => { }, { concurrency: 1 })
    ).rejects.toBeInstanceOf(ResourceNotFoundError);
});

it('queue_concurrency_serial', async () => {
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
    }, { concurrency: 1 });

    for (let i = 0; i < COUNT; i++) await q.push({ i });

    await waitFor(() => expect(received.length).toBe(COUNT));
    await sub.stop();

    expect(maxInFlight).toBe(1);
    expect(new Set(received).size).toBe(COUNT);
});

it('queue_concurrency_parallel', async () => {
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
    }, { concurrency: CONCURRENCY });

    for (let i = 0; i < COUNT; i++) await q.push({ i });

    const start = Date.now();
    await waitFor(() => expect(received.length).toBe(COUNT), { timeout: 10000 });
    const elapsed = Date.now() - start;

    await sub.stop();

    expect(new Set(received).size).toBe(COUNT);
    expect(maxInFlight).toBeGreaterThan(1);
    expect(elapsed).toBeLessThan(COUNT * CALLBACK_DELAY * 0.6);
});

it('queue_multiple_subscribers', async () => {
    const qName = `queue-multi-sub-${randomUUID()}`;
    const q = await createQueue(qName);

    const COUNT = 20;
    const received: number[] = [];

    // Two independent consume loops on the same queue handle.
    // The server reserves each msg via visibility timeout so it can never be delivered twice.
    const subA = await q.subscribe(async (msg: any) => { received.push(msg.i); }, { concurrency: 1 });
    const subB = await q.subscribe(async (msg: any) => { received.push(msg.i); }, { concurrency: 1 });

    for (let i = 0; i < COUNT; i++) await q.push({ i });

    await waitFor(() => expect(received.length).toBe(COUNT));
    subA.stop();
    subB.stop();

    // Every message processed exactly once across both subscribers (no duplication).
    const sorted = [...received].sort((a, b) => a - b);
    expect(sorted).toEqual(Array.from({ length: COUNT }, (_, i) => i));
});

it('queue_shared_between_consumers', async () => {
    const qName = `queue-shared-${randomUUID()}`;
    const q = await createQueue(qName);
    await q.pushBatch(Array.from({ length: 20 }, (_, i) => ({ data: i })));

    const handled = { a: 0, b: 0 };
    const work = (consumer: 'a' | 'b') => async () => {
        handled[consumer]++;
        await new Promise(r => setTimeout(r, 100));
    };
    const subA = await q.subscribe(work('a'), { concurrency: 2 });
    const subB = await q.subscribe(work('b'), { concurrency: 2 });

    await waitFor(() => expect(handled.a + handled.b).toBe(20));
    await Promise.all([subA.stop(), subB.stop()]);

    expect(Math.min(handled.a, handled.b)).toBeGreaterThanOrEqual(8);
    await nexo.queue.delete(qName);
});

it('queue_disconnect_closes_subscriptions', async () => {
    const client = await NexoClient.connect();
    const qName = `queue-disconnect-${randomUUID()}`;
    await client.queue.create(qName);
    const sub = await (await client.queue.get(qName)).subscribe(() => undefined);

    client.disconnect();
    await sub.closed;

    expect(sub.active).toBe(false);
    expect(sub.error).toBeNull();
    await nexo.queue.delete(qName);
});

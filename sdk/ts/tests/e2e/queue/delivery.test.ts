import { it, expect } from 'vitest';
import { createQueue, nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

it('queue_full_lifecycle', async () => {
    const qName = `queue-life-${randomUUID()}`;
    const q = await createQueue(qName);
    const payload = { task: 'process_me' };

    let received: any = null;
    const sub = await q.subscribe(async (data) => {
        received = data;
        // Implicit Ack when function returns
    });

    await q.push(payload);

    await waitFor(() => expect(received).toEqual(payload));
    await sub.stop();
});

it('queue_empty_no_wait', async () => {
    const qName = `queue-empty-nowait-${randomUUID()}`;
    const q = await createQueue(qName);

    const received: any[] = [];
    const sub = await q.subscribe(async (data) => {
        received.push(data);
    }, { batchSize: 5, waitMs: 50, concurrency: 1 });

    // Wait beyond the consume waitMs to confirm no messages arrive
    await new Promise(r => setTimeout(r, 200));
    expect(received).toEqual([]);
    await sub.stop();
    await nexo.queue.delete(qName);
});

it('queue_partial_batch', async () => {
    const qName = `queue-partial-batch-${randomUUID()}`;
    const q = await createQueue(qName);

    await q.push('a');
    await q.push('b');
    await q.push('c');

    const received: string[] = [];
    const sub = await q.subscribe(async (data) => {
        received.push(data);
    }, { batchSize: 10, waitMs: 100, concurrency: 1 });

    await waitFor(() => expect(received.length).toBe(3));
    expect(received).toEqual(['a', 'b', 'c']);
    await sub.stop();
    await nexo.queue.delete(qName);
});

it('queue_long_poll_wakeup', async () => {
    const qName = `queue-longpoll-wake-${randomUUID()}`;
    const q = await createQueue(qName);

    const received: any[] = [];
    const sub = await q.subscribe(async (data) => {
        received.push(data);
    }, { batchSize: 1, waitMs: 5000, concurrency: 1 });

    // Wait for consumer to enter long-poll
    await new Promise(r => setTimeout(r, 200));

    const pushStart = Date.now();
    await q.push('wakeup');
    await waitFor(() => expect(received.length).toBe(1));
    const elapsed = Date.now() - pushStart;

    // Should receive quickly after push, not wait for long-poll timeout
    expect(elapsed).toBeLessThan(2000);
    expect(received[0]).toBe('wakeup');
    await sub.stop();
    await nexo.queue.delete(qName);
});

it('queue_subscribe_payload', async () => {
    const qName = `queue-token-${randomUUID()}`;
    const q = await createQueue(qName);

    let received: any = null;
    let messageId: string | null = null;
    const sub = await q.subscribe(async (data, meta) => {
        received = data;
        messageId = meta.id;
    });

    await q.push('token_test');
    await waitFor(() => expect(received).toBe('token_test'));
    expect(messageId).toMatch(/^[0-9a-f]{32}$/);
    await sub.stop();
    await nexo.queue.delete(qName);
});

it('queue_redelivery_after_callback_failure', async () => {
    const qName = `queue-stale-redeliver-${randomUUID()}`;
    const q = await createQueue(qName, {
        visibilityTimeoutMs: 100,
        maxDeliveries: 5,
    });

    await q.push('stale_test');

    const payloads: any[] = [];
    const sub = await q.subscribe(async (data) => {
        payloads.push(data);
        // First delivery: throw to trigger the failure redelivery path
        if (payloads.length === 1) {
            throw new Error('fail first');
        }
    }, { batchSize: 1, waitMs: 200, concurrency: 1 });

    // Wait for at least 2 deliveries (first fails, second succeeds)
    await waitFor(() => expect(payloads.length).toBeGreaterThanOrEqual(2));
    expect(payloads).toEqual(['stale_test', 'stale_test']);
    await sub.stop();
    await nexo.queue.delete(qName);
});

it('queue_stop_cancels_long_poll', async () => {
    const qName = `queue-stop-longpoll-${randomUUID()}`;
    const q = await createQueue(qName);

    const sub = await q.subscribe(async () => { }, {
        batchSize: 1,
        waitMs: 10000, // 10s long-poll
        concurrency: 1,
    });

    // Wait for consumer to enter long-poll
    await new Promise(r => setTimeout(r, 300));

    const stopStart = Date.now();
    await sub.stop();
    const stopElapsed = Date.now() - stopStart;

    // stop() should cancel the in-flight long-poll and return within stopTimeoutMs
    // Without cancellation, stop() would block for 10s
    expect(stopElapsed).toBeLessThan(2000);
    await nexo.queue.delete(qName);
});

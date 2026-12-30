import { it, expect } from 'vitest';
import { createQueue, nexo } from '../../nexo';
import { subscribeQueueWithLimits } from '../../utils/limits';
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

it('queue_empty', async () => {
    const qName = `queue-empty-${randomUUID()}`;
    const q = await createQueue(qName);

    const received: any[] = [];
    const sub = await q.subscribe(async (data) => {
        received.push(data);
    }, { concurrency: 1 });

    await new Promise(r => setTimeout(r, 200));
    expect(received).toEqual([]);
    await sub.stop();
    await nexo.queue.delete(qName);
});

it('queue_fewer_messages_than_slots', async () => {
    const qName = `queue-few-${randomUUID()}`;
    const q = await createQueue(qName);

    await q.push('a');
    await q.push('b');
    await q.push('c');

    const received: string[] = [];
    const sub = await q.subscribe(async (data) => {
        received.push(data);
    }, { concurrency: 10 });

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
    }, { concurrency: 1 });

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
    }, { concurrency: 1 });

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
        concurrency: 1,
    });

    // Wait for consumer to enter long-poll
    await new Promise(r => setTimeout(r, 300));

    const stopStart = Date.now();
    await sub.stop();
    const stopElapsed = Date.now() - stopStart;

    // stop() should cancel the in-flight long-poll and return within stopTimeoutMs
    expect(stopElapsed).toBeLessThan(2000);
    await nexo.queue.delete(qName);
});

it('queue_stop_after_last_callback', async () => {
    const qName = `queue-stop-last-${randomUUID()}`;
    const q = await createQueue(qName);
    await q.push('last');

    let finish!: () => void;
    const finished = new Promise<void>(r => { finish = r; });
    const sub = await q.subscribe(() => finish());
    await finished;

    const start = Date.now();
    await sub.stop();
    expect(Date.now() - start).toBeLessThan(1000);
    await nexo.queue.delete(qName);
});

it('queue_stop_leaves_no_waiter', async () => {
    const qName = `queue-stop-waiter-${randomUUID()}`;
    const q = await createQueue(qName);
    const idle = await q.subscribe(() => { });
    await new Promise(r => setTimeout(r, 200));
    await idle.stop();

    await q.push('next');
    const received: string[] = [];
    const sub = await q.subscribe(data => { received.push(data); });
    await waitFor(() => expect(received).toEqual(['next']), { timeout: 2000 });
    await sub.stop();
    await nexo.queue.delete(qName);
});

it('queue_stop_under_load_delays_nothing', async () => {
    const qName = `queue-stop-load-${randomUUID()}`;
    const q = await createQueue(qName);
    await q.pushBatch(Array.from({ length: 1000 }, (_, i) => ({ data: i })));

    const received: number[] = [];
    const work = async (i: number) => {
        await new Promise(r => setTimeout(r, 1));
        received.push(i);
    };
    for (let round = 1; round <= 10; round++) {
        const sub = await q.subscribe(work);
        await waitFor(() => expect(received.length).toBeGreaterThan(round * 40), { interval: 1 });
        await sub.stop();
    }
    const last = await q.subscribe(work);
    await waitFor(() => expect(new Set(received).size).toBe(1000), { timeout: 5000 });
    await last.stop();

    expect(received.length).toBe(1000);
    await nexo.queue.delete(qName);
});

it('queue_stop_spares_other_subscriptions', async () => {
    const qName = `queue-stop-spares-${randomUUID()}`;
    const q = await createQueue(qName);
    const received: string[] = [];
    const kept = await q.subscribe(data => { received.push(data); });
    const stopped = await q.subscribe(() => { });
    await new Promise(r => setTimeout(r, 200));
    await stopped.stop();

    await q.push('still here');
    await waitFor(() => expect(received).toEqual(['still here']), { timeout: 2000 });
    expect(kept.active).toBe(true);
    await kept.stop();
    await nexo.queue.delete(qName);
});

it('queue_slow_callback_runs_once', async () => {
    const qName = `queue-slow-callback-${randomUUID()}`;
    const q = await createQueue(qName, { visibilityTimeoutMs: 600, maxDeliveries: 1 });
    await q.push('slow');

    let calls = 0;
    let finished = false;
    const sub = await q.subscribe(async () => {
        calls++;
        await new Promise(r => setTimeout(r, 2000));
        finished = true;
    });
    await waitFor(() => expect(finished).toBe(true), { timeout: 5000 });
    // Past another visibility timeout: a lost ack would show up as a second call.
    await new Promise(r => setTimeout(r, 1000));
    await sub.stop();

    expect(calls).toBe(1);
    expect((await q.dlq.peek()).total).toBe(0);
    await nexo.queue.delete(qName);
});

it('queue_slow_callback_leaves_others_running', async () => {
    const qName = `queue-slow-others-${randomUUID()}`;
    const q = await createQueue(qName);
    await q.pushBatch(Array.from({ length: 50 }, (_, i) => ({ data: i })));

    let release!: () => void;
    const held = new Promise<void>(r => { release = r; });
    const finished: number[] = [];
    const sub = await q.subscribe(async (i) => {
        if (i === 0) await held;
        finished.push(i);
    }, { concurrency: 2 });

    await waitFor(() => expect(finished.length).toBe(49));
    release();
    await waitFor(() => expect(finished.at(-1)).toBe(0));
    await sub.stop();
    await nexo.queue.delete(qName);
});

it('queue_urgent_message_goes_next', async () => {
    const qName = `queue-urgent-${randomUUID()}`;
    const q = await createQueue(qName);
    await q.pushBatch(Array.from({ length: 20 }, () => ({ data: 'normal' })));

    let release!: () => void;
    const held = new Promise<void>(r => { release = r; });
    const started: string[] = [];
    const sub = await q.subscribe(async (data) => {
        started.push(data);
        await held;
    }, { concurrency: 2 });
    await waitFor(() => expect(started.length).toBe(2));

    await q.push('urgent', { priority: 255 });
    release();
    await waitFor(() => expect(started.length).toBe(21));
    expect(started.indexOf('urgent')).toBe(2);
    await sub.stop();
    await nexo.queue.delete(qName);
});

it('queue_stuck_callback_gives_message_back', async () => {
    const qName = `queue-stuck-${randomUUID()}`;
    const q = await createQueue(qName, { visibilityTimeoutMs: 300 });
    await q.push('stuck');

    let release!: () => void;
    const held = new Promise<void>(r => { release = r; });
    let calls = 0;
    const sub = await subscribeQueueWithLimits(q, async () => {
        if (++calls === 1) await held;
    }, { concurrency: 2, callbackTimeoutMs: 600 });

    await waitFor(() => expect(calls).toBe(2), { timeout: 5000 });
    release();
    await sub.stop();
    expect((await q.dlq.peek()).total).toBe(0);
    await nexo.queue.delete(qName);
});

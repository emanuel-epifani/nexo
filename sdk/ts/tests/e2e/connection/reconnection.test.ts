import { it, expect, beforeEach } from 'vitest';
import { NexoClient } from '../../../src';
import { createQueue, createStream, nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

// Helper: destroy socket and wait for full reconnect cycle
async function destroyAndReconnect() {
    (nexo as any).conn.dropConnection();
    await waitFor(() => expect((nexo as any).conn.isConnected).toBe(false));
    await waitFor(() => expect((nexo as any).conn.isConnected).toBe(true), { timeout: 5000 });
}

// Helper: send a command with retry (connection might not be fully ready)
async function sendWithRetry<T>(fn: () => Promise<T>, timeout = 5000): Promise<T> {
    let lastError: any;
    const start = Date.now();
    while (Date.now() - start < timeout) {
        try {
            return await fn();
        } catch (e) {
            lastError = e;
            await new Promise(r => setTimeout(r, 200));
        }
    }
    throw lastError;
}

beforeEach(async () => {
    await waitFor(() => expect((nexo as any).conn.isConnected).toBe(true), { timeout: 10000 });
});

it('conn_pubsub_auto_resubscribe', async () => {
    const topic = `reconnect-pubsub-${randomUUID()}`;
    const received: string[] = [];

    await nexo.pubsub.topic(topic).subscribe(m => received.push(m));

    await destroyAndReconnect();

    // PubSub re-subscribe happens in 'reconnect' event handler.
    // Publish after reconnect — server must know about subscription again.
    await sendWithRetry(() => nexo.pubsub.topic(topic).publish('after-crash'));

    await waitFor(() => expect(received).toContain('after-crash'));
});

it('conn_queue_resume_consume', async () => {
    const qName = `reconnect-queue-${randomUUID()}`;
    const q = await createQueue(qName);
    const received: any[] = [];

    await q.subscribe(msg => received.push(msg));

    await destroyAndReconnect();

    await sendWithRetry(() => q.push({ status: 'recovered' }));

    await waitFor(() => expect(received).toContainEqual({ status: 'recovered' }));
});

it('conn_stream_rejoin_group', async () => {
    const streamName = `reconnect-stream-${randomUUID()}`;
    const group = `g-${randomUUID()}`;
    const stream = await createStream(streamName);
    const received: any[] = [];

    await stream.group(group).subscribe(m => received.push(m));

    await destroyAndReconnect();

    await sendWithRetry(() => stream.publish({ status: 'recovered' }));

    await waitFor(() => expect(received).toContainEqual({ status: 'recovered' }), { timeout: 10000 });
});

it('conn_queue_inflight_redelivered', async () => {
    const qName = `reconnect-inflight-${randomUUID()}`;
    const q = await createQueue(qName, { visibilityTimeoutMs: 2000 });

    // Push a message BEFORE subscribing
    await q.push({ important: true });

    const received: any[] = [];
    let firstDelivery = true;

    await q.subscribe(async (msg) => {
        received.push(msg);
        if (firstDelivery) {
            firstDelivery = false;
            // Kill connection BEFORE acking — message is in-flight
            (nexo as any).conn.dropConnection();
            // Throw to prevent ack (loop will catch ConnectionClosedError anyway)
            throw new Error('crash before ack');
        }
        // Second delivery: process normally (auto-ack)
    });

    // Wait for redelivery: visibility timeout expires → message becomes Ready → redelivered
    await waitFor(
        () => expect(received.length).toBeGreaterThanOrEqual(2),
        { timeout: 10000 }
    );

    expect(received[0]).toEqual({ important: true });
    expect(received[1]).toEqual({ important: true });
});

it('conn_queue_push_during_disconnect', async () => {
    const qName = `reconnect-push-err-${randomUUID()}`;
    const q = await createQueue(qName);

    (nexo as any).conn.dropConnection();
    await waitFor(() => expect((nexo as any).conn.isConnected).toBe(false));

    // push() while disconnected must throw, not hang or cause unhandled rejection
    await expect(q.push({ test: true })).rejects.toThrow();

    // Wait for reconnect, then verify push works again
    await waitFor(() => expect((nexo as any).conn.isConnected).toBe(true), { timeout: 5000 });
    await sendWithRetry(() => q.push({ test: 'after-reconnect' }));
});

it('conn_queue_double_crash', async () => {
    const qName = `reconnect-double-${randomUUID()}`;
    const q = await createQueue(qName);
    const received: any[] = [];

    await q.subscribe(msg => received.push(msg));

    // First crash + reconnect
    await destroyAndReconnect();

    // Second crash + reconnect (back-to-back)
    await destroyAndReconnect();

    // Push a single message
    await sendWithRetry(() => q.push({ value: 'once' }));

    // Should receive exactly once (no duplicate loops)
    await waitFor(() => expect(received).toContainEqual({ value: 'once' }));

    // Small wait to check no duplicates arrive
    await new Promise(r => setTimeout(r, 500));
    const matchCount = received.filter(m => m.value === 'once').length;
    expect(matchCount).toBe(1);
});

it('conn_queue_stop_during_disconnect', async () => {
    const qName = `reconnect-stop-${randomUUID()}`;
    const q = await createQueue(qName);
    const received: any[] = [];

    const sub = await q.subscribe(msg => received.push(msg));

    // Kill connection
    (nexo as any).conn.dropConnection();
    await waitFor(() => expect((nexo as any).conn.isConnected).toBe(false));

    // Stop consumer WHILE disconnected
    await sub.stop();

    // Wait for reconnect
    await waitFor(() => expect((nexo as any).conn.isConnected).toBe(true), { timeout: 5000 });

    // Push a message — consumer should NOT pick it up (it was stopped)
    await sendWithRetry(() => q.push({ shouldNotArrive: true }));

    // Wait a reasonable time and verify nothing was received
    await new Promise(r => setTimeout(r, 1000));
    expect(received).toEqual([]);
});

it('conn_pubsub_topics_before_after_crash', async () => {
    const topicBefore = `reconnect-ps-before-${randomUUID()}`;
    const topicAfter = `reconnect-ps-after-${randomUUID()}`;
    const receivedBefore: string[] = [];
    const receivedAfter: string[] = [];

    // Subscribe to first topic before crash
    await nexo.pubsub.topic(topicBefore).subscribe(m => receivedBefore.push(m));

    await destroyAndReconnect();

    // Subscribe to second topic after crash
    await nexo.pubsub.topic(topicAfter).subscribe(m => receivedAfter.push(m));

    // Publish to both
    await sendWithRetry(() => nexo.pubsub.topic(topicBefore).publish('msg-before'));
    await nexo.pubsub.topic(topicAfter).publish('msg-after');

    await waitFor(() => expect(receivedBefore).toContain('msg-before'));
    await waitFor(() => expect(receivedAfter).toContain('msg-after'));
});

it('conn_stream_inflight_redelivered', async () => {
    const streamName = `reconnect-stream-inflight-${randomUUID()}`;
    const group = `g-inflight-${randomUUID()}`;
    const stream = await createStream(streamName);

    // Publish a message BEFORE subscribing
    await stream.publish({ important: true });

    const received: any[] = [];
    let firstDelivery = true;

    await stream.group(group).subscribe(async (msg) => {
        received.push(msg);
        if (firstDelivery) {
            firstDelivery = false;
            // Kill connection BEFORE acking — message is in-flight
            (nexo as any).conn.dropConnection();
            // Throw to prevent ack (loop will catch error and retry)
            throw new Error('crash before ack');
        }
        // Second delivery: process normally (auto-ack)
    });

    // Wait for redelivery: ack_wait expires → message redelivered after reconnect
    await waitFor(
        () => expect(received.length).toBeGreaterThanOrEqual(2),
        { timeout: 30000 }
    );

    expect(received[0]).toEqual({ important: true });
    expect(received[1]).toEqual({ important: true });
});

it('conn_stream_same_key_serial', async () => {
    const streamName = `key-order-tcp-${randomUUID()}`;
    const group = `g-key-order-${randomUUID()}`;
    const stream = await createStream(streamName);

    // Publish 3 messages with same key
    await stream.publish({ n: 1 }, { key: 'order-key' });
    await stream.publish({ n: 2 }, { key: 'order-key' });
    await stream.publish({ n: 3 }, { key: 'order-key' });

    const received: number[] = [];
    let inFlight = false;

    const sub = await stream.group(group).subscribe(async (data: any) => {
        // If key ordering works, we should never have concurrent same-key processing
        if (inFlight) throw new Error('Concurrent same-key delivery detected');
        inFlight = true;
        received.push(data.n);
        inFlight = false;
    }, { batchSize: 1, concurrency: 1 });

    await waitFor(() => expect(received.length).toBe(3), { timeout: 10000 });

    // Messages should be in order (same key = serial)
    expect(received).toEqual([1, 2, 3]);

    await sub.stop();
});

it('conn_disconnect_while_reconnecting', async () => {
    const client = await NexoClient.connect();
    const name = `offline-disconnect-${randomUUID()}`;
    await client.queue.create(name);
    await client.stream.create(name);
    const subscriptions = [
        await client.pubsub.topic(name).subscribe(() => undefined),
        await (await client.queue.get(name)).subscribe(() => undefined),
        await (await client.stream.get(name)).group('g').subscribe(() => undefined),
    ];

    (client as any).conn.dropConnection();
    await waitFor(() => expect((client as any).conn.isConnected).toBe(false));
    client.disconnect();
    await Promise.all(subscriptions.map(sub => sub.closed));

    expect(subscriptions.map(sub => sub.active)).toEqual([false, false, false]);
    expect(subscriptions.map(sub => sub.error)).toEqual([null, null, null]);
    await nexo.queue.delete(name);
    await nexo.stream.delete(name);
});

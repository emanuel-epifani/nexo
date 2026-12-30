import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { NexoClient } from '../../../src/client';

import { Subscription } from '../../../src/subscription';

import { DEFAULT_CONFIG } from '../../../src/config';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

it('pubsub_async_callbacks', async () => {
    const topic = `async-cb-${randomUUID()}`;
    const received: any[] = [];

    const sub = await nexo.pubsub.topic(topic).subscribe(async (data) => {
        await new Promise(r => setTimeout(r, 10));
        received.push(data);
    });

    await nexo.pubsub.topic(topic).publish({ msg: 'hello' });
    await waitFor(() => expect(received.length).toBe(1));
    expect(received[0].msg).toBe('hello');

    await sub.stop();
});

it('pubsub_slow_callback_no_block', async () => {
    const pubsubTopic = `slow-cb-${randomUUID()}`;
    const storeKey = `store-key-${randomUUID()}`;
    let callbackStarted = false;

    const sub = await nexo.pubsub.topic(pubsubTopic).subscribe(async () => {
        callbackStarted = true;
        await new Promise(r => setTimeout(r, 500));
    });

    await nexo.pubsub.topic(pubsubTopic).publish({ msg: 'trigger' });
    await waitFor(() => expect(callbackStarted).toBe(true));

    const t0 = Date.now();
    await nexo.store.map.set(storeKey, 'value');
    const elapsed = Date.now() - t0;

    expect(elapsed).toBeLessThan(300);
    await sub.stop();
});

it('pubsub_parallel_subscriptions', async () => {
    const topicA = `par-a-${randomUUID()}`;
    const topicB = `par-b-${randomUUID()}`;
    const order: string[] = [];

    const subA = await nexo.pubsub.topic(topicA).subscribe(async () => {
        await new Promise(r => setTimeout(r, 100));
        order.push('a');
    });
    const subB = await nexo.pubsub.topic(topicB).subscribe(async () => {
        order.push('b');
    });

    await nexo.pubsub.topic(topicA).publish({ msg: 'x' });
    await nexo.pubsub.topic(topicB).publish({ msg: 'y' });

    await waitFor(() => expect(order.length).toBe(2));
    expect(order).toEqual(['b', 'a']);

    await subA.stop();
    await subB.stop();
});

it('pubsub_subscription_stop', async () => {
    const topic = `unsub-stop-${randomUUID()}`;

    const received: any[] = [];
    const sub = await nexo.pubsub.topic(topic).subscribe((data) => received.push(data));

    await nexo.pubsub.topic(topic).publish({ msg: 'before' });
    await waitFor(() => expect(received.length).toBe(1));

    await sub.stop();

    await nexo.pubsub.topic(topic).publish({ msg: 'after' });
    await new Promise(r => setTimeout(r, 300));
    expect(received.length).toBe(1);
});

it('pubsub_same_pattern_local', async () => {
    const baseId = randomUUID();
    const pattern = `local-${baseId}/+`;
    const topic = nexo.pubsub.topic(`local-${baseId}/value`);
    const receivedA: string[] = [];
    const receivedB: string[] = [];
    const concreteTopics: string[] = [];

    const subA = await nexo.pubsub.pattern<string>(pattern).subscribe(data => receivedA.push(data));
    const subB = await nexo.pubsub.pattern<string>(pattern).subscribe((data, meta) => {
        receivedB.push(data);
        concreteTopics.push(meta.topic);
    });
    expect(subA.active).toBe(true);
    expect(subB.active).toBe(true);

    await topic.publish('both');
    await waitFor(() => {
        expect(receivedA).toEqual(['both']);
        expect(receivedB).toEqual(['both']);
        expect(concreteTopics).toEqual([topic.name]);
    });

    await subA.stop();
    await subA.stop();
    await subA.closed;
    expect(subA.active).toBe(false);
    expect(subB.active).toBe(true);

    await topic.publish('only-b');
    await waitFor(() => expect(receivedB).toEqual(['both', 'only-b']));
    expect(receivedA).toEqual(['both']);

    await subB.stop();
    await subB.closed;
});

it('pubsub_slow_callback_loses_oldest_messages', async () => {
    const topic = nexo.pubsub.topic<number>(`slow-callback-${randomUUID()}`);
    const capacity = DEFAULT_CONFIG.pubsub.listenerQueueCapacity;
    const total = capacity + 100;
    let release!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const slow: number[] = [];
    const fast: number[] = [];
    const slowSub = await topic.subscribe(async (i) => {
        slow.push(i);
        await held;
    });
    const fastSub = await topic.subscribe(i => fast.push(i));

    await Promise.all(Array.from({ length: total }, (_, i) => topic.publish(i)));
    await waitFor(() => expect(fast.length).toBe(total));
    release();

    // The first one was already running.
    const newest = Array.from({ length: capacity }, (_, i) => total - capacity + i);
    await waitFor(() => expect(slow).toEqual([0, ...newest]));
    await topic.publish(total);
    await waitFor(() => expect(slow.at(-1)).toBe(total));
    expect(slowSub.error).toBeNull();
    await Promise.all([slowSub.stop(), fastSub.stop()]);
});

it('pubsub_disconnect_cleanup', async () => {
    const topic = `disconnect-cleanup-${randomUUID()}`;

    const tempClient = await NexoClient.connect();
    await tempClient.pubsub.topic(topic).subscribe(() => { });
    await new Promise(r => setTimeout(r, 100));

    // Disconnect temp client — server should clean up its subscription
    await tempClient.disconnect();
    await new Promise(r => setTimeout(r, 300));

    // A new subscriber should still receive messages normally
    const received: any[] = [];
    const sub = await nexo.pubsub.topic(topic).subscribe((d) => received.push(d));
    await nexo.pubsub.topic(topic).publish({ msg: 'after-disconnect' });

    await waitFor(() => expect(received.length).toBe(1));
    expect(received[0].msg).toBe('after-disconnect');

    await sub.stop();
});

it('pubsub_burst_reaches_fast_callback', async () => {
    const topic = `burst-${randomUUID()}`;
    const TOTAL = 8000;
    const client = await NexoClient.connect();
    const received: number[] = [];
    await client.pubsub.topic<number>(topic).subscribe(async i => { received.push(i); });

    const socket = (client as any).conn.socket;
    socket.pause();
    await Promise.all(Array.from({ length: TOTAL }, (_, i) => nexo.pubsub.topic(topic).publish(i)));
    socket.resume();

    await waitFor(() => expect(received.at(-1)).toBe(TOTAL - 1));
    expect(received.length).toBe(TOTAL);
    await client.disconnect();
});

it('pubsub_stalled_client_stays_subscribed', async () => {
    const id = randomUUID();
    const TOTAL = 16_000;
    const payload = 'x'.repeat(4096);
    const stalled = await NexoClient.connect();
    const received: number[] = [];
    const quiet: string[] = [];
    const fast: number[] = [];
    await stalled.pubsub.topic(`busy-${id}`).subscribe(({ i }) => received.push(i));
    await stalled.pubsub.topic(`quiet-${id}`).subscribe(data => quiet.push(data));
    const fastSub = await nexo.pubsub.topic(`busy-${id}`).subscribe(({ i }) => fast.push(i));

    const socket = (stalled as any).conn.socket;
    socket.pause();
    for (let i = 0; i < TOTAL; i += 500) {
        await Promise.all(Array.from({ length: 500 }, (_, k) => nexo.pubsub.topic(`busy-${id}`).publish({ i: i + k, payload })));
    }
    await waitFor(() => expect(fast.length).toBe(TOTAL));
    socket.resume();

    await waitFor(() => expect(received.at(-1)).toBe(TOTAL - 1), { timeout: 5000 });
    expect(received.length).toBeLessThan(TOTAL);
    expect(received).toEqual([...received].sort((a, b) => a - b));

    await nexo.pubsub.topic(`quiet-${id}`).publish('still here');
    await waitFor(() => expect(quiet).toEqual(['still here']));
    await fastSub.stop();
    await stalled.disconnect();
});

it('pubsub_callback_awaits_own_stop', async () => {
    const client = await NexoClient.connect();
    const topic = client.pubsub.topic<string>(`review-self-stop-${randomUUID()}`);
    let subscription!: Subscription;
    let stopPromise!: Promise<void>;
    let markEntered!: () => void;
    const entered = new Promise<void>((resolve) => {
        markEntered = resolve;
    });
    try {
        subscription = await topic.subscribe(async () => {
            markEntered();
            stopPromise = subscription.stop();
            await stopPromise;
        });
        await topic.publish('message');
        await entered;
        const completed = await Promise.race([
            stopPromise.then(() => true),
            new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 200)),
        ]);
        expect(completed).toBe(true);
    } finally {
        client.disconnect();
    }
});

it('pubsub_disconnect_closes_subscriptions', async () => {
    const client = await NexoClient.connect();
    const subscription = await client.pubsub
        .topic(`review-disconnect-${randomUUID()}`)
        .subscribe(() => undefined);
    client.disconnect();
    const closed = await Promise.race([
        subscription.closed.then(() => true),
        new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 200)),
    ]);
    const active = subscription.active;
    await subscription.stop().catch(() => undefined);
    expect(active).toBe(false);
    expect(closed).toBe(true);
});

it('pubsub_stop_while_disconnected', async () => {
    const client = await NexoClient.connect();
    const subscription = await client.pubsub
        .topic(`review-stop-disconnected-${randomUUID()}`)
        .subscribe(() => undefined);
    const connection = (client as any).conn;
    connection.dropConnection();
    await waitFor(() => expect(connection.isConnected).toBe(false));
    let stopError: unknown;
    try {
        await subscription.stop();
    } catch (error) {
        stopError = error;
    } finally {
        client.disconnect();
    }
    expect(stopError).toBeUndefined();
});

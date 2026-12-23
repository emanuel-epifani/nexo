import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { NexoClient } from '../../../src/client';

import { Subscription } from '../../../src/subscription';

import { SlowConsumerError } from '../../../src/errors';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

// @scenario pubsub_async_callbacks
it('should support async callbacks', async () => {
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

// @scenario pubsub_slow_callback_no_block
it('should not block other operations when callback is slow', async () => {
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

// @scenario pubsub_parallel_subscriptions
it('should run parallel subscriptions independently', async () => {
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

// @scenario pubsub_subscription_stop
it('should stop delivery after subscription stop', async () => {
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

// @scenario pubsub_same_pattern_local
it('should isolate two local listeners on the same pattern', async () => {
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

// @scenario pubsub_local_overflow
it('should stop only the overflowing local listener', async () => {
    const topic = nexo.pubsub.topic<string>(`overflow-${randomUUID()}`);
    let release!: () => void;
    let markStarted!: () => void;
    const blocker = new Promise<void>(resolve => { release = resolve; });
    const started = new Promise<void>(resolve => { markStarted = resolve; });
    const sub = await topic.subscribe(async () => {
        markStarted();
        await blocker;
    }, { queueCapacity: 1 });

    await topic.publish('one');
    await started;
    await topic.publish('two');
    await topic.publish('three');

    await waitFor(() => expect(sub.active).toBe(false));
    expect(sub.error).toBeInstanceOf(SlowConsumerError);
    release();
    await sub.closed;
});

// @scenario pubsub_disconnect_cleanup
it('should clean up subscriber on disconnect without breaking topic', async () => {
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

// @scenario pubsub_slow_consumer_disconnect
it('should not affect other subscribers when one is disconnected by server (slow consumer)', async () => {
    const topic = `slow-consumer-${randomUUID()}`;

    // Fast subscriber on shared client
    const fastReceived: any[] = [];
    const fastSub = await nexo.pubsub.topic(topic).subscribe((d) => fastReceived.push(d));

    // "Slow" subscriber on a separate client — server will disconnect it
    const slowClient = await NexoClient.connect();
    const slowReceived: any[] = [];
    const slowSub = await slowClient.pubsub.topic(topic).subscribe((d) => slowReceived.push(d));

    // Publish a message — both should receive
    await nexo.pubsub.topic(topic).publish({ msg: 'first' });
    await waitFor(() => expect(fastReceived.length).toBe(1));
    await waitFor(() => expect(slowReceived.length).toBe(1));

    // Simulate server-initiated disconnect (as would happen for slow consumer)
    (slowClient as any).conn.dropConnection();
    await waitFor(() => expect((slowClient as any).conn.isConnected).toBe(false), { timeout: 3000 });

    // Fast subscriber should still receive messages
    await nexo.pubsub.topic(topic).publish({ msg: 'second' });
    await waitFor(() => expect(fastReceived.length).toBe(2));
    expect(fastReceived[1].msg).toBe('second');

    // Slow client should auto-reconnect and resubscribe
    await waitFor(() => expect((slowClient as any).conn.isConnected).toBe(true), { timeout: 5000 });
    await new Promise(r => setTimeout(r, 500)); // allow resubscribe

    await nexo.pubsub.topic(topic).publish({ msg: 'after-reconnect' });
    await waitFor(() => expect(slowReceived.some(r => r.msg === 'after-reconnect')).toBe(true), { timeout: 5000 });

    await fastSub.stop();
    await slowSub.stop();
    await slowClient.disconnect();
});

// @scenario pubsub_callback_awaits_own_stop
it('allows a callback to await its own subscription stop', async () => {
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

// @scenario pubsub_disconnect_closes_subscriptions
it('closes active subscriptions on explicit client disconnect', async () => {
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

// @scenario pubsub_stop_while_disconnected
it('stops the final listener cleanly while the socket is disconnected', async () => {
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

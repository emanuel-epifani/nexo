import { it, expect } from 'vitest';
import { NexoClient } from '../../../src';

import { nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

import { getStream, publish, subscribe, subscribeWithLimits, seek, clientA } from './helpers';

it('stream_stop_quickly', async () => {
    const name = `stream-fast-stop-${randomUUID()}`;
    await nexo.stream.create(name);

    const sub = await subscribe(clientA, name, 'fast-stop-group', () => { });

    const start = Date.now();
    await sub.stop();
    const elapsed = Date.now() - start;

    expect(elapsed).toBeLessThan(2000);
});

it('stream_stop_during_callback', async () => {
    const name = `stream-stop-processing-${randomUUID()}`;
    const group = 'stop-processing-group';
    await nexo.stream.create(name);

    let callbackCount = 0;
    let signalStarted!: () => void;
    let releaseCallback!: () => void;
    const started = new Promise<void>(resolve => { signalStarted = resolve; });
    const released = new Promise<void>(resolve => { releaseCallback = resolve; });
    const sub = await subscribe(clientA, name, group, async () => {
        callbackCount++;
        signalStarted();
        await released;
    });

    await publish(name, { id: 1 });
    await started;

    let stopCompleted = false;
    const stopping = sub.stop().then(() => { stopCompleted = true; });
    await new Promise(resolve => setTimeout(resolve, 100));
    expect(stopCompleted).toBe(false);

    releaseCallback();
    await stopping;

    const redelivered: any[] = [];
    const resumed = await subscribe(clientA, name, group, data => redelivered.push(data));
    await new Promise(resolve => setTimeout(resolve, 200));
    await resumed.stop();

    expect(callbackCount).toBe(1);
    expect(redelivered).toEqual([]);
    await nexo.stream.delete(name);
});

it('stream_stop_callback_timeout', async () => {
    const name = `stream-stop-timeout-${randomUUID()}`;
    await nexo.stream.create(name);

    let signalStarted!: () => void;
    let releaseCallback!: () => void;
    const started = new Promise<void>(resolve => { signalStarted = resolve; });
    const released = new Promise<void>(resolve => { releaseCallback = resolve; });
    const sub = await subscribeWithLimits(clientA, name, 'stop-timeout-group', async () => {
        signalStarted();
        await released;
    }, { stopTimeoutMs: 100 });

    await publish(name, { id: 1 });
    await started;

    await expect(sub.stop()).rejects.toThrow('stop timed out');
    releaseCallback();
    await new Promise(resolve => setTimeout(resolve, 100));
    await nexo.stream.delete(name);
});

it('stream_stop_ack_failure', async () => {
    const name = `stream-stop-ack-failure-${randomUUID()}`;
    const group = 'stop-ack-failure-group';
    await nexo.stream.create(name);
    const stream = await getStream(nexo, name);

    let signalStarted!: () => void;
    let releaseCallback!: () => void;
    const started = new Promise<void>(resolve => { signalStarted = resolve; });
    const released = new Promise<void>(resolve => { releaseCallback = resolve; });
    // One buffered message: no fetch is in flight to notice the seek first.
    const sub = await subscribeWithLimits(clientA, name, group, async () => {
        signalStarted();
        await released;
    }, { maxBufferedMessages: 1 });

    await stream.publish({ id: 1 });
    await started;
    await stream.group(group).seek('beginning');

    const stopping = sub.stop();
    releaseCallback();
    await expect(stopping).rejects.toThrow('epoch is fenced');
    await nexo.stream.delete(name);
});

it('stream_active_ack_failure', async () => {
    const name = `stream-active-ack-failure-${randomUUID()}`;
    const group = 'active-ack-failure-group';
    await nexo.stream.create(name);
    const stream = await getStream(nexo, name);

    let attempts = 0;
    let signalFirstStarted!: () => void;
    let releaseFirst!: () => void;
    const firstStarted = new Promise<void>(resolve => { signalFirstStarted = resolve; });
    const firstReleased = new Promise<void>(resolve => { releaseFirst = resolve; });
    const sub = await subscribe(clientA, name, group, async () => {
        attempts++;
        if (attempts === 1) {
            signalFirstStarted();
            await firstReleased;
        }
    });

    await stream.publish({ id: 1 });
    await firstStarted;
    await stream.group(group).seek('beginning');
    releaseFirst();

    await waitFor(() => expect(attempts).toBe(2), { timeout: 5000 });
    await sub.stop();
    await nexo.stream.delete(name);
});

it('stream_stop_during_long_poll', async () => {
    const name = `stream-stop-idle-${randomUUID()}`;
    await nexo.stream.create(name);

    const sub = await subscribe(clientA, name, 'idle-stop-group', () => { });

    // Let the consumer enter long-poll (no messages published)
    await new Promise(r => setTimeout(r, 200));

    const start = Date.now();
    await sub.stop();
    const elapsed = Date.now() - start;

    // Should stop in under 2s, not wait for the full 20s long-poll
    expect(elapsed).toBeLessThan(2000);
});

it('stream_no_delivery_after_stop', async () => {
    const name = `stream-stop-nodeliver-${randomUUID()}`;
    await nexo.stream.create(name);

    const received: any[] = [];
    const sub = await subscribe(clientA, name, 'nodeliver-group', (d) => received.push(d));

    await publish(name, { id: 1 });
    await waitFor(() => expect(received.length).toBe(1));

    await sub.stop();

    // Publish after stop — should not be received
    await publish(name, { id: 2 });
    await new Promise(r => setTimeout(r, 500));

    expect(received.length).toBe(1);
});

it('stream_stop_mid_batch', async () => {
    const name = `stream-stop-midbatch-${randomUUID()}`;
    const group = 'stop-midbatch-group';
    await nexo.stream.create(name);

    for (let i = 0; i < 5; i++) await publish(name, { i }, { key: 'user-A' });

    const receivedA: number[] = [];
    let releaseThird!: () => void;
    let signalThird!: () => void;
    const heldThird = new Promise<void>(r => { releaseThird = r; });
    const startedThird = new Promise<void>(r => { signalThird = r; });
    const subA = await subscribe(clientA, name, group, async (d: any) => {
        receivedA.push(d.i);
        if (d.i === 2) {
            signalThird();
            await heldThird;
        }
    });
    await startedThird;

    const stopping = subA.stop();
    releaseThird();
    await stopping;
    expect(receivedA).toEqual([0, 1, 2]);

    const receivedB: number[] = [];
    const subB = await subscribe(clientA, name, group, async (d: any) => {
        receivedB.push(d.i);
    });
    await waitFor(() => expect(receivedB).toEqual([3, 4]), { timeout: 5000 });
    await subB.stop();
    await nexo.stream.delete(name);
});

it('stream_disconnect_closes_subscriptions', async () => {
    const client = await NexoClient.connect();
    const name = `stream-disconnect-${randomUUID()}`;
    await client.stream.create(name);
    const sub = await (await client.stream.get(name)).group('g').subscribe(() => undefined);

    client.disconnect();
    await sub.closed;

    expect(sub.active).toBe(false);
    expect(sub.error).toBeNull();
    await nexo.stream.delete(name);
});

import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { NexoClient } from '../../../src/client';

import { Subscription } from '../../../src/subscription';

import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

// @scenario pubsub_clear_retained
it('should clear retained messages', async () => {
    const topic = `clear-retained-${randomUUID()}`;

    // Publish retained value
    await nexo.pubsub.topic<string>(topic).publish('dark', { retain: true });

    // First subscriber receives retained
    const received: string[] = [];
    const firstSub = await nexo.pubsub.topic<string>(topic).subscribe((data) => received.push(data));
    await waitFor(() => expect(received.length).toBe(1));
    expect(received[0]).toBe('dark');

    // Clear retained
    await nexo.pubsub.topic<string>(topic).clearRetained();

    // Stop and resubscribe - should not receive retained
    await firstSub.stop();
    const afterClear: string[] = [];
    const secondSub = await nexo.pubsub.topic<string>(topic).subscribe((data) => afterClear.push(data));
    await new Promise(r => setTimeout(r, 200));
    expect(afterClear).toEqual([]);
    await secondSub.stop();
});

// @scenario pubsub_clear_no_spurious_delivery
it('should not deliver a spurious message to current subscribers on clearRetained', async () => {
    const topic = `clear-spurious-${randomUUID()}`;

    await nexo.pubsub.topic<string>(topic).publish('dark', { retain: true });

    const received: string[] = [];
    const sub = await nexo.pubsub.topic<string>(topic).subscribe((data) => received.push(data));
    await waitFor(() => expect(received.length).toBe(1));
    expect(received[0]).toBe('dark');

    // Clear retained while the subscriber is still active.
    await nexo.pubsub.topic<string>(topic).clearRetained();

    // The active subscriber must NOT receive a spurious empty message.
    await new Promise(r => setTimeout(r, 300));
    expect(received.length).toBe(1);

    await sub.stop();
    await nexo.pubsub.topic(topic).clearRetained();
});

// @scenario pubsub_reject_invalid_ttl
it('should reject invalid ttl values', async () => {
    const topic = `ttl-invalid-${randomUUID()}`;

    // Negative ttl
    await expect(nexo.pubsub.topic(topic).publish('x', { ttl: -1 }))
        .rejects.toThrow(/Invalid ttl/);

    // Non-integer ttl
    await expect(nexo.pubsub.topic(topic).publish('x', { ttl: 1.5 }))
        .rejects.toThrow(/Invalid ttl/);

    // Out of u32 range
    await expect(nexo.pubsub.topic(topic).publish('x', { ttl: 0xFFFFFFFF + 1 }))
        .rejects.toThrow();
});

// @scenario pubsub_retained_new_subscriber
it('should deliver retained message to new subscriber', async () => {
    const topic = `retained-new-${randomUUID()}`;

    await nexo.pubsub.topic<string>(topic).publish('retained-value', { retain: true });

    const received: string[] = [];
    const sub = await nexo.pubsub.topic<string>(topic).subscribe((data) => received.push(data));
    await waitFor(() => expect(received.length).toBe(1));
    expect(received[0]).toBe('retained-value');

    await sub.stop();
    await nexo.pubsub.topic(topic).clearRetained();
});

// @scenario pubsub_retained_overwrite
it('should overwrite retained message on second publish', async () => {
    const topic = `retained-overwrite-${randomUUID()}`;

    await nexo.pubsub.topic<string>(topic).publish('first', { retain: true });
    await nexo.pubsub.topic<string>(topic).publish('second', { retain: true });

    const received: string[] = [];
    const sub = await nexo.pubsub.topic<string>(topic).subscribe((data) => received.push(data));
    await waitFor(() => expect(received.length).toBe(1));
    expect(received[0]).toBe('second');

    await sub.stop();
    await nexo.pubsub.topic(topic).clearRetained();
});

// @scenario pubsub_retained_ttl_expiry
it('should not deliver retained message after TTL expiry', async () => {
    const topic = `retained-ttl-${randomUUID()}`;

    await nexo.pubsub.topic<string>(topic).publish('temp-retained', { retain: true, ttl: 1 });

    // Wait for TTL to expire
    await new Promise(r => setTimeout(r, 1200));

    const received: string[] = [];
    const sub = await nexo.pubsub.topic<string>(topic).subscribe((data) => received.push(data));
    await new Promise(r => setTimeout(r, 300));
    expect(received).toEqual([]);

    await sub.stop();
});

// @scenario pubsub_retained_wildcard_plus
it('should deliver retained messages to wildcard + subscriber', async () => {
    const baseId = randomUUID();

    await nexo.pubsub.topic(`ret-plus-${baseId}/x`).publish('val-x', { retain: true });
    await nexo.pubsub.topic(`ret-plus-${baseId}/y`).publish('val-y', { retain: true });

    const received: string[] = [];
    const sub = await nexo.pubsub.pattern<string>(`ret-plus-${baseId}/+`).subscribe((d) => received.push(d));

    await waitFor(() => expect(received.length).toBe(2));
    expect(received.sort()).toEqual(['val-x', 'val-y']);

    await sub.stop();
    await nexo.pubsub.topic(`ret-plus-${baseId}/x`).clearRetained();
    await nexo.pubsub.topic(`ret-plus-${baseId}/y`).clearRetained();
});

// @scenario pubsub_retained_wildcard_hash
it('should deliver retained messages to wildcard # subscriber', async () => {
    const baseId = randomUUID();

    await nexo.pubsub.topic(`ret-hash-${baseId}/a/b/c`).publish('deep', { retain: true });

    const received: string[] = [];
    const sub = await nexo.pubsub.pattern<string>(`ret-hash-${baseId}/#`).subscribe((d) => received.push(d));

    await waitFor(() => expect(received.length).toBe(1));
    expect(received[0]).toBe('deep');

    await sub.stop();
    await nexo.pubsub.topic(`ret-hash-${baseId}/a/b/c`).clearRetained();
});

// @scenario pubsub_retained_replay_once_per_subscription
it('delivers one retained replay to each overlapping subscription', async () => {
    const client = await NexoClient.connect();
    const base = `review-overlap-${randomUUID()}`;
    const topic = client.pubsub.topic<string>(`${base}/value`);
    const first: string[] = [];
    const second: string[] = [];
    let firstSub: Subscription | undefined;
    let secondSub: Subscription | undefined;
    try {
        await topic.publish('retained', { retain: true });
        firstSub = await client.pubsub
            .pattern<string>(`${base}/#`)
            .subscribe((value) => first.push(value));
        await waitFor(() => expect(first.length).toBe(1));
        secondSub = await client.pubsub
            .pattern<string>(`${base}/+`)
            .subscribe((value) => second.push(value));
        await waitFor(() => expect(second.length).toBeGreaterThanOrEqual(1));
        await new Promise((resolve) => setTimeout(resolve, 200));
        expect(first).toEqual(['retained']);
        expect(second).toEqual(['retained']);
    } finally {
        await secondSub?.stop().catch(() => undefined);
        await firstSub?.stop().catch(() => undefined);
        await topic.clearRetained().catch(() => undefined);
        client.disconnect();
    }
});

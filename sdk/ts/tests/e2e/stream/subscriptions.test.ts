import { it, expect } from 'vitest';
import { NexoClient } from '../../../src/client';
import { nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';
import { ResourceNotFoundError } from '../../../src/errors';

import { getStream, publish, subscribe, seek, clientA } from './helpers';

it('stream_happy_path', async () => {
    const name = `stream-basic-${randomUUID()}`;
    await nexo.stream.create(name);

    const received: any[] = [];
    const sub = await subscribe(clientA, name, 'g1', (data) => received.push(data));

    await publish(name, { id: 1 });
    await publish(name, { id: 2 });

    await waitFor(() => expect(received.length).toBe(2));
    await sub.stop();
});

it('stream_subscribe_nonexistent', async () => {
    const name = `stream-missing-${randomUUID()}`;
    await expect(
        subscribe(clientA, name, 'missing-group', () => {
        })
    ).rejects.toBeInstanceOf(ResourceNotFoundError);
});

it('stream_consumer_disconnect', async () => {
    const tempClientA = await NexoClient.connect();
    const tempClientB = await NexoClient.connect();

    const name = `stream-disconnect-${randomUUID()}`;
    const group = 'group_disconnect';
    await nexo.stream.create(name);

    const producer = await getStream(nexo, name);
    const allReceivedIds = new Set<number>();
    const track = (d: any) => allReceivedIds.add(d.i);

    // 1. Start A & B 
    const subA = await subscribe(tempClientA, name, group, track);
    const subB = await subscribe(tempClientB, name, group, track);

    // 2. Warm up (0-19)
    for (let i = 0; i < 20; i++) await producer.publish({ i });
    await waitFor(() => expect(allReceivedIds.size).toBe(20));

    // 3. Disconnect Client A
    await tempClientA.disconnect();

    // 4. Wait for group rebalance (B picks up A's partition)
    await new Promise(r => setTimeout(r, 500));

    // 5. Publish more (20-59) — B should handle everything
    for (let i = 20; i < 60; i++) await producer.publish({ i });

    // 6. Verify
    await waitFor(() => {
        expect(allReceivedIds.size).toBe(60);
    }, { timeout: 10000 });

    for (let i = 0; i < 60; i++) {
        if (!allReceivedIds.has(i)) throw new Error(`Missing message index ${i}`);
    }

    await subB.stop();
    await tempClientB.disconnect();
});

it('stream_seek', async () => {
    const name = `stream-seek-${randomUUID()}`;
    const group = 'seek-group';
    await nexo.stream.create(name);

    // 1. Push 10 messages
    for (let i = 0; i < 10; i++) await publish(name, { i });

    // 2. Scenario: Group joins and skips to END
    await seek(clientA, name, group, 'end');

    const receivedEnd: any[] = [];
    const subEnd = await subscribe(clientA, name, group, (d) => receivedEnd.push(d));

    // 3. Publish #11, only #11 should be received
    await publish(name, { i: 10 });
    await waitFor(() => expect(receivedEnd.length).toBe(1));
    expect(receivedEnd[0].i).toBe(10);
    await subEnd.stop();

    // 4. Scenario: Seek back to BEGINNING
    await seek(clientA, name, group, 'beginning');

    const receivedStart: any[] = [];
    const subStart = await subscribe(clientA, name, group, (d) => receivedStart.push(d));

    // 5. Should receive ALL 11 messages
    await waitFor(() => expect(receivedStart.length).toBe(11));
    expect(receivedStart[0].i).toBe(0);
    expect(receivedStart[10].i).toBe(10);

    await subStart.stop();
});

it('stream_invalid_seek_target', async () => {
    const name = `stream-invalid-seek-${randomUUID()}`;
    await nexo.stream.create(name);
    const group = (await getStream(nexo, name)).group('group');
    await expect(group.seek('invalid' as any)).rejects.toThrow('Invalid seek target');
    await nexo.stream.delete(name);
});

it('stream_invalid_concurrency', async () => {
    const name = `stream-invalid-concurrency-${randomUUID()}`;
    await nexo.stream.create(name);
    const group = (await getStream(nexo, name)).group('group');
    for (const concurrency of [0, -1, 1.5, NaN, Infinity, 65537]) {
        await expect(group.subscribe(() => { }, { concurrency })).rejects.toThrow('concurrency must be an integer');
    }
    await nexo.stream.delete(name);
});

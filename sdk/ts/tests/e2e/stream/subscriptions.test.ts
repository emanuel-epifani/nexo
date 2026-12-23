import { it, expect } from 'vitest';
import { NexoClient } from '../../../src/client';
import { nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';
import { ResourceNotFoundError } from '../../../src/errors';

import { getStream, publish, subscribe, seek, clientA } from './helpers';

// @scenario stream_happy_path
it('should support Happy Path (Publish/Subscribe)', async () => {
    const name = `stream-basic-${randomUUID()}`;
    await nexo.stream.create(name);

    const received: any[] = [];
    const sub = await subscribe(clientA, name, 'g1', (data) => received.push(data));

    await publish(name, { id: 1 });
    await publish(name, { id: 2 });

    await waitFor(() => expect(received.length).toBe(2));
    await sub.stop();
});

// @scenario stream_subscribe_nonexistent
it('should fail subscribe when stream does not exist', async () => {
    const name = `stream-missing-${randomUUID()}`;
    await expect(
        subscribe(clientA, name, 'missing-group', () => {
        })
    ).rejects.toBeInstanceOf(ResourceNotFoundError);
});

// @scenario stream_consumer_disconnect
it('should handle consumer disconnect with zero data loss', async () => {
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

// @scenario stream_seek
it('should support Seek (Beginning/End)', async () => {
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

// @scenario stream_invalid_runtime_options
it('should reject invalid seek and subscription polling options', async () => {
    const name = `stream-invalid-options-${randomUUID()}`;
    await nexo.stream.create(name);
    const group = (await getStream(nexo, name)).group('group');
    await expect(group.seek('invalid' as any)).rejects.toThrow('Invalid seek target');
    await expect(group.subscribe(() => { }, { batchSize: 0 }))
        .rejects.toThrow('batchSize must be an integer between');
    await expect(group.subscribe(() => { }, { waitMs: 0 }))
        .rejects.toThrow('waitMs must be a positive integer');
    await expect(group.subscribe(() => { }, { stopTimeoutMs: 0 }))
        .rejects.toThrow('stopTimeoutMs must be a positive integer');
    await nexo.stream.delete(name);
});

// @scenario stream_invalid_executor_options
it('should reject invalid continuous-executor subscribe options before joining', async () => {
    const name = `stream-opt-validation-${randomUUID()}`;
    await nexo.stream.create(name);
    const group = (await getStream(nexo, name)).group('group');

    for (const v of [0, -1, 1.5, NaN, Infinity] as any[]) {
        await expect(group.subscribe(() => { }, { concurrency: v }))
            .rejects.toThrow('concurrency');
        await expect(group.subscribe(() => { }, { batchSize: v }))
            .rejects.toThrow('batchSize');
        await expect(group.subscribe(() => { }, { keyBatchSize: v }))
            .rejects.toThrow('keyBatchSize');
        await expect(group.subscribe(() => { }, { waitMs: v }))
            .rejects.toThrow('waitMs');
        await expect(group.subscribe(() => { }, { stopTimeoutMs: v }))
            .rejects.toThrow('stopTimeoutMs');
        await expect(group.subscribe(() => { }, { callbackTimeoutMs: v }))
            .rejects.toThrow('callbackTimeoutMs');
        await expect(group.subscribe(() => { }, { maxBufferedMessages: v }))
            .rejects.toThrow('maxBufferedMessages');
        await expect(group.subscribe(() => { }, { maxBufferedBytes: v }))
            .rejects.toThrow('maxBufferedBytes');
    }

    await expect(group.subscribe(() => { }, { waitMs: 0x80000000 }))
        .rejects.toThrow('waitMs');
    await expect(group.subscribe(() => { }, { stopTimeoutMs: 0x80000000 }))
        .rejects.toThrow('stopTimeoutMs');
    await expect(group.subscribe(() => { }, { callbackTimeoutMs: 0x80000000 }))
        .rejects.toThrow('callbackTimeoutMs');
    await expect(group.subscribe(() => { }, { concurrency: 65537 }))
        .rejects.toThrow('concurrency');
    await expect(group.subscribe(() => { }, { batchSize: 65537 }))
        .rejects.toThrow('batchSize');
    await expect(group.subscribe(() => { }, { keyBatchSize: 1025 }))
        .rejects.toThrow('keyBatchSize');
    await expect(group.subscribe(() => { }, { maxBufferedMessages: 131073 }))
        .rejects.toThrow('maxBufferedMessages');
    await expect(group.subscribe(() => { }, { maxBufferedBytes: 53 }))
        .rejects.toThrow('maxBufferedBytes');
    await expect(group.subscribe(() => { }, { maxBufferedBytes: 0x100000000 }))
        .rejects.toThrow('maxBufferedBytes');
    await nexo.stream.delete(name);
});

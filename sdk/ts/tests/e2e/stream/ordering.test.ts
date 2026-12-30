import { it, expect } from 'vitest';

import { nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

import { getStream, publishBatch, publish, subscribe, subscribeWithLimits, seek, clientA, clientB } from './helpers';

it('stream_ordering_concurrency_1', async () => {
    const name = `stream-order-${randomUUID()}`;
    await nexo.stream.create(name);

    const received: number[] = [];
    const sub = await subscribe(clientA, name, 'order-group', async (d: any) => {
        received.push(d.i);
    }, { concurrency: 1 });

    for (let i = 0; i < 30; i++) await publish(name, { i });

    await waitFor(() => expect(received.length).toBe(30), { timeout: 10000 });

    for (let i = 0; i < 30; i++) {
        expect(received[i]).toBe(i);
    }

    await sub.stop();
});

it('stream_parallel_concurrency', async () => {
    const name = `stream-concurrent-${randomUUID()}`;
    await nexo.stream.create(name);

    const CALLBACK_DELAY = 100;
    const COUNT = 20;
    const CONCURRENCY = 10;

    const received: number[] = [];
    let inFlight = 0;
    let maxInFlight = 0;

    const sub = await subscribeWithLimits(clientA, name, 'concurrent-group', async (d: any) => {
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        await new Promise(r => setTimeout(r, CALLBACK_DELAY));
        received.push(d.i);
        inFlight--;
    }, { batchSize: COUNT, concurrency: CONCURRENCY });

    for (let i = 0; i < COUNT; i++) await publish(name, { i });

    const start = Date.now();
    await waitFor(() => expect(received.length).toBe(COUNT), { timeout: 10000 });
    const elapsed = Date.now() - start;

    // All ids delivered (no loss/duplicates)
    const ids = new Set(received);
    expect(ids.size).toBe(COUNT);

    // Parallelism observed
    expect(maxInFlight).toBeGreaterThan(1);

    // Total time should be much less than fully sequential (COUNT * CALLBACK_DELAY = 2000ms)
    expect(elapsed).toBeLessThan(COUNT * CALLBACK_DELAY * 0.6);

    await sub.stop();
});

it('stream_incremental_ack', async () => {
    const name = `stream-incremental-ack-${randomUUID()}`;
    const group = 'incremental-ack-group';
    await nexo.stream.create(name);
    const stream = await getStream(nexo, name);
    await stream.publishBatch([
        { data: { id: 1 }, key: 'A' },
        { data: { id: 2 }, key: 'B' },
        { data: { id: 3 }, key: 'A' },
    ]);

    let signalFastFinished!: () => void;
    let signalSlowStarted!: () => void;
    let releaseSlow!: () => void;
    const fastFinished = new Promise<void>(resolve => { signalFastFinished = resolve; });
    const slowStarted = new Promise<void>(resolve => { signalSlowStarted = resolve; });
    const slowReleased = new Promise<void>(resolve => { releaseSlow = resolve; });

    const received: number[] = [];
    const first = await subscribeWithLimits(clientA, name, group, async (data: any) => {
        received.push(data.id);
        if (data.id === 1) {
            signalFastFinished();
            return;
        }
        if (data.id === 2) {
            signalSlowStarted();
            await slowReleased;
        }
    }, { batchSize: 2, concurrency: 2, maxBufferedMessages: 2 });

    await Promise.all([fastFinished, slowStarted]);

    const receivedBySecond: number[] = [];
    const second = await subscribeWithLimits(clientB, name, group, (data: any) => {
        receivedBySecond.push(data.id);
    }, { batchSize: 1 });

    await waitFor(
        () => expect([...received, ...receivedBySecond]).toContain(3),
        { timeout: 2000 },
    );
    releaseSlow();
    await first.stop();
    await second.stop();
    await nexo.stream.delete(name);
});

it('stream_blocked_prefix_refill', async () => {
    const name = `blocked-${randomUUID()}`;
    await nexo.stream.create(name);
    const ids: number[] = [];
    let release!: () => void;
    const gate = new Promise<void>(r => { release = r; });
    await publish(name, { i: 0 }, { key: 'A' });
    const slow = await subscribeWithLimits(clientA, name, 'g', async (d: any) => {
        ids.push(d.i);
        if (d.i === 0) await gate;
    }, { batchSize: 1, concurrency: 1, maxBufferedMessages: 1 });
    const fastIds: number[] = [];
    try {
        await waitFor(() => expect(ids).toEqual([0]), { timeout: 5000 });
        await publishBatch(name, Array.from({ length: 64 }, (_, i) => ({ data: { i: i + 1 }, key: 'A' })));
        await publish(name, { i: 65 }, { key: 'B' });
        const fast = await subscribeWithLimits(clientB, name, 'g', (d: any) => { fastIds.push(d.i); }, { batchSize: 8, concurrency: 2 });
        try {
            await waitFor(() => expect(fastIds).toEqual([65]), { timeout: 5000 });
        } finally {
            await fast.stop();
        }
        release();
        await waitFor(() => expect(ids).toEqual(Array.from({ length: 65 }, (_, i) => i)), { timeout: 5000 });
    } finally {
        release();
        await slow.stop();
    }
    expect(fastIds).toEqual([65]);
    await nexo.stream.delete(name);
});

it('stream_per_key_ordering', async () => {
    const name = `stream-perkey-order-${randomUUID()}`;
    const group = 'perkey-order-group';
    await nexo.stream.create(name);

    // Publish all messages BEFORE subscribing so the first fetch sees all 6
    // and per-key blocking is active immediately.
    // Interleaved: A0, B0, A1, no-key, B1, A2
    await publish(name, { i: 0 }, { key: 'user-A' });
    await publish(name, { i: 0 }, { key: 'user-B' });
    await publish(name, { i: 1 }, { key: 'user-A' });
    await publish(name, { i: 0 });
    await publish(name, { i: 1 }, { key: 'user-B' });
    await publish(name, { i: 2 }, { key: 'user-A' });

    // Track delivery order per key. Use a gate to hold ACKs until we verify
    // the first batch, preventing the server from unblocking the next message.
    const delivered: { key: string; i: number }[] = [];
    let firstBatchGate: () => void;
    const firstBatchReady = new Promise<void>(r => { firstBatchGate = r; });
    let releaseGate: () => void;
    const gateReleased = new Promise<void>(r => { releaseGate = r; });
    let count = 0;

    const sub = await subscribeWithLimits(clientA, name, group, async (d: any, meta: { key?: Uint8Array }) => {
        const key = meta.key ? Buffer.from(meta.key).toString('utf-8') : 'none';
        delivered.push({ key, i: d.i });
        count++;
        if (count === 3) firstBatchGate();
        // Block all callbacks so ACKs don't fire until we've verified
        await gateReleased;
    }, { batchSize: 10, concurrency: 10 });

    // Wait for first batch: A0, B0, no-key (3 messages — one per key + keyless)
    await waitFor(() => expect(count).toBe(3), { timeout: 5000 });

    const firstKeys = delivered.slice(0, 3).map(d => d.key).sort();
    expect(firstKeys).toEqual(['none', 'user-A', 'user-B']);

    // No second message for any key should have been delivered yet
    // (ACKs are blocked, so keys remain in-flight on the server)
    const aMessages = delivered.filter(d => d.key === 'user-A');
    const bMessages = delivered.filter(d => d.key === 'user-B');
    expect(aMessages.length).toBe(1);
    expect(bMessages.length).toBe(1);

    // Release the gate so ACKs proceed and the test can clean up
    releaseGate!();

    await sub.stop();
    await nexo.stream.delete(name);
});

it('stream_same_key_sequential', async () => {
    const name = `stream-keyed-seq-${randomUUID()}`;
    const group = 'keyed-seq-group';
    await nexo.stream.create(name);

    for (let i = 0; i < 6; i++) await publish(name, { i }, { key: 'user-A' });

    const received: number[] = [];
    let inFlight = 0;
    const sub = await subscribeWithLimits(clientA, name, group, async (d: any) => {
        inFlight++;
        expect(inFlight).toBe(1);
        await new Promise(r => setTimeout(r, 5));
        received.push(d.i);
        inFlight--;
    }, { batchSize: 10, keyBatchSize: 10, concurrency: 5 });

    await waitFor(() => expect(received).toEqual([0, 1, 2, 3, 4, 5]), { timeout: 5000 });
    await sub.stop();
    await nexo.stream.delete(name);
});

it('stream_mid_batch_failure_prefix', async () => {
    const name = `stream-keyed-retry-${randomUUID()}`;
    const group = 'keyed-retry-group';
    await nexo.stream.create(name);

    for (let i = 0; i < 5; i++) await publish(name, { i }, { key: 'user-A' });

    const attempts: number[] = [];
    let failedOnce = false;
    const sub = await subscribeWithLimits(clientA, name, group, async (d: any) => {
        attempts.push(d.i);
        if (d.i === 2 && !failedOnce) {
            failedOnce = true;
            throw new Error('boom');
        }
    }, { batchSize: 10, keyBatchSize: 10 });

    await waitFor(
        () => expect(attempts).toEqual([0, 1, 2, 2, 3, 4]),
        { timeout: 45000 },
    );
    await sub.stop();
    await nexo.stream.delete(name);
});

it('stream_same_key_exclusivity', async () => {
    const name = `stream-keyed-exclusive-${randomUUID()}`;
    const group = 'keyed-exclusive-group';
    await nexo.stream.create(name);

    for (let i = 0; i < 4; i++) await publish(name, { i }, { key: 'user-A' });

    const receivedA: number[] = [];
    const receivedB: number[] = [];
    let releaseA!: () => void;
    let signalA!: () => void;
    const heldA = new Promise<void>(r => { releaseA = r; });
    const startedA = new Promise<void>(r => { signalA = r; });

    const subA = await subscribe(clientA, name, group, async (d: any) => {
        receivedA.push(d.i);
        if (d.i === 0) signalA();
        await heldA;
    });

    await startedA;
    const subB = await subscribe(clientB, name, group, async (d: any) => {
        receivedB.push(d.i);
    });
    await new Promise(r => setTimeout(r, 300));
    expect(receivedB).toEqual([]);

    releaseA();
    await subA.stop();
    await waitFor(() => expect(receivedB).toEqual([1, 2, 3]), { timeout: 5000 });
    await subB.stop();
    await nexo.stream.delete(name);
});

it('stream_continuous_refill', async () => {
    const name = `stream-refill-${randomUUID()}`;
    const group = 'refill-group';
    await nexo.stream.create(name);

    for (let i = 0; i < 4; i++) await publish(name, { i }, { key: 'key-A' });
    for (let i = 0; i < 6; i++) await publish(name, { i }, { key: 'key-B' });

    const startedA: number[] = [];
    const doneB: number[] = [];
    let inFlight = 0;
    let maxInFlight = 0;
    let aHeld = true;
    let releaseA!: () => void;
    const gateA = new Promise<void>(r => { releaseA = r; });

    const sub = await subscribeWithLimits(clientA, name, group, async (d: any, meta: any) => {
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        try {
            if (Buffer.from(meta.key ?? []).toString() === 'key-A') {
                startedA.push(d.i);
                if (aHeld) { aHeld = false; await gateA; }
            } else {
                doneB.push(d.i);
            }
        } finally {
            inFlight--;
        }
    }, {
        batchSize: 4,
        keyBatchSize: 2,
        concurrency: 2,
        maxBufferedMessages: 8,
    });

    try {
        await waitFor(() => expect(doneB).toEqual([0, 1, 2, 3, 4, 5]), { timeout: 10000 });
        expect(startedA).toEqual([0]);
        expect(maxInFlight).toBeLessThanOrEqual(2);
    } finally {
        releaseA();
        await sub.stop();
    }
    await nexo.stream.delete(name);
});

it('stream_interleaved_key_confirmations', async () => {
    const name = `stream-interleaved-keys-${randomUUID()}`;
    const keys = Array.from({ length: 8 }, (_, key) => key);
    const items = (round: number) => keys.map(key => ({ data: { key, round }, key: `key-${key}` }));
    await nexo.stream.create(name);
    await publishBatch(name, [...items(0), ...items(1)]);

    const received = keys.map(() => [] as number[]);
    let releaseHeld!: () => void;
    const held = new Promise<void>(resolve => { releaseHeld = resolve; });
    const sub = await subscribeWithLimits(clientA, name, 'interleaved-keys', async ({ key, round }: { key: number; round: number }) => {
        received[key].push(round);
        if (key === 0 && round === 0) await held;
    }, { batchSize: 16, keyBatchSize: 1, concurrency: 8 });

    try {
        await waitFor(() => {
            expect(received[0]).toEqual([0]);
            for (const rounds of received.slice(1)) expect(rounds).toEqual([0, 1]);
        });

        await publishBatch(name, items(2));
        await waitFor(() => {
            expect(received[0]).toEqual([0]);
            for (const rounds of received.slice(1)) expect(rounds).toEqual([0, 1, 2]);
        });

        releaseHeld();
        await waitFor(() => {
            for (const rounds of received) expect(rounds).toEqual([0, 1, 2]);
        });
    } finally {
        releaseHeld();
        await sub.stop();
        await nexo.stream.delete(name);
    }
});

it('stream_callback_timeout', async () => {
    const name = `stream-cb-timeout-${randomUUID()}`;
    const group = 'cb-timeout-group';
    await nexo.stream.create(name);

    for (let i = 0; i < 2; i++) await publish(name, { i }, { key: 'key-A' });
    for (let i = 0; i < 4; i++) await publish(name, { i }, { key: 'key-B' });

    const startedA: number[] = [];
    const doneB: number[] = [];
    let inFlight = 0;
    let maxInFlight = 0;
    let aSignal: AbortSignal | null = null;
    let aHeld = true;
    let releaseA!: () => void;
    const gateA = new Promise<void>(r => { releaseA = r; });

    const sub = await subscribeWithLimits(clientA, name, group, async (d: any, meta: any) => {
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        try {
            if (Buffer.from(meta.key ?? []).toString() === 'key-A') {
                startedA.push(d.i);
                aSignal = meta.signal;
                if (aHeld) { aHeld = false; await gateA; }
            } else {
                doneB.push(d.i);
            }
        } finally {
            inFlight--;
        }
    }, {
        batchSize: 4,
        keyBatchSize: 2,
        concurrency: 2,
        maxBufferedMessages: 8,
        callbackTimeoutMs: 60,
    });

    try {
        await waitFor(() => expect(doneB).toEqual([0, 1, 2, 3]), { timeout: 10000 });
        await waitFor(() => expect(aSignal?.aborted).toBe(true));
        expect(startedA).toEqual([0]);
        expect(maxInFlight).toBeLessThanOrEqual(2);
    } finally {
        releaseA();
        await sub.stop();
    }
    await nexo.stream.delete(name);
});

it('stream_key_gate_survives_seek', async () => {
    const name = `stream-seek-key-gate-${randomUUID()}`;
    const group = 'seek-key-gate-group';
    await nexo.stream.create(name);
    await publish(name, { i: 1 }, { key: 'key-A' });
    await publish(name, { i: 2 }, { key: 'key-B' });

    const aStarted: number[] = [];
    let doneB = 0;
    let aInFlight = 0;
    let aPeak = 0;
    let firstA = true;
    let aSignal: AbortSignal | null = null;
    let releaseA!: () => void;
    const gateA = new Promise<void>(r => { releaseA = r; });

    const sub = await subscribeWithLimits(clientA, name, group, async (_d: any, meta: any) => {
        if (Buffer.from(meta.key ?? []).toString() === 'key-A') {
            aInFlight++;
            aPeak = Math.max(aPeak, aInFlight);
            try {
                aStarted.push(Number(meta.seq));
                if (firstA) {
                    firstA = false;
                    aSignal = meta.signal;
                    await gateA;
                }
            } finally {
                aInFlight--;
            }
        } else {
            doneB++;
        }
    }, {
        batchSize: 4,
        keyBatchSize: 2,
        concurrency: 2,
        callbackTimeoutMs: 30000,
    });

    try {
        await waitFor(() => expect(aStarted).toEqual([1]), { timeout: 10000 });
        await waitFor(() => expect(doneB).toBe(1), { timeout: 10000 });

        await seek(clientA, name, group, 'beginning');
        await waitFor(() => expect(doneB).toBe(2), { timeout: 10000 });
        await waitFor(() => expect(aSignal?.aborted).toBe(true), { timeout: 10000 });
        expect(aStarted).toEqual([1]);
        expect(aPeak).toBe(1);
        expect(sub.error ?? null).toBeNull();

        releaseA();
        await waitFor(() => expect(aStarted).toHaveLength(2), { timeout: 10000 });
        expect(aPeak).toBe(1);
    } finally {
        releaseA();
        await sub.stop();
        await nexo.stream.delete(name);
    }
});

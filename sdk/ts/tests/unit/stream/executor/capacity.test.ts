import { it, expect } from 'vitest';

import { waitFor } from '../../../utils/wait-for';
import { randomUUID } from 'crypto';

import { BatchDisposition } from '../../../../src/wire/wire_codec';

import { ErrorCode } from '../../../../src/errors';

import { FakeStreamConnection, page, group, RECEIPT_A, RECEIPT_B, RECEIPT_C } from './helpers';
import { subscribeStreamWithLimits } from '../../../utils/limits';

it('never exceeds buffered message and byte credits while callbacks are held', async () => {
    const fake = new FakeStreamConnection();
    let pages = 0;
    fake.fetchHandler = () => {
        pages++;
        if (pages > 2) return null;
        const limit = Math.max(1, fake.fetches[fake.fetches.length - 1].maxMessages);
        const seqs = Array.from({ length: Math.min(4, limit) }, (_, i) => i + 1);
        return page(seqs.map(seq => ({ seqs: [seq], receipt: randomUUID().replace(/-/g, '') })));
    };

    let running = 0;
    let maxRunning = 0;
    let calls = 0;
    let releaseAll!: () => void;
    const gate = new Promise<void>(r => { releaseAll = r; });
    const sub = await subscribeStreamWithLimits(group(fake), async () => {
        calls++;
        running++;
        maxRunning = Math.max(maxRunning, running);
        try { await gate; } finally { running--; }
    }, {
        batchSize: 4,
        keyBatchSize: 2,
        concurrency: 2,
        maxBufferedMessages: 6,
        waitMs: 20000,
    });

    try {
        await waitFor(() => expect(calls).toBeGreaterThanOrEqual(2), { timeout: 3000 });
        await new Promise(r => setTimeout(r, 200));
        expect(fake.fetches.length).toBe(1);
        expect(fake.fetches[0].maxMessages).toBeLessThanOrEqual(6);
        expect(fake.fetches[0].maxBytes).toBeLessThanOrEqual(20 * 1024 * 1024);
        expect(fake.fetches[0].maxKeyBatches).toBeLessThanOrEqual(2);
        expect(maxRunning).toBeLessThanOrEqual(2);

        releaseAll();
        await waitFor(() => expect(fake.fetches.length).toBeGreaterThanOrEqual(2), { timeout: 3000 });
        expect(fake.fetches.length).toBeLessThanOrEqual(8);
        expect(maxRunning).toBeLessThanOrEqual(2);
        const admitted = fake.updates.reduce(
            (n, u) => n + u.items.filter(i => i.completed === 1).length, 0);
        expect(admitted).toBeGreaterThan(0);
    } finally {
        releaseAll();
        await sub.stop();
    }
});

it('reserves callback slots before starting runners', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([
        { seqs: [1], receipt: RECEIPT_A },
        { seqs: [2], receipt: RECEIPT_B },
        { seqs: [3], receipt: RECEIPT_C },
        { seqs: [4], receipt: 'd'.repeat(32) },
    ]));

    let running = 0;
    let maxRunning = 0;
    let releaseAll!: () => void;
    const gate = new Promise<void>(r => { releaseAll = r; });
    const sub = await subscribeStreamWithLimits(group(fake), async () => {
        running++;
        maxRunning = Math.max(maxRunning, running);
        try { await gate; } finally { running--; }
    }, { concurrency: 2, maxBufferedMessages: 8 });

    try {
        await waitFor(() => expect(running).toBeGreaterThanOrEqual(2), { timeout: 3000 });
        await new Promise(r => setTimeout(r, 30));
        expect(maxRunning).toBeLessThanOrEqual(2);
        releaseAll();
        await waitFor(() => {
            const completed = fake.updates.reduce(
                (n, u) => n + u.items.filter(i => i.completed === 1).length, 0);
            expect(completed).toBe(4);
        }, { timeout: 3000 });
        expect(maxRunning).toBeLessThanOrEqual(2);
    } finally {
        releaseAll();
        await sub.stop();
    }
});

it('does not fail the subscription when a timed-out callback cooperates with abort', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([{ key: Buffer.from('a'), seqs: [1, 2], receipt: RECEIPT_A }]));
    fake.fetchQueue.push(page([{ key: Buffer.from('b'), seqs: [10], receipt: RECEIPT_B }]));
    fake.fetchQueue.push(page([{ key: Buffer.from('b'), seqs: [11], receipt: RECEIPT_C }]));

    const gotB: number[] = [];
    let signalAborted = false;
    let releaseA!: () => void;
    const gateA = new Promise<void>(r => { releaseA = r; });
    const sub = await subscribeStreamWithLimits(group(fake), async (_d: any, meta: any) => {
        const key = Buffer.from(meta.key ?? []).toString();
        if (key === 'a') {
            await Promise.race([
                gateA,
                new Promise<void>(r => {
                    meta.signal.addEventListener('abort', () => { signalAborted = true; r(); });
                }),
            ]);
        } else {
            gotB.push(Number(meta.seq));
        }
    }, { concurrency: 1, callbackTimeoutMs: 40 });

    try {
        await waitFor(() => expect(signalAborted).toBe(true), { timeout: 3000 });
        await waitFor(() => expect([...gotB].sort()).toEqual([10, 11]), { timeout: 3000 });
        await waitFor(() => {
            expect(fake.updates.some(u => u.items.some(i =>
                i.receipt === RECEIPT_A && i.completed === 0
                && i.flags === BatchDisposition.RETRY))).toBe(true);
        }, { timeout: 3000 });
        releaseA();
        await new Promise(r => setTimeout(r, 80));
        expect(sub.error).toBeNull();
        expect(fake.updates.every(u => u.items.every(i =>
            i.receipt !== RECEIPT_A || i.completed === 0))).toBe(true);
    } finally {
        releaseA();
        await sub.stop();
    }
});

it('fails on a duplicate outcome receipt in an update response', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([
        { key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A },
        { key: Buffer.from('b'), seqs: [2], receipt: RECEIPT_B },
    ], 60));
    let first = true;
    let releaseUpdates!: () => void;
    const updateGate = new Promise<{ receipt: string; code: ErrorCode }[]>(r => {
        releaseUpdates = () => r([]);
    });
    fake.updateHandler = items => {
        if (first) {
            first = false;
            return updateGate;
        }
        return items.map((_f) => ({ receipt: items[0].receipt, code: ErrorCode.FENCED }));
    };

    const releases: (() => void)[] = [];
    const sub = await group(fake).subscribe(async () => {
        await new Promise<void>(r => releases.push(r));
    }, { concurrency: 2 });

    try {
        await waitFor(() => expect(fake.updates.length).toBe(1), { timeout: 3000 });
        await new Promise(r => setTimeout(r, 60));
        releaseUpdates();
        await waitFor(() => {
            expect(sub.error).toBeTruthy();
            expect(String(sub.error)).toContain('duplicate');
        }, { timeout: 5000 });
        await expect(sub.stop()).rejects.toThrow();
    } finally {
        releaseUpdates();
        releases.forEach(r => r());
    }
});

it('fails the subscription when timed-out callbacks never settle', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([
        { key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A },
        { key: Buffer.from('b'), seqs: [2], receipt: RECEIPT_B },
    ]));

    const releases: (() => void)[] = [];
    let calls = 0;
    const sub = await subscribeStreamWithLimits(group(fake), async () => {
        calls++;
        await new Promise<void>(r => releases.push(r));
    }, { concurrency: 2, callbackTimeoutMs: 40 });

    try {
        await waitFor(() => {
            expect(sub.error).toBeTruthy();
            expect(String(sub.error)).toContain('capacity exhausted');
        }, { timeout: 5000 });
        expect(calls).toBe(2);
        await waitFor(() => expect(fake.leaves.length).toBe(1), { timeout: 3000 });
        await sub.closed;

        const started = Date.now();
        await expect(sub.stop()).rejects.toThrow('capacity exhausted');
        expect(Date.now() - started).toBeLessThan(1000);
    } finally {
        releases.forEach(r => r());
    }
});

it('keeps capacity accounting correct when an abort races callback settlement', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([{ key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A }], 90));
    fake.fetchQueue.push(page([{ key: Buffer.from('b'), seqs: [10], receipt: RECEIPT_B }], 90));
    let fencedA = false;
    fake.updateHandler = items => {
        const failures = items.filter(i => {
            if (i.receipt === RECEIPT_A && !fencedA) { fencedA = true; return true; }
            return false;
        });
        return failures.map((f) => ({ receipt: f.receipt, code: ErrorCode.FENCED }));
    };

    const got: number[] = [];
    let releaseA!: () => void;
    const gateA = new Promise<void>(r => { releaseA = r; });
    let firstA = true;
    const sub = await group(fake).subscribe(async (_d: any, meta: any) => {
        if (Buffer.from(meta.key ?? []).toString() === 'a' && firstA) {
            firstA = false;
            meta.signal?.addEventListener('abort', () => releaseA());
            await gateA;
        } else {
            got.push(Number(meta.seq));
        }
    }, { concurrency: 1 });

    try {
        await waitFor(() => expect(fencedA).toBe(true), { timeout: 3000 });
        await waitFor(() => expect(got).toEqual([10]), { timeout: 3000 });
        expect(fake.joins).toEqual([fake.epoch]);
        await new Promise(r => setTimeout(r, 400));
        expect(sub.error).toBeFalsy();
    } finally {
        releaseA();
        await sub.stop();
    }
});

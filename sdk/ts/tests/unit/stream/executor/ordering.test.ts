import { afterEach, it, expect, vi } from 'vitest';

import { waitFor } from '../../../utils/wait-for';

import { FencedError } from '../../../../src/errors';

import { BatchDisposition } from '../../../../src/wire/wire_codec';

import { ErrorCode } from '../../../../src/errors';

import { FakeStreamConnection, page, group, RECEIPT_A, RECEIPT_B, RECEIPT_C, RECEIPT_D, EPOCH_2 } from './helpers';

afterEach(() => vi.unstubAllGlobals());

it.each(['setImmediate', 'timer fallback'])('coalesces ready checkpoints while an unrelated key is still running with %s', async scheduler => {
    if (scheduler === 'timer fallback') vi.stubGlobal('setImmediate', undefined);
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([
        { key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A },
        { key: Buffer.from('b'), seqs: [2], receipt: RECEIPT_B },
        { seqs: [3], receipt: RECEIPT_C },
        { key: Buffer.from('d'), seqs: [4], receipt: RECEIPT_D },
    ]));
    let releaseSlow!: () => void;
    const slow = new Promise<void>(resolve => { releaseSlow = resolve; });
    const sub = await group(fake).subscribe(async (_data, { seq }) => {
        if (seq === 4n) await slow;
    }, { concurrency: 4, callbackTimeoutMs: 5000 });

    try {
        await waitFor(() => expect(fake.updates.map(u => u.items)).toEqual([[
            { receipt: RECEIPT_A, completed: 1, flags: BatchDisposition.CHECKPOINT },
            { receipt: RECEIPT_B, completed: 1, flags: BatchDisposition.CHECKPOINT },
            { receipt: RECEIPT_C, completed: 1, flags: BatchDisposition.CHECKPOINT },
        ]]));
        releaseSlow();
        await waitFor(() => expect(fake.updates[1]?.items).toEqual([
            { receipt: RECEIPT_D, completed: 1, flags: BatchDisposition.CHECKPOINT },
        ]));
    } finally {
        releaseSlow();
        await sub.stop();
    }
});

it('keeps other keys running when one batch is fenced', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([
        { key: Buffer.from('a'), seqs: [1, 2], receipt: RECEIPT_A },
        { key: Buffer.from('b'), seqs: [10, 11], receipt: RECEIPT_B },
    ], 60));
    fake.fetchQueue.push(page([{ key: Buffer.from('c'), seqs: [12], receipt: RECEIPT_C }], 60));

    let fencedA = false;
    fake.updateHandler = items => {
        const failures = items.filter(i => {
            if (i.receipt === RECEIPT_A && !fencedA) { fencedA = true; return true; }
            return false;
        });
        return failures.map((f) => ({ receipt: f.receipt, code: ErrorCode.FENCED }));
    };

    const gotA: number[] = [];
    const gotB: number[] = [];
    let releaseA!: () => void;
    const heldA = new Promise<void>(r => { releaseA = r; });
    let firstA = true;
    const sub = await group(fake).subscribe(async (_d: any, meta: any) => {
        const seq = Number(meta.seq);
        if (Buffer.from(meta.key ?? []).toString() === 'a') {
            gotA.push(seq);
            if (firstA) { firstA = false; await heldA; }
        } else {
            gotB.push(seq);
        }
    }, { callbackTimeoutMs: 5000 });

    try {
        await waitFor(() => expect(fencedA).toBe(true), { timeout: 3000 });
        await waitFor(() => expect([...gotB].sort()).toEqual([10, 11, 12]), { timeout: 3000 });
        expect(fake.joins.length).toBe(1);
        releaseA();
        await new Promise(r => setTimeout(r, 50));
        expect(gotA).toEqual([1]);
    } finally {
        releaseA();
        await sub.stop();
    }
});

it('accepts a successor batch before the previous update response', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([{ key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A }]));
    let releaseFetch!: () => void;
    const fetchGate = new Promise<void>(r => { releaseFetch = r; });
    let releaseReply!: () => void;
    const replyGate = new Promise<void>(r => { releaseReply = r; });
    let fetchesSeen = 0;
    fake.fetchHandler = async () => {
        fetchesSeen += 1;
        if (fetchesSeen === 1) {
            await fetchGate;
            return page([{ key: Buffer.from('a'), seqs: [2], receipt: RECEIPT_B }]);
        }
        return null;
    };
    let first = true;
    fake.updateHandler = async items => {
        if (first) {
            first = false;
            expect(items).toEqual([{ receipt: RECEIPT_A, completed: 1, flags: BatchDisposition.CHECKPOINT }]);
            expect(fake.fetches.length).toBe(2);
            releaseFetch();
            await replyGate;
        }
        return [];
    };
    const got: number[] = [];
    const sub = await group(fake).subscribe((_d: any, meta: any) => {
        got.push(Number(meta.seq));
    }, { concurrency: 2 });
    try {
        await waitFor(() => expect(got).toEqual([1, 2]), { timeout: 3000 });
        expect(fake.joins.length).toBe(1);
        expect(sub.error ?? null).toBeNull();
        releaseReply();
        await waitFor(() => expect(fake.updates.some(u =>
            u.items.some(i => i.receipt === RECEIPT_B && i.completed === 1)
        )).toBe(true), { timeout: 3000 });
    } finally {
        releaseReply();
        await sub.stop();
    }
});

it('waits for an uncooperative prior callback before starting a regranted key', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([
        { key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A },
        { key: Buffer.from('b'), seqs: [10], receipt: RECEIPT_C },
    ]));
    let releaseRegrant!: () => void;
    const regrantGate = new Promise<void>(r => { releaseRegrant = r; });
    let regrantCalls = 0;
    fake.fetchHandler = async () => {
        if (regrantCalls === 0) {
            regrantCalls = 1;
            await regrantGate;
            return page([{ key: Buffer.from('a'), seqs: [2], receipt: RECEIPT_B }]);
        }
        if (regrantCalls === 1) {
            regrantCalls = 2;
            return page([{ key: Buffer.from('b'), seqs: [11], receipt: RECEIPT_D }]);
        }
        return null;
    };
    let releaseA!: () => void;
    const heldA = new Promise<void>(r => { releaseA = r; });
    let signalA: AbortSignal | undefined;
    let firstA = true;
    let inFlight = 0;
    let peak = 0;
    let aInFlight = 0;
    let aPeak = 0;
    const gotA: number[] = [];
    const gotB: number[] = [];
    const sub = await group(fake).subscribe(async (_d: any, meta: any) => {
        inFlight += 1;
        peak = Math.max(peak, inFlight);
        try {
            const seq = Number(meta.seq);
            if (Buffer.from(meta.key ?? []).toString() === 'a') {
                aInFlight += 1;
                aPeak = Math.max(aPeak, aInFlight);
                try {
                    gotA.push(seq);
                    if (firstA) {
                        firstA = false;
                        signalA = meta.signal;
                        await heldA;
                    }
                } finally {
                    aInFlight -= 1;
                }
            } else {
                gotB.push(seq);
            }
        } finally {
            inFlight -= 1;
        }
    }, { concurrency: 2, callbackTimeoutMs: 5000 });
    try {
        await waitFor(() => expect(signalA).not.toBeUndefined(), { timeout: 3000 });
        await waitFor(() => expect(gotB).toEqual([10]), { timeout: 3000 });
        releaseRegrant();
        await waitFor(() => expect([...gotB].sort()).toEqual([10, 11]), { timeout: 3000 });
        await new Promise(r => setTimeout(r, 100));
        expect(signalA!.aborted).toBe(true);
        expect(gotA).toEqual([1]);
        expect(sub.error ?? null).toBeNull();
        releaseA();
        await waitFor(() => expect(gotA).toEqual([1, 2]), { timeout: 3000 });
        expect(aPeak).toBe(1);
        expect(peak).toBeLessThanOrEqual(2);
        expect(fake.joins.length).toBe(1);
        expect(fake.updates.every(u => u.items.every(i =>
            !(i.receipt === RECEIPT_A && i.completed > 0)))).toBe(true);
        await waitFor(() => expect(fake.updates.some(u =>
            u.items.some(i => i.receipt === RECEIPT_B && i.completed === 1)
        )).toBe(true), { timeout: 3000 });
    } finally {
        releaseA();
        await sub.stop();
    }
});

it('waits for an uncooperative prior callback before a regranted key across an epoch reset', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([{ key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A }]));
    fake.nextJoinEpochs.push(fake.epoch, EPOCH_2);
    let phase = 0;
    let aStarted!: () => void;
    const aStartedGate = new Promise<void>(r => { aStarted = r; });
    fake.fetchHandler = async () => {
        if (phase === 0) {
            await aStartedGate;
            phase = 1;
            return new FencedError('epoch is fenced');
        }
        if (phase === 1) {
            phase = 2;
            return page([
                { key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_B },
                { key: Buffer.from('b'), seqs: [10], receipt: RECEIPT_C },
            ]);
        }
        return null;
    };
    const gotA: number[] = [];
    const gotB: number[] = [];
    let releaseA!: () => void;
    const heldA = new Promise<void>(r => { releaseA = r; });
    let signalA: AbortSignal | undefined;
    let firstA = true;
    let aInFlight = 0;
    let aPeak = 0;
    const sub = await group(fake).subscribe(async (_d: any, meta: any) => {
        if (Buffer.from(meta.key ?? []).toString() === 'a') {
            aInFlight += 1;
            aPeak = Math.max(aPeak, aInFlight);
            try {
                const seq = Number(meta.seq);
                gotA.push(seq);
                if (firstA) {
                    firstA = false;
                    signalA = meta.signal;
                    aStarted();
                    await heldA;
                }
            } finally {
                aInFlight -= 1;
            }
        } else {
            gotB.push(Number(meta.seq));
        }
    }, { concurrency: 2, callbackTimeoutMs: 5000 });
    try {
        await waitFor(() => expect(fake.joins).toEqual([fake.epoch, EPOCH_2]), { timeout: 3000 });
        await waitFor(() => expect(gotB).toEqual([10]), { timeout: 3000 });
        await new Promise(r => setTimeout(r, 100));
        expect(signalA!.aborted).toBe(true);
        expect(gotA).toEqual([1]);
        expect(sub.error ?? null).toBeNull();
        releaseA();
        await waitFor(() => expect(gotA).toEqual([1, 1]), { timeout: 3000 });
        expect(aPeak).toBe(1);
        expect(fake.updates.every(u => u.epoch !== EPOCH_2
            || u.items.every(i => i.receipt !== RECEIPT_A))).toBe(true);
    } finally {
        releaseA();
        await sub.stop();
    }
});

it('releases an unstarted blocked batch during stop without starting it', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([{ key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A }]));
    let releaseRegrant!: () => void;
    const regrantGate = new Promise<void>(r => { releaseRegrant = r; });
    let regrantSent = false;
    fake.fetchHandler = async () => {
        if (!regrantSent) {
            regrantSent = true;
            await regrantGate;
            return page([{ key: Buffer.from('a'), seqs: [2], receipt: RECEIPT_B }]);
        }
        return null;
    };
    const gotA: number[] = [];
    let releaseA!: () => void;
    const heldA = new Promise<void>(r => { releaseA = r; });
    let signalA: AbortSignal | undefined;
    let firstA = true;
    const sub = await group(fake).subscribe(async (_d: any, meta: any) => {
        if (Buffer.from(meta.key ?? []).toString() === 'a') {
            gotA.push(Number(meta.seq));
            if (firstA) {
                firstA = false;
                signalA = meta.signal;
                await heldA;
            }
        }
    }, { concurrency: 2, callbackTimeoutMs: 5000 });
    try {
        await waitFor(() => expect(signalA).not.toBeUndefined(), { timeout: 3000 });
        releaseRegrant();
        await waitFor(() => expect(signalA!.aborted).toBe(true), { timeout: 3000 });
        await new Promise(r => setTimeout(r, 100));
        expect(gotA).toEqual([1]);
        await sub.stop();
        expect(gotA).toEqual([1]);
        releaseA();
        await new Promise(r => setTimeout(r, 100));
        expect(gotA).toEqual([1]);
        expect(fake.updates.some(u => u.items.some(i =>
            i.receipt === RECEIPT_B && i.completed === 0
            && i.flags === BatchDisposition.RELEASE
        ))).toBe(true);
    } finally {
        releaseA();
    }
});

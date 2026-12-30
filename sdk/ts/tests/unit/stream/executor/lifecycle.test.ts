import { it, expect } from 'vitest';

import { waitFor } from '../../../utils/wait-for';

import { FencedError } from '../../../../src/errors';

import { BatchDisposition } from '../../../../src/wire/wire_codec';

import { ErrorCode } from '../../../../src/errors';

import { FakeStreamConnection, page, group, RECEIPT_A, RECEIPT_B, RECEIPT_C, EPOCH_2 } from './helpers';
import { subscribeStreamWithLimits } from '../../../utils/limits';

it('renews a held batch lease through the coalesced update channel', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([{ key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A }], 90));

    let release!: () => void;
    const held = new Promise<void>(r => { release = r; });
    const sub = await subscribeStreamWithLimits(group(fake), async () => { await held; }, {
        callbackTimeoutMs: 1000,
    });

    await waitFor(() => {
        const renewals = fake.updates.filter(u =>
            u.epoch === fake.epoch &&
            u.items.some(i => i.receipt === RECEIPT_A && i.completed === 0 && i.flags === BatchDisposition.CHECKPOINT));
        expect(renewals.length).toBeGreaterThanOrEqual(2);
    }, { timeout: 3000 });

    release();
    await waitFor(() => {
        expect(fake.updates.some(u =>
            u.items.some(i => i.receipt === RECEIPT_A && i.completed === 1 && i.flags === BatchDisposition.CHECKPOINT)
        )).toBe(true);
    });
    await sub.stop();
});

it('rejoins under a new epoch when the session is fenced', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([
        { key: Buffer.from('a'), seqs: [1, 2], receipt: RECEIPT_A },
        { key: Buffer.from('b'), seqs: [10], receipt: RECEIPT_B },
    ]));
    fake.nextJoinEpochs.push(fake.epoch, EPOCH_2);
    let startedA!: () => void;
    const aStarted = new Promise<void>(r => { startedA = r; });
    let phase = 0;
    fake.fetchHandler = async () => {
        if (phase === 0) {
            await aStarted;
            phase = 1;
            return new FencedError('epoch is fenced');
        }
        if (phase === 1) {
            phase = 2;
            return page([{ key: Buffer.from('a'), seqs: [1, 2], receipt: RECEIPT_C }]);
        }
        return null;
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
            if (firstA) { firstA = false; startedA(); await heldA; }
        } else {
            gotB.push(seq);
        }
    });

    try {
        await waitFor(() => expect(fake.joins).toEqual([fake.epoch, EPOCH_2]), { timeout: 3000 });
        releaseA();
        await waitFor(() => expect(gotA.length).toBeGreaterThanOrEqual(3));
        expect(gotB).toEqual([10]);
        await new Promise(r => setTimeout(r, 50));
        expect(fake.updates.some(u => u.epoch === EPOCH_2
            && u.items.some(i => i.receipt === RECEIPT_C))).toBe(true);
        expect(fake.updates.every(u => u.epoch !== EPOCH_2
            || u.items.every(i => i.receipt === RECEIPT_C))).toBe(true);
        expect(gotA).toEqual([1, 1, 2]);
    } finally {
        releaseA();
        await sub.stop();
    }
});

it('leaves without waiting out the long poll when stopping during a pending fetch', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([{ key: Buffer.from('a'), seqs: [1, 2], receipt: RECEIPT_A }]));

    const got: number[] = [];
    let release!: () => void;
    const held = new Promise<void>(r => { release = r; });
    const sub = await subscribeStreamWithLimits(group(fake), async (_d: any, meta: any) => {
        got.push(Number(meta.seq));
        await held;
    }, { batchSize: 4, waitMs: 20000 });

    await waitFor(() => expect(got).toEqual([1]));
    await waitFor(() => expect(fake.pendingFetch !== null).toBe(true));

    const started = Date.now();
    const stopping = sub.stop();
    release();
    await stopping;
    expect(Date.now() - started).toBeLessThan(5000);

    const lastUpdate = fake.order.lastIndexOf('updateBatches');
    const leaveIdx = fake.order.indexOf('leaveGroup');
    expect(lastUpdate).toBeGreaterThan(-1);
    expect(lastUpdate).toBeLessThan(leaveIdx);
    expect(fake.leaves.length).toBe(1);
    expect(fake.updates.some(u => u.items.some(i =>
        i.receipt === RECEIPT_A && i.completed === 1
        && i.flags === BatchDisposition.RELEASE))).toBe(true);
    expect(got).toEqual([1]);
});

it('leaves exactly once and settles closed on a fatal update outcome with a pending fetch', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(page([{ key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_A }]));
    fake.updateHandler = items => {
        return items.map((f) => ({ receipt: f.receipt, code: ErrorCode.INVALID_ARGUMENT }));
    };

    const sub = await group(fake).subscribe(async () => { });

    await waitFor(() => {
        expect(sub.error).toBeTruthy();
        expect(String(sub.error)).toContain('rejected');
    }, { timeout: 5000 });
    await waitFor(() => expect(fake.leaves.length).toBe(1), { timeout: 3000 });
    await sub.closed;
    await expect(sub.stop()).rejects.toThrow();
});

it('leaves the member whose join completes while stop is in progress', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(new FencedError('epoch is fenced'));
    fake.nextJoinEpochs.push(fake.epoch, EPOCH_2);
    let releaseJoin!: () => void;
    fake.joinHold = new Promise<void>(r => { releaseJoin = r; });
    const sub = await group(fake).subscribe(() => { });
    await waitFor(() => expect(fake.joins).toEqual([fake.epoch, EPOCH_2]), { timeout: 3000 });

    const stopping = sub.stop();
    await new Promise(r => setTimeout(r, 50));
    expect(fake.leaves.some(l => l.consumer === 'consumer-2')).toBe(false);
    releaseJoin();
    await stopping;

    expect(fake.leaves).toContainEqual({ consumer: 'consumer-2', epoch: EPOCH_2 });
});

it('reports an unsettled join during teardown and still leaves the late member', async () => {
    const fake = new FakeStreamConnection();
    fake.fetchQueue.push(new FencedError('epoch is fenced'));
    fake.nextJoinEpochs.push(fake.epoch, EPOCH_2);
    let releaseJoin!: () => void;
    fake.joinHold = new Promise<void>(r => { releaseJoin = r; });
    const sub = await group(fake).subscribe(() => { });
    await waitFor(() => expect(fake.joins).toEqual([fake.epoch, EPOCH_2]), { timeout: 3000 });

    await expect(sub.stop()).rejects.toThrow('Stream join did not settle during teardown');
    await waitFor(() => expect(sub.error).toBeTruthy(), { timeout: 1000 });
    releaseJoin();
    await waitFor(() => expect(fake.leaves)
        .toContainEqual({ consumer: 'consumer-2', epoch: EPOCH_2 }), { timeout: 3000 });
});

it('keeps cleanup storage bounded across repeated session resets', async () => {
    const fake = new FakeStreamConnection();
    const epochs = Array.from({ length: 21 }, (_, i) => String(i + 1).padStart(32, '0'));
    fake.nextJoinEpochs.push(...epochs);
    let resets = 0;
    let finalSent = false;
    fake.fetchHandler = () => {
        if (resets >= 20) {
            if (!finalSent) {
                finalSent = true;
                return page([{ key: Buffer.from('a'), seqs: [1], receipt: RECEIPT_C }]);
            }
            return null;
        }
        resets++;
        return new FencedError('epoch is fenced');
    };

    const got: number[] = [];
    const sub = await group(fake).subscribe(async (_d: any, meta: any) => {
        got.push(Number(meta.seq));
    });
    try {
        await waitFor(() => expect(fake.joins.length).toBe(21), { timeout: 8000 });
        await waitFor(() => expect(got).toEqual([1]), { timeout: 3000 });
        await waitFor(() => expect(fake.leaves.length).toBe(20), { timeout: 3000 });
        await waitFor(() => expect(fake.updates.some(u =>
            u.epoch === epochs[20]
            && u.items.some(i => i.receipt === RECEIPT_C))).toBe(true), { timeout: 3000 });
        expect(fake.updates.every(u => epochs.includes(u.epoch))).toBe(true);
        expect(sub.error).toBeFalsy();
    } finally {
        await sub.stop();
    }
});

import { it, expect } from 'vitest';

import { randomUUID } from 'crypto';
import { ProtocolError } from '../../../src/errors';
import { decodeFetchPage, FetchPageLimits } from '../../../src/brokers/stream';
import { type FetchBatch, type FetchResponse, type StreamMessage } from '../../../src/wire/wire_codec';
import { encodeData } from '../../../src/data';

const LIMITS: FetchPageLimits = {
    maxMessages: 10,
    maxKeyMessages: 5,
    maxKeyBatches: 4,
    maxBytes: 1 << 20,
};
const PAYLOAD = encodeData('x');

function uuidBytes(id: string): Uint8Array {
    return new Uint8Array(Buffer.from(id.replace(/-/g, ''), 'hex'));
}

function makeBatch(key: Buffer | null, seqs: bigint[], receipt = randomUUID()) {
    const messages: StreamMessage[] = seqs.map(seq => ({
        seq,
        timestampMs: 0n,
        payload: PAYLOAD,
    }));
    const batch: FetchBatch = {
        receipt: uuidBytes(receipt),
        key: key === null ? new Uint8Array(0) : new Uint8Array(key),
        messages,
    };
    return batch;
}

function page(
    batches: ReturnType<typeof makeBatch>[],
    leaseMs: number | bigint = 30000,
    limits: FetchPageLimits = LIMITS,
) {
    return decodeFetchPage<any>(
        { leaseMs: BigInt(leaseMs), batches },
        limits,
    );
}

it('decode fetch page: decodes a valid mixed page', () => {
    const p = page([
        makeBatch(Buffer.from('a'), [1n, 2n]),
        makeBatch(Buffer.from('b'), [3n]),
        makeBatch(null, [4n]),
    ]);
    expect(p.leaseMs).toBe(30000);
    expect(p.batches.map(b => b.messages.map(m => m.seq))).toEqual([[1n, 2n], [3n], [4n]]);
    expect(p.batches[2].key).toBeUndefined();
    expect(p.batches[2].messages[0].data).toBe('x');
});

it('decode fetch page: rejects an oversized response', () => {
    const batch = makeBatch(Buffer.from('a'), [1n]);
    const big: FetchResponse = {
        leaseMs: 30000n,
        batches: [batch],
    };
    // Forge a payload that exceeds the byte budget.
    big.batches[0].messages[0].payload = new Uint8Array(64);
    expect(() => decodeFetchPage(big, { ...LIMITS, maxBytes: 4 })).toThrow(ProtocolError);
});

it('decode fetch page: rejects an invalid lease_ms', () => {
    expect(() => page([], 0)).toThrow(ProtocolError);
    expect(() => page([], 0x100000000)).toThrow(ProtocolError);
});

it('decode fetch page: rejects more batches than requested', () => {
    const batches = Array.from({ length: 11 }, (_, i) =>
        makeBatch(Buffer.from([i + 1]), [BigInt(i + 1)]));
    expect(() => page(batches)).toThrow(ProtocolError);
});

it('decode fetch page: rejects a zero-message batch', () => {
    expect(() => page([makeBatch(Buffer.from('a'), [])])).toThrow(ProtocolError);
});

it('decode fetch page: rejects a non-singleton keyless batch', () => {
    expect(() => page([makeBatch(null, [1n, 2n])])).toThrow(ProtocolError);
});

it('decode fetch page: rejects a keyed batch above max_key_messages', () => {
    expect(() => page([makeBatch(Buffer.from('a'), [1n, 2n, 3n, 4n, 5n, 6n])])).toThrow(ProtocolError);
});

it('decode fetch page: rejects more keyed batches than requested', () => {
    const batches = Array.from({ length: 5 }, (_, i) =>
        makeBatch(Buffer.from([i + 1]), [BigInt(i + 1)]));
    expect(() => page(batches)).toThrow(ProtocolError);
});

it('decode fetch page: rejects more messages than requested', () => {
    expect(() => page(
        [makeBatch(Buffer.from('a'), [1n, 2n, 3n, 4n])],
        30000,
        { ...LIMITS, maxMessages: 3, maxKeyBatches: 1 },
    )).toThrow(ProtocolError);
});

it('decode fetch page: rejects out-of-order keyed seqs', () => {
    expect(() => page([makeBatch(Buffer.from('a'), [2n, 1n])])).toThrow(ProtocolError);
});

it('decode fetch page: rejects duplicate receipts and duplicate keys', () => {
    const dup = randomUUID().replace(/-/g, '');
    expect(() => page([
        makeBatch(Buffer.from('a'), [1n], dup),
        makeBatch(Buffer.from('b'), [2n], dup),
    ])).toThrow(ProtocolError);
    expect(() => page([
        makeBatch(Buffer.from('a'), [1n]),
        makeBatch(Buffer.from('a'), [2n]),
    ])).toThrow(ProtocolError);
});

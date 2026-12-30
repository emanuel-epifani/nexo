

import { NotConnectedError, NotMemberError } from '../../../../src/errors';
import { NexoStreamGroup } from '../../../../src/brokers/stream';
import { UpdateFailureCode, type FetchBatch, type FetchResponse, type UpdateBatchesResponse } from '../../../../src/wire/wire_codec';
import { encodeData } from '../../../../src/data';
import { ErrorCode } from '../../../../src/errors';
import { Logger } from '../../../../src/utils/logger';

export class FakeStreamConnection {
    isConnected = true;
    sessionId = 'mock-session';
    track = <T>(subscription: T): T => subscription;
    joins: string[] = [];
    leaves: { consumer: string; epoch: string }[] = [];
    updates: {
        consumer: string;
        epoch: string;
        items: { receipt: string; completed: number; flags: number }[];
    }[] = [];
    fetches: {
        maxMessages: number;
        maxKeyMessages: number;
        maxKeyBatches: number;
        maxBytes: number;
        waitMs: number;
    }[] = [];
    order: string[] = [];
    pendingFetch: { resolve: (v: any) => void; reject: (e: any) => void } | null = null;
    fetchQueue: (FetchResponse | Error | null)[] = [];
    fetchHandler: (() => FetchResponse | Error | null | Promise<FetchResponse | Error | null>) | null = null;
    updateHandler: ((items: { receipt: string; completed: number; flags: number }[]) =>
        { receipt: string; code: ErrorCode }[] | Promise<{ receipt: string; code: ErrorCode }[]>) | null = null;
    nextJoinEpochs: string[] = [];
    joinHold: Promise<void> | null = null;
    epoch = 'e'.repeat(32);

    clients = { stream: {
        joinGroup: async (_req: unknown) => {
            this.order.push('joinGroup');
            const epoch = this.nextJoinEpochs.length > 0 ? this.nextJoinEpochs.shift()! : this.epoch;
            this.joins.push(epoch);
            const member = `consumer-${this.joins.length}`;
            if (this.joinHold !== null && this.joins.length > 1) await this.joinHold;
            return {
                ackFloor: 0n,
                epoch: new Uint8Array(Buffer.from(epoch.replace(/-/g, ''), 'hex')),
                consumerId: member,
            };
        },
        leaveGroup: async (req: { identity?: { consumerId: string; epoch: Uint8Array } }) => {
            this.order.push('leaveGroup');
            const identity = req.identity!;
            this.leaves.push({
                consumer: identity.consumerId,
                epoch: Buffer.from(identity.epoch).toString('hex'),
            });
            const pending = this.pendingFetch;
            if (pending) {
                this.pendingFetch = null;
                pending.reject(new NotMemberError('member left'));
            }
            return {};
        },
        fetch: async (req: {
            limits?: { maxMessages: number; maxKeyMessages: number; maxKeyBatches: number; maxBytes: number };
            waitMs: number;
        }) => {
            this.order.push('fetch');
            this.fetches.push({
                maxMessages: req.limits!.maxMessages,
                maxKeyMessages: req.limits!.maxKeyMessages,
                maxKeyBatches: req.limits!.maxKeyBatches,
                maxBytes: req.limits!.maxBytes,
                waitMs: req.waitMs,
            });
            const next = this.fetchQueue.length > 0
                ? this.fetchQueue.shift()!
                : this.fetchHandler ? await this.fetchHandler() : null;
            if (next instanceof Error) throw next;
            if (next !== null) return next;
            return new Promise((resolve, reject) => {
                this.pendingFetch = { resolve, reject };
            });
        },
        updateBatches: async (req: {
            identity?: { consumerId: string; epoch: Uint8Array };
            updates: { receipt: Uint8Array; completed: number; disposition: number }[];
        }) => {
            this.order.push('updateBatches');
            const identity = req.identity!;
            const items = req.updates.map(u => ({
                receipt: Buffer.from(u.receipt).toString('hex'),
                completed: u.completed,
                flags: u.disposition,
            }));
            this.updates.push({
                consumer: identity.consumerId,
                epoch: Buffer.from(identity.epoch).toString('hex'),
                items,
            });
            const failures = this.updateHandler ? await this.updateHandler(items) : [];
            const response: UpdateBatchesResponse = {
                failures: failures.map(f => ({
                    receipt: new Uint8Array(Buffer.from(f.receipt.replace(/-/g, ''), 'hex')),
                    code: f.code === ErrorCode.FENCED
                        ? UpdateFailureCode.FENCED
                        : UpdateFailureCode.UNSPECIFIED,
                })),
            };
            return response;
        },
    } };

    async invoke<T>(call: (options: unknown) => Promise<T>): Promise<T> {
        if (!this.isConnected) throw new NotConnectedError();
        return call({});
    }
}

export const logger = new Logger({ level: 'OFF' });
export const RECEIPT_A = 'a'.repeat(32);
export const RECEIPT_B = 'b'.repeat(32);
export const RECEIPT_C = 'c'.repeat(32);
export const RECEIPT_D = 'd'.repeat(32);
export const EPOCH_2 = '2'.repeat(32);
export const PAYLOAD = encodeData('x');

export function page(
    batches: { key?: Buffer; seqs: number[]; receipt: string }[],
    leaseMs = 30000,
): FetchResponse {
    return {
        leaseMs: BigInt(leaseMs),
        batches: batches.map((b): FetchBatch => ({
            receipt: new Uint8Array(Buffer.from(b.receipt.replace(/-/g, ''), 'hex')),
            key: b.key ? new Uint8Array(b.key) : new Uint8Array(0),
            messages: b.seqs.map(seq => ({
                seq: BigInt(seq),
                timestampMs: 0n,
                payload: PAYLOAD,
            })),
        })),
    };
}

export function group(conn: FakeStreamConnection) {
    return new NexoStreamGroup<any>(conn as any, 's', 'g', logger);
}

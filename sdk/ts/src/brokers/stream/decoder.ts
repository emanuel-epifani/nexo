import { decodeData } from '../../data';
import {
  type FetchResponse,
} from '../../wire/wire_codec';
import { ProtocolError } from '../../errors';
import { FETCH_PAGE_MIN_BYTES } from './limits';

export function hexBytes(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString('hex');
}

export interface FetchPageLimits {
  maxMessages: number;
  maxKeyMessages: number;
  maxKeyBatches: number;
  maxBytes: number;
}

interface DecodedBatch<T> {
  receipt: string;
  key?: Uint8Array;
  messages: { seq: bigint; data: T }[];
  wireBytes: number;
}

export interface DecodedFetchPage<T> {
  leaseMs: number;
  batches: DecodedBatch<T>[];
}

// Approximate per-item wire cost used only for local byte-budget accounting;
// the authoritative max_bytes enforcement happens server-side.
const EVENT_WIRE_BYTES = 32;
const BATCH_WIRE_BYTES = 40;

function malformedFetchPage(reason: string): ProtocolError {
  return new ProtocolError(`Malformed fetch page: ${reason}`);
}

export function decodeFetchPage<T>(response: FetchResponse, limits: FetchPageLimits): DecodedFetchPage<T> {
  const leaseMs = Number(response.leaseMs);
  if (!Number.isFinite(leaseMs) || leaseMs <= 0 || leaseMs > 0x7fffffff) {
    throw malformedFetchPage('lease_ms is not a valid timer duration');
  }
  if (response.batches.length > limits.maxMessages) {
    throw malformedFetchPage('batch count exceeds the requested limits');
  }
  const seenReceipts = new Set<string>();
  const seenKeys = new Set<string>();
  let totalMessages = 0;
  let totalBytes = 0;
  let keyedCount = 0;
  const batches: DecodedBatch<T>[] = [];
  for (const proto of response.batches) {
    const receipt = hexBytes(proto.receipt);
    if (seenReceipts.has(receipt)) throw malformedFetchPage('duplicate receipt');
    seenReceipts.add(receipt);
    const key = proto.key.length > 0 ? Buffer.from(proto.key) : undefined;
    const count = proto.messages.length;
    if (count === 0) throw malformedFetchPage('empty batch');
    if (key === undefined) {
      if (count !== 1) throw malformedFetchPage('keyless batch must be a singleton');
    } else {
      keyedCount++;
      if (keyedCount > limits.maxKeyBatches) {
        throw malformedFetchPage('more keyed batches than requested');
      }
      if (count > limits.maxKeyMessages) {
        throw malformedFetchPage('keyed batch exceeds max_key_messages');
      }
      const hexKey = key.toString('hex');
      if (seenKeys.has(hexKey)) {
        throw malformedFetchPage('same key leased twice in one page');
      }
      seenKeys.add(hexKey);
    }
    totalMessages += count;
    if (totalMessages > limits.maxMessages) {
      throw malformedFetchPage('more messages than requested');
    }
    const messages: { seq: bigint; data: T }[] = [];
    let prevSeq = -1n;
    let wireBytes = BATCH_WIRE_BYTES;
    for (const event of proto.messages) {
      const data = decodeData(event.payload) as T;
      if (key !== undefined && event.seq <= prevSeq) {
        throw malformedFetchPage('keyed batch out of order');
      }
      prevSeq = event.seq;
      wireBytes += event.payload.length + EVENT_WIRE_BYTES;
      messages.push({ seq: event.seq, data });
    }
    totalBytes += wireBytes;
    if (totalBytes > limits.maxBytes + FETCH_PAGE_MIN_BYTES) {
      throw malformedFetchPage('response exceeds the requested byte budget');
    }
    batches.push({ receipt, key, messages, wireBytes });
  }
  return { leaseMs, batches };
}

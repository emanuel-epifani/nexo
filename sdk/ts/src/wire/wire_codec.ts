// AUTO-GENERATED from protocol.json by scripts/gen-wire.mjs — DO NOT EDIT.
import { ProtocolError } from '../errors';

/**
 * Positional wire codec primitives — the single place defining the binary
 * layout of every payload field:
 *   string / bytes : u32 length prefix + raw bytes (UTF-8 for str)
 *   u8/u16/u32/u64/i32/i64 : fixed width big-endian
 *   bool           : u8 (0/1)
 *   enum           : u8 discriminant
 *   T?             : u8 presence flag, then T when set
 *   T[]            : u32 count, then items
 * @internal
 */
export class Cursor {
  constructor(public buf: Buffer, public offset = 0) {}

  private need(len: number): void {
    if (this.offset + len > this.buf.length) {
      throw new ProtocolError(`Payload too short: need ${len} bytes at offset ${this.offset}`);
    }
  }

  u8(): number { this.need(1); return this.buf.readUInt8(this.offset++); }
  u16(): number { this.need(2); const v = this.buf.readUInt16BE(this.offset); this.offset += 2; return v; }
  u32(): number { this.need(4); const v = this.buf.readUInt32BE(this.offset); this.offset += 4; return v; }
  u64(): bigint { this.need(8); const v = this.buf.readBigUInt64BE(this.offset); this.offset += 8; return v; }
  i32(): number { this.need(4); const v = this.buf.readInt32BE(this.offset); this.offset += 4; return v; }
  i64(): bigint { this.need(8); const v = this.buf.readBigInt64BE(this.offset); this.offset += 8; return v; }

  bytes(len: number): Uint8Array {
    this.need(len);
    const v = this.buf.subarray(this.offset, this.offset + len);
    this.offset += len;
    return v;
  }

  /** Length-prefixed (u32 BE) byte block. */
  block(): Uint8Array {
    return this.bytes(this.u32());
  }

  /** Length-prefixed (u32 BE) UTF-8 string. */
  str(): string {
    const len = this.u32();
    this.need(len);
    const s = this.buf.toString('utf8', this.offset, this.offset + len);
    this.offset += len;
    return s;
  }

  remaining(): Uint8Array {
    const v = this.buf.subarray(this.offset);
    this.offset = this.buf.length;
    return v;
  }
}

/**
 * Growable single-pass writer; `finish()` returns the assembled payload.
 * @internal
 */
export class Writer {
  private buf: Buffer;
  private offset = 0;

  constructor(initialSize = 256) {
    this.buf = Buffer.allocUnsafe(initialSize);
  }

  private ensure(extra: number): void {
    const need = this.offset + extra;
    if (need <= this.buf.length) return;
    let next = this.buf.length * 2;
    while (next < need) next *= 2;
    const grown = Buffer.allocUnsafe(next);
    this.buf.copy(grown, 0, 0, this.offset);
    this.buf = grown;
  }

  u8(v: number): this {
    this.ensure(1);
    this.buf.writeUInt8(v, this.offset);
    this.offset += 1;
    return this;
  }

  u16(v: number): this {
    this.ensure(2);
    this.buf.writeUInt16BE(v, this.offset);
    this.offset += 2;
    return this;
  }

  u32(v: number): this {
    this.ensure(4);
    this.buf.writeUInt32BE(v, this.offset);
    this.offset += 4;
    return this;
  }

  u64(v: bigint | number): this {
    this.ensure(8);
    this.buf.writeBigUInt64BE(BigInt(v), this.offset);
    this.offset += 8;
    return this;
  }

  i32(v: number): this {
    this.ensure(4);
    this.buf.writeInt32BE(v, this.offset);
    this.offset += 4;
    return this;
  }

  i64(v: bigint | number): this {
    this.ensure(8);
    this.buf.writeBigInt64BE(BigInt(v), this.offset);
    this.offset += 8;
    return this;
  }

  raw(v: Uint8Array): this {
    this.ensure(v.length);
    this.buf.set(v, this.offset);
    this.offset += v.length;
    return this;
  }

  /** Length-prefixed (u32 BE) byte block. */
  block(v: Uint8Array): this {
    return this.u32(v.length).raw(v);
  }

  /** Length-prefixed (u32 BE) UTF-8 string. */
  str(s: string): this {
    const bytes = Buffer.from(s, 'utf8');
    return this.block(bytes);
  }

  finish(): Buffer {
    return this.buf.subarray(0, this.offset);
  }
}


export const PROTOCOL_VERSION = 14;
export const FRAME_HEADER_SIZE = 11;
export const META_OK = 0;
export const META_ERROR = 1;

export enum FrameType {
  REQUEST = 1,
  RESPONSE = 2,
  PUSH_PUBSUB = 3,
}

export enum ProvisionOutcome {
  UNSPECIFIED = 0,
  CREATED = 1,
  UNCHANGED = 2,
}

export enum NexoErrorCode {
  UNSPECIFIED = 0,
  INTERNAL = 1,
  INVALID_ARGUMENT = 2,
  RESOURCE_NOT_FOUND = 3,
  RESOURCE_CONFIG_CONFLICT = 4,
  NOT_AUTHORIZED = 5,
  FENCED = 6,
  NOT_MEMBER = 7,
  SLOW_CONSUMER = 8,
  STORAGE_ERROR = 9,
  NO_SESSION = 10,
}

export enum BatchDisposition {
  UNSPECIFIED = 0,
  CHECKPOINT = 1,
  RETRY = 2,
  RELEASE = 3,
}

export enum UpdateFailureCode {
  UNSPECIFIED = 0,
  INVALID_ARGUMENT = 1,
  FENCED = 2,
}

export enum SeekTarget {
  UNSPECIFIED = 0,
  BEGINNING = 1,
  END = 2,
}

export interface FrameHeader {
  version: number;
  frameType: FrameType;
  meta: number;
  correlationId: number;
  payloadLen: number;
}

export function writeFrameHeader(w: Writer, v: FrameHeader): void {
  w.u8(v.version);
  w.u8(v.frameType);
  w.u8(v.meta);
  w.u32(v.correlationId);
  w.u32(v.payloadLen);
}

export function decodeFrameHeader(c: Cursor): FrameHeader {
  return {
    version: c.u8(),
    frameType: c.u8() as FrameType,
    meta: c.u8(),
    correlationId: c.u32(),
    payloadLen: c.u32(),
  };
}

export function encodeFrameHeader(v: FrameHeader): Buffer {
  const w = new Writer();
  writeFrameHeader(w, v);
  return w.finish();
}

export interface ErrorDetail {
  code: NexoErrorCode;
  details: Uint8Array;
  message: string;
}

export function writeErrorDetail(w: Writer, v: ErrorDetail): void {
  w.u8(v.code);
  w.block(v.details);
  w.str(v.message);
}

export function decodeErrorDetail(c: Cursor): ErrorDetail {
  return {
    code: c.u8() as NexoErrorCode,
    details: c.block(),
    message: c.str(),
  };
}

export function encodeErrorDetail(v: ErrorDetail): Buffer {
  const w = new Writer();
  writeErrorDetail(w, v);
  return w.finish();
}

export interface SessionHello {
  sessionId: string;
}

export function writeSessionHello(w: Writer, v: SessionHello): void {
  w.str(v.sessionId);
}

export function decodeSessionHello(c: Cursor): SessionHello {
  return {
    sessionId: c.str(),
  };
}

export function encodeSessionHello(v: SessionHello): Buffer {
  const w = new Writer();
  writeSessionHello(w, v);
  return w.finish();
}

export interface SessionReady {
  // empty message
}

export function writeSessionReady(w: Writer, v: SessionReady): void {
  void w; void v;
}

export function decodeSessionReady(c: Cursor): SessionReady {
  void c;
  return {

  };
}

export function encodeSessionReady(v: SessionReady): Buffer {
  const w = new Writer();
  writeSessionReady(w, v);
  return w.finish();
}

export interface MapSetRequest {
  key: string;
  value: Uint8Array;
  ttlSeconds?: bigint | undefined;
}

export function writeMapSetRequest(w: Writer, v: MapSetRequest): void {
  w.str(v.key);
  w.block(v.value);
  if (v.ttlSeconds !== undefined) { w.u8(1); w.u64(v.ttlSeconds); } else { w.u8(0); }
}

export function decodeMapSetRequest(c: Cursor): MapSetRequest {
  return {
    key: c.str(),
    value: c.block(),
    ttlSeconds: c.u8() !== 0 ? c.u64() : undefined,
  };
}

export function encodeMapSetRequest(v: MapSetRequest): Buffer {
  const w = new Writer();
  writeMapSetRequest(w, v);
  return w.finish();
}

export interface MapSetResponse {
  // empty message
}

export function writeMapSetResponse(w: Writer, v: MapSetResponse): void {
  void w; void v;
}

export function decodeMapSetResponse(c: Cursor): MapSetResponse {
  void c;
  return {

  };
}

export function encodeMapSetResponse(v: MapSetResponse): Buffer {
  const w = new Writer();
  writeMapSetResponse(w, v);
  return w.finish();
}

export interface MapGetRequest {
  key: string;
}

export function writeMapGetRequest(w: Writer, v: MapGetRequest): void {
  w.str(v.key);
}

export function decodeMapGetRequest(c: Cursor): MapGetRequest {
  return {
    key: c.str(),
  };
}

export function encodeMapGetRequest(v: MapGetRequest): Buffer {
  const w = new Writer();
  writeMapGetRequest(w, v);
  return w.finish();
}

export interface MapGetResponse {
  value?: Uint8Array | undefined;
}

export function writeMapGetResponse(w: Writer, v: MapGetResponse): void {
  if (v.value !== undefined) { w.u8(1); w.block(v.value); } else { w.u8(0); }
}

export function decodeMapGetResponse(c: Cursor): MapGetResponse {
  return {
    value: c.u8() !== 0 ? c.block() : undefined,
  };
}

export function encodeMapGetResponse(v: MapGetResponse): Buffer {
  const w = new Writer();
  writeMapGetResponse(w, v);
  return w.finish();
}

export interface MapDeleteRequest {
  key: string;
}

export function writeMapDeleteRequest(w: Writer, v: MapDeleteRequest): void {
  w.str(v.key);
}

export function decodeMapDeleteRequest(c: Cursor): MapDeleteRequest {
  return {
    key: c.str(),
  };
}

export function encodeMapDeleteRequest(v: MapDeleteRequest): Buffer {
  const w = new Writer();
  writeMapDeleteRequest(w, v);
  return w.finish();
}

export interface MapDeleteResponse {
  // empty message
}

export function writeMapDeleteResponse(w: Writer, v: MapDeleteResponse): void {
  void w; void v;
}

export function decodeMapDeleteResponse(c: Cursor): MapDeleteResponse {
  void c;
  return {

  };
}

export function encodeMapDeleteResponse(v: MapDeleteResponse): Buffer {
  const w = new Writer();
  writeMapDeleteResponse(w, v);
  return w.finish();
}

export interface MapIncrementRequest {
  key: string;
  delta: bigint;
}

export function writeMapIncrementRequest(w: Writer, v: MapIncrementRequest): void {
  w.str(v.key);
  w.i64(v.delta);
}

export function decodeMapIncrementRequest(c: Cursor): MapIncrementRequest {
  return {
    key: c.str(),
    delta: c.i64(),
  };
}

export function encodeMapIncrementRequest(v: MapIncrementRequest): Buffer {
  const w = new Writer();
  writeMapIncrementRequest(w, v);
  return w.finish();
}

export interface MapIncrementResponse {
  value: bigint;
}

export function writeMapIncrementResponse(w: Writer, v: MapIncrementResponse): void {
  w.i64(v.value);
}

export function decodeMapIncrementResponse(c: Cursor): MapIncrementResponse {
  return {
    value: c.i64(),
  };
}

export function encodeMapIncrementResponse(v: MapIncrementResponse): Buffer {
  const w = new Writer();
  writeMapIncrementResponse(w, v);
  return w.finish();
}

export interface MapClearAllRequest {
  // empty message
}

export function writeMapClearAllRequest(w: Writer, v: MapClearAllRequest): void {
  void w; void v;
}

export function decodeMapClearAllRequest(c: Cursor): MapClearAllRequest {
  void c;
  return {

  };
}

export function encodeMapClearAllRequest(v: MapClearAllRequest): Buffer {
  const w = new Writer();
  writeMapClearAllRequest(w, v);
  return w.finish();
}

export interface MapClearAllResponse {
  deleted: bigint;
}

export function writeMapClearAllResponse(w: Writer, v: MapClearAllResponse): void {
  w.u64(v.deleted);
}

export function decodeMapClearAllResponse(c: Cursor): MapClearAllResponse {
  return {
    deleted: c.u64(),
  };
}

export function encodeMapClearAllResponse(v: MapClearAllResponse): Buffer {
  const w = new Writer();
  writeMapClearAllResponse(w, v);
  return w.finish();
}

export interface MapClearPrefixRequest {
  prefix: string;
}

export function writeMapClearPrefixRequest(w: Writer, v: MapClearPrefixRequest): void {
  w.str(v.prefix);
}

export function decodeMapClearPrefixRequest(c: Cursor): MapClearPrefixRequest {
  return {
    prefix: c.str(),
  };
}

export function encodeMapClearPrefixRequest(v: MapClearPrefixRequest): Buffer {
  const w = new Writer();
  writeMapClearPrefixRequest(w, v);
  return w.finish();
}

export interface MapClearPrefixResponse {
  deleted: bigint;
}

export function writeMapClearPrefixResponse(w: Writer, v: MapClearPrefixResponse): void {
  w.u64(v.deleted);
}

export function decodeMapClearPrefixResponse(c: Cursor): MapClearPrefixResponse {
  return {
    deleted: c.u64(),
  };
}

export function encodeMapClearPrefixResponse(v: MapClearPrefixResponse): Buffer {
  const w = new Writer();
  writeMapClearPrefixResponse(w, v);
  return w.finish();
}

export interface QueueDefinition {
  name: string;
  visibilityTimeoutMs: bigint;
  maxDeliveries: number;
}

export function writeQueueDefinition(w: Writer, v: QueueDefinition): void {
  w.str(v.name);
  w.u64(v.visibilityTimeoutMs);
  w.u32(v.maxDeliveries);
}

export function decodeQueueDefinition(c: Cursor): QueueDefinition {
  return {
    name: c.str(),
    visibilityTimeoutMs: c.u64(),
    maxDeliveries: c.u32(),
  };
}

export function encodeQueueDefinition(v: QueueDefinition): Buffer {
  const w = new Writer();
  writeQueueDefinition(w, v);
  return w.finish();
}

export interface CreateQueueRequest {
  queue: string;
  visibilityTimeoutMs?: bigint | undefined;
  maxDeliveries?: number | undefined;
}

export function writeCreateQueueRequest(w: Writer, v: CreateQueueRequest): void {
  w.str(v.queue);
  if (v.visibilityTimeoutMs !== undefined) { w.u8(1); w.u64(v.visibilityTimeoutMs); } else { w.u8(0); }
  if (v.maxDeliveries !== undefined) { w.u8(1); w.u32(v.maxDeliveries); } else { w.u8(0); }
}

export function decodeCreateQueueRequest(c: Cursor): CreateQueueRequest {
  return {
    queue: c.str(),
    visibilityTimeoutMs: c.u8() !== 0 ? c.u64() : undefined,
    maxDeliveries: c.u8() !== 0 ? c.u32() : undefined,
  };
}

export function encodeCreateQueueRequest(v: CreateQueueRequest): Buffer {
  const w = new Writer();
  writeCreateQueueRequest(w, v);
  return w.finish();
}

export interface CreateQueueResponse {
  outcome: ProvisionOutcome;
  definition: QueueDefinition;
}

export function writeCreateQueueResponse(w: Writer, v: CreateQueueResponse): void {
  w.u8(v.outcome);
  writeQueueDefinition(w, v.definition);
}

export function decodeCreateQueueResponse(c: Cursor): CreateQueueResponse {
  return {
    outcome: c.u8() as ProvisionOutcome,
    definition: decodeQueueDefinition(c),
  };
}

export function encodeCreateQueueResponse(v: CreateQueueResponse): Buffer {
  const w = new Writer();
  writeCreateQueueResponse(w, v);
  return w.finish();
}

export interface PushItem {
  payload: Uint8Array;
  priority?: number | undefined;
}

export function writePushItem(w: Writer, v: PushItem): void {
  w.block(v.payload);
  if (v.priority !== undefined) { w.u8(1); w.u32(v.priority); } else { w.u8(0); }
}

export function decodePushItem(c: Cursor): PushItem {
  return {
    payload: c.block(),
    priority: c.u8() !== 0 ? c.u32() : undefined,
  };
}

export function encodePushItem(v: PushItem): Buffer {
  const w = new Writer();
  writePushItem(w, v);
  return w.finish();
}

export interface PushRequest {
  queue: string;
  items: PushItem[];
}

export function writePushRequest(w: Writer, v: PushRequest): void {
  w.str(v.queue);
  w.u32(v.items.length);
  for (const x of v.items) { writePushItem(w, x); }
}

export function decodePushRequest(c: Cursor): PushRequest {
  return {
    queue: c.str(),
    items: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodePushItem(c); return out; })(),
  };
}

export function encodePushRequest(v: PushRequest): Buffer {
  const w = new Writer();
  writePushRequest(w, v);
  return w.finish();
}

export interface PushResponse {
  // empty message
}

export function writePushResponse(w: Writer, v: PushResponse): void {
  void w; void v;
}

export function decodePushResponse(c: Cursor): PushResponse {
  void c;
  return {

  };
}

export function encodePushResponse(v: PushResponse): Buffer {
  const w = new Writer();
  writePushResponse(w, v);
  return w.finish();
}

export interface QueueMessage {
  id: Uint8Array;
  deliveryToken: bigint;
  payload: Uint8Array;
}

export function writeQueueMessage(w: Writer, v: QueueMessage): void {
  w.block(v.id);
  w.u64(v.deliveryToken);
  w.block(v.payload);
}

export function decodeQueueMessage(c: Cursor): QueueMessage {
  return {
    id: c.block(),
    deliveryToken: c.u64(),
    payload: c.block(),
  };
}

export function encodeQueueMessage(v: QueueMessage): Buffer {
  const w = new Writer();
  writeQueueMessage(w, v);
  return w.finish();
}

export interface ConsumeRequest {
  queue: string;
  batchSize: number;
  waitMs: number;
}

export function writeConsumeRequest(w: Writer, v: ConsumeRequest): void {
  w.str(v.queue);
  w.u32(v.batchSize);
  w.u32(v.waitMs);
}

export function decodeConsumeRequest(c: Cursor): ConsumeRequest {
  return {
    queue: c.str(),
    batchSize: c.u32(),
    waitMs: c.u32(),
  };
}

export function encodeConsumeRequest(v: ConsumeRequest): Buffer {
  const w = new Writer();
  writeConsumeRequest(w, v);
  return w.finish();
}

export interface ConsumeResponse {
  messages: QueueMessage[];
}

export function writeConsumeResponse(w: Writer, v: ConsumeResponse): void {
  w.u32(v.messages.length);
  for (const x of v.messages) { writeQueueMessage(w, x); }
}

export function decodeConsumeResponse(c: Cursor): ConsumeResponse {
  return {
    messages: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodeQueueMessage(c); return out; })(),
  };
}

export function encodeConsumeResponse(v: ConsumeResponse): Buffer {
  const w = new Writer();
  writeConsumeResponse(w, v);
  return w.finish();
}

export interface AckRequest {
  queue: string;
  id: Uint8Array;
  deliveryToken: bigint;
}

export function writeAckRequest(w: Writer, v: AckRequest): void {
  w.str(v.queue);
  w.block(v.id);
  w.u64(v.deliveryToken);
}

export function decodeAckRequest(c: Cursor): AckRequest {
  return {
    queue: c.str(),
    id: c.block(),
    deliveryToken: c.u64(),
  };
}

export function encodeAckRequest(v: AckRequest): Buffer {
  const w = new Writer();
  writeAckRequest(w, v);
  return w.finish();
}

export interface AckResponse {
  found: boolean;
}

export function writeAckResponse(w: Writer, v: AckResponse): void {
  w.u8(v.found ? 1 : 0);
}

export function decodeAckResponse(c: Cursor): AckResponse {
  return {
    found: c.u8() !== 0,
  };
}

export function encodeAckResponse(v: AckResponse): Buffer {
  const w = new Writer();
  writeAckResponse(w, v);
  return w.finish();
}

export interface NackRequest {
  queue: string;
  id: Uint8Array;
  deliveryToken: bigint;
  reason: string;
}

export function writeNackRequest(w: Writer, v: NackRequest): void {
  w.str(v.queue);
  w.block(v.id);
  w.u64(v.deliveryToken);
  w.str(v.reason);
}

export function decodeNackRequest(c: Cursor): NackRequest {
  return {
    queue: c.str(),
    id: c.block(),
    deliveryToken: c.u64(),
    reason: c.str(),
  };
}

export function encodeNackRequest(v: NackRequest): Buffer {
  const w = new Writer();
  writeNackRequest(w, v);
  return w.finish();
}

export interface NackResponse {
  found: boolean;
}

export function writeNackResponse(w: Writer, v: NackResponse): void {
  w.u8(v.found ? 1 : 0);
}

export function decodeNackResponse(c: Cursor): NackResponse {
  return {
    found: c.u8() !== 0,
  };
}

export function encodeNackResponse(v: NackResponse): Buffer {
  const w = new Writer();
  writeNackResponse(w, v);
  return w.finish();
}

export interface QueueLease {
  id: Uint8Array;
  deliveryToken: bigint;
}

export function writeQueueLease(w: Writer, v: QueueLease): void {
  w.block(v.id);
  w.u64(v.deliveryToken);
}

export function decodeQueueLease(c: Cursor): QueueLease {
  return {
    id: c.block(),
    deliveryToken: c.u64(),
  };
}

export function encodeQueueLease(v: QueueLease): Buffer {
  const w = new Writer();
  writeQueueLease(w, v);
  return w.finish();
}

export interface RenewLeasesRequest {
  queue: string;
  leases: QueueLease[];
}

export function writeRenewLeasesRequest(w: Writer, v: RenewLeasesRequest): void {
  w.str(v.queue);
  w.u32(v.leases.length);
  for (const x of v.leases) { writeQueueLease(w, x); }
}

export function decodeRenewLeasesRequest(c: Cursor): RenewLeasesRequest {
  return {
    queue: c.str(),
    leases: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodeQueueLease(c); return out; })(),
  };
}

export function encodeRenewLeasesRequest(v: RenewLeasesRequest): Buffer {
  const w = new Writer();
  writeRenewLeasesRequest(w, v);
  return w.finish();
}

export interface RenewLeasesResponse {
  renewed: number;
}

export function writeRenewLeasesResponse(w: Writer, v: RenewLeasesResponse): void {
  w.u32(v.renewed);
}

export function decodeRenewLeasesResponse(c: Cursor): RenewLeasesResponse {
  return {
    renewed: c.u32(),
  };
}

export function encodeRenewLeasesResponse(v: RenewLeasesResponse): Buffer {
  const w = new Writer();
  writeRenewLeasesResponse(w, v);
  return w.finish();
}

export interface StopWaitingRequest {
  // empty message
}

export function writeStopWaitingRequest(w: Writer, v: StopWaitingRequest): void {
  void w; void v;
}

export function decodeStopWaitingRequest(c: Cursor): StopWaitingRequest {
  void c;
  return {

  };
}

export function encodeStopWaitingRequest(v: StopWaitingRequest): Buffer {
  const w = new Writer();
  writeStopWaitingRequest(w, v);
  return w.finish();
}

export interface StopWaitingResponse {
  // empty message
}

export function writeStopWaitingResponse(w: Writer, v: StopWaitingResponse): void {
  void w; void v;
}

export function decodeStopWaitingResponse(c: Cursor): StopWaitingResponse {
  void c;
  return {

  };
}

export function encodeStopWaitingResponse(v: StopWaitingResponse): Buffer {
  const w = new Writer();
  writeStopWaitingResponse(w, v);
  return w.finish();
}

export interface QueueExistsRequest {
  queue: string;
}

export function writeQueueExistsRequest(w: Writer, v: QueueExistsRequest): void {
  w.str(v.queue);
}

export function decodeQueueExistsRequest(c: Cursor): QueueExistsRequest {
  return {
    queue: c.str(),
  };
}

export function encodeQueueExistsRequest(v: QueueExistsRequest): Buffer {
  const w = new Writer();
  writeQueueExistsRequest(w, v);
  return w.finish();
}

export interface QueueExistsResponse {
  exists: boolean;
}

export function writeQueueExistsResponse(w: Writer, v: QueueExistsResponse): void {
  w.u8(v.exists ? 1 : 0);
}

export function decodeQueueExistsResponse(c: Cursor): QueueExistsResponse {
  return {
    exists: c.u8() !== 0,
  };
}

export function encodeQueueExistsResponse(v: QueueExistsResponse): Buffer {
  const w = new Writer();
  writeQueueExistsResponse(w, v);
  return w.finish();
}

export interface DescribeQueueRequest {
  queue: string;
}

export function writeDescribeQueueRequest(w: Writer, v: DescribeQueueRequest): void {
  w.str(v.queue);
}

export function decodeDescribeQueueRequest(c: Cursor): DescribeQueueRequest {
  return {
    queue: c.str(),
  };
}

export function encodeDescribeQueueRequest(v: DescribeQueueRequest): Buffer {
  const w = new Writer();
  writeDescribeQueueRequest(w, v);
  return w.finish();
}

export interface DescribeQueueResponse {
  definition: QueueDefinition;
}

export function writeDescribeQueueResponse(w: Writer, v: DescribeQueueResponse): void {
  writeQueueDefinition(w, v.definition);
}

export function decodeDescribeQueueResponse(c: Cursor): DescribeQueueResponse {
  return {
    definition: decodeQueueDefinition(c),
  };
}

export function encodeDescribeQueueResponse(v: DescribeQueueResponse): Buffer {
  const w = new Writer();
  writeDescribeQueueResponse(w, v);
  return w.finish();
}

export interface DeleteQueueRequest {
  queue: string;
}

export function writeDeleteQueueRequest(w: Writer, v: DeleteQueueRequest): void {
  w.str(v.queue);
}

export function decodeDeleteQueueRequest(c: Cursor): DeleteQueueRequest {
  return {
    queue: c.str(),
  };
}

export function encodeDeleteQueueRequest(v: DeleteQueueRequest): Buffer {
  const w = new Writer();
  writeDeleteQueueRequest(w, v);
  return w.finish();
}

export interface DeleteQueueResponse {
  // empty message
}

export function writeDeleteQueueResponse(w: Writer, v: DeleteQueueResponse): void {
  void w; void v;
}

export function decodeDeleteQueueResponse(c: Cursor): DeleteQueueResponse {
  void c;
  return {

  };
}

export function encodeDeleteQueueResponse(v: DeleteQueueResponse): Buffer {
  const w = new Writer();
  writeDeleteQueueResponse(w, v);
  return w.finish();
}

export interface DlqMessage {
  id: Uint8Array;
  payload: Uint8Array;
  attempts: number;
  failureReason: string;
}

export function writeDlqMessage(w: Writer, v: DlqMessage): void {
  w.block(v.id);
  w.block(v.payload);
  w.u32(v.attempts);
  w.str(v.failureReason);
}

export function decodeDlqMessage(c: Cursor): DlqMessage {
  return {
    id: c.block(),
    payload: c.block(),
    attempts: c.u32(),
    failureReason: c.str(),
  };
}

export function encodeDlqMessage(v: DlqMessage): Buffer {
  const w = new Writer();
  writeDlqMessage(w, v);
  return w.finish();
}

export interface PeekDlqRequest {
  queue: string;
  limit: number;
  offset: number;
}

export function writePeekDlqRequest(w: Writer, v: PeekDlqRequest): void {
  w.str(v.queue);
  w.u32(v.limit);
  w.u32(v.offset);
}

export function decodePeekDlqRequest(c: Cursor): PeekDlqRequest {
  return {
    queue: c.str(),
    limit: c.u32(),
    offset: c.u32(),
  };
}

export function encodePeekDlqRequest(v: PeekDlqRequest): Buffer {
  const w = new Writer();
  writePeekDlqRequest(w, v);
  return w.finish();
}

export interface PeekDlqResponse {
  total: number;
  messages: DlqMessage[];
}

export function writePeekDlqResponse(w: Writer, v: PeekDlqResponse): void {
  w.u32(v.total);
  w.u32(v.messages.length);
  for (const x of v.messages) { writeDlqMessage(w, x); }
}

export function decodePeekDlqResponse(c: Cursor): PeekDlqResponse {
  return {
    total: c.u32(),
    messages: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodeDlqMessage(c); return out; })(),
  };
}

export function encodePeekDlqResponse(v: PeekDlqResponse): Buffer {
  const w = new Writer();
  writePeekDlqResponse(w, v);
  return w.finish();
}

export interface MoveToQueueRequest {
  queue: string;
  messageId: Uint8Array;
}

export function writeMoveToQueueRequest(w: Writer, v: MoveToQueueRequest): void {
  w.str(v.queue);
  w.block(v.messageId);
}

export function decodeMoveToQueueRequest(c: Cursor): MoveToQueueRequest {
  return {
    queue: c.str(),
    messageId: c.block(),
  };
}

export function encodeMoveToQueueRequest(v: MoveToQueueRequest): Buffer {
  const w = new Writer();
  writeMoveToQueueRequest(w, v);
  return w.finish();
}

export interface MoveToQueueResponse {
  found: boolean;
}

export function writeMoveToQueueResponse(w: Writer, v: MoveToQueueResponse): void {
  w.u8(v.found ? 1 : 0);
}

export function decodeMoveToQueueResponse(c: Cursor): MoveToQueueResponse {
  return {
    found: c.u8() !== 0,
  };
}

export function encodeMoveToQueueResponse(v: MoveToQueueResponse): Buffer {
  const w = new Writer();
  writeMoveToQueueResponse(w, v);
  return w.finish();
}

export interface DeleteDlqRequest {
  queue: string;
  messageId: Uint8Array;
}

export function writeDeleteDlqRequest(w: Writer, v: DeleteDlqRequest): void {
  w.str(v.queue);
  w.block(v.messageId);
}

export function decodeDeleteDlqRequest(c: Cursor): DeleteDlqRequest {
  return {
    queue: c.str(),
    messageId: c.block(),
  };
}

export function encodeDeleteDlqRequest(v: DeleteDlqRequest): Buffer {
  const w = new Writer();
  writeDeleteDlqRequest(w, v);
  return w.finish();
}

export interface DeleteDlqResponse {
  found: boolean;
}

export function writeDeleteDlqResponse(w: Writer, v: DeleteDlqResponse): void {
  w.u8(v.found ? 1 : 0);
}

export function decodeDeleteDlqResponse(c: Cursor): DeleteDlqResponse {
  return {
    found: c.u8() !== 0,
  };
}

export function encodeDeleteDlqResponse(v: DeleteDlqResponse): Buffer {
  const w = new Writer();
  writeDeleteDlqResponse(w, v);
  return w.finish();
}

export interface PurgeDlqRequest {
  queue: string;
}

export function writePurgeDlqRequest(w: Writer, v: PurgeDlqRequest): void {
  w.str(v.queue);
}

export function decodePurgeDlqRequest(c: Cursor): PurgeDlqRequest {
  return {
    queue: c.str(),
  };
}

export function encodePurgeDlqRequest(v: PurgeDlqRequest): Buffer {
  const w = new Writer();
  writePurgeDlqRequest(w, v);
  return w.finish();
}

export interface PurgeDlqResponse {
  purged: number;
}

export function writePurgeDlqResponse(w: Writer, v: PurgeDlqResponse): void {
  w.u32(v.purged);
}

export function decodePurgeDlqResponse(c: Cursor): PurgeDlqResponse {
  return {
    purged: c.u32(),
  };
}

export function encodePurgeDlqResponse(v: PurgeDlqResponse): Buffer {
  const w = new Writer();
  writePurgeDlqResponse(w, v);
  return w.finish();
}

export interface PublishRequest {
  topic: string;
  payload: Uint8Array;
  retain: boolean;
  clear: boolean;
  ttlSeconds?: number | undefined;
}

export function writePublishRequest(w: Writer, v: PublishRequest): void {
  w.str(v.topic);
  w.block(v.payload);
  w.u8(v.retain ? 1 : 0);
  w.u8(v.clear ? 1 : 0);
  if (v.ttlSeconds !== undefined) { w.u8(1); w.u32(v.ttlSeconds); } else { w.u8(0); }
}

export function decodePublishRequest(c: Cursor): PublishRequest {
  return {
    topic: c.str(),
    payload: c.block(),
    retain: c.u8() !== 0,
    clear: c.u8() !== 0,
    ttlSeconds: c.u8() !== 0 ? c.u32() : undefined,
  };
}

export function encodePublishRequest(v: PublishRequest): Buffer {
  const w = new Writer();
  writePublishRequest(w, v);
  return w.finish();
}

export interface PublishResponse {
  recipients: number;
}

export function writePublishResponse(w: Writer, v: PublishResponse): void {
  w.u32(v.recipients);
}

export function decodePublishResponse(c: Cursor): PublishResponse {
  return {
    recipients: c.u32(),
  };
}

export function encodePublishResponse(v: PublishResponse): Buffer {
  const w = new Writer();
  writePublishResponse(w, v);
  return w.finish();
}

export interface SubscribeRequest {
  sessionId: string;
  topic: string;
}

export function writeSubscribeRequest(w: Writer, v: SubscribeRequest): void {
  w.str(v.sessionId);
  w.str(v.topic);
}

export function decodeSubscribeRequest(c: Cursor): SubscribeRequest {
  return {
    sessionId: c.str(),
    topic: c.str(),
  };
}

export function encodeSubscribeRequest(v: SubscribeRequest): Buffer {
  const w = new Writer();
  writeSubscribeRequest(w, v);
  return w.finish();
}

export interface SubscribeResponse {
  // empty message
}

export function writeSubscribeResponse(w: Writer, v: SubscribeResponse): void {
  void w; void v;
}

export function decodeSubscribeResponse(c: Cursor): SubscribeResponse {
  void c;
  return {

  };
}

export function encodeSubscribeResponse(v: SubscribeResponse): Buffer {
  const w = new Writer();
  writeSubscribeResponse(w, v);
  return w.finish();
}

export interface UnsubscribeRequest {
  sessionId: string;
  topic: string;
}

export function writeUnsubscribeRequest(w: Writer, v: UnsubscribeRequest): void {
  w.str(v.sessionId);
  w.str(v.topic);
}

export function decodeUnsubscribeRequest(c: Cursor): UnsubscribeRequest {
  return {
    sessionId: c.str(),
    topic: c.str(),
  };
}

export function encodeUnsubscribeRequest(v: UnsubscribeRequest): Buffer {
  const w = new Writer();
  writeUnsubscribeRequest(w, v);
  return w.finish();
}

export interface UnsubscribeResponse {
  // empty message
}

export function writeUnsubscribeResponse(w: Writer, v: UnsubscribeResponse): void {
  void w; void v;
}

export function decodeUnsubscribeResponse(c: Cursor): UnsubscribeResponse {
  void c;
  return {

  };
}

export function encodeUnsubscribeResponse(v: UnsubscribeResponse): Buffer {
  const w = new Writer();
  writeUnsubscribeResponse(w, v);
  return w.finish();
}

export interface PubSubMessage {
  topic: string;
  payload: Uint8Array;
  replayPattern?: string | undefined;
}

export function writePubSubMessage(w: Writer, v: PubSubMessage): void {
  w.str(v.topic);
  w.block(v.payload);
  if (v.replayPattern !== undefined) { w.u8(1); w.str(v.replayPattern); } else { w.u8(0); }
}

export function decodePubSubMessage(c: Cursor): PubSubMessage {
  return {
    topic: c.str(),
    payload: c.block(),
    replayPattern: c.u8() !== 0 ? c.str() : undefined,
  };
}

export function encodePubSubMessage(v: PubSubMessage): Buffer {
  const w = new Writer();
  writePubSubMessage(w, v);
  return w.finish();
}

export interface ConsumerIdentity {
  sessionId: string;
  consumerId: string;
  epoch: Uint8Array;
}

export function writeConsumerIdentity(w: Writer, v: ConsumerIdentity): void {
  w.str(v.sessionId);
  w.str(v.consumerId);
  w.block(v.epoch);
}

export function decodeConsumerIdentity(c: Cursor): ConsumerIdentity {
  return {
    sessionId: c.str(),
    consumerId: c.str(),
    epoch: c.block(),
  };
}

export function encodeConsumerIdentity(v: ConsumerIdentity): Buffer {
  const w = new Writer();
  writeConsumerIdentity(w, v);
  return w.finish();
}

export interface StreamDefinition {
  name: string;
  retentionMaxAgeMs?: bigint | undefined;
  retentionMaxBytes?: bigint | undefined;
  maxAckPending: bigint;
  maxAckPendingBytes: bigint;
  ackWaitMs: bigint;
  maxDeliveries: number;
}

export function writeStreamDefinition(w: Writer, v: StreamDefinition): void {
  w.str(v.name);
  if (v.retentionMaxAgeMs !== undefined) { w.u8(1); w.u64(v.retentionMaxAgeMs); } else { w.u8(0); }
  if (v.retentionMaxBytes !== undefined) { w.u8(1); w.u64(v.retentionMaxBytes); } else { w.u8(0); }
  w.u64(v.maxAckPending);
  w.u64(v.maxAckPendingBytes);
  w.u64(v.ackWaitMs);
  w.u32(v.maxDeliveries);
}

export function decodeStreamDefinition(c: Cursor): StreamDefinition {
  return {
    name: c.str(),
    retentionMaxAgeMs: c.u8() !== 0 ? c.u64() : undefined,
    retentionMaxBytes: c.u8() !== 0 ? c.u64() : undefined,
    maxAckPending: c.u64(),
    maxAckPendingBytes: c.u64(),
    ackWaitMs: c.u64(),
    maxDeliveries: c.u32(),
  };
}

export function encodeStreamDefinition(v: StreamDefinition): Buffer {
  const w = new Writer();
  writeStreamDefinition(w, v);
  return w.finish();
}

export interface CreateStreamRequest {
  stream: string;
  retentionMaxAgeMs?: bigint | undefined;
  retentionMaxBytes?: bigint | undefined;
}

export function writeCreateStreamRequest(w: Writer, v: CreateStreamRequest): void {
  w.str(v.stream);
  if (v.retentionMaxAgeMs !== undefined) { w.u8(1); w.u64(v.retentionMaxAgeMs); } else { w.u8(0); }
  if (v.retentionMaxBytes !== undefined) { w.u8(1); w.u64(v.retentionMaxBytes); } else { w.u8(0); }
}

export function decodeCreateStreamRequest(c: Cursor): CreateStreamRequest {
  return {
    stream: c.str(),
    retentionMaxAgeMs: c.u8() !== 0 ? c.u64() : undefined,
    retentionMaxBytes: c.u8() !== 0 ? c.u64() : undefined,
  };
}

export function encodeCreateStreamRequest(v: CreateStreamRequest): Buffer {
  const w = new Writer();
  writeCreateStreamRequest(w, v);
  return w.finish();
}

export interface CreateStreamResponse {
  outcome: ProvisionOutcome;
  definition: StreamDefinition;
}

export function writeCreateStreamResponse(w: Writer, v: CreateStreamResponse): void {
  w.u8(v.outcome);
  writeStreamDefinition(w, v.definition);
}

export function decodeCreateStreamResponse(c: Cursor): CreateStreamResponse {
  return {
    outcome: c.u8() as ProvisionOutcome,
    definition: decodeStreamDefinition(c),
  };
}

export function encodeCreateStreamResponse(v: CreateStreamResponse): Buffer {
  const w = new Writer();
  writeCreateStreamResponse(w, v);
  return w.finish();
}

export interface StreamPubItem {
  key: Uint8Array;
  payload: Uint8Array;
}

export function writeStreamPubItem(w: Writer, v: StreamPubItem): void {
  w.block(v.key);
  w.block(v.payload);
}

export function decodeStreamPubItem(c: Cursor): StreamPubItem {
  return {
    key: c.block(),
    payload: c.block(),
  };
}

export function encodeStreamPubItem(v: StreamPubItem): Buffer {
  const w = new Writer();
  writeStreamPubItem(w, v);
  return w.finish();
}

export interface StreamServicePublishRequest {
  stream: string;
  items: StreamPubItem[];
}

export function writeStreamServicePublishRequest(w: Writer, v: StreamServicePublishRequest): void {
  w.str(v.stream);
  w.u32(v.items.length);
  for (const x of v.items) { writeStreamPubItem(w, x); }
}

export function decodeStreamServicePublishRequest(c: Cursor): StreamServicePublishRequest {
  return {
    stream: c.str(),
    items: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodeStreamPubItem(c); return out; })(),
  };
}

export function encodeStreamServicePublishRequest(v: StreamServicePublishRequest): Buffer {
  const w = new Writer();
  writeStreamServicePublishRequest(w, v);
  return w.finish();
}

export interface StreamServicePublishResponse {
  seqs: bigint[];
}

export function writeStreamServicePublishResponse(w: Writer, v: StreamServicePublishResponse): void {
  w.u32(v.seqs.length);
  for (const x of v.seqs) { w.u64(x); }
}

export function decodeStreamServicePublishResponse(c: Cursor): StreamServicePublishResponse {
  return {
    seqs: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = c.u64(); return out; })(),
  };
}

export function encodeStreamServicePublishResponse(v: StreamServicePublishResponse): Buffer {
  const w = new Writer();
  writeStreamServicePublishResponse(w, v);
  return w.finish();
}

export interface FetchLimits {
  maxMessages: number;
  maxKeyMessages: number;
  maxKeyBatches: number;
  maxBytes: number;
}

export function writeFetchLimits(w: Writer, v: FetchLimits): void {
  w.u32(v.maxMessages);
  w.u32(v.maxKeyMessages);
  w.u32(v.maxKeyBatches);
  w.u32(v.maxBytes);
}

export function decodeFetchLimits(c: Cursor): FetchLimits {
  return {
    maxMessages: c.u32(),
    maxKeyMessages: c.u32(),
    maxKeyBatches: c.u32(),
    maxBytes: c.u32(),
  };
}

export function encodeFetchLimits(v: FetchLimits): Buffer {
  const w = new Writer();
  writeFetchLimits(w, v);
  return w.finish();
}

export interface FetchRequest {
  stream: string;
  group: string;
  identity: ConsumerIdentity;
  limits: FetchLimits;
  waitMs: number;
}

export function writeFetchRequest(w: Writer, v: FetchRequest): void {
  w.str(v.stream);
  w.str(v.group);
  writeConsumerIdentity(w, v.identity);
  writeFetchLimits(w, v.limits);
  w.u32(v.waitMs);
}

export function decodeFetchRequest(c: Cursor): FetchRequest {
  return {
    stream: c.str(),
    group: c.str(),
    identity: decodeConsumerIdentity(c),
    limits: decodeFetchLimits(c),
    waitMs: c.u32(),
  };
}

export function encodeFetchRequest(v: FetchRequest): Buffer {
  const w = new Writer();
  writeFetchRequest(w, v);
  return w.finish();
}

export interface StreamMessage {
  seq: bigint;
  timestamp: bigint;
  payload: Uint8Array;
}

export function writeStreamMessage(w: Writer, v: StreamMessage): void {
  w.u64(v.seq);
  w.u64(v.timestamp);
  w.block(v.payload);
}

export function decodeStreamMessage(c: Cursor): StreamMessage {
  return {
    seq: c.u64(),
    timestamp: c.u64(),
    payload: c.block(),
  };
}

export function encodeStreamMessage(v: StreamMessage): Buffer {
  const w = new Writer();
  writeStreamMessage(w, v);
  return w.finish();
}

export interface FetchBatch {
  receipt: Uint8Array;
  key: Uint8Array;
  messages: StreamMessage[];
}

export function writeFetchBatch(w: Writer, v: FetchBatch): void {
  w.block(v.receipt);
  w.block(v.key);
  w.u32(v.messages.length);
  for (const x of v.messages) { writeStreamMessage(w, x); }
}

export function decodeFetchBatch(c: Cursor): FetchBatch {
  return {
    receipt: c.block(),
    key: c.block(),
    messages: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodeStreamMessage(c); return out; })(),
  };
}

export function encodeFetchBatch(v: FetchBatch): Buffer {
  const w = new Writer();
  writeFetchBatch(w, v);
  return w.finish();
}

export interface FetchResponse {
  leaseMs: bigint;
  batches: FetchBatch[];
}

export function writeFetchResponse(w: Writer, v: FetchResponse): void {
  w.u64(v.leaseMs);
  w.u32(v.batches.length);
  for (const x of v.batches) { writeFetchBatch(w, x); }
}

export function decodeFetchResponse(c: Cursor): FetchResponse {
  return {
    leaseMs: c.u64(),
    batches: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodeFetchBatch(c); return out; })(),
  };
}

export function encodeFetchResponse(v: FetchResponse): Buffer {
  const w = new Writer();
  writeFetchResponse(w, v);
  return w.finish();
}

export interface JoinGroupRequest {
  stream: string;
  group: string;
  sessionId: string;
}

export function writeJoinGroupRequest(w: Writer, v: JoinGroupRequest): void {
  w.str(v.stream);
  w.str(v.group);
  w.str(v.sessionId);
}

export function decodeJoinGroupRequest(c: Cursor): JoinGroupRequest {
  return {
    stream: c.str(),
    group: c.str(),
    sessionId: c.str(),
  };
}

export function encodeJoinGroupRequest(v: JoinGroupRequest): Buffer {
  const w = new Writer();
  writeJoinGroupRequest(w, v);
  return w.finish();
}

export interface JoinGroupResponse {
  ackFloor: bigint;
  epoch: Uint8Array;
  consumerId: string;
}

export function writeJoinGroupResponse(w: Writer, v: JoinGroupResponse): void {
  w.u64(v.ackFloor);
  w.block(v.epoch);
  w.str(v.consumerId);
}

export function decodeJoinGroupResponse(c: Cursor): JoinGroupResponse {
  return {
    ackFloor: c.u64(),
    epoch: c.block(),
    consumerId: c.str(),
  };
}

export function encodeJoinGroupResponse(v: JoinGroupResponse): Buffer {
  const w = new Writer();
  writeJoinGroupResponse(w, v);
  return w.finish();
}

export interface LeaveGroupRequest {
  stream: string;
  group: string;
  identity: ConsumerIdentity;
}

export function writeLeaveGroupRequest(w: Writer, v: LeaveGroupRequest): void {
  w.str(v.stream);
  w.str(v.group);
  writeConsumerIdentity(w, v.identity);
}

export function decodeLeaveGroupRequest(c: Cursor): LeaveGroupRequest {
  return {
    stream: c.str(),
    group: c.str(),
    identity: decodeConsumerIdentity(c),
  };
}

export function encodeLeaveGroupRequest(v: LeaveGroupRequest): Buffer {
  const w = new Writer();
  writeLeaveGroupRequest(w, v);
  return w.finish();
}

export interface LeaveGroupResponse {
  // empty message
}

export function writeLeaveGroupResponse(w: Writer, v: LeaveGroupResponse): void {
  void w; void v;
}

export function decodeLeaveGroupResponse(c: Cursor): LeaveGroupResponse {
  void c;
  return {

  };
}

export function encodeLeaveGroupResponse(v: LeaveGroupResponse): Buffer {
  const w = new Writer();
  writeLeaveGroupResponse(w, v);
  return w.finish();
}

export interface BatchUpdate {
  receipt: Uint8Array;
  completed: number;
  disposition: BatchDisposition;
}

export function writeBatchUpdate(w: Writer, v: BatchUpdate): void {
  w.block(v.receipt);
  w.u32(v.completed);
  w.u8(v.disposition);
}

export function decodeBatchUpdate(c: Cursor): BatchUpdate {
  return {
    receipt: c.block(),
    completed: c.u32(),
    disposition: c.u8() as BatchDisposition,
  };
}

export function encodeBatchUpdate(v: BatchUpdate): Buffer {
  const w = new Writer();
  writeBatchUpdate(w, v);
  return w.finish();
}

export interface UpdateBatchRequest {
  stream: string;
  group: string;
  identity: ConsumerIdentity;
  receipt: Uint8Array;
  completed: number;
  disposition: BatchDisposition;
}

export function writeUpdateBatchRequest(w: Writer, v: UpdateBatchRequest): void {
  w.str(v.stream);
  w.str(v.group);
  writeConsumerIdentity(w, v.identity);
  w.block(v.receipt);
  w.u32(v.completed);
  w.u8(v.disposition);
}

export function decodeUpdateBatchRequest(c: Cursor): UpdateBatchRequest {
  return {
    stream: c.str(),
    group: c.str(),
    identity: decodeConsumerIdentity(c),
    receipt: c.block(),
    completed: c.u32(),
    disposition: c.u8() as BatchDisposition,
  };
}

export function encodeUpdateBatchRequest(v: UpdateBatchRequest): Buffer {
  const w = new Writer();
  writeUpdateBatchRequest(w, v);
  return w.finish();
}

export interface UpdateBatchResponse {
  // empty message
}

export function writeUpdateBatchResponse(w: Writer, v: UpdateBatchResponse): void {
  void w; void v;
}

export function decodeUpdateBatchResponse(c: Cursor): UpdateBatchResponse {
  void c;
  return {

  };
}

export function encodeUpdateBatchResponse(v: UpdateBatchResponse): Buffer {
  const w = new Writer();
  writeUpdateBatchResponse(w, v);
  return w.finish();
}

export interface UpdateBatchesRequest {
  stream: string;
  group: string;
  identity: ConsumerIdentity;
  updates: BatchUpdate[];
}

export function writeUpdateBatchesRequest(w: Writer, v: UpdateBatchesRequest): void {
  w.str(v.stream);
  w.str(v.group);
  writeConsumerIdentity(w, v.identity);
  w.u32(v.updates.length);
  for (const x of v.updates) { writeBatchUpdate(w, x); }
}

export function decodeUpdateBatchesRequest(c: Cursor): UpdateBatchesRequest {
  return {
    stream: c.str(),
    group: c.str(),
    identity: decodeConsumerIdentity(c),
    updates: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodeBatchUpdate(c); return out; })(),
  };
}

export function encodeUpdateBatchesRequest(v: UpdateBatchesRequest): Buffer {
  const w = new Writer();
  writeUpdateBatchesRequest(w, v);
  return w.finish();
}

export interface UpdateFailure {
  receipt: Uint8Array;
  code: UpdateFailureCode;
}

export function writeUpdateFailure(w: Writer, v: UpdateFailure): void {
  w.block(v.receipt);
  w.u8(v.code);
}

export function decodeUpdateFailure(c: Cursor): UpdateFailure {
  return {
    receipt: c.block(),
    code: c.u8() as UpdateFailureCode,
  };
}

export function encodeUpdateFailure(v: UpdateFailure): Buffer {
  const w = new Writer();
  writeUpdateFailure(w, v);
  return w.finish();
}

export interface UpdateBatchesResponse {
  failures: UpdateFailure[];
}

export function writeUpdateBatchesResponse(w: Writer, v: UpdateBatchesResponse): void {
  w.u32(v.failures.length);
  for (const x of v.failures) { writeUpdateFailure(w, x); }
}

export function decodeUpdateBatchesResponse(c: Cursor): UpdateBatchesResponse {
  return {
    failures: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodeUpdateFailure(c); return out; })(),
  };
}

export function encodeUpdateBatchesResponse(v: UpdateBatchesResponse): Buffer {
  const w = new Writer();
  writeUpdateBatchesResponse(w, v);
  return w.finish();
}

export interface SeekRequest {
  stream: string;
  group: string;
  target: SeekTarget;
}

export function writeSeekRequest(w: Writer, v: SeekRequest): void {
  w.str(v.stream);
  w.str(v.group);
  w.u8(v.target);
}

export function decodeSeekRequest(c: Cursor): SeekRequest {
  return {
    stream: c.str(),
    group: c.str(),
    target: c.u8() as SeekTarget,
  };
}

export function encodeSeekRequest(v: SeekRequest): Buffer {
  const w = new Writer();
  writeSeekRequest(w, v);
  return w.finish();
}

export interface SeekResponse {
  // empty message
}

export function writeSeekResponse(w: Writer, v: SeekResponse): void {
  void w; void v;
}

export function decodeSeekResponse(c: Cursor): SeekResponse {
  void c;
  return {

  };
}

export function encodeSeekResponse(v: SeekResponse): Buffer {
  const w = new Writer();
  writeSeekResponse(w, v);
  return w.finish();
}

export interface StreamExistsRequest {
  stream: string;
}

export function writeStreamExistsRequest(w: Writer, v: StreamExistsRequest): void {
  w.str(v.stream);
}

export function decodeStreamExistsRequest(c: Cursor): StreamExistsRequest {
  return {
    stream: c.str(),
  };
}

export function encodeStreamExistsRequest(v: StreamExistsRequest): Buffer {
  const w = new Writer();
  writeStreamExistsRequest(w, v);
  return w.finish();
}

export interface StreamExistsResponse {
  exists: boolean;
}

export function writeStreamExistsResponse(w: Writer, v: StreamExistsResponse): void {
  w.u8(v.exists ? 1 : 0);
}

export function decodeStreamExistsResponse(c: Cursor): StreamExistsResponse {
  return {
    exists: c.u8() !== 0,
  };
}

export function encodeStreamExistsResponse(v: StreamExistsResponse): Buffer {
  const w = new Writer();
  writeStreamExistsResponse(w, v);
  return w.finish();
}

export interface DescribeStreamRequest {
  stream: string;
}

export function writeDescribeStreamRequest(w: Writer, v: DescribeStreamRequest): void {
  w.str(v.stream);
}

export function decodeDescribeStreamRequest(c: Cursor): DescribeStreamRequest {
  return {
    stream: c.str(),
  };
}

export function encodeDescribeStreamRequest(v: DescribeStreamRequest): Buffer {
  const w = new Writer();
  writeDescribeStreamRequest(w, v);
  return w.finish();
}

export interface DescribeStreamResponse {
  definition: StreamDefinition;
}

export function writeDescribeStreamResponse(w: Writer, v: DescribeStreamResponse): void {
  writeStreamDefinition(w, v.definition);
}

export function decodeDescribeStreamResponse(c: Cursor): DescribeStreamResponse {
  return {
    definition: decodeStreamDefinition(c),
  };
}

export function encodeDescribeStreamResponse(v: DescribeStreamResponse): Buffer {
  const w = new Writer();
  writeDescribeStreamResponse(w, v);
  return w.finish();
}

export interface DeleteStreamRequest {
  stream: string;
}

export function writeDeleteStreamRequest(w: Writer, v: DeleteStreamRequest): void {
  w.str(v.stream);
}

export function decodeDeleteStreamRequest(c: Cursor): DeleteStreamRequest {
  return {
    stream: c.str(),
  };
}

export function encodeDeleteStreamRequest(v: DeleteStreamRequest): Buffer {
  const w = new Writer();
  writeDeleteStreamRequest(w, v);
  return w.finish();
}

export interface DeleteStreamResponse {
  // empty message
}

export function writeDeleteStreamResponse(w: Writer, v: DeleteStreamResponse): void {
  void w; void v;
}

export function decodeDeleteStreamResponse(c: Cursor): DeleteStreamResponse {
  void c;
  return {

  };
}

export function encodeDeleteStreamResponse(v: DeleteStreamResponse): Buffer {
  const w = new Writer();
  writeDeleteStreamResponse(w, v);
  return w.finish();
}

export interface DlsEntry {
  seq: bigint;
  reason: string;
  attempts: number;
  key: Uint8Array;
}

export function writeDlsEntry(w: Writer, v: DlsEntry): void {
  w.u64(v.seq);
  w.str(v.reason);
  w.u32(v.attempts);
  w.block(v.key);
}

export function decodeDlsEntry(c: Cursor): DlsEntry {
  return {
    seq: c.u64(),
    reason: c.str(),
    attempts: c.u32(),
    key: c.block(),
  };
}

export function encodeDlsEntry(v: DlsEntry): Buffer {
  const w = new Writer();
  writeDlsEntry(w, v);
  return w.finish();
}

export interface PeekDlsRequest {
  stream: string;
  group: string;
  limit: number;
  offset: number;
}

export function writePeekDlsRequest(w: Writer, v: PeekDlsRequest): void {
  w.str(v.stream);
  w.str(v.group);
  w.u32(v.limit);
  w.u32(v.offset);
}

export function decodePeekDlsRequest(c: Cursor): PeekDlsRequest {
  return {
    stream: c.str(),
    group: c.str(),
    limit: c.u32(),
    offset: c.u32(),
  };
}

export function encodePeekDlsRequest(v: PeekDlsRequest): Buffer {
  const w = new Writer();
  writePeekDlsRequest(w, v);
  return w.finish();
}

export interface PeekDlsResponse {
  entries: DlsEntry[];
}

export function writePeekDlsResponse(w: Writer, v: PeekDlsResponse): void {
  w.u32(v.entries.length);
  for (const x of v.entries) { writeDlsEntry(w, x); }
}

export function decodePeekDlsResponse(c: Cursor): PeekDlsResponse {
  return {
    entries: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = decodeDlsEntry(c); return out; })(),
  };
}

export function encodePeekDlsResponse(v: PeekDlsResponse): Buffer {
  const w = new Writer();
  writePeekDlsResponse(w, v);
  return w.finish();
}

export interface MoveToStreamRequest {
  stream: string;
  group: string;
  seq: bigint;
}

export function writeMoveToStreamRequest(w: Writer, v: MoveToStreamRequest): void {
  w.str(v.stream);
  w.str(v.group);
  w.u64(v.seq);
}

export function decodeMoveToStreamRequest(c: Cursor): MoveToStreamRequest {
  return {
    stream: c.str(),
    group: c.str(),
    seq: c.u64(),
  };
}

export function encodeMoveToStreamRequest(v: MoveToStreamRequest): Buffer {
  const w = new Writer();
  writeMoveToStreamRequest(w, v);
  return w.finish();
}

export interface MoveToStreamResponse {
  // empty message
}

export function writeMoveToStreamResponse(w: Writer, v: MoveToStreamResponse): void {
  void w; void v;
}

export function decodeMoveToStreamResponse(c: Cursor): MoveToStreamResponse {
  void c;
  return {

  };
}

export function encodeMoveToStreamResponse(v: MoveToStreamResponse): Buffer {
  const w = new Writer();
  writeMoveToStreamResponse(w, v);
  return w.finish();
}

export interface DeleteDlsRequest {
  stream: string;
  group: string;
  seq: bigint;
}

export function writeDeleteDlsRequest(w: Writer, v: DeleteDlsRequest): void {
  w.str(v.stream);
  w.str(v.group);
  w.u64(v.seq);
}

export function decodeDeleteDlsRequest(c: Cursor): DeleteDlsRequest {
  return {
    stream: c.str(),
    group: c.str(),
    seq: c.u64(),
  };
}

export function encodeDeleteDlsRequest(v: DeleteDlsRequest): Buffer {
  const w = new Writer();
  writeDeleteDlsRequest(w, v);
  return w.finish();
}

export interface DeleteDlsResponse {
  // empty message
}

export function writeDeleteDlsResponse(w: Writer, v: DeleteDlsResponse): void {
  void w; void v;
}

export function decodeDeleteDlsResponse(c: Cursor): DeleteDlsResponse {
  void c;
  return {

  };
}

export function encodeDeleteDlsResponse(v: DeleteDlsResponse): Buffer {
  const w = new Writer();
  writeDeleteDlsResponse(w, v);
  return w.finish();
}

export interface PurgeDlsRequest {
  stream: string;
  group: string;
}

export function writePurgeDlsRequest(w: Writer, v: PurgeDlsRequest): void {
  w.str(v.stream);
  w.str(v.group);
}

export function decodePurgeDlsRequest(c: Cursor): PurgeDlsRequest {
  return {
    stream: c.str(),
    group: c.str(),
  };
}

export function encodePurgeDlsRequest(v: PurgeDlsRequest): Buffer {
  const w = new Writer();
  writePurgeDlsRequest(w, v);
  return w.finish();
}

export interface PurgeDlsResponse {
  purged: number;
}

export function writePurgeDlsResponse(w: Writer, v: PurgeDlsResponse): void {
  w.u32(v.purged);
}

export function decodePurgeDlsResponse(c: Cursor): PurgeDlsResponse {
  return {
    purged: c.u32(),
  };
}

export function encodePurgeDlsResponse(v: PurgeDlsResponse): Buffer {
  const w = new Writer();
  writePurgeDlsResponse(w, v);
  return w.finish();
}

export const OP_IDS = {
  sessionHello: 1,
  mapSet: 10,
  mapGet: 11,
  mapDelete: 12,
  mapIncrement: 13,
  mapClearAll: 14,
  mapClearPrefix: 15,
  createQueue: 20,
  push: 21,
  consume: 22,
  ack: 23,
  nack: 24,
  queueExists: 25,
  describeQueue: 26,
  deleteQueue: 27,
  peekDlq: 28,
  moveToQueue: 29,
  deleteDlq: 30,
  purgeDlq: 31,
  renewLeases: 32,
  stopWaiting: 33,
  publish: 40,
  subscribe: 41,
  unsubscribe: 42,
  createStream: 50,
  streamPublish: 51,
  fetch: 52,
  joinGroup: 53,
  updateBatch: 54,
  updateBatches: 55,
  seek: 56,
  streamExists: 57,
  describeStream: 58,
  deleteStream: 59,
  leaveGroup: 60,
  peekDls: 61,
  moveToStream: 62,
  deleteDls: 63,
  purgeDls: 64,
} as const;

export type OpName = keyof typeof OP_IDS;

export const RES_DECODERS = {
  sessionHello: decodeSessionReady,
  mapSet: decodeMapSetResponse,
  mapGet: decodeMapGetResponse,
  mapDelete: decodeMapDeleteResponse,
  mapIncrement: decodeMapIncrementResponse,
  mapClearAll: decodeMapClearAllResponse,
  mapClearPrefix: decodeMapClearPrefixResponse,
  createQueue: decodeCreateQueueResponse,
  push: decodePushResponse,
  consume: decodeConsumeResponse,
  ack: decodeAckResponse,
  nack: decodeNackResponse,
  queueExists: decodeQueueExistsResponse,
  describeQueue: decodeDescribeQueueResponse,
  deleteQueue: decodeDeleteQueueResponse,
  peekDlq: decodePeekDlqResponse,
  moveToQueue: decodeMoveToQueueResponse,
  deleteDlq: decodeDeleteDlqResponse,
  purgeDlq: decodePurgeDlqResponse,
  renewLeases: decodeRenewLeasesResponse,
  stopWaiting: decodeStopWaitingResponse,
  publish: decodePublishResponse,
  subscribe: decodeSubscribeResponse,
  unsubscribe: decodeUnsubscribeResponse,
  createStream: decodeCreateStreamResponse,
  streamPublish: decodeStreamServicePublishResponse,
  fetch: decodeFetchResponse,
  joinGroup: decodeJoinGroupResponse,
  updateBatch: decodeUpdateBatchResponse,
  updateBatches: decodeUpdateBatchesResponse,
  seek: decodeSeekResponse,
  streamExists: decodeStreamExistsResponse,
  describeStream: decodeDescribeStreamResponse,
  deleteStream: decodeDeleteStreamResponse,
  leaveGroup: decodeLeaveGroupResponse,
  peekDls: decodePeekDlsResponse,
  moveToStream: decodeMoveToStreamResponse,
  deleteDls: decodeDeleteDlsResponse,
  purgeDls: decodePurgeDlsResponse,
} as const;

export const TYPE_DECODERS = {
  FrameHeader: decodeFrameHeader,
  ErrorDetail: decodeErrorDetail,
  SessionHello: decodeSessionHello,
  SessionReady: decodeSessionReady,
  MapSetRequest: decodeMapSetRequest,
  MapSetResponse: decodeMapSetResponse,
  MapGetRequest: decodeMapGetRequest,
  MapGetResponse: decodeMapGetResponse,
  MapDeleteRequest: decodeMapDeleteRequest,
  MapDeleteResponse: decodeMapDeleteResponse,
  MapIncrementRequest: decodeMapIncrementRequest,
  MapIncrementResponse: decodeMapIncrementResponse,
  MapClearAllRequest: decodeMapClearAllRequest,
  MapClearAllResponse: decodeMapClearAllResponse,
  MapClearPrefixRequest: decodeMapClearPrefixRequest,
  MapClearPrefixResponse: decodeMapClearPrefixResponse,
  QueueDefinition: decodeQueueDefinition,
  CreateQueueRequest: decodeCreateQueueRequest,
  CreateQueueResponse: decodeCreateQueueResponse,
  PushItem: decodePushItem,
  PushRequest: decodePushRequest,
  PushResponse: decodePushResponse,
  QueueMessage: decodeQueueMessage,
  ConsumeRequest: decodeConsumeRequest,
  ConsumeResponse: decodeConsumeResponse,
  AckRequest: decodeAckRequest,
  AckResponse: decodeAckResponse,
  NackRequest: decodeNackRequest,
  NackResponse: decodeNackResponse,
  QueueLease: decodeQueueLease,
  RenewLeasesRequest: decodeRenewLeasesRequest,
  RenewLeasesResponse: decodeRenewLeasesResponse,
  StopWaitingRequest: decodeStopWaitingRequest,
  StopWaitingResponse: decodeStopWaitingResponse,
  QueueExistsRequest: decodeQueueExistsRequest,
  QueueExistsResponse: decodeQueueExistsResponse,
  DescribeQueueRequest: decodeDescribeQueueRequest,
  DescribeQueueResponse: decodeDescribeQueueResponse,
  DeleteQueueRequest: decodeDeleteQueueRequest,
  DeleteQueueResponse: decodeDeleteQueueResponse,
  DlqMessage: decodeDlqMessage,
  PeekDlqRequest: decodePeekDlqRequest,
  PeekDlqResponse: decodePeekDlqResponse,
  MoveToQueueRequest: decodeMoveToQueueRequest,
  MoveToQueueResponse: decodeMoveToQueueResponse,
  DeleteDlqRequest: decodeDeleteDlqRequest,
  DeleteDlqResponse: decodeDeleteDlqResponse,
  PurgeDlqRequest: decodePurgeDlqRequest,
  PurgeDlqResponse: decodePurgeDlqResponse,
  PublishRequest: decodePublishRequest,
  PublishResponse: decodePublishResponse,
  SubscribeRequest: decodeSubscribeRequest,
  SubscribeResponse: decodeSubscribeResponse,
  UnsubscribeRequest: decodeUnsubscribeRequest,
  UnsubscribeResponse: decodeUnsubscribeResponse,
  PubSubMessage: decodePubSubMessage,
  ConsumerIdentity: decodeConsumerIdentity,
  StreamDefinition: decodeStreamDefinition,
  CreateStreamRequest: decodeCreateStreamRequest,
  CreateStreamResponse: decodeCreateStreamResponse,
  StreamPubItem: decodeStreamPubItem,
  StreamServicePublishRequest: decodeStreamServicePublishRequest,
  StreamServicePublishResponse: decodeStreamServicePublishResponse,
  FetchLimits: decodeFetchLimits,
  FetchRequest: decodeFetchRequest,
  StreamMessage: decodeStreamMessage,
  FetchBatch: decodeFetchBatch,
  FetchResponse: decodeFetchResponse,
  JoinGroupRequest: decodeJoinGroupRequest,
  JoinGroupResponse: decodeJoinGroupResponse,
  LeaveGroupRequest: decodeLeaveGroupRequest,
  LeaveGroupResponse: decodeLeaveGroupResponse,
  BatchUpdate: decodeBatchUpdate,
  UpdateBatchRequest: decodeUpdateBatchRequest,
  UpdateBatchResponse: decodeUpdateBatchResponse,
  UpdateBatchesRequest: decodeUpdateBatchesRequest,
  UpdateFailure: decodeUpdateFailure,
  UpdateBatchesResponse: decodeUpdateBatchesResponse,
  SeekRequest: decodeSeekRequest,
  SeekResponse: decodeSeekResponse,
  StreamExistsRequest: decodeStreamExistsRequest,
  StreamExistsResponse: decodeStreamExistsResponse,
  DescribeStreamRequest: decodeDescribeStreamRequest,
  DescribeStreamResponse: decodeDescribeStreamResponse,
  DeleteStreamRequest: decodeDeleteStreamRequest,
  DeleteStreamResponse: decodeDeleteStreamResponse,
  DlsEntry: decodeDlsEntry,
  PeekDlsRequest: decodePeekDlsRequest,
  PeekDlsResponse: decodePeekDlsResponse,
  MoveToStreamRequest: decodeMoveToStreamRequest,
  MoveToStreamResponse: decodeMoveToStreamResponse,
  DeleteDlsRequest: decodeDeleteDlsRequest,
  DeleteDlsResponse: decodeDeleteDlsResponse,
  PurgeDlsRequest: decodePurgeDlsRequest,
  PurgeDlsResponse: decodePurgeDlsResponse,
} as const;

export const TYPE_WRITERS = {
  FrameHeader: writeFrameHeader,
  ErrorDetail: writeErrorDetail,
  SessionHello: writeSessionHello,
  SessionReady: writeSessionReady,
  MapSetRequest: writeMapSetRequest,
  MapSetResponse: writeMapSetResponse,
  MapGetRequest: writeMapGetRequest,
  MapGetResponse: writeMapGetResponse,
  MapDeleteRequest: writeMapDeleteRequest,
  MapDeleteResponse: writeMapDeleteResponse,
  MapIncrementRequest: writeMapIncrementRequest,
  MapIncrementResponse: writeMapIncrementResponse,
  MapClearAllRequest: writeMapClearAllRequest,
  MapClearAllResponse: writeMapClearAllResponse,
  MapClearPrefixRequest: writeMapClearPrefixRequest,
  MapClearPrefixResponse: writeMapClearPrefixResponse,
  QueueDefinition: writeQueueDefinition,
  CreateQueueRequest: writeCreateQueueRequest,
  CreateQueueResponse: writeCreateQueueResponse,
  PushItem: writePushItem,
  PushRequest: writePushRequest,
  PushResponse: writePushResponse,
  QueueMessage: writeQueueMessage,
  ConsumeRequest: writeConsumeRequest,
  ConsumeResponse: writeConsumeResponse,
  AckRequest: writeAckRequest,
  AckResponse: writeAckResponse,
  NackRequest: writeNackRequest,
  NackResponse: writeNackResponse,
  QueueLease: writeQueueLease,
  RenewLeasesRequest: writeRenewLeasesRequest,
  RenewLeasesResponse: writeRenewLeasesResponse,
  StopWaitingRequest: writeStopWaitingRequest,
  StopWaitingResponse: writeStopWaitingResponse,
  QueueExistsRequest: writeQueueExistsRequest,
  QueueExistsResponse: writeQueueExistsResponse,
  DescribeQueueRequest: writeDescribeQueueRequest,
  DescribeQueueResponse: writeDescribeQueueResponse,
  DeleteQueueRequest: writeDeleteQueueRequest,
  DeleteQueueResponse: writeDeleteQueueResponse,
  DlqMessage: writeDlqMessage,
  PeekDlqRequest: writePeekDlqRequest,
  PeekDlqResponse: writePeekDlqResponse,
  MoveToQueueRequest: writeMoveToQueueRequest,
  MoveToQueueResponse: writeMoveToQueueResponse,
  DeleteDlqRequest: writeDeleteDlqRequest,
  DeleteDlqResponse: writeDeleteDlqResponse,
  PurgeDlqRequest: writePurgeDlqRequest,
  PurgeDlqResponse: writePurgeDlqResponse,
  PublishRequest: writePublishRequest,
  PublishResponse: writePublishResponse,
  SubscribeRequest: writeSubscribeRequest,
  SubscribeResponse: writeSubscribeResponse,
  UnsubscribeRequest: writeUnsubscribeRequest,
  UnsubscribeResponse: writeUnsubscribeResponse,
  PubSubMessage: writePubSubMessage,
  ConsumerIdentity: writeConsumerIdentity,
  StreamDefinition: writeStreamDefinition,
  CreateStreamRequest: writeCreateStreamRequest,
  CreateStreamResponse: writeCreateStreamResponse,
  StreamPubItem: writeStreamPubItem,
  StreamServicePublishRequest: writeStreamServicePublishRequest,
  StreamServicePublishResponse: writeStreamServicePublishResponse,
  FetchLimits: writeFetchLimits,
  FetchRequest: writeFetchRequest,
  StreamMessage: writeStreamMessage,
  FetchBatch: writeFetchBatch,
  FetchResponse: writeFetchResponse,
  JoinGroupRequest: writeJoinGroupRequest,
  JoinGroupResponse: writeJoinGroupResponse,
  LeaveGroupRequest: writeLeaveGroupRequest,
  LeaveGroupResponse: writeLeaveGroupResponse,
  BatchUpdate: writeBatchUpdate,
  UpdateBatchRequest: writeUpdateBatchRequest,
  UpdateBatchResponse: writeUpdateBatchResponse,
  UpdateBatchesRequest: writeUpdateBatchesRequest,
  UpdateFailure: writeUpdateFailure,
  UpdateBatchesResponse: writeUpdateBatchesResponse,
  SeekRequest: writeSeekRequest,
  SeekResponse: writeSeekResponse,
  StreamExistsRequest: writeStreamExistsRequest,
  StreamExistsResponse: writeStreamExistsResponse,
  DescribeStreamRequest: writeDescribeStreamRequest,
  DescribeStreamResponse: writeDescribeStreamResponse,
  DeleteStreamRequest: writeDeleteStreamRequest,
  DeleteStreamResponse: writeDeleteStreamResponse,
  DlsEntry: writeDlsEntry,
  PeekDlsRequest: writePeekDlsRequest,
  PeekDlsResponse: writePeekDlsResponse,
  MoveToStreamRequest: writeMoveToStreamRequest,
  MoveToStreamResponse: writeMoveToStreamResponse,
  DeleteDlsRequest: writeDeleteDlsRequest,
  DeleteDlsResponse: writeDeleteDlsResponse,
  PurgeDlsRequest: writePurgeDlsRequest,
  PurgeDlsResponse: writePurgeDlsResponse,
} as const;

export function decodeValue(name: string, data: Buffer): unknown {
  return (TYPE_DECODERS as Record<string, (c: Cursor) => unknown>)[name](new Cursor(data));
}

export function encodeValue(name: string, v: unknown): Buffer {
  const w = new Writer();
  (TYPE_WRITERS as Record<string, (w: Writer, x: never) => void>)[name](w, v as never);
  return w.finish();
}

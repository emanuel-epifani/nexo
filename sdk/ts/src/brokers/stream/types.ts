export interface RetentionOptions {
  maxAgeMs?: number;
  maxBytes?: number;
}

export interface StreamCreateOptions {
  retention?: RetentionOptions;
}

export interface StreamRetentionConfiguration {
  maxAgeMs: number | null;
  maxBytes: number | null;
}

export interface StreamConfiguration {
  retention: StreamRetentionConfiguration;
  maxAckPending: number;
  maxAckPendingBytes: number;
  ackWaitMs: number;
  maxDeliveries: number;
}

export interface StreamDefinition {
  name: string;
  config: StreamConfiguration;
}

export interface StreamSubscribeOptions {
  batchSize?: number;
  keyBatchSize?: number;
  waitMs?: number;
  concurrency?: number;
  stopTimeoutMs?: number;
  callbackTimeoutMs?: number;
  maxBufferedMessages?: number;
  maxBufferedBytes?: number;
}

export interface StreamPublishOptions {
  key?: string | Uint8Array;
}

export interface StreamPublishItem<T> {
  data: T;
  key?: string | Uint8Array;
}

export interface StreamMessageMeta {
  seq: bigint;
  key?: Uint8Array;
}

export interface StreamHandlerMeta extends StreamMessageMeta {
  signal: AbortSignal;
}

export type StreamHandler<T> = (data: T, meta: StreamHandlerMeta) => unknown | Promise<unknown>;

export interface StreamMessage<T> extends StreamMessageMeta {
  data: T;
}

export interface DlsEntry {
  seq: bigint;
  reason: string;
  attempts: number;
  key?: Uint8Array;
}

export interface DlsPeekOptions {
  limit?: number;
  offset?: number;
}

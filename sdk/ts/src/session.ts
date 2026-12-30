import net from 'net';
import { EventEmitter } from 'events';
import { randomUUID } from 'crypto';
import { Logger } from './utils/logger';
import { NexoConnectionConfig } from './config';
import type { Subscription } from './subscription';
import {
  decodeErrorDetail,
  ConnectionClosedError,
  NotConnectedError,
  ProtocolError,
  RequestCancelledError,
  RequestTimeoutError,
} from './errors';
import { decodeData } from './data';
import { Cursor, Writer, FrameType, writeFrameHeader, decodeFrameHeader } from './wire/wire_codec';
import { FRAME_HEADER_SIZE, META_OK, META_ERROR } from './wire/wire_codec';
import {
  OP_IDS,
  RES_DECODERS,
  PROTOCOL_VERSION,
  decodePubSubMessage,
  encodeAckRequest,
  encodeConsumeRequest,
  encodeCreateQueueRequest,
  encodeCreateStreamRequest,
  encodeDeleteDlsRequest,
  encodeDeleteDlqRequest,
  encodeDeleteQueueRequest,
  encodeDeleteStreamRequest,
  encodeDescribeQueueRequest,
  encodeDescribeStreamRequest,
  encodeFetchRequest,
  encodeJoinGroupRequest,
  encodeLeaveGroupRequest,
  encodeMapClearAllRequest,
  encodeMapClearPrefixRequest,
  encodeMapDeleteRequest,
  encodeMapGetRequest,
  encodeMapIncrementRequest,
  encodeMapSetRequest,
  encodeMoveToQueueRequest,
  encodeMoveToStreamRequest,
  encodeNackRequest,
  encodeRenewLeasesRequest,
  encodePeekDlqRequest,
  encodePeekDlsRequest,
  encodePublishRequest,
  encodePushRequest,
  encodePurgeDlsRequest,
  encodePurgeDlqRequest,
  encodeQueueExistsRequest,
  encodeSeekRequest,
  encodeSessionHello,
  encodeStopWaitingRequest,
  encodeStreamExistsRequest,
  encodeStreamServicePublishRequest,
  encodeSubscribeRequest,
  encodeUnsubscribeRequest,
  encodeUpdateBatchRequest,
  encodeUpdateBatchesRequest,
  type AckRequest,
  type AckResponse,
  type ConsumeRequest,
  type ConsumeResponse,
  type CreateQueueRequest,
  type CreateQueueResponse,
  type CreateStreamRequest,
  type CreateStreamResponse,
  type DeleteDlsRequest,
  type DeleteDlsResponse,
  type DeleteDlqRequest,
  type DeleteDlqResponse,
  type DeleteQueueRequest,
  type DeleteQueueResponse,
  type DeleteStreamRequest,
  type DeleteStreamResponse,
  type DescribeQueueRequest,
  type DescribeQueueResponse,
  type DescribeStreamRequest,
  type DescribeStreamResponse,
  type FetchRequest,
  type FetchResponse,
  type JoinGroupRequest,
  type JoinGroupResponse,
  type LeaveGroupRequest,
  type LeaveGroupResponse,
  type MapClearAllRequest,
  type MapClearAllResponse,
  type MapClearPrefixRequest,
  type MapClearPrefixResponse,
  type MapDeleteRequest,
  type MapDeleteResponse,
  type MapGetRequest,
  type MapGetResponse,
  type MapIncrementRequest,
  type MapIncrementResponse,
  type MapSetRequest,
  type MapSetResponse,
  type MoveToQueueRequest,
  type MoveToQueueResponse,
  type MoveToStreamRequest,
  type MoveToStreamResponse,
  type NackRequest,
  type NackResponse,
  type RenewLeasesRequest,
  type RenewLeasesResponse,
  type PeekDlqRequest,
  type PeekDlqResponse,
  type PeekDlsRequest,
  type PeekDlsResponse,
  type PublishRequest,
  type PublishResponse,
  type PushRequest,
  type PushResponse,
  type PurgeDlsRequest,
  type PurgeDlsResponse,
  type PurgeDlqRequest,
  type PurgeDlqResponse,
  type QueueExistsRequest,
  type QueueExistsResponse,
  type SeekRequest,
  type SeekResponse,
  type StopWaitingRequest,
  type StopWaitingResponse,
  type StreamExistsRequest,
  type StreamExistsResponse,
  type StreamServicePublishRequest,
  type StreamServicePublishResponse,
  type SubscribeRequest,
  type SubscribeResponse,
  type UnsubscribeRequest,
  type UnsubscribeResponse,
  type UpdateBatchRequest,
  type UpdateBatchResponse,
  type UpdateBatchesRequest,
  type UpdateBatchesResponse,
} from './wire/wire_codec';

/** Options accepted by every generated-style client method. */
export interface RpcCallOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
}

interface Pending {
  resolve: (body: Buffer) => void;
  reject: (error: Error) => void;
}

/**
 * TCP transport + session lifecycle over the custom framed protocol.
 *
 * One socket carries every operation: requests are pipelined and matched to
 * responses by correlation id, pubsub deliveries arrive as PUSH frames on
 * the same stream. SessionHello (the first request) binds the client-chosen
 * session_id to the socket — its closure tears down every session-scoped
 * binding server-side, so reconnect re-binds the same id and brokers restore
 * their state on the 'reconnect' event.
 */
/** @internal */
export class NexoSession extends EventEmitter {
  public isConnected = false;
  public onPush?: (topic: string, data: any, replayPattern?: string) => void;

  public readonly sessionId = randomUUID();

  /** Unary call surface: builds the request body, sends the frame with the
   * op id in the header meta byte, decodes the matching response. */
  public readonly clients = {
    store: {
      mapSet: (r: MapSetRequest, o?: RpcCallOptions) =>
        this.rpc<MapSetResponse>(OP_IDS.mapSet, encodeMapSetRequest(r), RES_DECODERS.mapSet, o),
      mapGet: (r: MapGetRequest, o?: RpcCallOptions) =>
        this.rpc<MapGetResponse>(OP_IDS.mapGet, encodeMapGetRequest(r), RES_DECODERS.mapGet, o),
      mapDelete: (r: MapDeleteRequest, o?: RpcCallOptions) =>
        this.rpc<MapDeleteResponse>(OP_IDS.mapDelete, encodeMapDeleteRequest(r), RES_DECODERS.mapDelete, o),
      mapIncrement: (r: MapIncrementRequest, o?: RpcCallOptions) =>
        this.rpc<MapIncrementResponse>(OP_IDS.mapIncrement, encodeMapIncrementRequest(r), RES_DECODERS.mapIncrement, o),
      mapClearAll: (r: MapClearAllRequest, o?: RpcCallOptions) =>
        this.rpc<MapClearAllResponse>(OP_IDS.mapClearAll, encodeMapClearAllRequest(r), RES_DECODERS.mapClearAll, o),
      mapClearPrefix: (r: MapClearPrefixRequest, o?: RpcCallOptions) =>
        this.rpc<MapClearPrefixResponse>(OP_IDS.mapClearPrefix, encodeMapClearPrefixRequest(r), RES_DECODERS.mapClearPrefix, o),
    },
    queue: {
      createQueue: (r: CreateQueueRequest, o?: RpcCallOptions) =>
        this.rpc<CreateQueueResponse>(OP_IDS.createQueue, encodeCreateQueueRequest(r), RES_DECODERS.createQueue, o),
      push: (r: PushRequest, o?: RpcCallOptions) =>
        this.rpc<PushResponse>(OP_IDS.push, encodePushRequest(r), RES_DECODERS.push, o),
      consume: (r: ConsumeRequest, o?: RpcCallOptions) =>
        this.rpc<ConsumeResponse>(OP_IDS.consume, encodeConsumeRequest(r), RES_DECODERS.consume, o),
      ack: (r: AckRequest, o?: RpcCallOptions) =>
        this.rpc<AckResponse>(OP_IDS.ack, encodeAckRequest(r), RES_DECODERS.ack, o),
      nack: (r: NackRequest, o?: RpcCallOptions) =>
        this.rpc<NackResponse>(OP_IDS.nack, encodeNackRequest(r), RES_DECODERS.nack, o),
      renewLeases: (r: RenewLeasesRequest, o?: RpcCallOptions) =>
        this.rpc<RenewLeasesResponse>(OP_IDS.renewLeases, encodeRenewLeasesRequest(r), RES_DECODERS.renewLeases, o),
      stopWaiting: (r: StopWaitingRequest, o?: RpcCallOptions) =>
        this.rpc<StopWaitingResponse>(OP_IDS.stopWaiting, encodeStopWaitingRequest(r), RES_DECODERS.stopWaiting, o),
      queueExists: (r: QueueExistsRequest, o?: RpcCallOptions) =>
        this.rpc<QueueExistsResponse>(OP_IDS.queueExists, encodeQueueExistsRequest(r), RES_DECODERS.queueExists, o),
      describeQueue: (r: DescribeQueueRequest, o?: RpcCallOptions) =>
        this.rpc<DescribeQueueResponse>(OP_IDS.describeQueue, encodeDescribeQueueRequest(r), RES_DECODERS.describeQueue, o),
      deleteQueue: (r: DeleteQueueRequest, o?: RpcCallOptions) =>
        this.rpc<DeleteQueueResponse>(OP_IDS.deleteQueue, encodeDeleteQueueRequest(r), RES_DECODERS.deleteQueue, o),
      peekDlq: (r: PeekDlqRequest, o?: RpcCallOptions) =>
        this.rpc<PeekDlqResponse>(OP_IDS.peekDlq, encodePeekDlqRequest(r), RES_DECODERS.peekDlq, o),
      moveToQueue: (r: MoveToQueueRequest, o?: RpcCallOptions) =>
        this.rpc<MoveToQueueResponse>(OP_IDS.moveToQueue, encodeMoveToQueueRequest(r), RES_DECODERS.moveToQueue, o),
      deleteDlq: (r: DeleteDlqRequest, o?: RpcCallOptions) =>
        this.rpc<DeleteDlqResponse>(OP_IDS.deleteDlq, encodeDeleteDlqRequest(r), RES_DECODERS.deleteDlq, o),
      purgeDlq: (r: PurgeDlqRequest, o?: RpcCallOptions) =>
        this.rpc<PurgeDlqResponse>(OP_IDS.purgeDlq, encodePurgeDlqRequest(r), RES_DECODERS.purgeDlq, o),
    },
    pubsub: {
      publish: (r: PublishRequest, o?: RpcCallOptions) =>
        this.rpc<PublishResponse>(OP_IDS.publish, encodePublishRequest(r), RES_DECODERS.publish, o),
      subscribe: (r: SubscribeRequest, o?: RpcCallOptions) =>
        this.rpc<SubscribeResponse>(OP_IDS.subscribe, encodeSubscribeRequest(r), RES_DECODERS.subscribe, o),
      unsubscribe: (r: UnsubscribeRequest, o?: RpcCallOptions) =>
        this.rpc<UnsubscribeResponse>(OP_IDS.unsubscribe, encodeUnsubscribeRequest(r), RES_DECODERS.unsubscribe, o),
    },
    stream: {
      createStream: (r: CreateStreamRequest, o?: RpcCallOptions) =>
        this.rpc<CreateStreamResponse>(OP_IDS.createStream, encodeCreateStreamRequest(r), RES_DECODERS.createStream, o),
      publish: (r: StreamServicePublishRequest, o?: RpcCallOptions) =>
        this.rpc<StreamServicePublishResponse>(OP_IDS.streamPublish, encodeStreamServicePublishRequest(r), RES_DECODERS.streamPublish, o),
      fetch: (r: FetchRequest, o?: RpcCallOptions) =>
        this.rpc<FetchResponse>(OP_IDS.fetch, encodeFetchRequest(r), RES_DECODERS.fetch, o),
      joinGroup: (r: JoinGroupRequest, o?: RpcCallOptions) =>
        this.rpc<JoinGroupResponse>(OP_IDS.joinGroup, encodeJoinGroupRequest(r), RES_DECODERS.joinGroup, o),
      updateBatch: (r: UpdateBatchRequest, o?: RpcCallOptions) =>
        this.rpc<UpdateBatchResponse>(OP_IDS.updateBatch, encodeUpdateBatchRequest(r), RES_DECODERS.updateBatch, o),
      updateBatches: (r: UpdateBatchesRequest, o?: RpcCallOptions) =>
        this.rpc<UpdateBatchesResponse>(OP_IDS.updateBatches, encodeUpdateBatchesRequest(r), RES_DECODERS.updateBatches, o),
      seek: (r: SeekRequest, o?: RpcCallOptions) =>
        this.rpc<SeekResponse>(OP_IDS.seek, encodeSeekRequest(r), RES_DECODERS.seek, o),
      streamExists: (r: StreamExistsRequest, o?: RpcCallOptions) =>
        this.rpc<StreamExistsResponse>(OP_IDS.streamExists, encodeStreamExistsRequest(r), RES_DECODERS.streamExists, o),
      describeStream: (r: DescribeStreamRequest, o?: RpcCallOptions) =>
        this.rpc<DescribeStreamResponse>(OP_IDS.describeStream, encodeDescribeStreamRequest(r), RES_DECODERS.describeStream, o),
      deleteStream: (r: DeleteStreamRequest, o?: RpcCallOptions) =>
        this.rpc<DeleteStreamResponse>(OP_IDS.deleteStream, encodeDeleteStreamRequest(r), RES_DECODERS.deleteStream, o),
      leaveGroup: (r: LeaveGroupRequest, o?: RpcCallOptions) =>
        this.rpc<LeaveGroupResponse>(OP_IDS.leaveGroup, encodeLeaveGroupRequest(r), RES_DECODERS.leaveGroup, o),
      peekDls: (r: PeekDlsRequest, o?: RpcCallOptions) =>
        this.rpc<PeekDlsResponse>(OP_IDS.peekDls, encodePeekDlsRequest(r), RES_DECODERS.peekDls, o),
      moveToStream: (r: MoveToStreamRequest, o?: RpcCallOptions) =>
        this.rpc<MoveToStreamResponse>(OP_IDS.moveToStream, encodeMoveToStreamRequest(r), RES_DECODERS.moveToStream, o),
      deleteDls: (r: DeleteDlsRequest, o?: RpcCallOptions) =>
        this.rpc<DeleteDlsResponse>(OP_IDS.deleteDls, encodeDeleteDlsRequest(r), RES_DECODERS.deleteDls, o),
      purgeDls: (r: PurgeDlsRequest, o?: RpcCallOptions) =>
        this.rpc<PurgeDlsResponse>(OP_IDS.purgeDls, encodePurgeDlsRequest(r), RES_DECODERS.purgeDls, o),
    },
  };

  private socket: net.Socket | null = null;
  private buffer = Buffer.alloc(0);
  private pending = new Map<number, Pending>();
  private nextCorrelationId = 1;
  private readonly subscriptions = new Set<Subscription>();

  private shouldReconnect = true;
  private isReconnecting = false;

  private readonly host: string;
  private readonly port: number;

  constructor(private readonly config: NexoConnectionConfig, private readonly logger: Logger) {
    super();
    this.host = config.host;
    this.port = config.port;
  }

  async connect(): Promise<void> {
    this.shouldReconnect = true;
    await this.openSocket();
  }

  private async openSocket(): Promise<void> {
    const socket = net.createConnection({ host: this.host, port: this.port });
    socket.setNoDelay(true);
    await new Promise<void>((resolve, reject) => {
      socket.once('connect', resolve);
      socket.once('error', reject);
    });
    socket.removeAllListeners('error');
    if (!this.shouldReconnect) {
      socket.destroy();
      throw new NotConnectedError();
    }
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    socket.on('data', chunk => this.onData(chunk));
    socket.on('error', () => undefined); // handled via 'close'
    socket.on('close', () => this.onSocketClosed(socket));

    // SessionHello must be the first frame: it binds session_id and
    // attaches this socket's pubsub push channel.
    await this.rpc(
      OP_IDS.sessionHello,
      encodeSessionHello({ sessionId: this.sessionId }),
      RES_DECODERS.sessionHello,
      undefined,
      socket,
    );
    this.isConnected = true;
  }

  private onData(chunk: Buffer): void {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    for (;;) {
      if (this.buffer.length < FRAME_HEADER_SIZE) return;
      const { version, frameType, meta, correlationId, payloadLen } =
        decodeFrameHeader(new Cursor(this.buffer.subarray(0, FRAME_HEADER_SIZE)));
      if (version !== PROTOCOL_VERSION) {
        this.failAll(new ProtocolError(`Unsupported protocol version 0x${version.toString(16)}`));
        this.socket?.destroy();
        return;
      }
      if (this.buffer.length < FRAME_HEADER_SIZE + payloadLen) return;
      const body = this.buffer.subarray(FRAME_HEADER_SIZE, FRAME_HEADER_SIZE + payloadLen);
      this.buffer = this.buffer.subarray(FRAME_HEADER_SIZE + payloadLen);

      if (frameType === FrameType.PUSH_PUBSUB) {
        const push = decodePubSubMessage(new Cursor(body));
        this.onPush?.(push.topic, decodeData(push.payload), push.replayPattern);
        continue;
      }
      if (frameType !== FrameType.RESPONSE) {
        this.failAll(new ProtocolError(`Unknown frame type 0x${frameType.toString(16)}`));
        this.socket?.destroy();
        return;
      }
      const waiter = this.pending.get(correlationId);
      if (waiter) {
        this.pending.delete(correlationId);
        waiter.resolve(Object.assign(body, { _meta: meta }));
      }
      // Late responses (request already timed out) are dropped silently.
    }
  }

  private onSocketClosed(socket: net.Socket): void {
    if (this.socket !== socket) return;
    this.socket = null;
    const wasConnected = this.isConnected;
    this.isConnected = false;
    this.failAll(new ConnectionClosedError());
    if (wasConnected && !this.isReconnecting) {
      this.logger.error('[Session] Connection closed. Reconnecting.');
      void this.reconnectLoop();
    }
  }

  /**
   * Destroy the socket to simulate transport loss: every session-scoped
   * binding is torn down server-side and the SDK reconnects, exercising the
   * same restore path as a real crash. Used by the reconnection test suites.
   */
  dropConnection(): void {
    this.socket?.destroy();
  }

  private async reconnectLoop(): Promise<void> {
    this.isReconnecting = true;
    while (this.shouldReconnect && !this.isConnected) {
      await new Promise(r => setTimeout(r, this.config.reconnectDelayMs));
      if (!this.shouldReconnect) break;
      try {
        await this.openSocket();
        this.isReconnecting = false;
        this.emit('reconnect');
      } catch {
        // Server still down — keep retrying.
      }
    }
    this.isReconnecting = false;
  }

  private failAll(error: Error): void {
    const pending = [...this.pending.values()];
    this.pending.clear();
    for (const waiter of pending) waiter.reject(error);
  }

  /**
   * Send one framed request (op id in the meta byte) and await the response
   * matching its correlation id. `signal` carries caller cancellation and
   * the configured timeout; a dead socket rejects all pending waiters from
   * onSocketClosed.
   */
  private rpc<T>(
    opId: number,
    body: Buffer,
    resDecoder: (c: Cursor) => T,
    options?: RpcCallOptions,
    socket = this.socket,
  ): Promise<T> {
    if (!socket || (!this.shouldReconnect && !this.isConnected)) {
      return Promise.reject(new NotConnectedError());
    }
    const correlationId = this.nextCorrelationId++ & 0xffffffff;
    const hw = new Writer(FRAME_HEADER_SIZE);
    writeFrameHeader(hw, {
      version: PROTOCOL_VERSION,
      frameType: FrameType.REQUEST,
      meta: opId,
      correlationId,
      payloadLen: body.length,
    });
    const frame = Buffer.allocUnsafe(FRAME_HEADER_SIZE + body.length);
    frame.set(hw.finish(), 0);
    frame.set(body, FRAME_HEADER_SIZE);

    const timeoutMs = options?.timeoutMs ?? this.config.requestTimeoutMs;
    return new Promise<T>((resolve, reject) => {
      const cleanup = () => {
        clearTimeout(timer);
        options?.signal?.removeEventListener('abort', onAbort);
        this.pending.delete(correlationId);
      };
      const onAbort = () => {
        cleanup();
        reject(new RequestCancelledError());
      };
      const timer = setTimeout(() => {
        cleanup();
        reject(new RequestTimeoutError(timeoutMs));
      }, timeoutMs);

      this.pending.set(correlationId, {
        resolve: raw => {
          cleanup();
          try {
            const meta = (raw as Buffer & { _meta?: number })._meta ?? META_OK;
            const cursor = new Cursor(raw);
            if (meta === META_ERROR) {
              reject(decodeErrorDetail(cursor));
              return;
            }
            resolve(resDecoder(cursor));
          } catch (error) {
            reject(error instanceof Error ? error : new ProtocolError(String(error)));
          }
        },
        reject: error => {
          cleanup();
          reject(error);
        },
      });

      options?.signal?.addEventListener('abort', onAbort, { once: true });
      socket.write(frame, error => {
        if (error) {
          cleanup();
          reject(new ConnectionClosedError());
        }
      });
    });
  }

  /**
   * Invoke a request, mapping transport/broker errors onto the SDK's public
   * error hierarchy. Signature kept compatible with the old call sites:
   * `call` receives the per-invocation options.
   */
  async invoke<T>(
    call: (options: RpcCallOptions) => Promise<T>,
    options?: { timeoutMs?: number },
  ): Promise<T> {
    if (!this.isConnected) throw new NotConnectedError();
    return call({ timeoutMs: options?.timeoutMs });
  }

  /**
   * Fire-and-forget: best-effort calls (ack/nack) write the frame and ignore
   * the response. Errors are logged, not thrown.
   */
  invokeFireAndForget(call: (options: RpcCallOptions) => Promise<unknown>): void {
    if (!this.isConnected) return;
    void call({ signal: AbortSignal.timeout(this.config.requestTimeoutMs) })
      .catch(error => {
        if (!(error instanceof ConnectionClosedError)) {
          this.logger.error('[Session] fire-and-forget call failed', error);
        }
      });
  }

  disconnect(): void {
    this.shouldReconnect = false;
    this.isReconnecting = false;
    this.isConnected = false;
    const socket = this.socket;
    this.socket = null;
    socket?.destroy();
    this.failAll(new ConnectionClosedError());
    for (const subscription of this.subscriptions) this.stopTracked(subscription);
  }

  /** Ties a subscription to this session: an explicit disconnect stops it. */
  track(subscription: Subscription): Subscription {
    this.subscriptions.add(subscription);
    void subscription.closed.then(() => this.subscriptions.delete(subscription));
    if (!this.shouldReconnect) this.stopTracked(subscription);
    return subscription;
  }

  private stopTracked(subscription: Subscription): void {
    void subscription.stop().catch(error => this.logger.warn('[Session] Subscription did not stop cleanly', error));
  }
}

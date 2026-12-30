import { NexoSession } from '../session';
import { Logger } from '../utils/logger';
import { DEFAULT_CONFIG } from '../config';
import { ConnectionClosedError, ProtocolError, RequestTimeoutError, RequestCancelledError } from '../errors';
import { Subscription } from '../subscription';
import { ProvisionOutcome, ProvisionResult } from '../provisioning';
import { decodeData, encodeData } from '../data';
import { ProvisionOutcome as ProtoProvisionOutcome } from '../wire/wire_codec';
import type { QueueDefinition as ProtoQueueDefinition } from '../wire/wire_codec';

const CONSUME_TIMEOUT_MARGIN_MS = 5000;
const MAX_TIMER_MS = 0x7fffffff;

export interface QueueCreateOptions {
  visibilityTimeoutMs?: number;
  maxDeliveries?: number;
}

export interface QueueConfiguration {
  visibilityTimeoutMs: number;
  maxDeliveries: number;
}

export interface QueueDefinition {
  name: string;
  config: QueueConfiguration;
}

export interface QueueSubscribeOptions {
  /** Callbacks running at the same time. */
  concurrency?: number;
}

export interface QueuePushOptions {
  priority?: number;
}

export interface QueueMessageMeta {
  id: string;
}

export type QueueHandler<T> = (data: T, meta: QueueMessageMeta) => unknown | Promise<unknown>;

export interface DlqPeekOptions {
  limit?: number;
  offset?: number;
}

interface QueueLease {
  id: string;
  deliveryToken: bigint;
}

interface QueueDelivery<T> extends QueueLease {
  data: T;
}

/** Three attempts before the lease expires. */
function renewIntervalMs(visibilityTimeoutMs: number): number {
  return Math.min(Math.max(1, Math.floor(visibilityTimeoutMs / 3)), MAX_TIMER_MS);
}

function hexId(id: Uint8Array): string {
  return Buffer.from(id).toString('hex');
}

function unhexId(hex: string): Uint8Array {
  const buf = Buffer.from(hex, 'hex');
  if (buf.length !== 16) throw new ProtocolError(`Invalid message id: ${hex}`);
  return buf;
}

function readQueueDefinition(def: ProtoQueueDefinition): QueueDefinition {
  return {
    name: def.name,
    config: {
      visibilityTimeoutMs: Number(def.visibilityTimeoutMs),
      maxDeliveries: def.maxDeliveries,
    },
  };
}

function readProvisionOutcome(outcome: ProtoProvisionOutcome): ProvisionOutcome {
  if (outcome === ProtoProvisionOutcome.CREATED) return 'created';
  if (outcome === ProtoProvisionOutcome.UNCHANGED) return 'unchanged';
  throw new ProtocolError(`Unknown queue provision outcome: ${outcome}`);
}

const QueueCommands = {
  create: async (session: NexoSession, name: string, options: QueueCreateOptions): Promise<ProvisionResult<QueueDefinition>> => {
    const res = await session.invoke(o => session.clients.queue.createQueue({
      queue: name,
      visibilityTimeoutMs: options.visibilityTimeoutMs !== undefined ? BigInt(options.visibilityTimeoutMs) : undefined,
      maxDeliveries: options.maxDeliveries,
    }, o));
    return {
      status: readProvisionOutcome(res.outcome),
      definition: readQueueDefinition(res.definition!),
    };
  },

  describe: async (session: NexoSession, name: string): Promise<QueueDefinition> => {
    const res = await session.invoke(o => session.clients.queue.describeQueue({ queue: name }, o));
    return readQueueDefinition(res.definition!);
  },

  exists: async (session: NexoSession, name: string): Promise<boolean> => {
    const res = await session.invoke(o => session.clients.queue.queueExists({ queue: name }, o));
    return res.exists;
  },

  delete: (session: NexoSession, name: string) =>
    session.invoke(o => session.clients.queue.deleteQueue({ queue: name }, o)),

  push: (session: NexoSession, name: string, data: any, options: QueuePushOptions) =>
    session.invoke(o => session.clients.queue.push({
      queue: name,
      items: [{ payload: encodeData(data), priority: options.priority }],
    }, o)),

  pushBatch: (session: NexoSession, name: string, items: { data: any, options?: QueuePushOptions }[]) =>
    session.invoke(o => session.clients.queue.push({
      queue: name,
      items: items.map(item => ({ payload: encodeData(item.data), priority: item.options?.priority })),
    }, o)),

  consume: async <T>(session: NexoSession, name: string, batchSize: number, waitMs: number, signal?: AbortSignal): Promise<QueueDelivery<T>[]> => {
    const res = await session.invoke(o => session.clients.queue.consume({
      queue: name,
      batchSize,
      waitMs,
    }, o), { timeoutMs: waitMs + CONSUME_TIMEOUT_MARGIN_MS, signal });
    return res.messages.map(m => ({
      id: hexId(m.id),
      deliveryToken: m.deliveryToken,
      data: decodeData(m.payload) as T,
    }));
  },

  ack: (session: NexoSession, name: string, id: string, deliveryToken: bigint) =>
    session.invokeFireAndForget(o => session.clients.queue.ack({
      queue: name,
      id: unhexId(id),
      deliveryToken,
    }, o)),

  nack: (session: NexoSession, name: string, id: string, deliveryToken: bigint, reason: string) =>
    session.invokeFireAndForget(o => session.clients.queue.nack({
      queue: name,
      id: unhexId(id),
      deliveryToken,
      reason,
    }, o)),

  renewLeases: (session: NexoSession, name: string, leases: QueueLease[]) =>
    session.invokeFireAndForget(o => session.clients.queue.renewLeases({
      queue: name,
      leases: leases.map(lease => ({ id: unhexId(lease.id), deliveryToken: lease.deliveryToken })),
    }, o)),

  peekDLQ: async <T>(session: NexoSession, name: string, limit: number, offset: number): Promise<{ total: number, items: { id: string, data: T, attempts: number, failureReason: string }[] }> => {
    const res = await session.invoke(o => session.clients.queue.peekDlq({
      queue: name,
      limit,
      offset,
    }, o));
    return {
      total: res.total,
      items: res.messages.map(m => ({
        id: hexId(m.id),
        data: decodeData(m.payload) as T,
        attempts: m.attempts,
        failureReason: m.failureReason,
      })),
    };
  },

  moveToQueue: async (session: NexoSession, name: string, messageId: string): Promise<boolean> => {
    const res = await session.invoke(o => session.clients.queue.moveToQueue({
      queue: name,
      messageId: unhexId(messageId),
    }, o));
    return res.found;
  },

  deleteDLQ: async (session: NexoSession, name: string, messageId: string): Promise<boolean> => {
    const res = await session.invoke(o => session.clients.queue.deleteDlq({
      queue: name,
      messageId: unhexId(messageId),
    }, o));
    return res.found;
  },

  purgeDLQ: async (session: NexoSession, name: string): Promise<number> => {
    const res = await session.invoke(o => session.clients.queue.purgeDlq({ queue: name }, o));
    return res.purged;
  },
};

/**
 * Dead Letter Queue (DLQ) management for a queue.
 * Provides methods to inspect, replay, delete, and purge failed messages.
 */
export class NexoDLQ<T = any> {
  constructor(
    private session: NexoSession,
    private queueName: string,
    private logger: Logger
  ) { }

  /**
   * Peek messages in the DLQ without consuming them.
   * @param options Pagination options
   * @returns Object containing total count and array of messages
   */
  async peek(options: DlqPeekOptions = {}): Promise<{ total: number, items: { id: string; data: T; attempts: number; failureReason: string }[] }> {
    const limit = options.limit ?? DEFAULT_CONFIG.queue.peek.limit;
    const offset = options.offset ?? DEFAULT_CONFIG.queue.peek.offset;
    this.logger.debug(`[DLQ:${this.queueName}] Peeking ${limit} messages at offset ${offset}`);
    return QueueCommands.peekDLQ<T>(this.session, this.queueName, limit, offset);
  }

  /**
   * Move a message from DLQ back to the main queue (replay/retry).
   * The message will be reset with attempts = 0 and become available for consumption.
   * @param messageId ID of the message to move
   * @returns true if the message was moved, false if not found
   */
  async replay(messageId: string): Promise<boolean> {
    this.logger.debug(`[DLQ:${this.queueName}] Moving message ${messageId} to main queue`);
    return QueueCommands.moveToQueue(this.session, this.queueName, messageId);
  }

  /**
   * Delete a specific message from the DLQ.
   * @param messageId ID of the message to delete
   * @returns true if the message was deleted, false if not found
   */
  async delete(messageId: string): Promise<boolean> {
    this.logger.debug(`[DLQ:${this.queueName}] Deleting message ${messageId}`);
    return QueueCommands.deleteDLQ(this.session, this.queueName, messageId);
  }

  /**
   * Purge all messages from the DLQ.
   * @returns Number of messages purged
   */
  async purge(): Promise<number> {
    this.logger.debug(`[DLQ:${this.queueName}] Purging all messages`);
    return QueueCommands.purgeDLQ(this.session, this.queueName);
  }
}

interface QueueConsumerLimits {
  concurrency: number;
  waitMs: number;
  stopTimeoutMs: number;
  callbackTimeoutMs: number;
}

interface RenewedLease extends QueueLease {
  renewUntil: number;
}

/** Holds only the messages it is working on: the others stay available to other consumers. */
class QueueSubscription<T> {
  active = false;
  private loopPromise: Promise<void> = Promise.resolve();
  private abortController: AbortController | null = null;
  private terminalError: unknown = null;
  private runningCallbacks = 0;
  private onSlotFreed: (() => void) | null = null;
  private readonly leases = new Set<RenewedLease>();

  constructor(
    private readonly session: NexoSession,
    private readonly queueName: string,
    private readonly logger: Logger,
    private readonly callback: QueueHandler<T>,
    private readonly limits: QueueConsumerLimits,
    private readonly visibilityTimeoutMs: number,
  ) { }

  get closed(): Promise<void> {
    return this.loopPromise;
  }

  get error(): unknown {
    return this.terminalError;
  }

  start(): void {
    this.active = true;
    const renewal = setInterval(() => this.renewLeases(), renewIntervalMs(this.visibilityTimeoutMs));
    renewal.unref();
    this.loopPromise = this.loop().catch(error => {
      this.terminalError = error;
      this.logger.error(`[CRITICAL] Queue loop crashed for ${this.queueName}`, error);
    }).finally(() => {
      clearInterval(renewal);
      this.active = false;
    });
  }

  async stop(): Promise<void> {
    this.active = false;
    this.abortController?.abort();
    const { stopTimeoutMs } = this.limits;
    let timer: NodeJS.Timeout | undefined;
    try {
      await Promise.race([
        this.loopPromise,
        new Promise<void>((_, reject) => {
          timer = setTimeout(() => reject(new Error(`stop() drain timeout after ${stopTimeoutMs}ms`)), stopTimeoutMs);
          timer.unref();
        }),
      ]);
    } catch (error: any) {
      this.logger.warn(`[Queue:${this.queueName}] ${error.message}`);
      throw error;
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  private async loop(): Promise<void> {
    while (this.active) {
      if (!this.session.isConnected) {
        await new Promise(r => setTimeout(r, DEFAULT_CONFIG.connection.backoff.short));
        continue;
      }

      // Callbacks that finish together free their slots for a single request.
      await new Promise(r => setImmediate(r));
      if (!this.active) break;
      const freeSlots = this.limits.concurrency - this.runningCallbacks;
      if (freeSlots === 0) {
        await this.slotFreed();
        continue;
      }

      try {
        this.abortController = new AbortController();
        const messages = await QueueCommands.consume<T>(this.session, this.queueName, freeSlots, this.limits.waitMs, this.abortController.signal);
        this.abortController = null;
        for (const message of messages) void this.process(message);
      } catch (e: any) {
        this.abortController = null;
        if (!this.active) break;
        if (e instanceof RequestCancelledError) break;
        if (!this.session.isConnected || e instanceof ConnectionClosedError || e instanceof RequestTimeoutError || e.code === 'ECONNRESET') {
          await new Promise(r => setTimeout(r, DEFAULT_CONFIG.connection.backoff.short));
          continue;
        }
        this.terminalError = e;
        this.logger.error(`[Queue:${this.queueName}] Consumer stopping:`, e.message);
        break;
      }
    }
    this.active = false;
    while (this.runningCallbacks > 0) await this.slotFreed();
  }

  private async process({ id, deliveryToken, data }: QueueDelivery<T>): Promise<void> {
    const lease = { id, deliveryToken, renewUntil: performance.now() + this.limits.callbackTimeoutMs };
    this.leases.add(lease);
    this.runningCallbacks++;
    try {
      await this.callback(data, { id });
      QueueCommands.ack(this.session, this.queueName, id, deliveryToken);
    } catch (e: any) {
      if (!this.session.isConnected) return;
      const reason = e instanceof Error ? e.message : String(e);
      this.logger.error(`[Queue:${this.queueName}] Consumer error, sending NACK. Reason: ${reason}`);
      QueueCommands.nack(this.session, this.queueName, id, deliveryToken, reason);
    } finally {
      this.leases.delete(lease);
      this.runningCallbacks--;
      this.onSlotFreed?.();
    }
  }

  private slotFreed(): Promise<void> {
    return new Promise(resolve => { this.onSlotFreed = resolve; });
  }

  private renewLeases(): void {
    const now = performance.now();
    for (const lease of this.leases) {
      if (lease.renewUntil > now) continue;
      this.leases.delete(lease);
      this.logger.error(`[Queue:${this.queueName}] Callback stuck for ${this.limits.callbackTimeoutMs}ms on message ${lease.id}: giving the message back.`);
    }
    if (this.leases.size > 0) QueueCommands.renewLeases(this.session, this.queueName, [...this.leases]);
  }
}

export class NexoQueue<T = any> {
  private readonly _dlq: NexoDLQ<T>;

  constructor(
    private readonly session: NexoSession,
    public readonly name: string,
    private readonly logger: Logger
  ) {
    this._dlq = new NexoDLQ<T>(session, name, logger);
  }

  /**
   * Access the Dead Letter Queue (DLQ) for this queue.
   * Use this to inspect, replay, delete, or purge failed messages.
   */
  get dlq(): NexoDLQ<T> {
    return this._dlq;
  }

  async push(data: T, options: QueuePushOptions = {}): Promise<void> {
    await QueueCommands.push(this.session, this.name, data, options);
  }

  async pushBatch(items: { data: T, options?: QueuePushOptions }[]): Promise<void> {
    if (items.length === 0) return;
    await QueueCommands.pushBatch(this.session, this.name, items);
  }

  /**
   * Run `callback` for each message, up to `concurrency` at a time. Each call
   * is an independent consumer: the server splits the messages between them.
   */
  async subscribe(callback: QueueHandler<T>, options: QueueSubscribeOptions = {}): Promise<Subscription> {
    const concurrency = options.concurrency ?? DEFAULT_CONFIG.queue.concurrency;
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new Error(`concurrency must be an integer >= 1, got ${concurrency}`);
    }
    return this.consume(callback, { ...DEFAULT_CONFIG.queue, concurrency });
  }

  /** Apart from `concurrency`, the limits are ours to choose: only tests set them. */
  private async consume(callback: QueueHandler<T>, limits: QueueConsumerLimits): Promise<Subscription> {
    const { config } = await QueueCommands.describe(this.session, this.name);
    const sub = new QueueSubscription<T>(this.session, this.name, this.logger, callback, limits, config.visibilityTimeoutMs);
    sub.start();

    return this.session.track(new Subscription(
      () => sub.stop(),
      () => sub.active,
      sub.closed,
      () => sub.error,
    ));
  }
}

export class NexoQueueFacade {
  constructor(
    private readonly session: NexoSession,
    private readonly logger: Logger,
  ) { }

  create(name: string, options: QueueCreateOptions = {}): Promise<ProvisionResult<QueueDefinition>> {
    return QueueCommands.create(this.session, name, options);
  }

  describe(name: string): Promise<QueueDefinition> {
    return QueueCommands.describe(this.session, name);
  }

  async get<T = any>(name: string): Promise<NexoQueue<T>> {
    await QueueCommands.describe(this.session, name);
    return new NexoQueue<T>(this.session, name, this.logger);
  }

  exists(name: string): Promise<boolean> {
    return QueueCommands.exists(this.session, name);
  }

  async delete(name: string): Promise<void> {
    await QueueCommands.delete(this.session, name);
  }
}

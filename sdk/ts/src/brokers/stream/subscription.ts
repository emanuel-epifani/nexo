import { DEFAULT_CONFIG } from '../../config';
import { Logger } from '../../utils/logger';
import { NexoSession } from '../../session';
import {
  BatchDisposition,
  UpdateFailureCode,
} from '../../wire/wire_codec';
import { ConnectionClosedError, ErrorCode, NexoError, NotConnectedError, ProtocolError, RequestCancelledError, RequestTimeoutError } from '../../errors';
import { StreamHandler } from './types';
import { DecodedFetchPage, decodeFetchPage, hexBytes } from './decoder';
import { ACTIVE_FETCH_WAIT_MS, CANCELLATION_SETTLE_MS, FETCH_MAX_BYTES, FETCH_PAGE_MIN_BYTES, FETCH_TIMEOUT_MARGIN_MS, UPDATE_FRAME_MAX } from './limits';

function isRecoverableMembershipError(error: unknown): boolean {
  return error instanceof NexoError && (error.code === ErrorCode.FENCED || error.code === ErrorCode.NOT_MEMBER);
}


interface ConsumerSession {
  readonly epoch: Uint8Array;
  readonly consumerId: string;
  valid: boolean;
}

interface LeasedBatch<T> {
  readonly session: ConsumerSession;
  readonly receipt: string;
  readonly key?: Uint8Array;
  readonly keyId?: string;
  readonly messages: { seq: bigint; data: T }[];
  readonly wireBytes: number;
  readonly leaseMs: number;
  completed: number;
  terminal: boolean;
  dead: boolean;
  running: boolean;
  settled: boolean;
  pendingCalls: number;
  renewAtMs: number;
  currentAbort?: AbortController;
  currentInvalidate?: () => void;
}

interface QueuedUpdate<T> {
  completed: number;
  disposition: BatchDisposition;
  terminal: boolean;
  batch: LeasedBatch<T>;
}

interface FetchRequest {
  maxMessages: number;
  maxKeyMessages: number;
  maxKeyBatches: number;
  maxBytes: number;
  waitMs: number;
}

export interface StreamConsumerLimits {
  concurrency: number;
  batchSize: number;
  keyBatchSize: number;
  waitMs: number;
  stopTimeoutMs: number;
  callbackTimeoutMs: number;
  maxBufferedMessages: number;
  maxBufferedBytes: number;
}

export class StreamSubscription<T> {
  active = false;
  private loopDone: Promise<void> = Promise.resolve();
  private loopError: unknown = null;

  private session: ConsumerSession | null = null;
  private joining = false;
  private stopping = false;
  private stopped = false;
  private fatalError: unknown = null;
  private teardownDone: Promise<void> | null = null;

  private readonly batches = new Map<string, LeasedBatch<T>>();
  private readonly ownedKeys = new Map<string, LeasedBatch<T>>();
  private readonly executingKeys = new Map<string, LeasedBatch<T>>();
  private readonly blockedKeys = new Map<string, LeasedBatch<T>>();
  private ready: (LeasedBatch<T> | undefined)[] = [];
  private readyHead = 0;

  private bufferedMessages = 0;
  private bufferedBytes = 0;
  private reservedMessages = 0;
  private reservedBytes = 0;
  private reservedKeySlots = 0;

  private runningBatches = 0;
  private retiredInvocations = 0;
  private callsAbandoned = false;
  private capacityTimer: NodeJS.Timeout | null = null;

  private cleanupSession: ConsumerSession | null = null;
  private cleanupPromise: Promise<void> | null = null;
  private joinPromise: Promise<void> | null = null;

  private readonly updateQueue = new Map<string, QueuedUpdate<T>>();
  private updateScheduled = false;
  private updateInflight = false;
  private inflightFetch: Promise<void> | null = null;

  private readonly listeners = new Set<() => void>();
  private driveScheduled = false;
  private renewTimer: NodeJS.Timeout | null = null;

  constructor(
    private readonly conn: NexoSession,
    private readonly streamName: string,
    private readonly group: string,
    private readonly logger: Logger,
    private readonly callback: StreamHandler<T>,
    private readonly limits: StreamConsumerLimits,
  ) { }

  get closed(): Promise<void> {
    return this.loopDone;
  }

  get error(): unknown {
    return this.loopError;
  }

  async start(): Promise<void> {
    this.active = true;
    // Synchronous first join: fail fast on permanent errors (e.g. stream not found).
    try {
      await this.join();
    } catch (error) {
      this.active = false;
      throw error;
    }
    this.loopDone = this.supervise().catch(err => {
      this.logger.error(`[${this.streamName}:${this.group}] Consumer crashed`, err);
      this.loopError = err;
    }).finally(() => {
      this.active = false;
    });
    this.poke();
  }

  async stop(): Promise<void> {
    if (this.stopping) return;
    this.stopping = true;
    this.active = false;
    if (this.session !== null && !this.conn.isConnected) this.invalidateSession(this.session);
    this.poke();
    for (const b of this.batches.values()) {
      if (!b.running && !b.terminal && !b.dead && !b.settled && b.session.valid) {
        this.enqueueUpdate(b, BatchDisposition.RELEASE, true);
      }
    }
    const drainedInGrace = await this.waitDrainedUntil(performance.now() + this.limits.stopTimeoutMs);
    if (!drainedInGrace) {
      for (const b of this.batches.values()) {
        if (b.dead || b.settled || b.terminal) continue;
        if (!b.session.valid) { b.dead = true; this.maybeRelease(b); continue; }
        if (b.running && b.pendingCalls > 0) {
          this.callsAbandoned = true;
          this.abortCall(b);
          this.enqueueUpdate(b, BatchDisposition.RETRY, true);
        } else {
          this.enqueueUpdate(b, BatchDisposition.RELEASE, true);
        }
      }
      await this.waitDrainedUntil(performance.now() + FETCH_TIMEOUT_MARGIN_MS);
    }
    this.stopped = true;
    this.poke();
    await this.teardown();
    if (!drainedInGrace) {
      throw new Error(`Stream subscription stop timed out after ${this.limits.stopTimeoutMs}ms`);
    }
    if (this.loopError !== null) throw this.loopError;
  }

  private async supervise(): Promise<void> {
    while (this.fatalError === null && !this.stopped) {
      await this.waitForChange();
    }
    try {
      await this.teardown();
    } catch (error) {
      this.logger.error(`[${this.streamName}:${this.group}] Stream teardown failed`, error);
      if (this.fatalError === null) {
        this.fatalError = error;
        this.loopError = error;
      }
    }
    if (this.fatalError !== null) throw this.fatalError;
  }

  private fail(error: unknown): void {
    if (this.fatalError !== null) return;
    this.fatalError = error;
    this.loopError = error;
    this.active = false;
    this.callsAbandoned = true;
    if (this.capacityTimer !== null) {
      clearTimeout(this.capacityTimer);
      this.capacityTimer = null;
    }
    const session = this.session;
    if (session !== null) this.invalidateSession(session);
    for (const b of this.batches.values()) {
      if (!b.dead) {
        b.dead = true;
        this.abortCall(b);
        this.maybeRelease(b);
      }
    }
    this.updateQueue.clear();
    this.poke();
  }

  private wake(): void {
    for (const listener of [...this.listeners]) listener();
  }

  private waitForChange(timeoutMs?: number): Promise<boolean> {
    return new Promise<boolean>(resolve => {
      let timer: NodeJS.Timeout | undefined;
      const done = (changed: boolean) => {
        this.listeners.delete(listener);
        if (timer !== undefined) clearTimeout(timer);
        resolve(changed);
      };
      const listener = () => done(true);
      this.listeners.add(listener);
      if (timeoutMs !== undefined) {
        timer = setTimeout(() => done(false), timeoutMs);
        timer.unref();
      }
    });
  }

  private poke(): void {
    this.wake();
    if (this.driveScheduled) return;
    this.driveScheduled = true;
    queueMicrotask(() => {
      this.driveScheduled = false;
      this.drive();
    });
  }

  private assessCapacitySoon(): void {
    if (
      this.capacityTimer !== null
      || this.retiredInvocations < this.limits.concurrency
      || this.fatalError !== null
      || this.stopped
    ) return;
    this.capacityTimer = setTimeout(() => {
      this.capacityTimer = null;
      if (this.retiredInvocations >= this.limits.concurrency && this.fatalError === null && !this.stopped) {
        this.fail(new Error(
          'Stream callbacks did not settle after cancellation; callback capacity exhausted',
        ));
      }
    }, CANCELLATION_SETTLE_MS);
    this.capacityTimer.unref();
  }

  private takeReadyBatch(): LeasedBatch<T> | undefined {
    while (this.readyHead < this.ready.length) {
      const index = this.readyHead++;
      const batch = this.ready[index];
      this.ready[index] = undefined;
      if (batch === undefined) continue;
      if (batch.dead || batch.terminal || batch.settled || !batch.session.valid || batch.running) {
        this.maybeRelease(batch);
        continue;
      }
      if (batch.keyId !== undefined) {
        if (this.executingKeys.has(batch.keyId)) {
          this.blockedKeys.set(batch.keyId, batch);
          continue;
        }
        this.executingKeys.set(batch.keyId, batch);
      }
      return batch;
    }
    return undefined;
  }

  private drive(): void {
    if (this.active && !this.stopping && this.fatalError === null) {
      this.ensureSession();
      while (this.runningBatches + this.retiredInvocations < this.limits.concurrency) {
        const batch = this.takeReadyBatch();
        if (batch === undefined) break;
        batch.running = true;
        this.runningBatches++;
        this.runBatch(batch).catch(error => this.fail(error));
      }
      if (this.readyHead > 64 && this.readyHead * 2 >= this.ready.length) {
        this.ready = this.ready.slice(this.readyHead);
        this.readyHead = 0;
      }
      this.maybeFetch();
    }
  }

  private async join(): Promise<void> {
    if (!this.conn.isConnected) throw new NotConnectedError();
    const res = await this.conn.invoke(o => this.conn.clients.stream.joinGroup({
      stream: this.streamName,
      group: this.group,
      sessionId: this.conn.sessionId,
    }, o));
    const epoch = res.epoch;
    const consumerId = res.consumerId;
    const session: ConsumerSession = { epoch, consumerId, valid: true };
    if (!this.active || this.stopping || this.fatalError !== null || this.session !== null) {
      session.valid = false;
      this.captureCleanup(session);
      return;
    }
    this.session = session;
  }

  private ensureSession(): void {
    if (
      this.session !== null || this.joining
      || !this.active || this.stopping || this.fatalError !== null
    ) return;
    this.joining = true;
    let joiner!: Promise<void>;
    joiner = (async () => {
      try {
        while (this.active && !this.stopping && this.fatalError === null && this.session === null) {
          if (!this.conn.isConnected) {
            await this.waitForChange(DEFAULT_CONFIG.connection.backoff.short);
            continue;
          }
          const cleanup = this.cleanupPromise;
          if (cleanup !== null) {
            await cleanup.catch(() => undefined);
            if (this.cleanupPromise === cleanup) this.cleanupPromise = null;
          }
          try {
            await this.join();
            break;
          } catch (error) {
            if (isRecoverableMembershipError(error)) continue;
            if (
              !this.conn.isConnected
              || error instanceof ConnectionClosedError
              || error instanceof NotConnectedError
            ) {
              await this.waitForChange(DEFAULT_CONFIG.connection.backoff.short);
              continue;
            }
            if (error instanceof NexoError) {
              this.fail(error);
              return;
            }
            this.logger.error(
              `[${this.streamName}:${this.group}] Join failed. Retrying in ${DEFAULT_CONFIG.connection.backoff.long}ms...`,
              error,
            );
            await this.waitForChange(DEFAULT_CONFIG.connection.backoff.long);
          }
        }
      } finally {
        this.joining = false;
        if (this.joinPromise === joiner) this.joinPromise = null;
        this.poke();
      }
    })();
    this.joinPromise = joiner;
    joiner.catch(error => this.fail(error));
  }

  private captureCleanup(session: ConsumerSession): void {
    if (this.cleanupSession === session) return;
    this.cleanupSession = session;
    if (!this.conn.isConnected) return;
    const leave = this.leaveMember(session);
    leave.catch(() => undefined);
    const aggregate = this.cleanupPromise === null
      ? leave
      : Promise.all([this.cleanupPromise, leave]).then(() => undefined);
    this.cleanupPromise = aggregate;
    aggregate.catch(() => undefined);
  }

  private invalidateSession(session: ConsumerSession): void {
    if (!session.valid) return;
    session.valid = false;
    if (this.session === session) this.session = null;
    this.captureCleanup(session);
    for (const b of this.batches.values()) {
      if (b.session === session && !b.dead) {
        b.dead = true;
        this.abortCall(b);
        this.maybeRelease(b);
      }
    }
    for (const [receipt, u] of this.updateQueue) {
      if (u.batch.session === session) this.updateQueue.delete(receipt);
    }
    this.scheduleRenew();
    this.poke();
  }

  private onRpcError(session: ConsumerSession, error: unknown): void {
    if (!session.valid || this.session !== session) return;
    if (this.stopping || !this.active) {
      this.fail(error);
      return;
    }
    if (isRecoverableMembershipError(error)) {
      this.invalidateSession(session);
      return;
    }
    if (
      !this.conn.isConnected
      || error instanceof ConnectionClosedError
      || error instanceof NotConnectedError
    ) {
      this.invalidateSession(session);
      return;
    }
    if (error instanceof RequestTimeoutError || error instanceof RequestCancelledError) {
      this.logger.error(
        `[${this.streamName}:${this.group}] Stream request failed. Rejoining.`,
        error,
      );
      this.invalidateSession(session);
      return;
    }
    if (error instanceof NexoError) {
      this.fail(error);
      return;
    }
    this.logger.error(`[${this.streamName}:${this.group}] Stream request failed. Rejoining.`, error);
    this.invalidateSession(session);
  }

  private async leaveMember(session: ConsumerSession): Promise<void> {
    if (!this.conn.isConnected) return;
    const sent = this.conn.invoke(o => this.conn.clients.stream.leaveGroup({
      stream: this.streamName,
      group: this.group,
      identity: {
        sessionId: this.conn.sessionId,
        consumerId: session.consumerId,
        epoch: session.epoch,
      },
    }, o), { timeoutMs: FETCH_TIMEOUT_MARGIN_MS }).then(() => true, () => false);
    const settled = await this.withDeadline(sent, FETCH_TIMEOUT_MARGIN_MS)
      .catch(() => 'timeout' as const);
    if (settled === 'timeout') throw new Error('Stream member leave timed out');
  }

  private abortCall(batch: LeasedBatch<T>): void {
    batch.currentAbort?.abort();
    batch.currentInvalidate?.();
  }

  private maybeFetch(): void {
    const session = this.session;
    if (session === null || !session.valid || this.inflightFetch !== null) return;
    const freeMessages = this.limits.maxBufferedMessages - this.bufferedMessages - this.reservedMessages;
    const freeBytes = this.limits.maxBufferedBytes - this.bufferedBytes - this.reservedBytes;
    const freeKeySlots = this.limits.concurrency - this.ownedKeys.size - this.reservedKeySlots;
    if (freeMessages <= 0 || freeBytes < FETCH_PAGE_MIN_BYTES || freeKeySlots <= 0) return;
    const readyEmpty = this.readyHead >= this.ready.length;
    if (
      freeMessages < this.limits.batchSize
      && !(readyEmpty && this.runningBatches + this.retiredInvocations < this.limits.concurrency)
    ) return;
    const maxMessages = Math.min(this.limits.batchSize, freeMessages);
    const maxBytes = Math.min(FETCH_MAX_BYTES, freeBytes);
    const maxKeyBatches = Math.min(freeKeySlots, maxMessages);
    const maxKeyMessages = Math.min(
      this.limits.keyBatchSize,
      Math.max(1, Math.floor(this.limits.maxBufferedMessages / 2)),
    );
    const workActive = this.batches.size > 0 || this.runningBatches > 0;
    const waitMs = workActive ? Math.min(this.limits.waitMs, ACTIVE_FETCH_WAIT_MS) : this.limits.waitMs;
    const req: FetchRequest = { maxMessages, maxKeyMessages, maxKeyBatches, maxBytes, waitMs };
    this.reservedMessages += maxMessages;
    this.reservedBytes += maxBytes;
    this.reservedKeySlots += maxKeyBatches;
    const pending = this.fetch(session, req).finally(() => {
      if (this.inflightFetch === pending) this.inflightFetch = null;
      this.poke();
    });
    this.inflightFetch = pending;
  }

  private async fetch(session: ConsumerSession, req: FetchRequest): Promise<void> {
    let res;
    try {
      res = await this.conn.invoke(o => this.conn.clients.stream.fetch({
        stream: this.streamName,
        group: this.group,
        identity: {
          sessionId: this.conn.sessionId,
          consumerId: session.consumerId,
          epoch: session.epoch,
        },
        limits: {
          maxMessages: req.maxMessages,
          maxKeyMessages: req.maxKeyMessages,
          maxKeyBatches: req.maxKeyBatches,
          maxBytes: req.maxBytes,
        },
        waitMs: req.waitMs,
      }, o), { timeoutMs: req.waitMs + FETCH_TIMEOUT_MARGIN_MS });
    } catch (error) {
      this.unreserve(req);
      this.onRpcError(session, error);
      return;
    }
    this.unreserve(req);
    if (session !== this.session || !session.valid) return;
    let page: DecodedFetchPage<T>;
    try {
      page = decodeFetchPage<T>(res, req);
    } catch (error) {
      this.fail(error);
      return;
    }
    this.admit(session, page);
  }

  private unreserve(req: FetchRequest): void {
    this.reservedMessages -= req.maxMessages;
    this.reservedBytes -= req.maxBytes;
    this.reservedKeySlots -= req.maxKeyBatches;
  }

  private admit(session: ConsumerSession, page: DecodedFetchPage<T>): void {
    for (const d of page.batches) {
      const keyId = d.key !== undefined ? Buffer.from(d.key).toString('hex') : undefined;
      const previous = keyId === undefined ? undefined : this.ownedKeys.get(keyId);
      if (this.batches.has(d.receipt)) {
        this.fail(new ProtocolError('Duplicate batch receipt across pages'));
        return;
      }
      if (previous !== undefined) {
        previous.dead = true;
        previous.settled = true;
        this.updateQueue.delete(previous.receipt);
        this.abortCall(previous);
        this.maybeRelease(previous);
      }
      const batch: LeasedBatch<T> = {
        session,
        receipt: d.receipt,
        key: d.key,
        keyId,
        messages: d.messages,
        wireBytes: d.wireBytes,
        leaseMs: page.leaseMs,
        completed: 0,
        terminal: false,
        dead: false,
        running: false,
        settled: false,
        pendingCalls: 0,
        renewAtMs: performance.now() + Math.max(1, Math.floor(page.leaseMs / 3)),
      };
      this.batches.set(batch.receipt, batch);
      if (keyId !== undefined) this.ownedKeys.set(keyId, batch);
      this.bufferedMessages += d.messages.length;
      this.bufferedBytes += d.wireBytes;
      if (this.stopping || this.fatalError !== null) {
        this.enqueueUpdate(batch, BatchDisposition.RELEASE, true);
      } else {
        this.ready.push(batch);
      }
    }
    this.scheduleRenew();
    this.poke();
  }

  private enqueueUpdate(batch: LeasedBatch<T>, disposition: BatchDisposition, terminal: boolean): void {
    if (batch.dead || batch.settled) return;
    if (terminal) batch.terminal = true;
    if (!batch.session.valid) {
      batch.dead = true;
      this.maybeRelease(batch);
      return;
    }
    const existing = this.updateQueue.get(batch.receipt);
    if (existing !== undefined && existing.terminal && !terminal) return;
    this.updateQueue.set(batch.receipt, {
      completed: batch.completed,
      disposition,
      terminal,
      batch,
    });
    this.scheduleUpdates();
  }

  private scheduleUpdates(): void {
    if (this.updateScheduled || this.updateInflight || this.updateQueue.size === 0) return;
    this.updateScheduled = true;
    // Let callback continuations for other keys enqueue before taking the next frame.
    const flush = () => {
      this.updateScheduled = false;
      this.flushReadyUpdates();
    };
    if (typeof setImmediate === 'function') setImmediate(flush);
    else setTimeout(flush, 0);
  }

  private flushReadyUpdates(): void {
    if (this.updateInflight || this.updateQueue.size === 0) return;
    const session = this.session;
    if (session === null || !session.valid) return;
    this.updateInflight = true;
    void this.flushUpdates(session).catch(error => this.fail(error)).finally(() => {
      this.updateInflight = false;
      this.scheduleUpdates();
      this.poke();
    });
  }

  private async flushUpdates(session: ConsumerSession): Promise<void> {
    const items = [...this.updateQueue.entries()]
      .filter(([, u]) => u.batch.session === session)
      .slice(0, UPDATE_FRAME_MAX);
    if (items.length === 0) return;
    const sent = new Set(items.map(([receipt]) => receipt));
    for (const [receipt, u] of items) {
      if (this.updateQueue.get(receipt) === u) this.updateQueue.delete(receipt);
    }
    let res;
    try {
      res = await this.conn.invoke(o => this.conn.clients.stream.updateBatches({
        stream: this.streamName,
        group: this.group,
        identity: {
          sessionId: this.conn.sessionId,
          consumerId: session.consumerId,
          epoch: session.epoch,
        },
        updates: items.map(([receipt, u]) => ({
          receipt: Buffer.from(receipt, 'hex'),
          completed: u.completed,
          disposition: u.disposition,
        })),
      }, o));
    } catch (error) {
      this.onRpcError(session, error);
      return;
    }
    if (!session.valid || this.session !== session) return;
    let failures: Map<string, number>;
    try {
      if (res.failures.length > sent.size) throw new ProtocolError('more failures than sent updates');
      failures = new Map();
      for (const failure of res.failures) {
        const receipt = hexBytes(failure.receipt);
        if (failures.has(receipt)) {
          throw new ProtocolError('duplicate outcome for a batch receipt');
        }
        const code = failure.code === UpdateFailureCode.FENCED ? ErrorCode.FENCED : -1;
        failures.set(receipt, code);
      }
      for (const receipt of failures.keys()) {
        if (!sent.has(receipt)) throw new ProtocolError('outcome for an unknown receipt');
      }
    } catch (error) {
      this.fail(error instanceof ProtocolError
        ? error
        : new ProtocolError('Malformed batch outcome response'));
      return;
    }
    for (const [receipt, u] of items) {
      const code = failures.get(receipt);
      if (code === undefined) {
        if (u.terminal) {
          u.batch.settled = true;
        } else {
          u.batch.renewAtMs = performance.now() + Math.max(1, Math.floor(u.batch.leaseMs / 3));
        }
      } else if (code === ErrorCode.FENCED) {
        u.batch.dead = true;
        u.batch.settled = true;
        this.updateQueue.delete(receipt);
        this.abortCall(u.batch);
        this.logger.error(
          `[${this.streamName}:${this.group}] Batch update fenced for receipt=${receipt}.`,
        );
      } else {
        this.fail(new ProtocolError(`Batch update rejected (code ${code}) for receipt=${receipt}`));
        return;
      }
      this.maybeRelease(u.batch);
    }
    this.scheduleRenew();
    this.poke();
  }

  private scheduleRenew(): void {
    if (this.renewTimer !== null) {
      clearTimeout(this.renewTimer);
      this.renewTimer = null;
    }
    if (this.stopped || this.fatalError !== null) return;
    let next = Infinity;
    for (const b of this.batches.values()) {
      if (!b.terminal && !b.dead && !b.settled && b.session.valid) {
        next = Math.min(next, b.renewAtMs);
      }
    }
    if (!Number.isFinite(next)) return;
    this.renewTimer = setTimeout(() => this.onRenewTick(), Math.max(1, next - performance.now()));
    this.renewTimer.unref();
  }

  private onRenewTick(): void {
    this.renewTimer = null;
    const now = performance.now();
    for (const b of this.batches.values()) {
      if (!b.terminal && !b.dead && !b.settled && b.session.valid && b.renewAtMs <= now) {
        b.renewAtMs = now + Math.max(1, Math.floor(b.leaseMs / 3));
        this.enqueueUpdate(b, BatchDisposition.CHECKPOINT, false);
      }
    }
    this.scheduleRenew();
  }

  private async runBatch(batch: LeasedBatch<T>): Promise<void> {
    try {
      while (batch.completed < batch.messages.length) {
        if (
          this.stopping || this.fatalError !== null
          || batch.dead || batch.terminal || !batch.session.valid
        ) break;
        const msg = batch.messages[batch.completed];
        const outcome = await this.invokeCallback(batch, msg);
        if (outcome !== 'ok') {
          if (
            outcome !== 'aborted'
            && !batch.dead && batch.session.valid && !batch.terminal
          ) {
            this.enqueueUpdate(batch, BatchDisposition.RETRY, true);
          }
          break;
        }
        if (
          batch.dead || batch.terminal || !batch.session.valid
          || this.fatalError !== null || this.callsAbandoned
        ) break;
        batch.completed++;
      }
    } finally {
      batch.running = false;
      this.runningBatches--;
      this.finishBatch(batch);
      this.poke();
    }
  }

  private async invokeCallback(
    batch: LeasedBatch<T>,
    msg: { seq: bigint; data: T },
  ): Promise<'ok' | 'failed' | 'timeout' | 'aborted'> {
    const abort = new AbortController();
    batch.currentAbort = abort;
    batch.pendingCalls++;
    let retired = false;
    let invalidate!: () => void;
    const invalidated = new Promise<'aborted'>(resolve => {
      invalidate = () => resolve('aborted');
    });
    batch.currentInvalidate = invalidate;
    let settled = false;
    let watched: Promise<'ok' | 'failed'>;
    try {
      watched = Promise.resolve(this.callback(msg.data, {
        seq: msg.seq,
        key: batch.key,
        signal: abort.signal,
      })).then(
        () => 'ok' as const,
        () => 'failed' as const,
      );
    } catch {
      watched = Promise.resolve<'failed'>('failed');
    }
    void watched.then(() => {
      settled = true;
      batch.pendingCalls--;
      if (retired) this.retiredInvocations--;
      if (this.retiredInvocations < this.limits.concurrency && this.capacityTimer !== null) {
        clearTimeout(this.capacityTimer);
        this.capacityTimer = null;
      }
      if (batch.currentAbort === abort) batch.currentAbort = undefined;
      if (batch.currentInvalidate === invalidate) batch.currentInvalidate = undefined;
      this.maybeRelease(batch);
      this.poke();
    });
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<'timeout'>(resolve => {
      timer = setTimeout(() => resolve('timeout'), this.limits.callbackTimeoutMs);
      timer.unref();
    });
    const result = await Promise.race([watched, timeout, invalidated]);
    if (timer !== undefined) clearTimeout(timer);
    if (result === 'timeout') {
      if (!settled) {
        retired = true;
        this.retiredInvocations++;
        this.assessCapacitySoon();
      }
      abort.abort();
      this.logger.error(
        `[${this.streamName}:${this.group}] Callback timed out after ${this.limits.callbackTimeoutMs}ms at seq=${msg.seq}.`,
      );
    } else if (result === 'aborted') {
      if (!settled) {
        retired = true;
        this.retiredInvocations++;
        this.assessCapacitySoon();
      }
    } else if (result === 'failed') {
      this.logger.error(
        `[${this.streamName}:${this.group}] Processing error at seq=${msg.seq}. Batch retries after the lease wait.`,
      );
    }
    return result;
  }

  private finishBatch(batch: LeasedBatch<T>): void {
    if (batch.terminal || batch.dead) {
      this.maybeRelease(batch);
      return;
    }
    if (!batch.session.valid || this.fatalError !== null) {
      batch.dead = true;
      this.maybeRelease(batch);
      return;
    }
    const disposition = batch.completed === batch.messages.length
      ? BatchDisposition.CHECKPOINT
      : BatchDisposition.RELEASE;
    this.enqueueUpdate(batch, disposition, true);
    this.maybeRelease(batch);
  }

  private releaseExecution(batch: LeasedBatch<T>): void {
    if (batch.keyId === undefined || batch.running || batch.pendingCalls > 0
      || this.executingKeys.get(batch.keyId) !== batch) return;
    this.executingKeys.delete(batch.keyId);
    const waiting = this.blockedKeys.get(batch.keyId);
    if (waiting !== undefined) {
      this.blockedKeys.delete(batch.keyId);
      if (!waiting.dead && !waiting.terminal && !waiting.settled && waiting.session.valid) {
        this.ready.push(waiting);
      }
    }
  }

  private maybeRelease(batch: LeasedBatch<T>): void {
    this.releaseExecution(batch);
    if (!batch.settled && !batch.dead) return;
    if (batch.keyId !== undefined && this.blockedKeys.get(batch.keyId) === batch) {
      this.blockedKeys.delete(batch.keyId);
    }
    if (batch.keyId !== undefined && this.ownedKeys.get(batch.keyId) === batch) {
      this.ownedKeys.delete(batch.keyId);
    }
    if (batch.running || batch.pendingCalls > 0) return;
    if (!this.batches.delete(batch.receipt)) return;
    this.bufferedMessages -= batch.messages.length;
    this.bufferedBytes -= batch.wireBytes;
    batch.messages.length = 0;
  }

  private drained(): boolean {
    if (!this.callsAbandoned && this.runningBatches > 0) return false;
    if (this.updateInflight || this.updateQueue.size > 0) return false;
    for (const b of this.batches.values()) {
      if (!b.settled && !b.dead && b.session.valid) return false;
    }
    return true;
  }

  private async waitDrainedUntil(deadlineMs: number): Promise<boolean> {
    while (!this.drained()) {
      const remaining = deadlineMs - performance.now();
      if (remaining <= 0) return this.drained();
      if (!(await this.waitForChange(remaining))) return this.drained();
    }
    return true;
  }

  private withDeadline<R>(promise: Promise<R>, ms: number): Promise<R> {
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('deadline exceeded')), ms);
      timer.unref();
    });
    return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
  }

  private teardown(): Promise<void> {
    if (this.teardownDone === null) this.teardownDone = this.doTeardown();
    return this.teardownDone;
  }

  private async doTeardown(): Promise<void> {
    if (this.renewTimer !== null) {
      clearTimeout(this.renewTimer);
      this.renewTimer = null;
    }
    if (this.capacityTimer !== null) {
      clearTimeout(this.capacityTimer);
      this.capacityTimer = null;
    }
    const session = this.session;
    if (session !== null) this.invalidateSession(session);
    const joiner = this.joinPromise;
    if (joiner !== null) {
      const settled = await this.withDeadline(
        joiner.then(() => true, () => true),
        FETCH_TIMEOUT_MARGIN_MS,
      ).catch(() => 'timeout' as const);
      if (settled === 'timeout') {
        throw new Error('Stream join did not settle during teardown');
      }
    }
    if (this.cleanupPromise !== null) await this.cleanupPromise;
    const pending = this.inflightFetch;
    if (pending !== null) {
      const settled = await this.withDeadline(
        pending.then(() => true, () => true),
        FETCH_TIMEOUT_MARGIN_MS,
      ).catch(() => 'timeout' as const);
      if (settled === 'timeout') {
        throw new Error('Stream fetch did not settle during teardown');
      }
    }
  }
}

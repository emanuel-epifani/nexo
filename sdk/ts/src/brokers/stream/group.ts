import { Subscription } from '../../subscription';
import { DEFAULT_CONFIG } from '../../config';
import { Logger } from '../../utils/logger';
import { NexoSession } from '../../session';
import {
  SeekTarget,
} from '../../wire/wire_codec';
import { StreamHandler, StreamSubscribeOptions } from './types';
import { StreamSubscription } from './subscription';
import { NexoStreamDLS } from './dls';
import { STREAM_MAX_FETCH_BATCH_SIZE, STREAM_MAX_KEY_BATCH_SIZE } from './limits';

export class NexoStreamGroup<T = any> {
  public readonly dls: NexoStreamDLS;

  constructor(
    private readonly conn: NexoSession,
    private readonly streamName: string,
    public readonly name: string,
    private readonly logger: Logger,
  ) {
    this.dls = new NexoStreamDLS(this.conn, streamName, name);
  }

  async subscribe(
    callback: StreamHandler<T>,
    options: StreamSubscribeOptions = {}
  ): Promise<Subscription> {
    if (!this.name) throw new Error('Consumer Group is required for subscription');

    const batchSize = options.batchSize ?? DEFAULT_CONFIG.stream.batchSize;
    const keyBatchSize = options.keyBatchSize ?? DEFAULT_CONFIG.stream.keyBatchSize;
    const waitMs = options.waitMs ?? DEFAULT_CONFIG.stream.waitMs;
    const concurrency = options.concurrency ?? DEFAULT_CONFIG.stream.concurrency;
    const stopTimeoutMs = options.stopTimeoutMs ?? DEFAULT_CONFIG.stream.stopTimeoutMs;
    const callbackTimeoutMs = options.callbackTimeoutMs ?? DEFAULT_CONFIG.stream.callbackTimeoutMs;
    const maxBufferedMessages = options.maxBufferedMessages ?? 2 * batchSize;
    const maxBufferedBytes = options.maxBufferedBytes ?? DEFAULT_CONFIG.stream.maxBufferedBytes;
    const positiveTimer = (v: number) => Number.isInteger(v) && v >= 1 && v <= 0x7fffffff;
    if (!Number.isInteger(batchSize) || batchSize < 1 || batchSize > STREAM_MAX_FETCH_BATCH_SIZE) {
      throw new Error(`batchSize must be an integer between 1 and ${STREAM_MAX_FETCH_BATCH_SIZE}`);
    }
    if (!Number.isInteger(keyBatchSize) || keyBatchSize < 1 || keyBatchSize > STREAM_MAX_KEY_BATCH_SIZE) {
      throw new Error(`keyBatchSize must be an integer between 1 and ${STREAM_MAX_KEY_BATCH_SIZE}`);
    }
    if (!positiveTimer(waitMs)) throw new Error('waitMs must be a positive integer');
    if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > STREAM_MAX_FETCH_BATCH_SIZE) {
      throw new Error(`concurrency must be an integer between 1 and ${STREAM_MAX_FETCH_BATCH_SIZE}`);
    }
    if (!positiveTimer(stopTimeoutMs)) {
      throw new Error('stopTimeoutMs must be a positive integer');
    }
    if (!positiveTimer(callbackTimeoutMs)) {
      throw new Error('callbackTimeoutMs must be a positive integer');
    }
    if (
      !Number.isInteger(maxBufferedMessages)
      || maxBufferedMessages < 1
      || maxBufferedMessages > 2 * STREAM_MAX_FETCH_BATCH_SIZE
    ) {
      throw new Error(`maxBufferedMessages must be an integer between 1 and ${2 * STREAM_MAX_FETCH_BATCH_SIZE}`);
    }
    if (!Number.isInteger(maxBufferedBytes) || maxBufferedBytes < 60 || maxBufferedBytes > 0xffffffff) {
      throw new Error('maxBufferedBytes must be an integer between 60 and 4294967295');
    }

    const sub = new StreamSubscription<T>(
      this.conn,
      this.streamName,
      this.name,
      this.logger,
      callback,
      batchSize,
      keyBatchSize,
      waitMs,
      concurrency,
      stopTimeoutMs,
      callbackTimeoutMs,
      maxBufferedMessages,
      maxBufferedBytes,
    );
    await sub.start();

    return this.conn.track(new Subscription(
      () => sub.stop(),
      () => sub.active,
      sub.closed,
      () => sub.error,
    ));
  }

  /** Seek to beginning or end of the stream for a consumer group. */
  async seek(target: 'beginning' | 'end'): Promise<void> {
    if (target !== 'beginning' && target !== 'end') {
      throw new Error(`Invalid seek target: ${String(target)}`);
    }
    await this.conn.invoke(o => this.conn.clients.stream.seek({
      stream: this.streamName,
      group: this.name,
      target: target === 'beginning' ? SeekTarget.BEGINNING : SeekTarget.END,
    }, o));
  }
}

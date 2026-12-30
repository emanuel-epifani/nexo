import { Subscription } from '../../subscription';
import { DEFAULT_CONFIG } from '../../config';
import { Logger } from '../../utils/logger';
import { NexoSession } from '../../session';
import {
  SeekTarget,
} from '../../wire/wire_codec';
import { StreamHandler, StreamSubscribeOptions } from './types';
import { StreamConsumerLimits, StreamSubscription } from './subscription';
import { NexoStreamDLS } from './dls';
import { STREAM_MAX_FETCH_BATCH_SIZE } from './limits';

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
    options: StreamSubscribeOptions = {},
  ): Promise<Subscription> {
    if (!this.name) throw new Error('Consumer Group is required for subscription');

    const concurrency = options.concurrency ?? DEFAULT_CONFIG.stream.concurrency;
    if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > STREAM_MAX_FETCH_BATCH_SIZE) {
      throw new Error(`concurrency must be an integer between 1 and ${STREAM_MAX_FETCH_BATCH_SIZE}`);
    }
    // One batch at work and the next one ready, each large enough to keep every callback busy.
    const batchSize = Math.max(DEFAULT_CONFIG.stream.minBatchSize, concurrency);
    return this.consume(callback, {
      ...DEFAULT_CONFIG.stream,
      concurrency,
      batchSize,
      maxBufferedMessages: 2 * batchSize,
    });
  }

  /** Apart from `concurrency`, the limits are ours to choose: only tests set them. */
  private async consume(callback: StreamHandler<T>, limits: StreamConsumerLimits): Promise<Subscription> {
    const sub = new StreamSubscription<T>(this.conn, this.streamName, this.name, this.logger, callback, limits);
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

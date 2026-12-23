import { encodeData } from '../../data';
import { ProvisionResult } from '../../provisioning';
import { Logger } from '../../utils/logger';
import { NexoSession } from '../../session';
import { StreamCreateOptions, StreamDefinition, StreamPublishItem, StreamPublishOptions } from './types';
import { StreamCommands } from './commands';
import { NexoStreamGroup } from './group';
import { STREAM_MAX_KEY_BYTES, STREAM_MAX_PUBLISH_BATCH } from './limits';

const textEncoder = new TextEncoder();

function encodeStreamKey(key?: string | Uint8Array): Uint8Array {
  if (key === undefined) return new Uint8Array(0);
  const keyBytes = typeof key === 'string' ? textEncoder.encode(key) : key;
  if (keyBytes.length === 0) throw new Error('Stream key must not be empty');
  if (keyBytes.length > STREAM_MAX_KEY_BYTES) throw new Error(`Stream key exceeds ${STREAM_MAX_KEY_BYTES} bytes`);
  return keyBytes;
}

export class NexoStream<T = any> {
  constructor(
    private readonly conn: NexoSession,
    public readonly name: string,
    private readonly logger: Logger,
  ) { }

  async publish(data: T, options: StreamPublishOptions = {}): Promise<bigint> {
    const res = await this.conn.invoke(o => this.conn.clients.stream.publish({
      stream: this.name,
      items: [{ key: encodeStreamKey(options.key), payload: encodeData(data) }],
    }, o));
    return res.seqs.length > 0 ? res.seqs[0] : 0n;
  }

  async publishBatch(items: StreamPublishItem<T>[]): Promise<bigint[]> {
    if (items.length === 0) return [];
    if (items.length > STREAM_MAX_PUBLISH_BATCH) {
      throw new Error(`Publish batch too large: ${items.length} items (max: ${STREAM_MAX_PUBLISH_BATCH})`);
    }
    const res = await this.conn.invoke(o => this.conn.clients.stream.publish({
      stream: this.name,
      items: items.map(item => ({ key: encodeStreamKey(item.key), payload: encodeData(item.data) })),
    }, o));
    return res.seqs;
  }

  group(name: string): NexoStreamGroup<T> {
    return new NexoStreamGroup<T>(this.conn, this.name, name, this.logger);
  }
}

export class NexoStreamFacade {
  constructor(
    private readonly conn: NexoSession,
    private readonly logger: Logger,
  ) { }

  create(name: string, options: StreamCreateOptions = {}): Promise<ProvisionResult<StreamDefinition>> {
    return StreamCommands.create(this.conn, name, options);
  }

  describe(name: string): Promise<StreamDefinition> {
    return StreamCommands.describe(this.conn, name);
  }

  async get<T = any>(name: string): Promise<NexoStream<T>> {
    await StreamCommands.describe(this.conn, name);
    return new NexoStream<T>(this.conn, name, this.logger);
  }

  exists(name: string): Promise<boolean> {
    return StreamCommands.exists(this.conn, name);
  }

  async delete(name: string): Promise<void> {
    await StreamCommands.delete(this.conn, name);
  }
}

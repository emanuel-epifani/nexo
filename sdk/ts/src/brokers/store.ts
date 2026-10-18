import { NexoSession } from '../session';
import { decodeData, encodeData } from '../data';

export interface MapSetOptions {
  ttl?: number;
}

export class NexoMap {
  constructor(private session: NexoSession) { }

  async set(key: string, value: any, options: MapSetOptions = {}): Promise<void> {
    await this.session.invoke(o => this.session.clients.store.mapSet({
      key,
      value: encodeData(value),
      ttlSeconds: options.ttl !== undefined ? BigInt(options.ttl) : undefined,
    }, o));
  }

  async get<T = any>(key: string): Promise<T | null> {
    const res = await this.session.invoke(o => this.session.clients.store.mapGet({ key }, o));
    return res.value === undefined ? null : decodeData(res.value) as T;
  }

  async delete(key: string): Promise<void> {
    await this.session.invoke(o => this.session.clients.store.mapDelete({ key }, o));
  }

  async incr(key: string, delta: number = 1): Promise<number> {
    const res = await this.session.invoke(o => this.session.clients.store.mapIncrement({
      key,
      delta: BigInt(delta),
    }, o));
    return Number(res.value);
  }

  async clearAll(): Promise<number> {
    const res = await this.session.invoke(o => this.session.clients.store.mapClearAll({}, o));
    return Number(res.deleted);
  }

  async clearWithPrefix(prefix: string): Promise<number> {
    const res = await this.session.invoke(o => this.session.clients.store.mapClearPrefix({ prefix }, o));
    return Number(res.deleted);
  }
}

export class NexoStore {
  public readonly map: NexoMap;
  constructor(session: NexoSession) {
    this.map = new NexoMap(session);
  }
}

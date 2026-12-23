import { NexoSession } from '../../session';
import { DlsEntry, DlsPeekOptions } from './types';

export class NexoStreamDLS {
  constructor(
    private readonly conn: NexoSession,
    private readonly streamName: string,
    private readonly groupName: string,
  ) { }

  /** Peek at DLS entries for a consumer group. */
  async peek(options: DlsPeekOptions = {}): Promise<DlsEntry[]> {
    const limit = options.limit ?? 100;
    const offset = options.offset ?? 0;
    const res = await this.conn.invoke(o => this.conn.clients.stream.peekDls({
      stream: this.streamName,
      group: this.groupName,
      limit,
      offset,
    }, o));
    return res.entries.map(e => ({
      seq: e.seq,
      reason: e.reason,
      attempts: e.attempts,
      key: e.key.length > 0 ? Buffer.from(e.key) : undefined,
    }));
  }

  /** Move a message from DLS back to the stream for redelivery. */
  async replay(seq: bigint): Promise<void> {
    await this.conn.invoke(o => this.conn.clients.stream.moveToStream({
      stream: this.streamName,
      group: this.groupName,
      seq,
    }, o));
  }

  /** Delete a message from the DLS permanently. */
  async delete(seq: bigint): Promise<void> {
    await this.conn.invoke(o => this.conn.clients.stream.deleteDls({
      stream: this.streamName,
      group: this.groupName,
      seq,
    }, o));
  }

  /** Purge all messages from the DLS. Returns the count of removed entries. */
  async purge(): Promise<number> {
    const res = await this.conn.invoke(o => this.conn.clients.stream.purgeDls({
      stream: this.streamName,
      group: this.groupName,
    }, o));
    return res.purged;
  }
}

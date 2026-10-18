import { connect, StringCodec, StorageType } from 'nats';
import type { BenchSystem } from '../runner';

const sc = StringCodec();

export function createNatsSystem(): BenchSystem {
  const servers = process.env.NATS_URL ?? '127.0.0.1:4222';
  let nc: Awaited<ReturnType<typeof connect>>;
  let js: ReturnType<typeof nc.jetstream>;
  return {
    name: 'jetstream',
    async setup() {
      nc = await connect({ servers });
      js = nc.jetstream();
      const jsm = await nc.jetstreamManager();
      await jsm.streams.add({
        name: 'BENCH',
        subjects: ['bench'],
        storage: StorageType.File,
        num_replicas: 1,
      }).catch(() => {});
    },
    // js.publish resolves on PubAck = the server stored the message.
    push: (i) => js.publish('bench', sc.encode(JSON.stringify({ orderId: i, amount: 99.99 }))).then(() => {}),
    teardown: async () => { await nc.drain(); },
  };
}

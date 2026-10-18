import { NexoClient } from '@emanuelepifani/nexo-client';
import type { BenchSystem } from '../runner';

export function createNexoSystem(): BenchSystem {
  const host = process.env.NEXO_HOST ?? '127.0.0.1';
  const port = Number(process.env.NEXO_PORT ?? 7654);
  let client: NexoClient;
  let stream: Awaited<ReturnType<typeof client.stream.get>>;
  return {
    name: 'nexo',
    async setup() {
      client = await NexoClient.connect({ host, port });
      await client.stream.create('bench-stream');
      stream = await client.stream.get('bench-stream');
    },
    push: (i) => stream.publish({ orderId: i, amount: 99.99 }).then(() => {}),
    teardown: () => Promise.resolve(client.disconnect()),
  };
}

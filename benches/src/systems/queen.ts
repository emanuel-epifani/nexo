import type { BenchSystem } from '../runner';

const PARTITION = 'p0';

export function createQueenSystem(): BenchSystem {
  // Fresh queue per run: push cost on Queen grows with queue depth.
  const QUEUE = `bench-${Date.now()}`;
  const base = process.env.QUEEN_URL ?? 'http://127.0.0.1:6632';
  return {
    name: 'queen(http)',
    async setup() {
      await fetch(`${base}/api/v1/configure`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ queue: QUEUE }),
      }).catch(() => {});
    },
    async push(i) {
      // transactionId is Queen's idempotency key: it must be unique per
      // message, otherwise the push is treated as a retry and dropped.
      const res = await fetch(`${base}/api/v1/push`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          items: [{
            queue: QUEUE,
            partition: PARTITION,
            transactionId: `bench-${i}`,
            payload: { orderId: i, amount: 99.99 },
          }],
        }),
      });
      if (!res.ok) throw new Error(`queen push failed: ${res.status} ${await res.text()}`);
    },
    teardown: () => Promise.resolve(),
  };
}

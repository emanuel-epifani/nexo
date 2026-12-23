import { it, expect } from 'vitest';
import { createQueue, nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

// @scenario queue_push_batch
it('should push batch of messages', async () => {
    const qName = `batch-push-${randomUUID()}`;
    const q = await createQueue(qName);

    await q.pushBatch([
        { data: 'msg1' },
        { data: 'msg2' },
        { data: 'msg3' },
    ]);

    const ids: string[] = [];
    const sub = await q.subscribe(async (_, meta) => {
        ids.push(meta.id);
    }, { batchSize: 10, waitMs: 500, concurrency: 1 });

    await waitFor(() => expect(ids.length).toBe(3));
    await sub.stop();
    expect(new Set(ids).size).toBe(3);
    for (const id of ids) expect(id).toMatch(/^[0-9a-f]{12}7[0-9a-f]{3}[89ab][0-9a-f]{15}$/);
    await nexo.queue.delete(qName);
});

// @scenario queue_push_batch_mixed_priority
it('should push batch with mixed priorities', async () => {
    const qName = `batch-prio-${randomUUID()}`;
    const q = await createQueue(qName);

    await q.pushBatch([
        { data: 'low', options: { priority: 0 } },
        { data: 'high', options: { priority: 10 } },
        { data: 'mid', options: { priority: 5 } },
    ]);

    const received: string[] = [];
    const sub = await q.subscribe(async (data) => {
        received.push(data);
    }, { batchSize: 3, waitMs: 500, concurrency: 1 });

    await waitFor(() => expect(received.length).toBe(3));
    expect(received[0]).toBe('high');
    expect(received[1]).toBe('mid');
    expect(received[2]).toBe('low');
    await sub.stop();
    await nexo.queue.delete(qName);
});

// @scenario queue_push_batch_empty
it('should handle empty pushBatch gracefully', async () => {
    const qName = `batch-empty-${randomUUID()}`;
    const q = await createQueue(qName);

    await q.pushBatch([]);
    await nexo.queue.delete(qName);
});

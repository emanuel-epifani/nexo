import { it, expect } from 'vitest';
import { createQueue, nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

// @scenario queue_priority
it('should respect priority (High before Low)', async () => {
    const qName = `queue-prio-${randomUUID()}`;
    const q = await createQueue(qName);

    // Push Low then High
    await q.push('low', { priority: 0 });
    await q.push('high', { priority: 10 });

    const received: string[] = [];
    // Concurrency 1 to force ordering check
    const sub = await q.subscribe(async (msg) => {
        received.push(msg);
    }, { concurrency: 1 });

    await waitFor(() => expect(received.length).toBe(2));
    await sub.stop();

    expect(received).toEqual(['high', 'low']);
});

// @scenario queue_fifo_same_priority
it('should preserve FIFO ordering for same-priority messages', async () => {
    const qName = `queue-fifo-same-prio-${randomUUID()}`;
    const q = await createQueue(qName);

    for (let i = 0; i < 10; i++) {
        await q.push({ i }, { priority: 5 });
    }

    const received: number[] = [];
    const sub = await q.subscribe(async (data: any) => {
        received.push(data.i);
    }, { batchSize: 10, waitMs: 100, concurrency: 1 });

    await waitFor(() => expect(received.length).toBe(10));
    for (let i = 0; i < 10; i++) {
        expect(received[i]).toBe(i);
    }
    await sub.stop();
    await nexo.queue.delete(qName);
});

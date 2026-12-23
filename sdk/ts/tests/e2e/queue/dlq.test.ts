import { it, expect } from 'vitest';
import { createQueue, nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

// @scenario queue_no_dlq_on_shutdown
it('should not DLQ messages on graceful shutdown (requeue via visibility timeout)', async () => {
    const qName = `queue-shutdown-${randomUUID()}`;
    const q = await createQueue(qName, {
        visibilityTimeoutMs: 500,
        maxDeliveries: 3,
    });

    await q.push('msg1');
    await q.push('msg2');

    // Subscribe with slow callback + batchSize=2 + concurrency=1
    // Both messages are consumed (in-flight) but only msg1 starts processing
    const sub = await q.subscribe(async () => {
        await new Promise(r => setTimeout(r, 1000));
    }, { batchSize: 2, waitMs: 100, concurrency: 1 });

    // Wait for both messages to be consumed and msg1 to start processing
    await new Promise(r => setTimeout(r, 200));

    // Graceful stop — waits for msg1 callback to finish, msg2 is skipped (no nack)
    await sub.stop();

    // By now visibility timeout (500ms) has expired for msg2, server requeued it
    // maxDeliveries=3, attempts=1 → 1 < 3 → requeue, NOT DLQ
    const dlqResult = await q.dlq.peek({ limit: 10 });
    expect(dlqResult.total).toBe(0);

    // msg2 should be re-delivered to a new consumer
    const received: string[] = [];
    const sub2 = await q.subscribe(async (data) => {
        received.push(data);
    }, { batchSize: 5, waitMs: 500, concurrency: 1 });

    await waitFor(() => expect(received).toContain('msg2'));
    await sub2.stop();

    await nexo.queue.delete(qName);
});

// @scenario queue_retry_dlq
it('should move failed messages to DLQ', async () => {
    const qName = `queue-dlq-${randomUUID()}`;
    // Max 1 retry (2 attempts total)
    const q = await createQueue(qName, { maxDeliveries: 1, visibilityTimeoutMs: 100 });

    await q.push('fail_payload');

    // Consumer that always fails
    const sub = await q.subscribe(async () => {
        throw new Error("Simulated Failure");
    });

    // Wait for retries to exhaust
    await new Promise(r => setTimeout(r, 1000));
    await sub.stop();

    // Check DLQ using peek
    const dlqResult = await q.dlq.peek({ limit: 10 });
    expect(dlqResult.total).toBe(1);
    expect(dlqResult.items[0].data).toBe('fail_payload');
});

// @scenario queue_dlq_workflow
it('Should handle DLQ workflow: peek, replay, delete, purge', async () => {
    const qName = `dlq-test-${randomUUID()}`;

    const q = await createQueue(qName, {
        visibilityTimeoutMs: 5000,
        maxDeliveries: 1,
    });

    // Push 3 messages
    await q.push({ order: 'order1' });
    await q.push({ order: 'order2' });
    await q.push({ order: 'order3' });

    // Consume messages but don't ack (simulate failure)
    const OLD_CONSUME_WAIT_MS = 100;

    const received: any[] = [];
    const sub = await q.subscribe(async (msg) => {
        received.push(msg);
        throw new Error('Simulated processing error');
    }, { batchSize: 10, waitMs: OLD_CONSUME_WAIT_MS });

    await waitFor(() => expect(received.length).toBe(3));
    await sub.stop();

    // Wait for old consume(waitMs=100) to expire on server before proceeding.
    // Calculated delay: waitMs + margin. Not arbitrary — prevents old waiter from
    // stealing the replayed message and NACKing it back to DLQ.
    await new Promise(r => setTimeout(r, OLD_CONSUME_WAIT_MS + 100));

    // 1. Peek DLQ - should have 3 messages
    let dlqResult;
    await waitFor(async () => {
        dlqResult = await q.dlq.peek({ limit: 10 });
        expect(dlqResult.total).toBe(3);
        expect(dlqResult.items.length).toBe(3);
    });

    expect(dlqResult.items[0].attempts).toBeGreaterThanOrEqual(1);

    const targetMsg = dlqResult.items.find((i: any) => i.data.order === 'order3');
    const otherMsg = dlqResult.items.find((i: any) => i.data.order === 'order2');

    expect(targetMsg).toBeDefined();
    expect(otherMsg).toBeDefined();

    const msgToReplayId = targetMsg!.id;
    const msgToDeleteId = otherMsg!.id;

    // 2. Move message back to main queue FIRST
    const moved = await q.dlq.replay(msgToReplayId);
    expect(moved).toBe(true);

    // 3. Subscribe AFTER move (message is already Ready in queue)
    const replayed: any[] = [];
    const sub2 = await q.subscribe(async (msg) => {
        replayed.push(msg);
    }, { batchSize: 1, waitMs: 100, concurrency: 1 });

    // 4. Verify it's received
    await waitFor(() => expect(replayed.length).toBe(1));
    expect(replayed[0].order).toBe('order3');
    await sub2.stop();

    // 3. Delete one specific message from DLQ
    const deleted = await q.dlq.delete(msgToDeleteId);
    expect(deleted).toBe(true);

    const dlqAfterDelete = await q.dlq.peek({ limit: 10 });
    expect(dlqAfterDelete.total).toBe(1);
    expect(dlqAfterDelete.items.length).toBe(1);

    // 4. Purge all remaining messages
    const purgedCount = await q.dlq.purge();
    expect(purgedCount).toBe(1);

    const dlqAfterPurge = await q.dlq.peek({ limit: 10 });
    expect(dlqAfterPurge.total).toBe(0);
    expect(dlqAfterPurge.items.length).toBe(0);

    await nexo.queue.delete(qName);
});

// @scenario queue_nack_dlq
it('Should handle explicit NACK and persist failure reason in DLQ', async () => {
    const qName = `nack-reason-${randomUUID()}`;
    const q = await createQueue(qName, {
        maxDeliveries: 0,
        visibilityTimeoutMs: 10000
    });

    await q.push({ task: 'fail_me' });

    // Consumer throws error
    const sub = await q.subscribe(async () => {
        throw new Error("Specific Failure Reason");
    });

    await new Promise(r => setTimeout(r, 500));
    await sub.stop();

    // Check DLQ
    const dlqResult = await q.dlq.peek({ limit: 10 });
    expect(dlqResult.total).toBe(1);
    expect(dlqResult.items[0].failureReason).toBe("Specific Failure Reason");
});

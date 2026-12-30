import type { NexoQueue } from '../../src/brokers/queue';
import type { NexoStreamGroup } from '../../src/brokers/stream';
import type { StreamConsumerLimits } from '../../src/brokers/stream/subscription';
import { DEFAULT_CONFIG } from '../../src/config';

type Callback = (...args: any[]) => any;
type QueueConsumerLimits = Parameters<NexoQueue['consume']>[1];

/** Subscribe with limits that the public API does not expose. */
export function subscribeQueueWithLimits(queue: NexoQueue, callback: Callback, limits: Partial<QueueConsumerLimits>) {
    return queue['consume'](callback, { ...DEFAULT_CONFIG.queue, ...limits });
}

/** Subscribe with limits that the public API does not expose. */
export function subscribeStreamWithLimits(group: NexoStreamGroup, callback: Callback, limits: Partial<StreamConsumerLimits>) {
    const batchSize = limits.batchSize ?? DEFAULT_CONFIG.stream.minBatchSize;
    return group['consume'](callback, {
        ...DEFAULT_CONFIG.stream,
        batchSize,
        maxBufferedMessages: 2 * batchSize,
        ...limits,
    });
}

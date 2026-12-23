import { describe, it, expect } from 'vitest';
import { createQueue, nexo } from '../../nexo';

import { randomUUID } from 'crypto';
import { NexoClient } from '../../../src/client';
import { NotConnectedError, ResourceConfigurationConflictError, ResourceNotFoundError } from '../../../src/errors';

// @scenario queue_exists
it('should return exists=true after create, false before', async () => {
    const qName = `queue-exists-${randomUUID()}`;
    expect(await nexo.queue.exists(qName)).toBe(false);
    const q = await createQueue(qName);
    expect(await nexo.queue.exists(qName)).toBe(true);
    await nexo.queue.delete(qName);
    expect(await nexo.queue.exists(qName)).toBe(false);
});

// @scenario queue_create_idempotent
it('queue creation must be idempotent', async () => {
    const qName = `queue-provision-${randomUUID()}`;
    const options = { visibilityTimeoutMs: 1234, maxDeliveries: 4 };

    const created = await nexo.queue.create(qName, options);
    expect(created.status).toBe('created');
    expect(created.definition).toEqual({ name: qName, config: options });

    const unchanged = await nexo.queue.create(qName, options);
    expect(unchanged.status).toBe('unchanged');
    expect(unchanged.definition).toEqual(created.definition);

    expect(await nexo.queue.describe(qName)).toEqual(created.definition);
    await nexo.queue.delete(qName);
});

// @scenario queue_config_conflict_typed
it('conflicting queue configuration must raise a typed error', async () => {
    const qName = `queue-conflict-${randomUUID()}`;
    const options = { visibilityTimeoutMs: 1234, maxDeliveries: 4 };

    const created = await nexo.queue.create(qName, options);

    try {
        await nexo.queue.create(qName, { ...options, maxDeliveries: 5 });
        throw new Error('Expected queue configuration conflict');
    } catch (error) {
        expect(error).toBeInstanceOf(ResourceConfigurationConflictError);
        expect((error as ResourceConfigurationConflictError).details).toMatchObject({
            resourceKind: 'queue',
            resourceName: qName,
            differences: [{ path: 'config.maxDeliveries', requested: 5, actual: 4 }],
        });
    }

    expect(await nexo.queue.describe(qName)).toEqual(created.definition);
    await nexo.queue.delete(qName);
});

// @scenario queue_get_missing
it('should fail fast when getting a non-existent queue', async () => {
    const qName = `queue-get-missing-${randomUUID()}`;
    await expect(nexo.queue.get(qName)).rejects.toBeInstanceOf(ResourceNotFoundError);
});

// @scenario queue_exists_transport_error
it('should propagate connection errors from exists', async () => {
    const disconnected = new NexoClient();
    try {
        await expect(disconnected.queue.exists('emails')).rejects.toBeInstanceOf(NotConnectedError);
    } finally {
        disconnected.disconnect();
    }
});

// @scenario queue_push_deleted_fails
it('should fail push to deleted queue', async () => {
    const qName = `queue-push-deleted-${randomUUID()}`;
    const q = await createQueue(qName);
    await nexo.queue.delete(qName);
    await expect(q.push('data')).rejects.toThrow();
});

import { describe, it, expect } from 'vitest';
import { NexoClient } from '../../../src/client';
import { nexo } from '../../nexo';

import { randomUUID } from 'crypto';
import { NotConnectedError, ResourceConfigurationConflictError, ResourceNotFoundError } from '../../../src/errors';

import { publish, subscribe, clientA } from './helpers';

it('stream_exists', async () => {
    const name = `stream-exists-${randomUUID()}`;
    expect(await nexo.stream.exists(name)).toBe(false);
    await nexo.stream.create(name);
    expect(await nexo.stream.exists(name)).toBe(true);
    await nexo.stream.delete(name);
    expect(await nexo.stream.exists(name)).toBe(false);
});

it('stream_create_idempotent', async () => {
    const name = `stream-provision-${randomUUID()}`;
    const options = { retention: { maxAgeMs: 5000, maxBytes: 100000 } };

    const created = await nexo.stream.create(name, options);
    expect(created.status).toBe('created');
    expect(created.definition).toMatchObject({ name: name, config: options });

    const unchanged = await nexo.stream.create(name, options);
    expect(unchanged.status).toBe('unchanged');
    expect(unchanged.definition).toEqual(created.definition);

    expect(await nexo.stream.describe(name)).toEqual(created.definition);
    await nexo.stream.delete(name);
});

it('stream_config_conflict_typed', async () => {
    const name = `stream-conflict-${randomUUID()}`;
    const options = { retention: { maxAgeMs: 5000, maxBytes: 100000 } };

    const created = await nexo.stream.create(name, options);

    try {
        await nexo.stream.create(name, { retention: { ...options.retention, maxAgeMs: 6000 } });
        throw new Error('Expected stream configuration conflict');
    } catch (error) {
        expect(error).toBeInstanceOf(ResourceConfigurationConflictError);
        expect((error as ResourceConfigurationConflictError).details).toMatchObject({
            resourceKind: 'stream',
            resourceName: name,
            differences: [{ path: 'config.retention.maxAgeMs', requested: 6000, actual: 5000 }],
        });
    }

    expect(await nexo.stream.describe(name)).toEqual(created.definition);
    await nexo.stream.delete(name);
});

it('stream_invalid_name', async () => {
    await expect(nexo.stream.create('../outside')).rejects.toThrow('Invalid stream name');
});

it('stream_get_missing', async () => {
    const name = `stream-get-missing-${randomUUID()}`;
    await expect(nexo.stream.get(name)).rejects.toBeInstanceOf(ResourceNotFoundError);
});

it('stream_exists_transport_error', async () => {
    const disconnected = new NexoClient();
    try {
        await expect(disconnected.stream.exists('events')).rejects.toBeInstanceOf(NotConnectedError);
    } finally {
        disconnected.disconnect();
    }
});

it('stream_ops_after_delete_fail', async () => {
    const name = `stream-del-ops-${randomUUID()}`;
    await nexo.stream.create(name);
    await nexo.stream.delete(name);
    await expect(publish(name, { x: 1 })).rejects.toThrow();
    await expect(
        subscribe(clientA, name, 'g-del', () => { })
    ).rejects.toThrow();
});

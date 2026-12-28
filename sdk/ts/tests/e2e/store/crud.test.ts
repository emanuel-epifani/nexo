import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { randomUUID } from 'crypto';

it('store_basic_crud', async () => {
    const key = `crud:${randomUUID()}`;
    const value = 'persistent_value';

    // Set
    await nexo.store.map.set(key, value);

    // Get
    const result = await nexo.store.map.get(key);
    expect(result).toBe(value);

    // Delete
    await nexo.store.map.delete(key);

    // Should be gone
    expect(await nexo.store.map.get(key)).toBeNull();
});

it('store_get_nonexistent', async () => {
    const key = `missing:${randomUUID()}`;
    expect(await nexo.store.map.get(key)).toBeNull();
});

it('store_del_nonexistent', async () => {
    const key = `del-missing:${randomUUID()}`;
    await nexo.store.map.delete(key);
    expect(await nexo.store.map.get(key)).toBeNull();
});

it('store_overwrite', async () => {
    const key = `overwrite:${randomUUID()}`;
    await nexo.store.map.set(key, 'first');
    expect(await nexo.store.map.get(key)).toBe('first');

    await nexo.store.map.set(key, 'second');
    expect(await nexo.store.map.get(key)).toBe('second');

    await nexo.store.map.delete(key);
});

it('store_large_value', async () => {
    const key = `large:${randomUUID()}`;
    const largeValue = 'x'.repeat(1024 * 1024);
    await nexo.store.map.set(key, largeValue);
    const result = await nexo.store.map.get(key);
    expect(result).toBe(largeValue);
    await nexo.store.map.delete(key);
});

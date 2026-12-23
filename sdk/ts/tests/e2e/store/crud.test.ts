import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { randomUUID } from 'crypto';

// @scenario store_basic_crud
it('should perform basic CRUD operations', async () => {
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

// @scenario store_get_nonexistent
it('should return null for get on non-existent key', async () => {
    const key = `missing:${randomUUID()}`;
    expect(await nexo.store.map.get(key)).toBeNull();
});

// @scenario store_del_nonexistent
it('should succeed del on non-existent key (idempotent)', async () => {
    const key = `del-missing:${randomUUID()}`;
    await nexo.store.map.delete(key);
    expect(await nexo.store.map.get(key)).toBeNull();
});

// @scenario store_overwrite
it('should overwrite existing key with new value', async () => {
    const key = `overwrite:${randomUUID()}`;
    await nexo.store.map.set(key, 'first');
    expect(await nexo.store.map.get(key)).toBe('first');

    await nexo.store.map.set(key, 'second');
    expect(await nexo.store.map.get(key)).toBe('second');

    await nexo.store.map.delete(key);
});

// @scenario store_large_value
it('should handle large values (1MB)', async () => {
    const key = `large:${randomUUID()}`;
    const largeValue = 'x'.repeat(1024 * 1024);
    await nexo.store.map.set(key, largeValue);
    const result = await nexo.store.map.get(key);
    expect(result).toBe(largeValue);
    await nexo.store.map.delete(key);
});

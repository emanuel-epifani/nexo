import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { randomUUID } from 'crypto';

it('store_ttl_expiration', async () => {
    const key = `ttl:${randomUUID()}`;
    // Set with 1s TTL
    await nexo.store.map.set(key, 'temp', { ttl: 1 });

    // Should exist immediately
    expect(await nexo.store.map.get(key)).toBe('temp');

    // Wait for expiration (1s + buffer)
    await new Promise(r => setTimeout(r, 1200));

    // Should be gone
    expect(await nexo.store.map.get(key)).toBeNull();
});

it('store_ttl_zero_rejected', async () => {
    const key = `ttl0:${randomUUID()}`;
    await expect(nexo.store.map.set(key, 'val', { ttl: 0 })).rejects.toThrow();
    expect(await nexo.store.map.get(key)).toBeNull();
});

it('store_no_ttl_persistent', async () => {
    const key = `persist:${randomUUID()}`;
    await nexo.store.map.set(key, 'forever');

    // Should still exist after a short wait
    await new Promise(r => setTimeout(r, 200));
    expect(await nexo.store.map.get(key)).toBe('forever');
});

it('store_invalid_ttl_preserves_value', async () => {
    const key = `ttlinv:${randomUUID()}`;
    await nexo.store.map.set(key, 'original');
    await expect(nexo.store.map.set(key, 'replacement', { ttl: 0 })).rejects.toThrow();
    expect(await nexo.store.map.get(key)).toBe('original');
    await nexo.store.map.delete(key);
});

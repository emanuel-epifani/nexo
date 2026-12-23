import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { randomUUID } from 'crypto';

// @scenario store_ttl_expiration
it('should expire keys after TTL', async () => {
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

// @scenario store_ttl_zero_rejected
it('should reject ttl: 0 with an error', async () => {
    const key = `ttl0:${randomUUID()}`;
    await expect(nexo.store.map.set(key, 'val', { ttl: 0 })).rejects.toThrow();
    expect(await nexo.store.map.get(key)).toBeNull();
});

// @scenario store_no_ttl_persistent
it('should persist keys without TTL', async () => {
    const key = `persist:${randomUUID()}`;
    await nexo.store.map.set(key, 'forever');

    // Should still exist after a short wait
    await new Promise(r => setTimeout(r, 200));
    expect(await nexo.store.map.get(key)).toBe('forever');
});

// @scenario store_invalid_ttl_preserves_value
it('should preserve the stored value when a ttl: 0 overwrite is rejected', async () => {
    const key = `ttlinv:${randomUUID()}`;
    await nexo.store.map.set(key, 'original');
    await expect(nexo.store.map.set(key, 'replacement', { ttl: 0 })).rejects.toThrow();
    expect(await nexo.store.map.get(key)).toBe('original');
    await nexo.store.map.delete(key);
});

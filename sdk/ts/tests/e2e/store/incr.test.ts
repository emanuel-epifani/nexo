import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { randomUUID } from 'crypto';
import { waitFor } from '../../utils/wait-for';

it('store_incr_new_key', async () => {
    const key = `incr:new:${randomUUID()}`;
    const result = await nexo.store.map.incr(key);
    expect(result).toBe(1);
    await nexo.store.map.delete(key);
});

it('store_incr_existing', async () => {
    const key = `incr:existing:${randomUUID()}`;
    await nexo.store.map.set(key, 10);
    const result = await nexo.store.map.incr(key, 5);
    expect(result).toBe(15);
    await nexo.store.map.delete(key);
});

it('store_incr_negative', async () => {
    const key = `incr:neg:${randomUUID()}`;
    await nexo.store.map.set(key, 10);
    const result = await nexo.store.map.incr(key, -3);
    expect(result).toBe(7);
    await nexo.store.map.delete(key);
});

it('store_incr_non_integer', async () => {
    const key = `incr:str:${randomUUID()}`;
    await nexo.store.map.set(key, 'hello');
    await expect(nexo.store.map.incr(key, 1)).rejects.toThrow();
    await nexo.store.map.delete(key);
});

it('store_incr_preserves_ttl', async () => {
    const key = `incr:ttl:${randomUUID()}`;
    await nexo.store.map.set(key, 5, { ttl: 1 });
    await nexo.store.map.incr(key, 1);
    // Incr must not clear the TTL: still present right away, gone after expiry
    expect(await nexo.store.map.get(key)).toBe(6);
    await waitFor(async () => expect(await nexo.store.map.get(key)).toBeNull(), { timeout: 3000 });
});

it('store_incr_negative_new', async () => {
    const key = `incr:negnew:${randomUUID()}`;
    const result = await nexo.store.map.incr(key, -5);
    expect(result).toBe(-5);
    await nexo.store.map.delete(key);
});

it('store_incr_get_returns_int', async () => {
    const key = `incr:gettype:${randomUUID()}`;
    await nexo.store.map.incr(key, 42);
    const result = await nexo.store.map.get(key);
    expect(result).toBe(42);
    expect(typeof result).toBe('number');
    await nexo.store.map.delete(key);
});

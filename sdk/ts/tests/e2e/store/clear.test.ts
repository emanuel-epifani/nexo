import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { randomUUID } from 'crypto';

it('store_clear_all', async () => {
    const prefix = `clearall:${randomUUID()}:`;
    await nexo.store.map.set(`${prefix}a`, '1');
    await nexo.store.map.set(`${prefix}b`, '2');
    await nexo.store.map.set(`${prefix}c`, '3');

    const count = await nexo.store.map.clearAll();
    expect(count).toBeGreaterThanOrEqual(3);

    expect(await nexo.store.map.get(`${prefix}a`)).toBeNull();
    expect(await nexo.store.map.get(`${prefix}b`)).toBeNull();
    expect(await nexo.store.map.get(`${prefix}c`)).toBeNull();
});

it('store_clear_prefix', async () => {
    const prefix = `clearprefix:${randomUUID()}:`;
    const otherKey = `other:${randomUUID()}`;
    await nexo.store.map.set(`${prefix}a`, '1');
    await nexo.store.map.set(`${prefix}b`, '2');
    await nexo.store.map.set(otherKey, 'keep');

    const count = await nexo.store.map.clearWithPrefix(prefix);
    expect(count).toBe(2);

    expect(await nexo.store.map.get(`${prefix}a`)).toBeNull();
    expect(await nexo.store.map.get(`${prefix}b`)).toBeNull();
    expect(await nexo.store.map.get(otherKey)).toBe('keep');
    await nexo.store.map.delete(otherKey);
});

it('store_clear_prefix_no_match', async () => {
    const count = await nexo.store.map.clearWithPrefix(`nomatch:${randomUUID()}`);
    expect(count).toBe(0);
});

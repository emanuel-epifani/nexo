import { it, expect } from 'vitest';

import { nexo } from '../../nexo';

import { randomUUID } from 'crypto';

import { getStream, subscribe, clientA } from './helpers';

// @scenario stream_peek_dls_empty
it('should expose group DLS peek when the DLS is empty', async () => {
    const name = `stream-dls-empty-${randomUUID()}`;
    const group = 'g-dls-empty';
    await nexo.stream.create(name);
    const groupHandle = (await getStream(clientA, name)).group(group);
    // Create the group by subscribing and immediately stopping
    const sub = await groupHandle.subscribe(() => { });
    await sub.stop();
    const entries = await groupHandle.dls.peek({ limit: 10, offset: 0 });
    expect(entries).toEqual([]);
    expect(groupHandle.dls.replay).toBeTypeOf('function');
    expect(groupHandle.dls.delete).toBeTypeOf('function');
    await nexo.stream.delete(name);
});

// @scenario stream_purge_dls_empty
it('should expose group DLS purge when the DLS is empty', async () => {
    const name = `stream-dls-purge-empty-${randomUUID()}`;
    const group = 'g-dls-purge';
    await nexo.stream.create(name);
    const groupHandle = (await getStream(clientA, name)).group(group);
    // Create the group by subscribing and immediately stopping
    const sub = await groupHandle.subscribe(() => { });
    await sub.stop();
    const count = await groupHandle.dls.purge();
    expect(count).toBe(0);
    await nexo.stream.delete(name);
});

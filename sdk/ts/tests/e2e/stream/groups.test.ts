import { it, expect } from 'vitest';

import { nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

import { publish, subscribe, clientA, clientB } from './helpers';

// @scenario stream_independent_groups
it('Independent CONSUMER GROUPS => should deliver all messages to each group', async () => {
    const name = `stream-groups-${randomUUID()}`;
    await nexo.stream.create(name);

    const recvA: any[] = [];
    const recvB: any[] = [];

    const subA = await subscribe(clientA, name, 'group_A', (d) => recvA.push(d));
    const subB = await subscribe(clientB, name, 'group_B', (d) => recvB.push(d));

    await publish(name, { msg: 'hello' });

    await waitFor(() => {
        expect(recvA.length).toBe(1);
        expect(recvB.length).toBe(1);
    });

    await subA.stop();
    await subB.stop();
});

// @scenario stream_same_group_distribution
it('Same CONSUMER GROUP => should distribute messages without duplicates', async () => {
    const name = `parallel-consumers-${randomUUID()}`;
    const group = 'parallel_group';
    await nexo.stream.create(name);

    const receivedA = new Set<number>();
    const receivedB = new Set<number>();

    // Start 2 consumers in same group
    const subA = await subscribe(clientA, name, group, (d) => {
        if (receivedA.has(d.id)) throw new Error(`Duplicate in A: ${d.id}`);
        receivedA.add(d.id);
    });

    const subB = await subscribe(clientB, name, group, (d) => {
        if (receivedB.has(d.id)) throw new Error(`Duplicate in B: ${d.id}`);
        receivedB.add(d.id);
    });

    // Publish messages
    for (let i = 0; i < 100; i++) {
        await publish(name, { id: i });
    }

    await waitFor(() => expect(receivedA.size + receivedB.size).toBe(100));

    // Verify NO overlap
    const overlap = [...receivedA].filter(id => receivedB.has(id));
    expect(overlap.length).toBe(0);

    await subA.stop();
    await subB.stop();
});

// @scenario stream_history_sync
it('should support History Sync (new groups start from beginning)', async () => {
    const name = `stream-history-${randomUUID()}`;
    await nexo.stream.create(name);

    // 1. Publish 5 messages before anyone joins
    for (let i = 0; i < 5; i++) {
        await publish(name, { i });
    }

    // 2. Join with a new group
    const received: any[] = [];
    const sub = await subscribe(clientA, name, 'history-group', (d) => received.push(d));

    // 3. Should receive all 5 messages
    await waitFor(() => expect(received.length).toBe(5));
    expect(received[0].i).toBe(0);
    expect(received[4].i).toBe(4);

    await sub.stop();
});

// @scenario stream_resubscribe_after_stop
it('should resubscribe same group after stop and receive only new messages', async () => {
    const name = `stream-resub-${randomUUID()}`;
    const group = 'g-resub';
    await nexo.stream.create(name);

    const recv1: any[] = [];
    const sub1 = await subscribe(clientA, name, group, (d) => recv1.push(d));
    await publish(name, { i: 1 });
    await publish(name, { i: 2 });
    await waitFor(() => expect(recv1.length).toBe(2));
    await sub1.stop();

    // Publish while no consumer is active
    await publish(name, { i: 3 });

    // Resubscribe — should receive only msg 3 (msgs 1-2 were acked)
    const recv2: any[] = [];
    const sub2 = await subscribe(clientA, name, group, (d) => recv2.push(d));
    await waitFor(() => expect(recv2.length).toBe(1));
    expect(recv2[0].i).toBe(3);
    await sub2.stop();

    await nexo.stream.delete(name);
});

// @scenario stream_multi_groups_simultaneous
it('should deliver messages to multiple independent groups simultaneously', async () => {
    const name = `stream-multi-groups-${randomUUID()}`;
    await nexo.stream.create(name);

    const recvA: any[] = [];
    const recvB: any[] = [];
    const recvC: any[] = [];

    const subA = await subscribe(clientA, name, 'multi-a', (d) => recvA.push(d));
    const subB = await subscribe(clientB, name, 'multi-b', (d) => recvB.push(d));
    const subC = await subscribe(clientA, name, 'multi-c', (d) => recvC.push(d));

    for (let i = 0; i < 5; i++) await publish(name, { i });

    await waitFor(() => {
        expect(recvA.length).toBe(5);
        expect(recvB.length).toBe(5);
        expect(recvC.length).toBe(5);
    });

    await subA.stop();
    await subB.stop();
    await subC.stop();
    await nexo.stream.delete(name);
});

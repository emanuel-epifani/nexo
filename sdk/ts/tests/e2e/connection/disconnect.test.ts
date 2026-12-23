import { it, expect } from 'vitest';
import { NexoClient } from '../../../src/client';
import { ConnectionClosedError, RequestTimeoutError } from '../../../src/errors';
import { randomUUID } from 'crypto';

// @scenario conn_reject_pending_on_disconnect
it('should reject pending requests on disconnect', async () => {
    const client = await NexoClient.connect();
    const qName = `disconnect-pending-${randomUUID()}`;
    await client.queue.create(qName);

    // Consume with long waitMs → request is guaranteed in-flight
    // (no messages in queue, server holds the request for 5s)
    const conn = (client as any).conn;
    const consumePromise = conn.invoke((o: any) => conn.clients.queue.consume({
        queue: qName,
        batchSize: 1,
        waitMs: 5000,
    }, o), { timeoutMs: 10000 });
    const assertion = expect(consumePromise).rejects.toBeInstanceOf(ConnectionClosedError);

    // Let the request reach the server
    await new Promise(r => setTimeout(r, 100));

    // Disconnect while the request is pending
    client.disconnect();

    // Must reject with a connection-level error, not hang
    await assertion;
});

// @scenario conn_signal_listeners
it('should register and remove SIGINT/SIGTERM listeners per client', async () => {
    const beforeCount = process.listenerCount('SIGINT');

    const client = await NexoClient.connect();

    // Each client registers its own listener
    expect(process.listenerCount('SIGINT')).toBe(beforeCount + 1);
    expect(process.listenerCount('SIGTERM')).toBe(beforeCount + 1);

    client.disconnect();

    // disconnect() removes the listener — no leak
    expect(process.listenerCount('SIGINT')).toBe(beforeCount);
    expect(process.listenerCount('SIGTERM')).toBe(beforeCount);
});

// @scenario conn_multiple_clients_listeners
it('should register listeners for multiple clients independently', async () => {
    const beforeCount = process.listenerCount('SIGINT');

    const clientA = await NexoClient.connect();
    const clientB = await NexoClient.connect();

    // Both clients registered their own listeners
    expect(process.listenerCount('SIGINT')).toBe(beforeCount + 2);

    // Disconnect clientA — only its listener is removed
    clientA.disconnect();
    expect(process.listenerCount('SIGINT')).toBe(beforeCount + 1);

    // ClientB still has its listener and working connection
    expect((clientB as any).conn.isConnected).toBe(true);

    clientB.disconnect();
    expect(process.listenerCount('SIGINT')).toBe(beforeCount);
});

// @scenario conn_request_timeout
it('should reject with RequestTimeoutError when server does not respond in time', async () => {
    const client = await NexoClient.connect();
    const qName = `timeout-${randomUUID()}`;
    await client.queue.create(qName);

    const conn = (client as any).conn;
    await expect(
        conn.invoke((o: any) => conn.clients.queue.consume({
            queue: qName,
            batchSize: 1,
            waitMs: 500,
        }, o), { timeoutMs: 50 }),
    ).rejects.toBeInstanceOf(RequestTimeoutError);

    // The session must survive a timed-out request
    expect(await client.queue.exists(qName)).toBe(true);
    await client.queue.delete(qName);
    client.disconnect();
});

// @scenario conn_fire_and_forget_disconnected
it('should silently drop fire-and-forget invokes when disconnected', async () => {
    const client = await NexoClient.connect();
    const conn = (client as any).conn;
    client.disconnect();

    let calls = 0;
    conn.invokeFireAndForget(() => {
        calls++;
        return Promise.resolve({});
    });
    expect(calls).toBe(0);
});

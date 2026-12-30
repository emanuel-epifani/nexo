import net from 'net';
import { it, expect } from 'vitest';

import { DEFAULT_CONFIG } from '../../src/config';
import { NexoSession } from '../../src/session';
import { Subscription } from '../../src/subscription';
import { Logger } from '../../src/utils/logger';
import { waitFor } from '../utils/wait-for';

const createSession = (port: number) =>
    new NexoSession({ ...DEFAULT_CONFIG.connection, host: '127.0.0.1', port }, new Logger({ level: 'OFF' }));

it('closes the socket when disconnected while it is opening', async () => {
    let accepted = 0;
    const open = new Set<net.Socket>();
    const server = net.createServer(socket => {
        accepted++;
        open.add(socket);
        socket.on('error', () => undefined);
        socket.on('close', () => open.delete(socket));
        socket.resume();
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
    const session = createSession((server.address() as net.AddressInfo).port);

    const connecting = session.connect();
    session.disconnect();

    await expect(connecting).rejects.toThrow();
    await waitFor(() => expect(accepted).toBe(1));
    await waitFor(() => expect(open.size).toBe(0));
    server.close();
});

it('stops a subscription registered after disconnect', async () => {
    const session = createSession(0);
    session.disconnect();
    let resolveClosed!: () => void;
    const closed = new Promise<void>(resolve => { resolveClosed = resolve; });

    const subscription = session.track(new Subscription(async () => resolveClosed(), () => true, closed, () => null));

    await subscription.closed;
    expect(subscription.active).toBe(false);
});

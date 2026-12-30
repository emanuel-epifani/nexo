import { it, expect } from 'vitest';

import { NexoPubSub } from '../../../src/brokers/pubsub';

import { EventEmitter } from 'events';

it('does not leave an orphan server subscription after an ambiguous SUB timeout', async () => {
    class FakeConnection extends EventEmitter {
        onPush?: (topic: string, data: unknown) => void;
        isConnected = true;
        sessionId = 'test-session';
        track = <T>(subscription: T): T => subscription;
        serverSubscribed = false;
        clients = {
            pubsub: {
                subscribe: async (): Promise<unknown> => {
                    this.serverSubscribed = true;
                    throw new Error('timeout after server applied SUB');
                },
                unsubscribe: async (): Promise<unknown> => {
                    this.serverSubscribed = false;
                    return {};
                },
            },
        };

        async invoke(fn: (options: unknown) => Promise<unknown>): Promise<unknown> {
            return fn({});
        }
    }
    const connection = new FakeConnection();
    const broker = new NexoPubSub(connection as any, { info() {}, error() {} } as any);
    await expect(
        broker.topic('review-timeout').subscribe(() => undefined),
    ).rejects.toThrow();
    expect(connection.serverSubscribed).toBe(false);
});

it('does not leave an active handle in silent limbo after resubscribe failure', async () => {
    class FakeConnection extends EventEmitter {
        onPush?: (topic: string, data: unknown) => void;
        isConnected = true;
        sessionId = 'test-session';
        track = <T>(subscription: T): T => subscription;
        fail = false;
        clients = {
            pubsub: {
                subscribe: async (): Promise<unknown> => {
                    if (this.fail) throw new Error('transient restore failure');
                    return {};
                },
                unsubscribe: async (): Promise<unknown> => ({}),
            },
        };

        async invoke(fn: (options: unknown) => Promise<unknown>): Promise<unknown> {
            return fn({});
        }
    }
    const connection = new FakeConnection();
    const broker = new NexoPubSub(connection as any, { info() {}, error() {} } as any);
    const subscription = await broker
        .topic('review-restore')
        .subscribe(() => undefined);
    connection.fail = true;
    connection.emit('reconnect');
    await new Promise((resolve) => setTimeout(resolve, 100));
    const entry = (broker as any).entries.get('review-restore');
    const silentlyInactive =
        subscription.active && !entry.wireSubscribed && !subscription.error;
    connection.fail = false;
    await subscription.stop();
    expect(silentlyInactive).toBe(false);
});

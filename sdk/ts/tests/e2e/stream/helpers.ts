import { beforeAll, afterAll } from 'vitest';
import { NexoClient } from '../../../src/client';
import { nexo } from '../../nexo';
import { subscribeStreamWithLimits } from '../../utils/limits';

const streamHandles = new WeakMap<NexoClient, Map<string, Promise<any>>>();

export function getStream(client: NexoClient, name: string): Promise<any> {
    let handles = streamHandles.get(client);
    if (!handles) {
        handles = new Map();
        streamHandles.set(client, handles);
    }
    let handle = handles.get(name);
    if (!handle) {
        handle = client.stream.get(name);
        handles.set(name, handle);
        void handle.catch(() => handles!.delete(name));
    }
    return handle;
}

export async function publish(name: string, data: any, options: any = {}) {
    return (await getStream(nexo, name)).publish(data, options);
}

export async function publishBatch(name: string, items: any[]) {
    return (await getStream(nexo, name)).publishBatch(items);
}

export async function subscribe(client: NexoClient, name: string, group: string, callback: (...args: any[]) => any, options: any = {}) {
    return (await getStream(client, name)).group(group).subscribe(callback, options);
}

export async function subscribeWithLimits(client: NexoClient, name: string, group: string, callback: (...args: any[]) => any, limits: Parameters<typeof subscribeStreamWithLimits>[2]) {
    return subscribeStreamWithLimits((await getStream(client, name)).group(group), callback, limits);
}

export async function seek(client: NexoClient, name: string, group: string, target: 'beginning' | 'end') {
    return (await getStream(client, name)).group(group).seek(target);
}

export let clientA: NexoClient;
export let clientB: NexoClient;

beforeAll(async () => {
    clientA = await NexoClient.connect();
    clientB = await NexoClient.connect();
});

afterAll(async () => {
    await Promise.allSettled([
        clientA?.disconnect(),
        clientB?.disconnect()
    ]);
});

import { it, expect } from 'vitest';

import { nexo } from '../../nexo';
import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

import { getStream, publishBatch, publish, subscribe, clientA } from './helpers';

// @scenario stream_publish_batch_seq
it('should publish batch and return seq numbers', async () => {
    const name = `stream-batch-${randomUUID()}`;
    await nexo.stream.create(name);

    const seqs = await publishBatch(name, [
        { data: 'msg1' },
        { data: 'msg2' },
        { data: 'msg3' },
    ]);

    expect(seqs.length).toBe(3);
    expect(seqs[0]).toBe(1n);
    expect(seqs[1]).toBe(2n);
    expect(seqs[2]).toBe(3n);
});

// @scenario stream_publish_batch_keys
it('should publish batch with keys', async () => {
    const name = `stream-batch-keys-${randomUUID()}`;
    await nexo.stream.create(name);

    const received: { data: any, key?: Uint8Array }[] = [];
    const sub = await subscribe(clientA, name, 'g-batch-keys', (data, meta) => {
        received.push({ data, key: meta.key });
    });

    await publishBatch(name, [
        { data: 'msg1', key: 'key-A' },
        { data: 'msg2', key: 'key-B' },
        { data: 'msg3' },
    ]);

    await waitFor(() => expect(received.length).toBe(3));
    await sub.stop();
});

// @scenario stream_publish_string_key
it('should publish with string key and verify receipt', async () => {
    const name = `stream-pub-key-${randomUUID()}`;
    await nexo.stream.create(name);

    const received: { data: any, key?: Uint8Array }[] = [];
    const sub = await subscribe(clientA, name, 'g-pub-key', (data, meta) => {
        received.push({ data, key: meta.key });
    });

    const seq = await publish(name, { x: 1 }, { key: 'my-key' });
    expect(seq).toBeGreaterThan(0n);

    await waitFor(() => expect(received.length).toBe(1));
    await sub.stop();

    expect(received[0].data).toEqual({ x: 1 });
    expect(received[0].key).toBeDefined();
    expect(Buffer.from(received[0].key!).toString('utf8')).toBe('my-key');

    await nexo.stream.delete(name);
});

// @scenario stream_publish_bytes_key
it('should publish with Uint8Array key and verify receipt', async () => {
    const name = `stream-pub-rawkey-${randomUUID()}`;
    await nexo.stream.create(name);

    const received: { data: any, key?: Uint8Array }[] = [];
    const sub = await subscribe(clientA, name, 'g-pub-rawkey', (data, meta) => {
        received.push({ data, key: meta.key });
    });

    const rawKey = new Uint8Array([0x01, 0x02, 0xFF]);
    await publish(name, 'payload', { key: rawKey });

    await waitFor(() => expect(received.length).toBe(1));
    await sub.stop();

    expect(received[0].data).toBe('payload');
    expect(received[0].key).toBeDefined();
    expect(Buffer.from(received[0].key!)).toEqual(Buffer.from(rawKey));

    await nexo.stream.delete(name);
});

// @scenario stream_publish_bytes_data
it('should publish Uint8Array data and receive raw bytes back', async () => {
    const name = `stream-pub-uint8-${randomUUID()}`;
    await nexo.stream.create(name);

    const received: any[] = [];
    const sub = await subscribe(clientA, name, 'g-pub-uint8', (data) => {
        received.push(data);
    });

    const payload = new Uint8Array([0x01, 0x02, 0xFF, 0x00]);
    await publish(name, payload);

    await waitFor(() => expect(received.length).toBe(1));
    await sub.stop();

    expect(received[0]).toBeInstanceOf(Uint8Array);
    expect(Buffer.from(received[0])).toEqual(Buffer.from(payload));

    await nexo.stream.delete(name);
});

// @scenario stream_publish_arraybuffer_data
it('should publish ArrayBuffer data and receive raw bytes back', async () => {
    const name = `stream-pub-arraybuf-${randomUUID()}`;
    await nexo.stream.create(name);

    const received: any[] = [];
    const sub = await subscribe(clientA, name, 'g-pub-arraybuf', (data) => {
        received.push(data);
    });

    const payload = new ArrayBuffer(3);
    new Uint8Array(payload).set([0x41, 0x42, 0x43]);
    await publish(name, payload);

    await waitFor(() => expect(received.length).toBe(1));
    await sub.stop();

    expect(received[0]).toBeInstanceOf(Uint8Array);
    expect(Buffer.from(received[0])).toEqual(Buffer.from(new Uint8Array(payload)));

    await nexo.stream.delete(name);
});

// @scenario stream_publish_batch_empty
it('should handle empty publishBatch gracefully', async () => {
    const name = `stream-batch-empty-${randomUUID()}`;
    await nexo.stream.create(name);

    const seqs = await publishBatch(name, []);
    expect(seqs.length).toBe(0);
});

// @scenario stream_empty_key_rejected
it('should reject empty stream keys', async () => {
    const name = `stream-empty-key-${randomUUID()}`;
    await nexo.stream.create(name);
    const stream = await getStream(nexo, name);
    await expect(stream.publish({ x: 1 }, { key: '' })).rejects.toThrow('must not be empty');
    await expect(stream.publishBatch([{ data: { x: 1 }, key: new Uint8Array() }]))
        .rejects.toThrow('must not be empty');
    await nexo.stream.delete(name);
});

// @scenario stream_publish_batch_limit
it('should reject publish batches above the protocol limit', async () => {
    const name = `stream-large-batch-${randomUUID()}`;
    await nexo.stream.create(name);
    const stream = await getStream(nexo, name);
    const items = Array.from({ length: 65_537 }, () => ({ data: null }));
    await expect(stream.publishBatch(items)).rejects.toThrow('Publish batch too large');
    await nexo.stream.delete(name);
});

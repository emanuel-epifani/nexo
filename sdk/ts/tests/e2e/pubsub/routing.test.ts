import { it, expect } from 'vitest';
import { nexo } from '../../nexo';
import { NexoClient } from '../../../src/client';

import { waitFor } from '../../utils/wait-for';
import { randomUUID } from 'crypto';

// @scenario pubsub_exact_match
it('should handle Exact Matches and ignore noise', async () => {
    const targetTopic = `chat/room1-${randomUUID()}`;
    const noiseTopic = `chat/room2-${randomUUID()}`;

    const received: any[] = [];

    // Subscribe only to target
    const sub = await nexo.pubsub.topic(targetTopic).subscribe((data) => received.push(data));

    // Publish to target and noise
    await nexo.pubsub.topic(targetTopic).publish({ msg: 'target' });
    await nexo.pubsub.topic(noiseTopic).publish({ msg: 'noise' });

    // Verify: should receive ONLY target message
    await waitFor(() => expect(received.length).toBe(1));
    expect(received[0].msg).toBe('target');

    await sub.stop();
});

// @scenario pubsub_wildcard_plus
it('should handle Single-Level Wildcard (+) with strict isolation', async () => {
    // Pattern: home/+/temp
    // Should match: home/kitchen/temp
    // Should NOT match: home/kitchen/light (different suffix)
    // Should NOT match: home/kitchen/cupboard/temp (extra level)
    const baseId = randomUUID();
    const pattern = `home-${baseId}/+/temp`;

    const received: any[] = [];
    const sub = await nexo.pubsub.pattern(pattern).subscribe((data) => received.push(data));

    // Positive cases
    await nexo.pubsub.topic(`home-${baseId}/kitchen/temp`).publish({ id: 'match-1' });
    await nexo.pubsub.topic(`home-${baseId}/garage/temp`).publish({ id: 'match-2' });

    // Negative cases
    await nexo.pubsub.topic(`home-${baseId}/kitchen/light`).publish({ id: 'fail-suffix' });
    await nexo.pubsub.topic(`home-${baseId}/kitchen/cupboard/temp`).publish({ id: 'fail-deep' });
    await nexo.pubsub.topic(`office-${baseId}/kitchen/temp`).publish({ id: 'fail-prefix' });

    // Verify
    await waitFor(() => expect(received.length).toBe(2));
    const ids = received.map(r => r.id).sort();
    expect(ids).toEqual(['match-1', 'match-2']);

    await sub.stop();
});

// @scenario pubsub_wildcard_hash
it('should handle Multi-Level Wildcard (#) correctly', async () => {
    // Pattern: sensors/#
    // Should match: sensors/temp
    // Should match: sensors/floor1/room2/temp (nested)
    // Should NOT match: other/sensors/temp (different prefix)
    const baseId = randomUUID();
    const pattern = `sensors-${baseId}/#`;

    const received: any[] = [];
    const sub = await nexo.pubsub.pattern(pattern).subscribe((data) => received.push(data));

    // Positive cases
    await nexo.pubsub.topic(`sensors-${baseId}/main`).publish({ id: 'root' });
    await nexo.pubsub.topic(`sensors-${baseId}/a/b/c`).publish({ id: 'deep' });

    // Negative cases
    await nexo.pubsub.topic(`other-${baseId}/main`).publish({ id: 'fail-prefix' });

    await waitFor(() => expect(received.length).toBe(2));
    const ids = received.map(r => r.id).sort();
    expect(ids).toEqual(['deep', 'root']);

    await sub.stop();
});

// @scenario pubsub_combined_wildcards
it('should match combined wildcards a/+/b/#', async () => {
    const baseId = randomUUID();
    const pattern = `combo-${baseId}/+/b/#`;

    const received: any[] = [];
    const sub = await nexo.pubsub.pattern(pattern).subscribe((data) => received.push(data));

    // Positive: a/x/b/y/z matches
    await nexo.pubsub.topic(`combo-${baseId}/x/b/y/z`).publish({ id: 'deep-match' });
    // Positive: a/x/b matches (+ matches x, # matches zero levels)
    await nexo.pubsub.topic(`combo-${baseId}/x/b`).publish({ id: 'shallow-match' });

    // Negative: a/x/c/y — b is not at position 2
    await nexo.pubsub.topic(`combo-${baseId}/x/c/y`).publish({ id: 'fail-wrong-segment' });

    await waitFor(() => expect(received.length).toBe(2));
    const ids = received.map(r => r.id).sort();
    expect(ids).toEqual(['deep-match', 'shallow-match']);

    await sub.stop();
});

// @scenario pubsub_broadcast_3plus
it('should broadcast to 3+ subscribers on same topic', async () => {
    const topic = `broadcast-${randomUUID()}`;

    const client1 = await NexoClient.connect();
    const client2 = await NexoClient.connect();

    const recv1: any[] = [];
    const recv2: any[] = [];
    const recv3: any[] = [];

    const sub1 = await client1.pubsub.topic(topic).subscribe((d) => recv1.push(d));
    const sub2 = await client2.pubsub.topic(topic).subscribe((d) => recv2.push(d));
    const sub3 = await nexo.pubsub.topic(topic).subscribe((d) => recv3.push(d));

    await nexo.pubsub.topic(topic).publish({ msg: 'broadcast' });

    await waitFor(() => {
        expect(recv1.length).toBe(1);
        expect(recv2.length).toBe(1);
        expect(recv3.length).toBe(1);
    });
    expect(recv1[0].msg).toBe('broadcast');
    expect(recv2[0].msg).toBe('broadcast');
    expect(recv3[0].msg).toBe('broadcast');

    await sub1.stop();
    await sub2.stop();
    await sub3.stop();
    await client1.disconnect();
    await client2.disconnect();
});

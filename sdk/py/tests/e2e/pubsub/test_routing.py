from __future__ import annotations

import uuid

from nexo import NexoClient

from tests.utils.wait_for import wait_for

# @scenario pubsub_exact_match
async def test_exact_match_and_ignore_noise(nexo: NexoClient):
    target = f"chat/room1-{uuid.uuid4()}"
    noise = f"chat/room2-{uuid.uuid4()}"
    received: list = []

    sub = await nexo.pubsub.topic(target).subscribe(lambda data: received.append(data))
    await nexo.pubsub.topic(target).publish({"msg": "target"})
    await nexo.pubsub.topic(noise).publish({"msg": "noise"})

    await wait_for(lambda: len(received) == 1)
    assert received[0]["msg"] == "target"
    await sub.stop()

# @scenario pubsub_wildcard_plus
async def test_single_level_wildcard(nexo: NexoClient):
    base_id = uuid.uuid4()
    pattern = f"home-{base_id}/+/temp"
    received: list = []

    sub = await nexo.pubsub.pattern(pattern).subscribe(lambda data: received.append(data))

    await nexo.pubsub.topic(f"home-{base_id}/kitchen/temp").publish({"id": "match-1"})
    await nexo.pubsub.topic(f"home-{base_id}/garage/temp").publish({"id": "match-2"})
    await nexo.pubsub.topic(f"home-{base_id}/kitchen/light").publish({"id": "fail-suffix"})
    await nexo.pubsub.topic(f"home-{base_id}/kitchen/cupboard/temp").publish({"id": "fail-deep"})
    await nexo.pubsub.topic(f"office-{base_id}/kitchen/temp").publish({"id": "fail-prefix"})

    await wait_for(lambda: len(received) == 2)
    ids = sorted(r["id"] for r in received)
    assert ids == ["match-1", "match-2"]
    await sub.stop()

# @scenario pubsub_wildcard_hash
async def test_multi_level_wildcard(nexo: NexoClient):
    base_id = uuid.uuid4()
    pattern = f"sensors-{base_id}/#"
    received: list = []

    sub = await nexo.pubsub.pattern(pattern).subscribe(lambda data: received.append(data))

    await nexo.pubsub.topic(f"sensors-{base_id}/main").publish({"id": "root"})
    await nexo.pubsub.topic(f"sensors-{base_id}/a/b/c").publish({"id": "deep"})
    await nexo.pubsub.topic(f"other-{base_id}/main").publish({"id": "fail-prefix"})

    await wait_for(lambda: len(received) == 2)
    ids = sorted(r["id"] for r in received)
    assert ids == ["deep", "root"]
    await sub.stop()

# @scenario pubsub_combined_wildcards
async def test_combined_wildcards_plus_and_hash(nexo: NexoClient):
    base_id = uuid.uuid4()
    pattern = f"combo-{base_id}/+/b/#"

    received: list = []
    sub = await nexo.pubsub.pattern(pattern).subscribe(lambda data: received.append(data))

    await nexo.pubsub.topic(f"combo-{base_id}/x/b/y/z").publish({"id": "deep-match"})
    await nexo.pubsub.topic(f"combo-{base_id}/x/b").publish({"id": "shallow-match"})
    await nexo.pubsub.topic(f"combo-{base_id}/x/c/y").publish({"id": "fail-wrong-segment"})

    await wait_for(lambda: len(received) == 2)
    ids = sorted(r["id"] for r in received)
    assert ids == ["deep-match", "shallow-match"]

    await sub.stop()

# @scenario pubsub_broadcast_3plus
async def test_broadcast_to_3_plus_subscribers(nexo: NexoClient):
    topic = f"broadcast-{uuid.uuid4()}"

    client1 = await NexoClient.connect()
    client2 = await NexoClient.connect()
    try:
        recv1: list = []
        recv2: list = []
        recv3: list = []

        sub1 = await client1.pubsub.topic(topic).subscribe(lambda d: recv1.append(d))
        sub2 = await client2.pubsub.topic(topic).subscribe(lambda d: recv2.append(d))
        sub3 = await nexo.pubsub.topic(topic).subscribe(lambda d: recv3.append(d))

        await nexo.pubsub.topic(topic).publish({"msg": "broadcast"})

        await wait_for(lambda: len(recv1) == 1 and len(recv2) == 1 and len(recv3) == 1)
        assert recv1[0]["msg"] == "broadcast"
        assert recv2[0]["msg"] == "broadcast"
        assert recv3[0]["msg"] == "broadcast"

        await sub1.stop()
        await sub2.stop()
        await sub3.stop()
    finally:
        client1.disconnect()
        client2.disconnect()

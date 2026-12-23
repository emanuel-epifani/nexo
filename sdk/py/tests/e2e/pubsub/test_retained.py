from __future__ import annotations

import asyncio
import uuid

import pytest

from nexo import NexoClient

from tests.utils.wait_for import wait_for

# @scenario pubsub_clear_retained
async def test_clear_retained(nexo: NexoClient):
    topic = f"clear-retained-{uuid.uuid4()}"

    await nexo.pubsub.topic(topic).publish("dark", retain=True)

    received: list[str] = []
    first = await nexo.pubsub.topic(topic).subscribe(
        lambda data: received.append(data)
    )
    await wait_for(lambda: len(received) == 1)
    assert received[0] == "dark"

    await nexo.pubsub.topic(topic).clear_retained()
    await first.stop()

    after_clear: list[str] = []
    second = await nexo.pubsub.topic(topic).subscribe(
        lambda data: after_clear.append(data)
    )
    await asyncio.sleep(0.2)
    assert after_clear == []
    await second.stop()

# @scenario pubsub_clear_no_spurious_delivery
async def test_clear_retained_does_not_deliver_to_current_subscribers(nexo: NexoClient):
    topic = f"clear-spurious-{uuid.uuid4()}"

    await nexo.pubsub.topic(topic).publish("dark", retain=True)

    received: list[str] = []
    sub = await nexo.pubsub.topic(topic).subscribe(
        lambda data: received.append(data)
    )
    await wait_for(lambda: len(received) == 1)
    assert received[0] == "dark"

    # Clear retained while the subscriber is still active.
    await nexo.pubsub.topic(topic).clear_retained()

    # The active subscriber must NOT receive a spurious empty message.
    await asyncio.sleep(0.3)
    assert len(received) == 1

    await sub.stop()
    await nexo.pubsub.topic(topic).clear_retained()

# @scenario pubsub_reject_invalid_ttl
async def test_reject_invalid_ttl(nexo: NexoClient):
    topic = f"ttl-invalid-{uuid.uuid4()}"

    with pytest.raises(ValueError, match="Invalid ttl"):
        await nexo.pubsub.topic(topic).publish("x", ttl=-1)

    with pytest.raises(ValueError, match="Invalid ttl"):
        await nexo.pubsub.topic(topic).publish("x", ttl=1.5)

# @scenario pubsub_retained_new_subscriber
async def test_retained_delivered_to_new_subscriber(nexo: NexoClient):
    topic = f"retained-new-{uuid.uuid4()}"

    await nexo.pubsub.topic(topic).publish("retained-value", retain=True)

    received: list[str] = []
    sub = await nexo.pubsub.topic(topic).subscribe(
        lambda data: received.append(data)
    )
    await wait_for(lambda: len(received) == 1)
    assert received[0] == "retained-value"

    await sub.stop()
    await nexo.pubsub.topic(topic).clear_retained()

# @scenario pubsub_retained_overwrite
async def test_retained_overwrite_on_second_publish(nexo: NexoClient):
    topic = f"retained-overwrite-{uuid.uuid4()}"

    await nexo.pubsub.topic(topic).publish("first", retain=True)
    await nexo.pubsub.topic(topic).publish("second", retain=True)

    received: list[str] = []
    sub = await nexo.pubsub.topic(topic).subscribe(
        lambda data: received.append(data)
    )
    await wait_for(lambda: len(received) == 1)
    assert received[0] == "second"

    await sub.stop()
    await nexo.pubsub.topic(topic).clear_retained()

# @scenario pubsub_retained_ttl_expiry
async def test_retained_not_delivered_after_ttl_expiry(nexo: NexoClient):
    topic = f"retained-ttl-{uuid.uuid4()}"

    await nexo.pubsub.topic(topic).publish("temp-retained", retain=True, ttl=1)

    await asyncio.sleep(1.2)

    received: list[str] = []
    sub = await nexo.pubsub.topic(topic).subscribe(lambda data: received.append(data))
    await asyncio.sleep(0.3)
    assert received == []

    await sub.stop()

# @scenario pubsub_retained_wildcard_plus
async def test_retained_with_wildcard_plus(nexo: NexoClient):
    base_id = uuid.uuid4()

    await nexo.pubsub.topic(f"ret-plus-{base_id}/x").publish("val-x", retain=True)
    await nexo.pubsub.topic(f"ret-plus-{base_id}/y").publish("val-y", retain=True)

    received: list[str] = []
    sub = await nexo.pubsub.pattern(f"ret-plus-{base_id}/+").subscribe(lambda d: received.append(d))

    await wait_for(lambda: len(received) == 2)
    assert sorted(received) == ["val-x", "val-y"]

    await sub.stop()
    await nexo.pubsub.topic(f"ret-plus-{base_id}/x").clear_retained()
    await nexo.pubsub.topic(f"ret-plus-{base_id}/y").clear_retained()

# @scenario pubsub_retained_wildcard_hash
async def test_retained_with_wildcard_hash(nexo: NexoClient):
    base_id = uuid.uuid4()

    await nexo.pubsub.topic(f"ret-hash-{base_id}/a/b/c").publish("deep", retain=True)

    received: list[str] = []
    sub = await nexo.pubsub.pattern(f"ret-hash-{base_id}/#").subscribe(lambda d: received.append(d))

    await wait_for(lambda: len(received) == 1)
    assert received[0] == "deep"

    await sub.stop()
    await nexo.pubsub.topic(f"ret-hash-{base_id}/a/b/c").clear_retained()

# @scenario pubsub_retained_replay_once_per_subscription
async def test_probe_overlapping_subscriptions_receive_each_retained_value_once():
    client = await NexoClient.connect()
    base = f"review-overlap-{uuid.uuid4()}"
    topic = client.pubsub.topic(f"{base}/value")
    first: list[str] = []
    second: list[str] = []
    first_sub = None
    second_sub = None
    try:
        await topic.publish("retained", retain=True)
        first_sub = await client.pubsub.pattern(f"{base}/#").subscribe(first.append)
        await wait_for(lambda: len(first) == 1)
        second_sub = await client.pubsub.pattern(f"{base}/+").subscribe(second.append)
        await wait_for(lambda: len(second) >= 1)
        await asyncio.sleep(0.2)
        assert first == ["retained"]
        assert second == ["retained"]
    finally:
        if second_sub is not None:
            await second_sub.stop()
        if first_sub is not None:
            await first_sub.stop()
        await topic.clear_retained()
        client.disconnect()

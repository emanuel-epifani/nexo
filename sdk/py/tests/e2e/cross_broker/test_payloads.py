from __future__ import annotations

import uuid

from nexo import NexoClient
from tests.utils.wait_for import wait_for

BINARY_PAYLOAD = bytes.fromhex('deadbeef00ff')

# @scenario cross_store_binary
async def test_store_binary_payload(nexo: NexoClient):
    key = f"bin-store-{uuid.uuid4()}"
    await nexo.store.map.set(key, BINARY_PAYLOAD)

    retrieved = await nexo.store.map.get(key)

    assert isinstance(retrieved, (bytes, bytearray))
    assert bytes(retrieved) == BINARY_PAYLOAD

# @scenario cross_queue_binary
async def test_queue_binary_payload(nexo: NexoClient):
    q_name = f"bin-queue-{uuid.uuid4()}"
    await nexo.queue.create(q_name)
    q = await nexo.queue.get(q_name)

    await q.push(BINARY_PAYLOAD)

    received: list = []
    sub = await q.subscribe(lambda msg: received.append(msg))

    await wait_for(lambda: len(received) == 1)
    assert isinstance(received[0], (bytes, bytearray))
    assert bytes(received[0]) == BINARY_PAYLOAD
    await sub.stop()

# @scenario cross_pubsub_binary
async def test_pubsub_binary_payload(nexo: NexoClient):
    topic = f"bin-pubsub-{uuid.uuid4()}"
    received: list = []

    pubsub_topic = nexo.pubsub.topic(topic)
    sub = await pubsub_topic.subscribe(lambda msg: received.append(msg))
    await pubsub_topic.publish(BINARY_PAYLOAD)

    await wait_for(lambda: len(received) == 1)
    assert isinstance(received[0], (bytes, bytearray))
    assert bytes(received[0]) == BINARY_PAYLOAD
    await sub.stop()

# @scenario cross_stream_binary
async def test_stream_binary_payload(nexo: NexoClient):
    name = f"bin-stream-{uuid.uuid4()}"
    await nexo.stream.create(name)
    stream = await nexo.stream.get(name)
    await stream.publish(BINARY_PAYLOAD)

    received: list = []
    sub = await stream.group("g1").subscribe(lambda msg: received.append(msg))

    await wait_for(lambda: len(received) == 1)
    assert isinstance(received[0], (bytes, bytearray))
    assert bytes(received[0]) == BINARY_PAYLOAD
    await sub.stop()

# @scenario cross_json_special_chars
async def test_json_special_chars_and_nested(nexo: NexoClient):
    complex_data = {
        "string": "Nexo Engine 🚀",
        "number": 42.5,
        "boolean": True,
        "nullValue": None,
        "nested": {
            "id": "abc-123",
            "meta": {"active": True, "deep": {"value": "ok"}},
        },
        "unicode": "こんにちは",
    }

    key = f"proto:complex:{uuid.uuid4()}"
    await nexo.store.map.set(key, complex_data)
    result = await nexo.store.map.get(key)

    assert result == complex_data

# @scenario cross_empty_string_vs_null
async def test_distinguish_empty_string_and_null(nexo: NexoClient):
    key_empty = f"proto:empty:{uuid.uuid4()}"
    key_null = f"proto:null:{uuid.uuid4()}"

    await nexo.store.map.set(key_empty, "")
    await nexo.store.map.set(key_null, None)

    assert await nexo.store.map.get(key_empty) == ""
    assert await nexo.store.map.get(key_null) is None

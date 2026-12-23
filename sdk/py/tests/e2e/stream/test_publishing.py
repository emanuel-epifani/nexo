from __future__ import annotations

import uuid

import pytest

from nexo import (
    NexoClient,
)
from tests.utils.wait_for import wait_for
from tests.e2e.stream.helpers import create_stream

# @scenario stream_publish_batch_seq
async def test_publish_batch_returns_seq_numbers(nexo: NexoClient):
    name = f"stream-batch-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    seqs = await stream.publish_batch([
        {"data": "msg1"},
        {"data": "msg2"},
        {"data": "msg3"},
    ])

    assert len(seqs) == 3
    assert seqs[0] == 1
    assert seqs[1] == 2
    assert seqs[2] == 3

# @scenario stream_publish_batch_keys
async def test_publish_batch_with_keys(nexo: NexoClient):
    name = f"stream-batch-keys-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    received: list[dict] = []
    sub = await stream.group("g-batch-keys").subscribe(
        lambda data, meta: received.append({"data": data, "key": meta.get("key")}),
    )

    await stream.publish_batch([
        {"data": "msg1", "key": "key-A"},
        {"data": "msg2", "key": "key-B"},
        {"data": "msg3"},
    ])

    await wait_for(lambda: len(received) == 3)
    await sub.stop()

# @scenario stream_publish_string_key
async def test_publish_with_string_key(nexo: NexoClient):
    name = f"stream-pub-key-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    received: list[dict] = []
    sub = await stream.group("g-pub-key").subscribe(
        lambda data, meta: received.append({"data": data, "key": meta.get("key")}),
    )

    seq = await stream.publish({"x": 1}, key="my-key")
    assert seq > 0

    await wait_for(lambda: len(received) == 1)
    await sub.stop()

    assert received[0]["data"] == {"x": 1}
    assert received[0]["key"] is not None
    assert bytes(received[0]["key"]).decode("utf-8") == "my-key"

    await nexo.stream.delete(name)

# @scenario stream_publish_bytes_key
async def test_publish_with_bytes_key(nexo: NexoClient):
    name = f"stream-pub-rawkey-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    received: list[dict] = []
    sub = await stream.group("g-pub-rawkey").subscribe(
        lambda data, meta: received.append({"data": data, "key": meta.get("key")}),
    )

    raw_key = b"\x01\x02\xff"
    await stream.publish("payload", key=raw_key)

    await wait_for(lambda: len(received) == 1)
    await sub.stop()

    assert received[0]["data"] == "payload"
    assert received[0]["key"] is not None
    assert bytes(received[0]["key"]) == raw_key

    await nexo.stream.delete(name)

# @scenario stream_publish_bytes_data
async def test_publish_bytes_data(nexo: NexoClient):
    name = f"stream-pub-uint8-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    received: list = []
    sub = await stream.group("g-pub-uint8").subscribe(lambda data: received.append(data))

    payload = b"\x01\x02\xff\x00"
    await stream.publish(payload)

    await wait_for(lambda: len(received) == 1)
    await sub.stop()

    assert isinstance(received[0], (bytes, bytearray))
    assert bytes(received[0]) == payload

    await nexo.stream.delete(name)

# @scenario stream_publish_arraybuffer_data
async def test_publish_arraybuffer_data(nexo: NexoClient):
    name = f"stream-pub-memview-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    received: list = []
    sub = await stream.group("g-pub-memview").subscribe(lambda data: received.append(data))

    payload = memoryview(b"ABC")
    await stream.publish(payload)

    await wait_for(lambda: len(received) == 1)
    await sub.stop()

    assert isinstance(received[0], (bytes, bytearray))
    assert bytes(received[0]) == b"ABC"

    await nexo.stream.delete(name)

# @scenario stream_publish_batch_empty
async def test_empty_publish_batch(nexo: NexoClient):
    name = f"stream-batch-empty-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    seqs = await stream.publish_batch([])
    assert len(seqs) == 0

# @scenario stream_empty_key_rejected
async def test_reject_empty_stream_keys(nexo: NexoClient):
    name = f"stream-empty-key-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    with pytest.raises(ValueError, match="must not be empty"):
        await stream.publish({"x": 1}, key="")
    with pytest.raises(ValueError, match="must not be empty"):
        await stream.publish_batch([{"data": {"x": 1}, "key": b""}])
    await nexo.stream.delete(name)

# @scenario stream_publish_batch_limit
async def test_reject_oversized_publish_batch(nexo: NexoClient):
    name = f"stream-large-batch-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    items = [{"data": None}] * 65_537
    with pytest.raises(ValueError, match="Publish batch too large"):
        await stream.publish_batch(items)
    await nexo.stream.delete(name)


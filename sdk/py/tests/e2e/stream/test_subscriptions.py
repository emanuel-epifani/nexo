from __future__ import annotations

import asyncio
import uuid

import pytest

from nexo import (
    NexoClient,
    ResourceNotFoundError,
)
from tests.utils.wait_for import wait_for
from tests.e2e.stream.helpers import create_stream

# @scenario stream_happy_path
async def test_happy_path_publish_subscribe(nexo: NexoClient):
    name = f"stream-basic-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    received: list = []
    sub = await stream.group("g1").subscribe(lambda data: received.append(data))
    assert sub.active

    await stream.publish({"id": 1})
    await stream.publish({"id": 2})

    await wait_for(lambda: len(received) == 2)
    await sub.stop()
    await sub.stop()
    await sub.wait_closed()
    assert sub.completion.done()
    assert not sub.active
    await nexo.stream.delete(name)

# @scenario stream_subscribe_nonexistent
async def test_subscribe_nonexistent_stream(nexo: NexoClient):
    name = f"stream-missing-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    await nexo.stream.delete(name)
    with pytest.raises(ResourceNotFoundError):
        await stream.group("missing-group").subscribe(lambda _: None)

# @scenario stream_consumer_disconnect
async def test_consumer_disconnect_zero_data_loss(nexo: NexoClient):
    temp_a = await NexoClient.connect()
    temp_b = await NexoClient.connect()

    try:
        name = f"stream-disconnect-{uuid.uuid4()}"
        group = "group_disconnect"
        stream = await create_stream(nexo, name)

        all_received: set[int] = set()
        track = lambda d: all_received.add(d["i"])

        sub_a = await (await temp_a.stream.get(name)).group(group).subscribe(track)
        sub_b = await (await temp_b.stream.get(name)).group(group).subscribe(track)

        for i in range(20):
            await stream.publish({"i": i})
        await wait_for(lambda: len(all_received) == 20)

        temp_a.disconnect()

        await asyncio.sleep(0.5)

        for i in range(20, 60):
            await stream.publish({"i": i})

        await wait_for(lambda: len(all_received) == 60, timeout=10.0)

        for i in range(60):
            assert i in all_received, f"Missing message index {i}"

        await sub_b.stop()
        temp_b.disconnect()
    except Exception:
        temp_a.disconnect()
        temp_b.disconnect()
        raise

# @scenario stream_seek
async def test_seek_beginning_and_end(nexo: NexoClient):
    name = f"stream-seek-{uuid.uuid4()}"
    group = "seek-group"
    stream = await create_stream(nexo, name)

    for i in range(10):
        await stream.publish({"i": i})

    await stream.group(group).seek("end")

    received_end: list = []
    sub_end = await stream.group(group).subscribe(lambda d: received_end.append(d))

    await stream.publish({"i": 10})
    await wait_for(lambda: len(received_end) == 1)
    assert received_end[0]["i"] == 10
    await sub_end.stop()

    await stream.group(group).seek("beginning")

    received_start: list = []
    sub_start = await stream.group(group).subscribe(lambda d: received_start.append(d))

    await wait_for(lambda: len(received_start) == 11)
    assert received_start[0]["i"] == 0
    assert received_start[10]["i"] == 10

    await sub_start.stop()

# @scenario stream_invalid_runtime_options
async def test_reject_invalid_seek_and_subscription_options(nexo: NexoClient):
    name = f"stream-invalid-options-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    group = stream.group("group")
    with pytest.raises(ValueError, match="Invalid seek target"):
        await group.seek("invalid")
    with pytest.raises(ValueError, match="batch_size must be an integer between"):
        await group.subscribe(lambda _: None, batch_size=0)
    with pytest.raises(ValueError, match="wait_ms must be a positive integer"):
        await group.subscribe(lambda _: None, wait_ms=0)
    with pytest.raises(ValueError, match="stop_timeout_ms must be a positive integer"):
        await group.subscribe(lambda _: None, stop_timeout_ms=0)
    await nexo.stream.delete(name)

# @scenario stream_invalid_executor_options
async def test_reject_invalid_continuous_executor_options(nexo: NexoClient):
    name = f"stream-opt-validation-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    group = stream.group("group")

    bad = [0, -1, 1.5, float("nan"), float("inf"), True, "10"]
    for v in bad:
        for kwarg in (
            "batch_size",
            "key_batch_size",
            "wait_ms",
            "concurrency",
            "stop_timeout_ms",
            "callback_timeout_ms",
            "max_buffered_messages",
            "max_buffered_bytes",
        ):
            with pytest.raises(ValueError, match=kwarg):
                await group.subscribe(lambda _: None, **{kwarg: v})

    with pytest.raises(ValueError, match="wait_ms"):
        await group.subscribe(lambda _: None, wait_ms=0x80000000)
    with pytest.raises(ValueError, match="stop_timeout_ms"):
        await group.subscribe(lambda _: None, stop_timeout_ms=0x80000000)
    with pytest.raises(ValueError, match="callback_timeout_ms"):
        await group.subscribe(lambda _: None, callback_timeout_ms=0x80000000)
    with pytest.raises(ValueError, match="concurrency"):
        await group.subscribe(lambda _: None, concurrency=65537)
    with pytest.raises(ValueError, match="batch_size"):
        await group.subscribe(lambda _: None, batch_size=65537)
    with pytest.raises(ValueError, match="key_batch_size"):
        await group.subscribe(lambda _: None, key_batch_size=1025)
    with pytest.raises(ValueError, match="max_buffered_messages"):
        await group.subscribe(lambda _: None, max_buffered_messages=131073)
    with pytest.raises(ValueError, match="max_buffered_bytes"):
        await group.subscribe(lambda _: None, max_buffered_bytes=53)
    with pytest.raises(ValueError, match="max_buffered_bytes"):
        await group.subscribe(lambda _: None, max_buffered_bytes=0x100000000)
    await nexo.stream.delete(name)

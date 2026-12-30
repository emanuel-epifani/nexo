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

async def test_stream_happy_path(nexo: NexoClient):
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

async def test_stream_subscribe_nonexistent(nexo: NexoClient):
    name = f"stream-missing-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    await nexo.stream.delete(name)
    with pytest.raises(ResourceNotFoundError):
        await stream.group("missing-group").subscribe(lambda _: None)

async def test_stream_consumer_disconnect(nexo: NexoClient):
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

async def test_stream_seek(nexo: NexoClient):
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

async def test_stream_invalid_seek_target(nexo: NexoClient):
    name = f"stream-invalid-seek-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    with pytest.raises(ValueError, match="Invalid seek target"):
        await stream.group("group").seek("invalid")
    await nexo.stream.delete(name)

async def test_stream_invalid_concurrency(nexo: NexoClient):
    name = f"stream-invalid-concurrency-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    group = stream.group("group")
    for concurrency in (0, -1, 1.5, float("nan"), float("inf"), True, "10", 65537):
        with pytest.raises(ValueError, match="concurrency must be an integer"):
            await group.subscribe(lambda _: None, concurrency=concurrency)
    await nexo.stream.delete(name)

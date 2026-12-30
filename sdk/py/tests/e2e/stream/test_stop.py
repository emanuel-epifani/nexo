from __future__ import annotations

import asyncio
import uuid

import pytest

from nexo import (
    NexoClient,
)
from tests.utils.limits import subscribe_stream_with_limits
from tests.utils.wait_for import wait_for
from tests.e2e.stream.helpers import create_stream

async def test_stream_stop_quickly(nexo: NexoClient):
    name = f"stream-fast-stop-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    sub = await stream.group("fast-stop-group").subscribe(lambda _: None)

    start = asyncio.get_event_loop().time()
    await sub.stop()
    elapsed = asyncio.get_event_loop().time() - start

    assert elapsed < 2.0

async def test_stream_stop_during_callback(nexo: NexoClient):
    name = f"stream-stop-processing-{uuid.uuid4()}"
    group = "stop-processing-group"
    stream = await create_stream(nexo, name)

    started = asyncio.Event()
    release = asyncio.Event()
    callback_count = 0

    async def callback(_):
        nonlocal callback_count
        callback_count += 1
        started.set()
        await release.wait()

    sub = await stream.group(group).subscribe(callback)
    await stream.publish({"id": 1})
    await asyncio.wait_for(started.wait(), timeout=2.0)

    stopping = asyncio.create_task(sub.stop())
    await asyncio.sleep(0.1)
    assert not stopping.done()

    release.set()
    await stopping

    redelivered: list = []
    resumed = await stream.group(group).subscribe(lambda data: redelivered.append(data))
    await asyncio.sleep(0.2)
    await resumed.stop()

    assert callback_count == 1
    assert redelivered == []
    await nexo.stream.delete(name)

async def test_stream_stop_callback_timeout(nexo: NexoClient):
    name = f"stream-stop-timeout-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    started = asyncio.Event()

    async def callback(_):
        started.set()
        await asyncio.Event().wait()

    sub = await subscribe_stream_with_limits(
        stream.group("stop-timeout-group"),
        callback,
        stop_timeout_ms=100,
    )
    await stream.publish({"id": 1})
    await asyncio.wait_for(started.wait(), timeout=2.0)

    with pytest.raises(TimeoutError, match="stop timed out"):
        await sub.stop()

    await nexo.stream.delete(name)

async def test_stream_stop_ack_failure(nexo: NexoClient):
    name = f"stream-stop-update-failure-{uuid.uuid4()}"
    group = "stop-update-failure-group"
    stream = await create_stream(nexo, name)

    started = asyncio.Event()
    release = asyncio.Event()

    async def callback(_):
        started.set()
        await release.wait()

    # One buffered message: no fetch is in flight to notice the seek first.
    sub = await subscribe_stream_with_limits(stream.group(group), callback, max_buffered_messages=1)
    await stream.publish({"id": 1})
    await asyncio.wait_for(started.wait(), timeout=2.0)
    await stream.group(group).seek("beginning")

    stopping = asyncio.create_task(sub.stop())
    release.set()
    with pytest.raises(Exception, match="epoch is fenced"):
        await stopping

    await nexo.stream.delete(name)

async def test_stream_active_ack_failure(nexo: NexoClient):
    name = f"stream-active-update-failure-{uuid.uuid4()}"
    group = "active-update-failure-group"
    stream = await create_stream(nexo, name)

    attempts = 0
    first_started = asyncio.Event()
    release_first = asyncio.Event()

    async def callback(_):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            first_started.set()
            await release_first.wait()

    sub = await stream.group(group).subscribe(callback)
    await stream.publish({"id": 1})
    await asyncio.wait_for(first_started.wait(), timeout=2.0)
    await stream.group(group).seek("beginning")
    release_first.set()

    await wait_for(lambda: attempts == 2, timeout=5.0)
    await sub.stop()
    await nexo.stream.delete(name)

async def test_stream_stop_during_long_poll(nexo: NexoClient):
    name = f"stream-stop-idle-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    sub = await stream.group("idle-stop-group").subscribe(lambda _: None)

    await asyncio.sleep(0.2)

    start = asyncio.get_event_loop().time()
    await sub.stop()
    elapsed = asyncio.get_event_loop().time() - start

    assert elapsed < 2.0

async def test_stream_no_delivery_after_stop(nexo: NexoClient):
    name = f"stream-stop-nodeliver-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    received: list = []
    sub = await stream.group("nodeliver-group").subscribe(lambda d: received.append(d))

    await stream.publish({"id": 1})
    await wait_for(lambda: len(received) == 1)

    await sub.stop()

    await stream.publish({"id": 2})
    await asyncio.sleep(0.5)

    assert len(received) == 1

async def test_stream_stop_mid_batch(nexo: NexoClient
):
    name = f"stream-stop-midbatch-{uuid.uuid4()}"
    group = "stop-midbatch-group"
    stream = await create_stream(nexo, name)

    for i in range(5):
        await stream.publish({"i": i}, key="user-A")

    received_a: list[int] = []
    started_third = asyncio.Event()
    held_third = asyncio.Event()

    async def callback_a(d):
        received_a.append(d["i"])
        if d["i"] == 2:
            started_third.set()
            await held_third.wait()

    sub_a = await stream.group(group).subscribe(callback_a)
    await asyncio.wait_for(started_third.wait(), timeout=5.0)

    stopping = asyncio.create_task(sub_a.stop())
    await asyncio.sleep(0)
    held_third.set()
    await stopping
    assert received_a == [0, 1, 2]

    received_b: list[int] = []
    sub_b = await stream.group(group).subscribe(lambda d: received_b.append(d["i"]))
    await wait_for(lambda: received_b == [3, 4])
    await sub_b.stop()
    await nexo.stream.delete(name)


async def test_stream_disconnect_closes_subscriptions(nexo: NexoClient):
    client = await NexoClient.connect()
    name = f"stream-disconnect-{uuid.uuid4()}"
    await client.stream.create(name)
    sub = await (await client.stream.get(name)).group("g").subscribe(lambda _: None)

    client.disconnect()
    await asyncio.wait_for(sub.wait_closed(), timeout=5)

    assert not sub.active
    assert sub.error is None
    await nexo.stream.delete(name)

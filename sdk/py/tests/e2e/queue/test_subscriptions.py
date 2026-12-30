from __future__ import annotations

import asyncio
import uuid

import pytest

from nexo import (
    NexoClient,
    ResourceNotFoundError,
)
from tests.utils.wait_for import wait_for
from tests.e2e.queue.helpers import create_queue

async def test_queue_reject_batch_size_zero(nexo: NexoClient):
    q_name = f"queue-batch-zero-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    async def _noop(_):
        pass

    with pytest.raises(ValueError, match="batch_size must be >= 1"):
        await q.subscribe(_noop, batch_size=0)
    await nexo.queue.delete(q_name)

async def test_queue_reject_concurrency_zero(nexo: NexoClient):
    q_name = f"queue-conc-zero-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    async def _noop2(_):
        pass

    with pytest.raises(ValueError, match="concurrency must be >= 1"):
        await q.subscribe(_noop2, concurrency=0)
    await nexo.queue.delete(q_name)

async def test_queue_stop_on_delete(nexo: NexoClient):
    q_name = f"queue-deleted-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    await q.push("msg1")

    async def _slow2(_):
        await asyncio.sleep(0.5)

    sub = await q.subscribe(
        _slow2,
        batch_size=1, wait_ms=500, concurrency=1,
    )

    await asyncio.sleep(0.2)
    await nexo.queue.delete(q_name)
    await asyncio.sleep(2.0)
    await sub.stop()

async def test_queue_subscribe_missing(nexo: NexoClient):
    q_name = f"queue-nonexist-{uuid.uuid4()}"
    await nexo.queue.create(q_name)
    q = await nexo.queue.get(q_name)
    await nexo.queue.delete(q_name)

    with pytest.raises(ResourceNotFoundError):
        await q.subscribe(
            lambda _: None,
            batch_size=1,
            wait_ms=100,
            concurrency=1,
        )

async def test_queue_concurrency_serial(nexo: NexoClient):
    q_name = f"queue-conc1-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    COUNT = 10
    CALLBACK_DELAY = 0.05

    in_flight = 0
    max_in_flight = 0
    received: list[int] = []

    async def cb(msg):
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        await asyncio.sleep(CALLBACK_DELAY)
        received.append(msg["i"])
        in_flight -= 1

    sub = await q.subscribe(
        cb,
        batch_size=COUNT, concurrency=1,
    )

    for i in range(COUNT):
        await q.push({"i": i})

    await wait_for(lambda: len(received) == COUNT)
    await sub.stop()

    assert max_in_flight == 1
    assert len(set(received)) == COUNT

async def test_queue_concurrency_parallel(nexo: NexoClient):
    q_name = f"queue-conc-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    COUNT = 20
    CALLBACK_DELAY = 0.1
    CONCURRENCY = 10

    in_flight = 0
    max_in_flight = 0
    received: list[int] = []

    async def cb(msg):
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        await asyncio.sleep(CALLBACK_DELAY)
        received.append(msg["i"])
        in_flight -= 1

    sub = await q.subscribe(
        cb,
        batch_size=COUNT, concurrency=CONCURRENCY,
    )

    for i in range(COUNT):
        await q.push({"i": i})

    start = asyncio.get_event_loop().time()
    await wait_for(lambda: len(received) == COUNT, timeout=10.0)
    elapsed = asyncio.get_event_loop().time() - start
    await sub.stop()

    assert len(set(received)) == COUNT
    assert max_in_flight > 1
    assert elapsed < COUNT * CALLBACK_DELAY * 0.6

async def test_queue_multiple_subscribers(nexo: NexoClient):
    q_name = f"queue-multi-sub-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    COUNT = 20
    received: list[int] = []

    sub_a = await q.subscribe(
        lambda msg: received.append(msg["i"]),
        batch_size=1, wait_ms=200, concurrency=1,
    )
    sub_b = await q.subscribe(
        lambda msg: received.append(msg["i"]),
        batch_size=1, wait_ms=200, concurrency=1,
    )

    for i in range(COUNT):
        await q.push({"i": i})

    await wait_for(lambda: len(received) == COUNT)
    await sub_a.stop()
    await sub_b.stop()

    assert sorted(received) == list(range(COUNT))


async def test_queue_disconnect_closes_subscriptions(nexo: NexoClient):
    client = await NexoClient.connect()
    name = f"queue-disconnect-{uuid.uuid4()}"
    await client.queue.create(name)
    sub = await (await client.queue.get(name)).subscribe(lambda _: None)

    client.disconnect()
    await asyncio.wait_for(sub.wait_closed(), timeout=5)

    assert not sub.active
    assert sub.error is None
    await nexo.queue.delete(name)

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

# @scenario queue_reject_batch_size_zero
async def test_reject_batch_size_zero(nexo: NexoClient):
    q_name = f"queue-batch-zero-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    async def _noop(_):
        pass

    with pytest.raises(ValueError, match="batch_size must be >= 1"):
        await q.subscribe(_noop, batch_size=0)
    await nexo.queue.delete(q_name)

# @scenario queue_reject_concurrency_zero
async def test_reject_concurrency_zero(nexo: NexoClient):
    q_name = f"queue-conc-zero-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    async def _noop2(_):
        pass

    with pytest.raises(ValueError, match="concurrency must be >= 1"):
        await q.subscribe(_noop2, concurrency=0)
    await nexo.queue.delete(q_name)

# @scenario queue_stop_on_delete
async def test_stop_consumer_when_queue_deleted(nexo: NexoClient):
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

# @scenario queue_subscribe_missing
async def test_subscribe_nonexistent_queue_fails_fast(nexo: NexoClient):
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

# @scenario queue_concurrency_serial
async def test_serialize_callbacks_concurrency_1(nexo: NexoClient):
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

# @scenario queue_concurrency_parallel
async def test_parallel_concurrency_gt_1(nexo: NexoClient):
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

# @scenario queue_multiple_subscribers
async def test_multiple_parallel_subscribers(nexo: NexoClient):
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

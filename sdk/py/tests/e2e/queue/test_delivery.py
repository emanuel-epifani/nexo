from __future__ import annotations

import asyncio
import uuid

from nexo import (
    NexoClient,
)
from tests.utils.wait_for import wait_for
from tests.e2e.queue.helpers import create_queue

# @scenario queue_full_lifecycle
async def test_full_lifecycle_push_subscribe_ack(nexo: NexoClient):
    q_name = f"queue-life-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)
    payload = {"task": "process_me"}

    received: list = []
    message_ids: list[str] = []
    sub = await q.subscribe(
        lambda data, meta: (received.append(data), message_ids.append(meta["id"]))
    )
    assert sub.active

    await q.push(payload)

    await wait_for(lambda: received == [payload])
    assert len(message_ids[0]) == 32
    await sub.stop()
    await sub.stop()
    await sub.wait_closed()
    assert sub.completion.done()
    assert not sub.active
    await nexo.queue.delete(q_name)

# @scenario queue_empty_no_wait
async def test_consume_empty_queue_no_wait_returns_immediately(nexo: NexoClient):
    q_name = f"queue-empty-nowait-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    received: list = []
    sub = await q.subscribe(
        lambda data: received.append(data),
        batch_size=5, wait_ms=50, concurrency=1,
    )

    await asyncio.sleep(0.2)
    assert received == []
    await sub.stop()
    await nexo.queue.delete(q_name)

# @scenario queue_partial_batch
async def test_partial_batch_when_fewer_than_batch_size(nexo: NexoClient):
    q_name = f"queue-partial-batch-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    await q.push("a")
    await q.push("b")
    await q.push("c")

    received: list[str] = []
    sub = await q.subscribe(
        lambda data: received.append(data),
        batch_size=10, wait_ms=100, concurrency=1,
    )

    await wait_for(lambda: len(received) == 3)
    assert received == ["a", "b", "c"]
    await sub.stop()
    await nexo.queue.delete(q_name)

# @scenario queue_long_poll_wakeup
async def test_long_polling_wakeup_on_push(nexo: NexoClient):
    q_name = f"queue-longpoll-wake-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    received: list = []
    sub = await q.subscribe(
        lambda data: received.append(data),
        batch_size=1, wait_ms=5000, concurrency=1,
    )

    await asyncio.sleep(0.2)

    import time
    push_start = time.monotonic()
    await q.push("wakeup")
    await wait_for(lambda: len(received) == 1)
    elapsed = time.monotonic() - push_start

    assert elapsed < 2.0
    assert received[0] == "wakeup"
    await sub.stop()
    await nexo.queue.delete(q_name)

# @scenario queue_subscribe_payload
async def test_subscribe_receives_payload(nexo: NexoClient):
    q_name = f"queue-token-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    received: list = []
    sub = await q.subscribe(lambda data: received.append(data))
    await q.push("token_test")
    await wait_for(lambda: len(received) >= 1)
    assert received[0] == "token_test"
    await sub.stop()
    await nexo.queue.delete(q_name)

# @scenario queue_redelivery_after_callback_failure
async def test_redelivery_after_callback_failure(nexo: NexoClient):
    q_name = f"queue-redeliver-{uuid.uuid4()}"
    q = await create_queue(
        nexo, q_name, visibility_timeout_ms=100, max_deliveries=5
    )

    await q.push("stale_test")

    payloads: list = []

    async def cb(data):
        payloads.append(data)
        if len(payloads) == 1:
            raise Exception("fail first")

    sub = await q.subscribe(cb, batch_size=1, wait_ms=200, concurrency=1)
    await wait_for(lambda: len(payloads) >= 2)
    assert payloads == ["stale_test", "stale_test"]
    await sub.stop()
    await nexo.queue.delete(q_name)

# @scenario queue_stop_cancels_long_poll
async def test_stop_returns_quickly_when_long_polling(nexo: NexoClient):
    import time

    q_name = f"queue-stop-longpoll-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    async def _noop(_):
        pass

    sub = await q.subscribe(
        _noop,
        batch_size=1, wait_ms=10000, concurrency=1,
    )

    await asyncio.sleep(0.3)

    stop_start = time.monotonic()
    await sub.stop()
    stop_elapsed = time.monotonic() - stop_start

    assert stop_elapsed < 2.0
    await nexo.queue.delete(q_name)

from __future__ import annotations

import uuid

from nexo import (
    NexoClient,
)
from tests.utils.wait_for import wait_for
from tests.e2e.queue.helpers import create_queue

# @scenario queue_priority
async def test_priority_high_before_low(nexo: NexoClient):
    q_name = f"queue-prio-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    await q.push("low", priority=0)
    await q.push("high", priority=10)

    received: list[str] = []
    sub = await q.subscribe(
        lambda msg: received.append(msg),
        concurrency=1,
    )

    await wait_for(lambda: len(received) == 2)
    await sub.stop()

    assert received == ["high", "low"]

# @scenario queue_fifo_same_priority
async def test_fifo_ordering_same_priority(nexo: NexoClient):
    q_name = f"queue-fifo-same-prio-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    for i in range(10):
        await q.push({"i": i}, priority=5)

    received: list[int] = []
    sub = await q.subscribe(
        lambda data: received.append(data["i"]),
        batch_size=10, wait_ms=100, concurrency=1,
    )

    await wait_for(lambda: len(received) == 10)
    for i in range(10):
        assert received[i] == i
    await sub.stop()
    await nexo.queue.delete(q_name)

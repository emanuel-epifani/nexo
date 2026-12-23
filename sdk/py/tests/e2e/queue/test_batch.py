from __future__ import annotations

import uuid

from nexo import (
    NexoClient,
)
from tests.utils.wait_for import wait_for
from tests.e2e.queue.helpers import create_queue

# @scenario queue_push_batch
async def test_push_batch(nexo: NexoClient):
    q_name = f"batch-push-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    await q.push_batch([
        {"data": "msg1"},
        {"data": "msg2"},
        {"data": "msg3"},
    ])

    ids: list[str] = []
    sub = await q.subscribe(
        lambda _, meta: ids.append(meta["id"]),
        batch_size=10, wait_ms=500, concurrency=1,
    )

    await wait_for(lambda: len(ids) == 3)
    await sub.stop()
    assert len(set(ids)) == 3
    assert all(uuid.UUID(hex=message_id).version == 7 for message_id in ids)
    await nexo.queue.delete(q_name)

# @scenario queue_push_batch_mixed_priority
async def test_push_batch_mixed_priorities(nexo: NexoClient):
    q_name = f"batch-prio-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    await q.push_batch([
        {"data": "low", "priority": 0},
        {"data": "high", "priority": 10},
        {"data": "mid", "priority": 5},
    ])

    received: list[str] = []
    sub = await q.subscribe(
        lambda data: received.append(data),
        batch_size=3, wait_ms=500, concurrency=1,
    )

    await wait_for(lambda: len(received) == 3)
    assert received[0] == "high"
    assert received[1] == "mid"
    assert received[2] == "low"
    await sub.stop()
    await nexo.queue.delete(q_name)

# @scenario queue_push_batch_empty
async def test_empty_push_batch(nexo: NexoClient):
    q_name = f"batch-empty-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    await q.push_batch([])
    await nexo.queue.delete(q_name)


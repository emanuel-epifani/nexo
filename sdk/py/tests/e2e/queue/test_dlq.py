from __future__ import annotations

import asyncio
import uuid

from nexo import (
    NexoClient,
)
from tests.utils.wait_for import wait_for
from tests.e2e.queue.helpers import create_queue

# @scenario queue_no_dlq_on_shutdown
async def test_no_dlq_on_graceful_shutdown(nexo: NexoClient):
    q_name = f"queue-shutdown-{uuid.uuid4()}"
    q = await create_queue(
        nexo, q_name, visibility_timeout_ms=500, max_deliveries=3
    )

    await q.push("msg1")
    await q.push("msg2")

    async def _slow(_):
        await asyncio.sleep(1)

    sub = await q.subscribe(
        _slow,
        batch_size=2, wait_ms=100, concurrency=1,
    )

    await asyncio.sleep(0.2)
    await sub.stop()

    dlq_result = await q.dlq.peek(limit=10)
    assert dlq_result["total"] == 0

    received: list[str] = []
    sub2 = await q.subscribe(
        lambda data: received.append(data),
        batch_size=5, wait_ms=500, concurrency=1,
    )

    await wait_for(lambda: "msg2" in received)
    await sub2.stop()
    await nexo.queue.delete(q_name)

# @scenario queue_retry_dlq
async def test_move_failed_to_dlq(nexo: NexoClient):
    q_name = f"queue-dlq-{uuid.uuid4()}"
    q = await create_queue(
        nexo, q_name, max_deliveries=1, visibility_timeout_ms=100
    )

    await q.push("fail_payload")

    async def fail_cb(_):
        raise Exception("Simulated Failure")

    sub = await q.subscribe(fail_cb)

    await asyncio.sleep(1.0)
    await sub.stop()

    dlq_result = await q.dlq.peek(limit=10)
    assert dlq_result["total"] == 1
    assert dlq_result["items"][0]["data"] == "fail_payload"

# @scenario queue_dlq_workflow
async def test_dlq_workflow_peek_move_delete_purge(nexo: NexoClient):
    q_name = f"dlq-test-{uuid.uuid4()}"
    q = await create_queue(
        nexo, q_name, visibility_timeout_ms=5000, max_deliveries=1
    )

    await q.push({"order": "order1"})
    await q.push({"order": "order2"})
    await q.push({"order": "order3"})

    received: list = []
    OLD_CONSUME_WAIT_MS = 100

    async def fail_cb(msg):
        received.append(msg)
        raise Exception("Simulated processing error")

    sub = await q.subscribe(
        fail_cb,
        batch_size=10, wait_ms=OLD_CONSUME_WAIT_MS,
    )

    await wait_for(lambda: len(received) == 3)
    await sub.stop()

    await asyncio.sleep((OLD_CONSUME_WAIT_MS + 100) / 1000.0)

    async def check_dlq():
        dlq_result = await q.dlq.peek(limit=10)
        assert dlq_result["total"] == 3
        assert len(dlq_result["items"]) == 3

    await wait_for(check_dlq)

    dlq_result = await q.dlq.peek(limit=10)
    assert dlq_result["items"][0]["attempts"] >= 1

    target_msg = next(i for i in dlq_result["items"] if i["data"]["order"] == "order3")
    other_msg = next(i for i in dlq_result["items"] if i["data"]["order"] == "order2")

    msg_to_replay_id = target_msg["id"]
    msg_to_delete_id = other_msg["id"]

    moved = await q.dlq.replay(msg_to_replay_id)
    assert moved is True

    replayed: list = []
    sub2 = await q.subscribe(
        lambda msg: replayed.append(msg),
        batch_size=1, wait_ms=100, concurrency=1,
    )

    await wait_for(lambda: len(replayed) == 1)
    assert replayed[0]["order"] == "order3"
    await sub2.stop()

    deleted = await q.dlq.delete(msg_to_delete_id)
    assert deleted is True

    dlq_after_delete = await q.dlq.peek(limit=10)
    assert dlq_after_delete["total"] == 1
    assert len(dlq_after_delete["items"]) == 1

    purged_count = await q.dlq.purge()
    assert purged_count == 1

    dlq_after_purge = await q.dlq.peek(limit=10)
    assert dlq_after_purge["total"] == 0
    assert len(dlq_after_purge["items"]) == 0

    await nexo.queue.delete(q_name)

# @scenario queue_nack_dlq
async def test_nack_persists_failure_reason(nexo: NexoClient):
    q_name = f"nack-reason-{uuid.uuid4()}"
    q = await create_queue(
        nexo, q_name, max_deliveries=0, visibility_timeout_ms=10000
    )

    await q.push({"task": "fail_me"})

    async def fail_cb(_):
        raise Exception("Specific Failure Reason")

    sub = await q.subscribe(fail_cb)

    await asyncio.sleep(0.5)
    await sub.stop()

    dlq_result = await q.dlq.peek(limit=10)
    assert dlq_result["total"] == 1
    assert dlq_result["items"][0]["failure_reason"] == "Specific Failure Reason"

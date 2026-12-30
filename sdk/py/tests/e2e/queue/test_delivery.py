from __future__ import annotations

import asyncio
import uuid

from nexo import (
    NexoClient,
)
from tests.utils.limits import subscribe_queue_with_limits
from tests.utils.wait_for import wait_for
from tests.e2e.queue.helpers import create_queue

async def test_queue_full_lifecycle(nexo: NexoClient):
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

async def test_queue_empty(nexo: NexoClient):
    q_name = f"queue-empty-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    received: list = []
    sub = await q.subscribe(
        lambda data: received.append(data),
        concurrency=1,
    )

    await asyncio.sleep(0.2)
    assert received == []
    await sub.stop()
    await nexo.queue.delete(q_name)

async def test_queue_fewer_messages_than_slots(nexo: NexoClient):
    q_name = f"queue-few-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    await q.push("a")
    await q.push("b")
    await q.push("c")

    received: list[str] = []
    sub = await q.subscribe(
        lambda data: received.append(data),
        concurrency=10,
    )

    await wait_for(lambda: len(received) == 3)
    assert received == ["a", "b", "c"]
    await sub.stop()
    await nexo.queue.delete(q_name)

async def test_queue_long_poll_wakeup(nexo: NexoClient):
    q_name = f"queue-longpoll-wake-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    received: list = []
    sub = await q.subscribe(
        lambda data: received.append(data),
        concurrency=1,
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

async def test_queue_subscribe_payload(nexo: NexoClient):
    q_name = f"queue-token-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    received: list = []
    sub = await q.subscribe(lambda data: received.append(data))
    await q.push("token_test")
    await wait_for(lambda: len(received) >= 1)
    assert received[0] == "token_test"
    await sub.stop()
    await nexo.queue.delete(q_name)

async def test_queue_redelivery_after_callback_failure(nexo: NexoClient):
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

    sub = await q.subscribe(cb, concurrency=1)
    await wait_for(lambda: len(payloads) >= 2)
    assert payloads == ["stale_test", "stale_test"]
    await sub.stop()
    await nexo.queue.delete(q_name)

async def test_queue_stop_cancels_long_poll(nexo: NexoClient):
    import time

    q_name = f"queue-stop-longpoll-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)

    async def _noop(_):
        pass

    sub = await q.subscribe(
        _noop,
        concurrency=1,
    )

    await asyncio.sleep(0.3)

    stop_start = time.monotonic()
    await sub.stop()
    stop_elapsed = time.monotonic() - stop_start

    assert stop_elapsed < 2.0
    await nexo.queue.delete(q_name)

async def test_queue_stop_after_last_callback(nexo: NexoClient):
    # Each round stops one event loop turn later, to meet every step of the consumer loop.
    for turns in range(8):
        q_name = f"queue-stop-last-{turns}-{uuid.uuid4()}"
        q = await create_queue(nexo, q_name)
        await q.push("last")

        finished = asyncio.Event()
        sub = await q.subscribe(lambda _: finished.set(), concurrency=1)
        await finished.wait()
        for _ in range(turns):
            await asyncio.sleep(0)
        await asyncio.wait_for(sub.stop(), timeout=1)
        await nexo.queue.delete(q_name)

async def test_queue_stop_leaves_no_waiter(nexo: NexoClient):
    q_name = f"queue-stop-waiter-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)
    idle = await q.subscribe(lambda _: None)
    await asyncio.sleep(0.2)
    await idle.stop()

    await q.push("next")
    received: list[str] = []
    sub = await q.subscribe(lambda data: received.append(data))
    await wait_for(lambda: received == ["next"], timeout=2.0)
    await sub.stop()
    await nexo.queue.delete(q_name)

async def test_queue_stop_under_load_delays_nothing(nexo: NexoClient):
    q_name = f"queue-stop-load-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)
    await q.push_batch([{"data": i} for i in range(1000)])

    received: list[int] = []

    async def work(i):
        await asyncio.sleep(0.001)
        received.append(i)

    for round_ in range(1, 11):
        sub = await q.subscribe(work)
        while len(received) <= round_ * 40:
            await asyncio.sleep(0.001)
        await sub.stop()
    last = await q.subscribe(work)
    await wait_for(lambda: len(set(received)) == 1000, timeout=5.0)
    await last.stop()

    assert len(received) == 1000
    await nexo.queue.delete(q_name)

async def test_queue_stop_spares_other_subscriptions(nexo: NexoClient):
    q_name = f"queue-stop-spares-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)
    received: list[str] = []
    kept = await q.subscribe(lambda data: received.append(data))
    stopped = await q.subscribe(lambda _: None)
    await asyncio.sleep(0.2)
    await stopped.stop()

    await q.push("still here")
    await wait_for(lambda: received == ["still here"], timeout=2.0)
    assert kept.active
    await kept.stop()
    await nexo.queue.delete(q_name)

async def test_queue_slow_callback_runs_once(nexo: NexoClient):
    q_name = f"queue-slow-callback-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name, visibility_timeout_ms=600, max_deliveries=1)
    await q.push("slow")

    calls = 0
    finished = False

    async def slow(_):
        nonlocal calls, finished
        calls += 1
        await asyncio.sleep(2)
        finished = True

    sub = await q.subscribe(slow)
    await wait_for(lambda: finished, timeout=5.0)
    # Past another visibility timeout: a lost ack would show up as a second call.
    await asyncio.sleep(1)
    await sub.stop()

    assert calls == 1
    assert (await q.dlq.peek())["total"] == 0
    await nexo.queue.delete(q_name)

async def test_queue_slow_callback_leaves_others_running(nexo: NexoClient):
    q_name = f"queue-slow-others-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)
    await q.push_batch([{"data": i} for i in range(50)])

    release = asyncio.Event()
    finished: list[int] = []

    async def cb(i):
        if i == 0:
            await release.wait()
        finished.append(i)

    sub = await q.subscribe(cb, concurrency=2)
    await wait_for(lambda: len(finished) == 49)
    release.set()
    await wait_for(lambda: finished[-1] == 0)
    await sub.stop()
    await nexo.queue.delete(q_name)

async def test_queue_urgent_message_goes_next(nexo: NexoClient):
    q_name = f"queue-urgent-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)
    await q.push_batch([{"data": "normal"} for _ in range(20)])

    release = asyncio.Event()
    started: list[str] = []

    async def cb(data):
        started.append(data)
        await release.wait()

    sub = await q.subscribe(cb, concurrency=2)
    await wait_for(lambda: len(started) == 2)

    await q.push("urgent", priority=255)
    release.set()
    await wait_for(lambda: len(started) == 21)
    assert started.index("urgent") == 2
    await sub.stop()
    await nexo.queue.delete(q_name)

async def test_queue_stuck_callback_gives_message_back(nexo: NexoClient):
    q_name = f"queue-stuck-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name, visibility_timeout_ms=300)
    await q.push("stuck")

    release = asyncio.Event()
    calls = 0

    async def cb(_):
        nonlocal calls
        calls += 1
        if calls == 1:
            await release.wait()

    sub = await subscribe_queue_with_limits(q, cb, concurrency=2, callback_timeout_ms=600)
    await wait_for(lambda: calls == 2, timeout=5.0)
    release.set()
    await sub.stop()
    assert (await q.dlq.peek())["total"] == 0
    await nexo.queue.delete(q_name)

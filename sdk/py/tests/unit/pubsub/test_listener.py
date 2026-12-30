from __future__ import annotations

import asyncio
import gc
import uuid
import weakref

import pytest

from nexo import NexoPubSub

from nexo.utils.logger import Logger
from tests.unit.pubsub.helpers import _FakePubSubConnection

class _HeldPayload:
    pass

@pytest.mark.asyncio
async def test_stop_drops_backlog():
    conn = _FakePubSubConnection()
    broker = NexoPubSub(conn, Logger(level="OFF"))
    topic = f"cleanup-{uuid.uuid4()}"

    started = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    async def blocked_handler(_):
        started.set()
        await release.wait()
        finished.set()

    sub = await broker.topic(topic).subscribe(blocked_handler)
    broker._enqueue(topic, "first")
    await asyncio.wait_for(started.wait(), timeout=2)

    payload = _HeldPayload()
    payload_ref = weakref.ref(payload)
    broker._enqueue(topic, payload)
    del payload

    listener = next(iter(broker._states[topic].listeners.values()))
    stop_task = asyncio.create_task(sub.stop())
    try:
        await asyncio.wait_for(conn.unsub_sent.wait(), timeout=2)

        assert listener.queue.empty()
        gc.collect()
        assert payload_ref() is None
        assert not finished.is_set()
        assert not stop_task.done()
        assert not sub.active
    finally:
        release.set()
        await stop_task

    assert finished.is_set()
    assert sub.error is None


@pytest.mark.asyncio
async def test_failed_subscribe_sends_unsubscribe():
    conn = _FakePubSubConnection()
    conn.subscribe_error = RuntimeError("timeout after server applied SUB")
    broker = NexoPubSub(conn, Logger(level="OFF"))

    with pytest.raises(RuntimeError):
        await broker.topic("review-timeout").subscribe(lambda _: None)

    assert conn.unsub_sent.is_set()


@pytest.mark.asyncio
async def test_failed_restore_closes_subscription_with_error():
    conn = _FakePubSubConnection()
    broker = NexoPubSub(conn, Logger(level="OFF"))
    sub = await broker.topic("review-restore").subscribe(lambda _: None)

    conn.subscribe_error = RuntimeError("restore failure")
    await conn.on_reconnect()
    await asyncio.wait_for(sub.wait_closed(), timeout=2)

    assert not sub.active
    assert sub.error is conn.subscribe_error

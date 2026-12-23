from __future__ import annotations

import asyncio
import gc
import uuid
import weakref

import pytest

from nexo import NexoPubSub, SlowConsumerError

from nexo.utils.logger import Logger
from tests.unit.pubsub.helpers import _FakePubSubConnection

class _HeldPayload:
    pass

@pytest.mark.asyncio

@pytest.mark.parametrize("mode", ["stop", "overflow"])
async def test_close_listener_drops_backlog(mode: str):
    conn = _FakePubSubConnection()
    broker = NexoPubSub(conn, Logger(level="OFF"))
    topic = f"cleanup-{mode}-{uuid.uuid4()}"

    started = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    async def blocked_handler(_):
        started.set()
        await release.wait()
        finished.set()

    sub = await broker.topic(topic).subscribe(blocked_handler, queue_capacity=1)
    broker._enqueue(topic, "first")
    await asyncio.wait_for(started.wait(), timeout=2)

    payload = _HeldPayload()
    payload_ref = weakref.ref(payload)
    broker._enqueue(topic, payload)
    del payload

    listener = next(iter(broker._states[topic].listeners.values()))

    stop_task = None
    try:
        if mode == "stop":
            stop_task = asyncio.create_task(sub.stop())
        else:
            broker._enqueue(topic, "extra")
        await asyncio.wait_for(conn.unsub_sent.wait(), timeout=2)

        assert listener.queue.empty()
        gc.collect()
        assert payload_ref() is None
        assert not finished.is_set()
        if stop_task is not None:
            assert not stop_task.done()
        assert not sub.active
    finally:
        release.set()
        if stop_task is not None:
            await stop_task
        await sub.wait_closed()
        await sub.stop()

    assert finished.is_set()
    if mode == "overflow":
        assert isinstance(sub.error, SlowConsumerError)
    else:
        assert sub.error is None

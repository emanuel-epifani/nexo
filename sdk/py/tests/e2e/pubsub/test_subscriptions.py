from __future__ import annotations

import asyncio
import uuid

from nexo import NexoClient
from nexo.config import DEFAULT_CONFIG

from tests.utils.wait_for import wait_for

async def test_pubsub_async_callbacks(nexo: NexoClient):
    topic = f"async-cb-{uuid.uuid4()}"
    received: list = []

    async def async_handler(data):
        await asyncio.sleep(0.01)
        received.append(data)

    sub = await nexo.pubsub.topic(topic).subscribe(async_handler)
    await nexo.pubsub.topic(topic).publish({"msg": "hello"})
    await wait_for(lambda: len(received) == 1)
    assert received[0]["msg"] == "hello"
    await sub.stop()

async def test_pubsub_slow_callback_no_block(nexo: NexoClient):
    pubsub_topic = f"slow-cb-{uuid.uuid4()}"
    store_key = f"store-key-{uuid.uuid4()}"
    callback_started = asyncio.Event()

    async def slow_handler(data):
        callback_started.set()
        await asyncio.sleep(0.5)

    sub = await nexo.pubsub.topic(pubsub_topic).subscribe(slow_handler)
    await nexo.pubsub.topic(pubsub_topic).publish({"msg": "trigger"})

    await wait_for(callback_started.is_set)

    import time
    t0 = time.monotonic()
    await nexo.store.map.set(store_key, "value")
    elapsed = time.monotonic() - t0

    assert elapsed < 0.3, f"Store operation blocked by PubSub callback: {elapsed:.3f}s"
    await sub.stop()

async def test_pubsub_parallel_subscriptions(nexo: NexoClient):
    topic_a = f"par-a-{uuid.uuid4()}"
    topic_b = f"par-b-{uuid.uuid4()}"
    order: list[str] = []

    async def handler_a(data):
        await asyncio.sleep(0.1)
        order.append("a")

    async def handler_b(data):
        order.append("b")

    sub_a = await nexo.pubsub.topic(topic_a).subscribe(handler_a)
    sub_b = await nexo.pubsub.topic(topic_b).subscribe(handler_b)

    await nexo.pubsub.topic(topic_a).publish({"msg": "x"})
    await nexo.pubsub.topic(topic_b).publish({"msg": "y"})

    await wait_for(lambda: len(order) == 2)
    assert order == ["b", "a"], f"Subscription B should not wait for A: {order}"
    await sub_a.stop()
    await sub_b.stop()

async def test_pubsub_same_pattern_local(nexo: NexoClient):
    base_id = uuid.uuid4()
    pattern = nexo.pubsub.pattern(f"local-{base_id}/+")
    topic = nexo.pubsub.topic(f"local-{base_id}/value")
    received_a: list[str] = []
    received_b: list[str] = []
    concrete_topics: list[str] = []

    sub_a = await pattern.subscribe(lambda data: received_a.append(data))

    def handler_b(data, meta):
        received_b.append(data)
        concrete_topics.append(meta["topic"])

    sub_b = await pattern.subscribe(handler_b)
    await topic.publish("both")
    await wait_for(lambda: received_a == ["both"] and received_b == ["both"])
    assert concrete_topics == [topic.name]

    await sub_a.stop()
    assert not sub_a.active
    assert sub_b.active

    await topic.publish("only-b")
    await wait_for(lambda: received_b == ["both", "only-b"])
    assert received_a == ["both"]
    await sub_b.stop()

async def test_pubsub_slow_callback_loses_oldest_messages(nexo: NexoClient):
    topic = nexo.pubsub.topic(f"slow-callback-{uuid.uuid4()}")
    capacity = DEFAULT_CONFIG.pubsub.listener_queue_capacity
    total = capacity + 100
    release = asyncio.Event()
    slow: list[int] = []
    fast: list[int] = []

    async def slow_callback(i):
        slow.append(i)
        await release.wait()

    slow_sub = await topic.subscribe(slow_callback)
    fast_sub = await topic.subscribe(lambda i: fast.append(i))

    await asyncio.gather(*(topic.publish(i) for i in range(total)))
    await wait_for(lambda: len(fast) == total)
    release.set()

    # The first one was already running.
    await wait_for(lambda: slow == [0, *range(total - capacity, total)])
    await topic.publish(total)
    await wait_for(lambda: slow[-1] == total)
    assert slow_sub.error is None
    await asyncio.gather(slow_sub.stop(), fast_sub.stop())

async def test_pubsub_subscription_stop(nexo: NexoClient):
    topic = f"unsub-stop-{uuid.uuid4()}"

    received: list = []
    sub = await nexo.pubsub.topic(topic).subscribe(lambda data: received.append(data))

    await nexo.pubsub.topic(topic).publish({"msg": "before"})
    await wait_for(lambda: len(received) == 1)

    await sub.stop()

    await nexo.pubsub.topic(topic).publish({"msg": "after"})
    await asyncio.sleep(0.3)
    assert len(received) == 1

async def test_pubsub_disconnect_cleanup(nexo: NexoClient):
    topic = f"disconnect-cleanup-{uuid.uuid4()}"

    temp_client = await NexoClient.connect()
    await temp_client.pubsub.topic(topic).subscribe(lambda _: None)
    await asyncio.sleep(0.1)

    temp_client.disconnect()
    await asyncio.sleep(0.3)

    received: list = []
    sub = await nexo.pubsub.topic(topic).subscribe(lambda d: received.append(d))
    await nexo.pubsub.topic(topic).publish({"msg": "after-disconnect"})

    await wait_for(lambda: len(received) == 1)
    assert received[0]["msg"] == "after-disconnect"

    await sub.stop()

async def test_pubsub_burst_reaches_fast_callback(nexo: NexoClient):
    topic = f"burst-{uuid.uuid4()}"
    TOTAL = 8000
    client = await NexoClient.connect()
    received: list[int] = []

    async def callback(i):
        received.append(i)

    await client.pubsub.topic(topic).subscribe(callback)

    transport = client._conn._writer.transport
    transport.pause_reading()
    await asyncio.gather(*(nexo.pubsub.topic(topic).publish(i) for i in range(TOTAL)))
    transport.resume_reading()

    await wait_for(lambda: received[-1:] == [TOTAL - 1])
    assert len(received) == TOTAL
    client.disconnect()

async def test_pubsub_stalled_client_stays_subscribed(nexo: NexoClient):
    id_ = uuid.uuid4()
    TOTAL = 16_000
    payload = "x" * 4096
    stalled = await NexoClient.connect()
    received: list[int] = []
    quiet: list[str] = []
    fast: list[int] = []
    busy_topic = nexo.pubsub.topic(f"busy-{id_}")
    await stalled.pubsub.topic(f"busy-{id_}").subscribe(lambda d: received.append(d["i"]))
    await stalled.pubsub.topic(f"quiet-{id_}").subscribe(lambda d: quiet.append(d))
    fast_sub = await busy_topic.subscribe(lambda d: fast.append(d["i"]))

    transport = stalled._conn._writer.transport
    transport.pause_reading()
    for i in range(0, TOTAL, 500):
        await asyncio.gather(
            *(busy_topic.publish({"i": i + k, "payload": payload}) for k in range(500))
        )
    await wait_for(lambda: len(fast) == TOTAL)
    transport.resume_reading()

    await wait_for(lambda: received[-1:] == [TOTAL - 1], timeout=5.0)
    assert len(received) < TOTAL
    assert received == sorted(received)

    await nexo.pubsub.topic(f"quiet-{id_}").publish("still here")
    await wait_for(lambda: quiet == ["still here"])
    await fast_sub.stop()
    stalled.disconnect()

# Review probes: regression tests reproducing known defects (must fail until fixed)

async def test_pubsub_callback_awaits_own_stop():
    client = await NexoClient.connect()
    topic = client.pubsub.topic(f"review-self-stop-{uuid.uuid4()}")
    entered = asyncio.Event()
    subscription = None
    callback_stop_task = None

    async def callback(_):
        nonlocal callback_stop_task
        entered.set()
        callback_stop_task = asyncio.create_task(subscription.stop())
        await callback_stop_task

    try:
        subscription = await topic.subscribe(callback)
        await topic.publish("message")
        await entered.wait()
        await asyncio.sleep(0.2)
        assert callback_stop_task is not None
        assert callback_stop_task.done()
    finally:
        client.disconnect()
        if subscription is not None and not subscription.completion.done():
            subscription.completion.cancel()
            try:
                await subscription.completion
            except asyncio.CancelledError:
                pass
        if callback_stop_task is not None and not callback_stop_task.done():
            callback_stop_task.cancel()
            try:
                await callback_stop_task
            except asyncio.CancelledError:
                pass

async def test_pubsub_disconnect_closes_subscriptions():
    client = await NexoClient.connect()
    subscription = await client.pubsub.topic(
        f"review-disconnect-{uuid.uuid4()}"
    ).subscribe(lambda _: None)
    client.disconnect()
    await asyncio.sleep(0.2)
    active = subscription.active
    closed = subscription.completion.done()
    await subscription.stop()
    assert active is False
    assert closed is True

async def test_pubsub_stop_while_disconnected():
    client = await NexoClient.connect()
    sub = await client.pubsub.topic(
        f"review-stop-disconnected-{uuid.uuid4()}"
    ).subscribe(lambda _: None)
    conn = client._conn
    conn.drop_connection()
    await wait_for(lambda: not conn.is_connected)
    try:
        await sub.stop()
        assert not sub.active
    finally:
        client.disconnect()

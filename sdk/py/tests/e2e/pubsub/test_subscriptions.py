from __future__ import annotations

import asyncio
import uuid

from nexo import NexoClient, SlowConsumerError

from tests.utils.wait_for import wait_for

# @scenario pubsub_async_callbacks
async def test_async_callback(nexo: NexoClient):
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

# @scenario pubsub_slow_callback_no_block
async def test_slow_callback_does_not_block_store(nexo: NexoClient):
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

# @scenario pubsub_parallel_subscriptions
async def test_parallel_subscriptions(nexo: NexoClient):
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

# @scenario pubsub_same_pattern_local
async def test_two_local_listeners_share_pattern_and_stop_independently(nexo: NexoClient):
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

# @scenario pubsub_local_overflow
async def test_overflow_stops_only_local_listener(nexo: NexoClient):
    topic = nexo.pubsub.topic(f"overflow-{uuid.uuid4()}")
    started = asyncio.Event()
    release = asyncio.Event()

    async def blocked_handler(_):
        started.set()
        await release.wait()

    sub = await topic.subscribe(blocked_handler, queue_capacity=1)
    await topic.publish("one")
    await started.wait()
    await topic.publish("two")
    await topic.publish("three")

    await wait_for(lambda: not sub.active)
    assert isinstance(sub.error, SlowConsumerError)
    release.set()
    await sub.wait_closed()

# @scenario pubsub_subscription_stop
async def test_unsubscribe_stops_delivery(nexo: NexoClient):
    topic = f"unsub-stop-{uuid.uuid4()}"

    received: list = []
    sub = await nexo.pubsub.topic(topic).subscribe(lambda data: received.append(data))

    await nexo.pubsub.topic(topic).publish({"msg": "before"})
    await wait_for(lambda: len(received) == 1)

    await sub.stop()

    await nexo.pubsub.topic(topic).publish({"msg": "after"})
    await asyncio.sleep(0.3)
    assert len(received) == 1

# @scenario pubsub_disconnect_cleanup
async def test_disconnect_cleanup_does_not_break_topic(nexo: NexoClient):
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

# @scenario pubsub_slow_consumer_disconnect
async def test_slow_consumer_disconnect_does_not_affect_others(nexo: NexoClient):
    topic = f"slow-consumer-{uuid.uuid4()}"

    fast_received: list = []
    fast_sub = await nexo.pubsub.topic(topic).subscribe(lambda d: fast_received.append(d))

    slow_client = await NexoClient.connect()
    slow_received: list = []
    slow_sub = await slow_client.pubsub.topic(topic).subscribe(lambda d: slow_received.append(d))

    await nexo.pubsub.topic(topic).publish({"msg": "first"})
    await wait_for(lambda: len(fast_received) == 1)
    await wait_for(lambda: len(slow_received) == 1)

    # Simulate server-initiated disconnect (as would happen for slow consumer)
    conn = slow_client._conn
    conn.drop_connection()
    await wait_for(lambda: not conn.is_connected, timeout=3.0)

    # Fast subscriber should still receive messages
    await nexo.pubsub.topic(topic).publish({"msg": "second"})
    await wait_for(lambda: len(fast_received) == 2)
    assert fast_received[1]["msg"] == "second"

    # Slow client should auto-reconnect and resubscribe
    await wait_for(lambda: conn.is_connected, timeout=5.0)
    await asyncio.sleep(0.5)  # allow resubscribe

    await nexo.pubsub.topic(topic).publish({"msg": "after-reconnect"})
    await wait_for(lambda: any(r.get("msg") == "after-reconnect" for r in slow_received), timeout=5.0)

    await fast_sub.stop()
    await slow_sub.stop()
    slow_client.disconnect()

# Review probes: regression tests reproducing known defects (must fail until fixed)

# @scenario pubsub_callback_awaits_own_stop
async def test_probe_callback_can_await_its_own_subscription_stop():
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

# @scenario pubsub_disconnect_closes_subscriptions
async def test_probe_explicit_disconnect_closes_active_subscriptions():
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

# @scenario pubsub_stop_while_disconnected
async def test_stop_final_listener_while_disconnected():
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

from __future__ import annotations

import asyncio
import uuid

from nexo import (
    NexoClient,
)
from tests.utils.limits import subscribe_stream_with_limits
from tests.utils.wait_for import wait_for
from tests.e2e.stream.helpers import create_stream

async def test_stream_ordering_concurrency_1(nexo: NexoClient):
    name = f"stream-order-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    received: list[int] = []
    sub = await stream.group("order-group").subscribe(
        lambda d: received.append(d["i"]), concurrency=1
    )

    for i in range(30):
        await stream.publish({"i": i})

    await wait_for(lambda: len(received) == 30, timeout=10.0)

    for i in range(30):
        assert received[i] == i

    await sub.stop()

async def test_stream_parallel_concurrency(nexo: NexoClient):
    name = f"stream-concurrent-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    CALLBACK_DELAY = 0.1
    COUNT = 20
    CONCURRENCY = 10

    received: list[int] = []
    in_flight = 0
    max_in_flight = 0

    async def cb(d):
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        await asyncio.sleep(CALLBACK_DELAY)
        received.append(d["i"])
        in_flight -= 1

    sub = await subscribe_stream_with_limits(
        stream.group("concurrent-group"),
        cb,
        batch_size=COUNT,
        concurrency=CONCURRENCY,
    )

    for i in range(COUNT):
        await stream.publish({"i": i})

    start = asyncio.get_event_loop().time()
    await wait_for(lambda: len(received) == COUNT, timeout=10.0)
    elapsed = asyncio.get_event_loop().time() - start

    assert len(set(received)) == COUNT
    assert max_in_flight > 1
    assert elapsed < COUNT * CALLBACK_DELAY * 0.6

    await sub.stop()

async def test_stream_incremental_ack(nexo: NexoClient):
    name = f"stream-incremental-ack-{uuid.uuid4()}"
    group = "incremental-ack-group"
    stream = await create_stream(nexo, name)
    await stream.publish_batch([
        {"data": {"id": 1}, "key": "A"},
        {"data": {"id": 2}, "key": "B"},
        {"data": {"id": 3}, "key": "A"},
    ])

    fast_finished = asyncio.Event()
    slow_started = asyncio.Event()
    release_slow = asyncio.Event()

    received: list[int] = []

    async def first_callback(data):
        received.append(data["id"])
        if data["id"] == 1:
            fast_finished.set()
        elif data["id"] == 2:
            slow_started.set()
            await release_slow.wait()

    first = await subscribe_stream_with_limits(
        stream.group(group),
        first_callback,
        batch_size=2,
        concurrency=2,
        max_buffered_messages=2,
    )
    await asyncio.wait_for(
        asyncio.gather(fast_finished.wait(), slow_started.wait()),
        timeout=2.0,
    )

    client_b = await NexoClient.connect()
    received_by_second: list[int] = []
    try:
        second = await subscribe_stream_with_limits(
            (await client_b.stream.get(name)).group(group),
            lambda data: received_by_second.append(data["id"]),
            batch_size=1,
        )
        await wait_for(
            lambda: 3 in received or 3 in received_by_second, timeout=2.0
        )
        release_slow.set()
        await first.stop()
        await second.stop()
    finally:
        client_b.disconnect()

    await nexo.stream.delete(name)

async def test_stream_blocked_prefix_refill(nexo: NexoClient):
    name = f"blocked-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    ids: list[int] = []
    gate = asyncio.Event()
    await stream.publish({"i": 0}, key="A")

    async def slow_callback(d):
        ids.append(d["i"])
        if d["i"] == 0:
            await gate.wait()

    slow = await subscribe_stream_with_limits(
        stream.group("g"),
        slow_callback,
        batch_size=1,
        concurrency=1,
        max_buffered_messages=1,
    )
    fast_ids: list[int] = []
    client_b = await NexoClient.connect()
    try:
        await wait_for(lambda: ids == [0], timeout=5.0)
        await stream.publish_batch([
            {"data": {"i": i + 1}, "key": "A"} for i in range(64)
        ])
        await stream.publish({"i": 65}, key="B")
        fast = await subscribe_stream_with_limits(
            (await client_b.stream.get(name)).group("g"),
            lambda d: fast_ids.append(d["i"]),
            batch_size=8,
            concurrency=2,
        )
        try:
            await wait_for(lambda: fast_ids == [65], timeout=5.0)
        finally:
            await fast.stop()
        gate.set()
        await wait_for(lambda: ids == list(range(65)), timeout=5.0)
    finally:
        gate.set()
        await slow.stop()
        client_b.disconnect()

    assert fast_ids == [65]
    await nexo.stream.delete(name)

async def test_stream_per_key_ordering(nexo: NexoClient):
    name = f"stream-perkey-order-{uuid.uuid4()}"
    group = "perkey-order-group"
    stream = await create_stream(nexo, name)

    # Publish all messages BEFORE subscribing so the first fetch sees all 6
    # and per-key blocking is active immediately.
    # Interleaved: A0, B0, A1, no-key, B1, A2
    await stream.publish({"i": 0}, key="user-A")
    await stream.publish({"i": 0}, key="user-B")
    await stream.publish({"i": 1}, key="user-A")
    await stream.publish({"i": 0})
    await stream.publish({"i": 1}, key="user-B")
    await stream.publish({"i": 2}, key="user-A")

    delivered: list[dict] = []
    first_batch_event = asyncio.Event()
    release_gate = asyncio.Event()
    first_batch_count = 0

    async def callback(d, meta):
        nonlocal first_batch_count
        key = bytes(meta["key"]).decode("utf-8") if meta.get("key") else "none"
        delivered.append({"key": key, "i": d["i"]})
        first_batch_count += 1
        if first_batch_count == 3:
            first_batch_event.set()
        # Block all callbacks so ACKs don't fire until we've verified
        await release_gate.wait()

    sub = await subscribe_stream_with_limits(
        stream.group(group),
        callback,
        batch_size=10,
        concurrency=10,
    )

    # Wait for first batch: A0, B0, no-key (3 messages)
    # With concurrency=10 the SDK would process all if the server returned them,
    # but the server only returns 3 due to per-key blocking.
    await asyncio.wait_for(first_batch_event.wait(), timeout=5.0)

    first_keys = sorted(d["key"] for d in delivered[:3])
    assert first_keys == ["none", "user-A", "user-B"]

    # No second message for any key should have been delivered yet
    # (ACKs are blocked, so keys remain in-flight on the server)
    a_messages = [d for d in delivered if d["key"] == "user-A"]
    b_messages = [d for d in delivered if d["key"] == "user-B"]
    assert len(a_messages) == 1
    assert len(b_messages) == 1

    # Release the gate so ACKs proceed and the test can clean up
    release_gate.set()

    await sub.stop()
    await nexo.stream.delete(name)

async def test_stream_same_key_sequential(nexo: NexoClient):
    name = f"stream-keyed-seq-{uuid.uuid4()}"
    group = "keyed-seq-group"
    stream = await create_stream(nexo, name)

    for i in range(6):
        await stream.publish({"i": i}, key="user-A")

    received: list[int] = []
    in_flight = 0

    async def callback(d):
        nonlocal in_flight
        in_flight += 1
        assert in_flight == 1
        await asyncio.sleep(0.005)
        received.append(d["i"])
        in_flight -= 1

    sub = await subscribe_stream_with_limits(
        stream.group(group),
        callback, batch_size=10, key_batch_size=10, concurrency=5
    )

    await wait_for(lambda: received == [0, 1, 2, 3, 4, 5])
    await sub.stop()
    await nexo.stream.delete(name)

async def test_stream_mid_batch_failure_prefix(nexo: NexoClient
):
    name = f"stream-keyed-retry-{uuid.uuid4()}"
    group = "keyed-retry-group"
    stream = await create_stream(nexo, name)

    for i in range(5):
        await stream.publish({"i": i}, key="user-A")

    attempts: list[int] = []
    failed_once = False

    async def callback(d):
        nonlocal failed_once
        attempts.append(d["i"])
        if d["i"] == 2 and not failed_once:
            failed_once = True
            raise RuntimeError("boom")

    sub = await subscribe_stream_with_limits(
        stream.group(group),
        callback, batch_size=10, key_batch_size=10
    )

    await wait_for(lambda: attempts == [0, 1, 2, 2, 3, 4], timeout=45.0)
    await sub.stop()
    await nexo.stream.delete(name)

async def test_stream_same_key_exclusivity(nexo: NexoClient):
    name = f"stream-keyed-exclusive-{uuid.uuid4()}"
    group = "keyed-exclusive-group"
    stream = await create_stream(nexo, name)

    for i in range(4):
        await stream.publish({"i": i}, key="user-A")

    received_a: list[int] = []
    received_b: list[int] = []
    started_a = asyncio.Event()
    held_a = asyncio.Event()

    async def callback_a(d):
        received_a.append(d["i"])
        if d["i"] == 0:
            started_a.set()
        await held_a.wait()

    async def callback_b(d):
        received_b.append(d["i"])

    sub_a = await stream.group(group).subscribe(callback_a)
    await asyncio.wait_for(started_a.wait(), timeout=5.0)

    sub_b = await stream.group(group).subscribe(callback_b)
    await asyncio.sleep(0.3)
    assert received_b == []

    stopping = asyncio.create_task(sub_a.stop())
    await asyncio.sleep(0)
    held_a.set()
    await stopping
    await wait_for(lambda: received_b == [1, 2, 3])
    await sub_b.stop()
    await nexo.stream.delete(name)

async def test_stream_continuous_refill(nexo: NexoClient
):
    name = f"stream-refill-{uuid.uuid4()}"
    group = "refill-group"
    stream = await create_stream(nexo, name)

    for i in range(4):
        await stream.publish({"i": i}, key="key-A")
    for i in range(6):
        await stream.publish({"i": i}, key="key-B")

    started_a: list[int] = []
    done_b: list[int] = []
    in_flight = 0
    max_in_flight = 0
    gate_a = asyncio.Event()
    a_held = True

    async def callback(d, meta=None):
        nonlocal in_flight, max_in_flight, a_held
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        try:
            if meta["key"] == b"key-A":
                started_a.append(d["i"])
                if a_held:
                    a_held = False
                    await gate_a.wait()
            else:
                done_b.append(d["i"])
        finally:
            in_flight -= 1

    sub = await subscribe_stream_with_limits(
        stream.group(group),
        callback,
        batch_size=4,
        key_batch_size=2,
        concurrency=2,
        max_buffered_messages=8,
    )
    try:
        await wait_for(lambda: done_b == [0, 1, 2, 3, 4, 5], timeout=10.0)
        assert started_a == [0]
        assert max_in_flight <= 2
    finally:
        gate_a.set()
        await sub.stop()
    await nexo.stream.delete(name)

async def test_stream_interleaved_key_confirmations(nexo: NexoClient):
    name = f"stream-interleaved-keys-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    keys = range(8)

    def items(round_index: int):
        return [
            {"data": {"key": key, "round": round_index}, "key": f"key-{key}"}
            for key in keys
        ]

    await stream.publish_batch(items(0) + items(1))

    received: list[list[int]] = [[] for _ in keys]
    release_held = asyncio.Event()

    async def callback(data):
        key, round_index = data["key"], data["round"]
        received[key].append(round_index)
        if key == 0 and round_index == 0:
            await release_held.wait()

    sub = await subscribe_stream_with_limits(
        stream.group("interleaved-keys"),
        callback, batch_size=16, key_batch_size=1, concurrency=8
    )
    try:
        await wait_for(lambda: received[0] == [0] and all(
            rounds == [0, 1] for rounds in received[1:]
        ))

        await stream.publish_batch(items(2))
        await wait_for(lambda: received[0] == [0] and all(
            rounds == [0, 1, 2] for rounds in received[1:]
        ))

        release_held.set()
        await wait_for(lambda: all(rounds == [0, 1, 2] for rounds in received))
    finally:
        release_held.set()
        await sub.stop()
        await nexo.stream.delete(name)


async def test_stream_callback_timeout(nexo: NexoClient
):
    name = f"stream-cb-timeout-{uuid.uuid4()}"
    group = "cb-timeout-group"
    stream = await create_stream(nexo, name)

    for i in range(2):
        await stream.publish({"i": i}, key="key-A")
    for i in range(4):
        await stream.publish({"i": i}, key="key-B")

    started_a: list[int] = []
    done_b: list[int] = []
    in_flight = 0
    max_in_flight = 0
    cancelled = asyncio.Event()
    gate_a = asyncio.Event()

    async def callback(d, meta=None):
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        try:
            if meta["key"] == b"key-A":
                started_a.append(d["i"])
                try:
                    await gate_a.wait()
                except asyncio.CancelledError:
                    cancelled.set()
                    raise
            else:
                done_b.append(d["i"])
        finally:
            in_flight -= 1

    sub = await subscribe_stream_with_limits(
        stream.group(group),
        callback,
        batch_size=4,
        key_batch_size=2,
        concurrency=2,
        max_buffered_messages=8,
        callback_timeout_ms=60,
    )
    try:
        await wait_for(lambda: done_b == [0, 1, 2, 3], timeout=10.0)
        await asyncio.wait_for(cancelled.wait(), timeout=5.0)
        assert started_a == [0]
        assert max_in_flight <= 2
    finally:
        gate_a.set()
        await sub.stop()
    await nexo.stream.delete(name)

async def test_stream_key_gate_survives_seek(nexo: NexoClient
):
    name = f"stream-seek-key-gate-{uuid.uuid4()}"
    group = "seek-key-gate-group"
    stream = await create_stream(nexo, name)
    await stream.publish({"i": 1}, key="key-A")
    await stream.publish({"i": 2}, key="key-B")

    a_started: list[int] = []
    done_b = 0
    a_in_flight = 0
    a_peak = 0
    first_a = True
    started_a = asyncio.Event()
    gate_a = asyncio.Event()
    cancel_seen = asyncio.Event()

    async def callback(_d, meta=None):
        nonlocal done_b, a_in_flight, a_peak, first_a
        if meta["key"] == b"key-A":
            a_in_flight += 1
            a_peak = max(a_peak, a_in_flight)
            try:
                a_started.append(meta["seq"])
                if first_a:
                    first_a = False
                    started_a.set()
                    while True:
                        try:
                            await gate_a.wait()
                            break
                        except asyncio.CancelledError:
                            cancel_seen.set()
            finally:
                a_in_flight -= 1
        else:
            done_b += 1

    sub = await subscribe_stream_with_limits(
        stream.group(group),
        callback,
        batch_size=4,
        key_batch_size=2,
        concurrency=2,
    )
    try:
        await asyncio.wait_for(started_a.wait(), timeout=10.0)
        await wait_for(lambda: done_b == 1, timeout=10.0)

        await stream.group(group).seek("beginning")
        await wait_for(lambda: done_b == 2, timeout=10.0)
        await asyncio.wait_for(cancel_seen.wait(), timeout=10.0)
        assert a_started == [1]
        assert a_peak == 1
        assert sub.error is None

        gate_a.set()
        await wait_for(lambda: len(a_started) == 2, timeout=10.0)
        assert a_peak == 1
    finally:
        gate_a.set()
        await sub.stop()
        await nexo.stream.delete(name)

from __future__ import annotations

import asyncio
import uuid

import pytest

from nexo.errors import ErrorCode
from tests.utils.limits import subscribe_stream_with_limits
from tests.utils.wait_for import wait_for

from tests.unit.stream.executor.helpers import _DISP_RETRY, _FakeStreamConnection, _mock_group, _mock_page, RECEIPT_A, RECEIPT_B, RECEIPT_C, RECEIPT_D

async def test_never_exceeds_buffered_credits_while_callbacks_held():
    fake = _FakeStreamConnection()

    pages = 0

    def fetch_handler():
        nonlocal pages
        pages += 1
        if pages > 2:
            return None
        limit = max(1, fake.fetches[-1]["max_messages"])
        return _mock_page(
            [(None, [i + 1], uuid.uuid4().hex) for i in range(min(4, limit))]
        )

    fake.fetch_handler = fetch_handler
    gate = asyncio.Event()
    running = 0
    max_running = 0
    calls = 0

    async def callback(_d, meta=None):
        nonlocal running, max_running, calls
        calls += 1
        running += 1
        max_running = max(max_running, running)
        try:
            await gate.wait()
        finally:
            running -= 1

    sub = await subscribe_stream_with_limits(
        _mock_group(fake),
        callback,
        batch_size=4,
        key_batch_size=2,
        concurrency=2,
        max_buffered_messages=6,
        wait_ms=20000,
    )
    try:
        await wait_for(lambda: calls >= 2, timeout=3.0)
        await asyncio.sleep(0.2)
        assert len(fake.fetches) == 1
        assert fake.fetches[0]["max_messages"] <= 6
        assert fake.fetches[0]["max_bytes"] <= 20 * 1024 * 1024
        assert fake.fetches[0]["max_key_batches"] <= 2
        assert max_running <= 2

        gate.set()
        await wait_for(lambda: len(fake.fetches) >= 2, timeout=3.0)
        assert len(fake.fetches) <= 8
        assert max_running <= 2
        assert any(
            i["completed"] == 1
            for u in fake.updates
            for i in u["items"]
        )
    finally:
        gate.set()
        await sub.stop()

async def test_reserves_callback_slots_before_starting_runners():
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page(
            [
                (None, [1], RECEIPT_A),
                (None, [2], RECEIPT_B),
                (None, [3], RECEIPT_C),
                (None, [4], RECEIPT_D),
            ]
        )
    )

    running = 0
    max_running = 0
    gate = asyncio.Event()

    async def callback(_d, meta=None):
        nonlocal running, max_running
        running += 1
        max_running = max(max_running, running)
        try:
            await gate.wait()
        finally:
            running -= 1

    sub = await subscribe_stream_with_limits(
        _mock_group(fake),
        callback, concurrency=2, max_buffered_messages=8
    )
    try:
        await wait_for(lambda: running >= 2, timeout=3.0)
        await asyncio.sleep(0.03)
        assert max_running <= 2
        gate.set()
        await wait_for(
            lambda: sum(
                1
                for u in fake.updates
                for i in u["items"]
                if i["completed"] == 1
            )
            == 4,
            timeout=3.0,
        )
        assert max_running <= 2
    finally:
        gate.set()
        await sub.stop()

async def test_cooperative_cancel_does_not_fail_subscription():

    fake = _FakeStreamConnection()
    fake.fetch_queue.append(_mock_page([(b"a", [1, 2], RECEIPT_A)]))
    fake.fetch_queue.append(_mock_page([(b"b", [10], RECEIPT_B)]))
    fake.fetch_queue.append(_mock_page([(b"b", [11], RECEIPT_C)]))

    got_b: list[int] = []
    cancelled = asyncio.Event()
    gate_a = asyncio.Event()

    async def callback(_d, meta=None):
        if meta["key"] == b"a":
            try:
                await gate_a.wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise
        else:
            got_b.append(meta["seq"])

    sub = await subscribe_stream_with_limits(
        _mock_group(fake),
        callback, concurrency=1, callback_timeout_ms=40
    )
    try:
        await asyncio.wait_for(cancelled.wait(), timeout=3.0)
        await wait_for(lambda: sorted(got_b) == [10, 11], timeout=3.0)
        await wait_for(
            lambda: any(
                i["receipt"] == RECEIPT_A
                and i["completed"] == 0
                and i["flags"] == _DISP_RETRY
                for u in fake.updates
                for i in u["items"]
            ),
            timeout=3.0,
        )
        gate_a.set()
        await asyncio.sleep(0.08)
        assert sub.error is None
        assert all(
            i["receipt"] != RECEIPT_A or i["completed"] == 0
            for u in fake.updates
            for i in u["items"]
        )
    finally:
        gate_a.set()
        await sub.stop()

async def test_fails_on_duplicate_outcome_receipt_in_update_response():
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page(
            [(b"a", [1], RECEIPT_A), (b"b", [2], RECEIPT_B)],
            lease_ms=60,
        )
    )

    loop = asyncio.get_running_loop()
    update_gate: asyncio.Future = loop.create_future()
    first = True

    def ok_payload():
        return []

    def update_handler(items):
        nonlocal first
        if first:
            first = False
            return update_gate
        return [
            {"receipt": items[0]["receipt"], "code": ErrorCode.FENCED}
            for _f in items
        ]

    fake.update_handler = update_handler

    gate = asyncio.Event()
    sub = await _mock_group(fake).subscribe(
        lambda _d: gate.wait(), concurrency=2
    )
    try:
        await wait_for(lambda: len(fake.updates) == 1, timeout=3.0)
        await asyncio.sleep(0.06)
        if not update_gate.done():
            update_gate.set_result(ok_payload())
        await wait_for(
            lambda: sub.error is not None
            and "duplicate" in str(sub.error),
            timeout=5.0,
        )
        with pytest.raises(Exception):
            await sub.stop()
    finally:
        if not update_gate.done():
            update_gate.set_result(ok_payload())
        gate.set()

async def test_fails_subscription_when_timed_out_callbacks_never_settle():
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page([(b"a", [1], RECEIPT_A), (b"b", [2], RECEIPT_B)])
    )

    releases: list[asyncio.Event] = []
    calls = 0

    async def callback(_d, meta=None):
        nonlocal calls
        calls += 1
        gate = asyncio.Event()
        releases.append(gate)
        while not gate.is_set():
            try:
                await gate.wait()
            except asyncio.CancelledError:
                continue

    sub = await subscribe_stream_with_limits(
        _mock_group(fake),
        callback, concurrency=2, callback_timeout_ms=40
    )

    try:
        await wait_for(
            lambda: sub.error is not None
            and "capacity exhausted" in str(sub.error),
            timeout=5.0,
        )
        assert calls == 2
        await wait_for(lambda: len(fake.leaves) == 1, timeout=3.0)
        with pytest.raises(Exception, match="capacity exhausted"):
            await asyncio.wait_for(sub.wait_closed(), timeout=3.0)

        loop = asyncio.get_running_loop()
        started = loop.time()
        with pytest.raises(Exception, match="capacity exhausted"):
            await sub.stop()
        assert loop.time() - started < 1.0
    finally:
        for gate in releases:
            gate.set()

async def test_capacity_stays_balanced_when_abort_races_settlement():
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page([(b"a", [1], RECEIPT_A)], lease_ms=90)
    )
    fake.fetch_queue.append(
        _mock_page([(b"b", [10], RECEIPT_B)], lease_ms=90)
    )
    fenced_a = False

    def update_handler(items):
        nonlocal fenced_a
        failures = []
        for i in items:
            if i["receipt"] == RECEIPT_A and not fenced_a:
                fenced_a = True
                failures.append(i)
        return [{"receipt": f["receipt"], "code": ErrorCode.FENCED} for f in failures]

    fake.update_handler = update_handler

    got: list[int] = []
    a_gate = asyncio.Event()
    first_a = True

    async def callback(_d, meta=None):
        nonlocal first_a
        if meta["key"] == b"a" and first_a:
            first_a = False
            try:
                await a_gate.wait()
            except asyncio.CancelledError:
                a_gate.set()
                raise
        else:
            got.append(meta["seq"])

    sub = await _mock_group(fake).subscribe(
        callback, concurrency=1
    )
    try:
        await wait_for(lambda: fenced_a, timeout=3.0)
        await wait_for(lambda: got == [10], timeout=3.0)
        assert fake.joins == [fake.epoch]
        await asyncio.sleep(0.4)
        assert sub.error is None
    finally:
        a_gate.set()
        await sub.stop()

async def test_keyless_drain_uses_bounded_reusable_workers():
    loop = asyncio.get_running_loop()
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page(
            [(None, [i], f"{i:032x}") for i in range(1, 101)],
            lease_ms=30000,
        )
    )
    fake.fetch_handler = lambda: None

    counts: dict[str, int] = {}

    def factory(loop_, coro, context=None):
        name = getattr(coro, "__qualname__", type(coro).__name__)
        counts[name] = counts.get(name, 0) + 1
        if context is not None:
            return asyncio.Task(coro, loop=loop_, context=context)
        return asyncio.Task(coro, loop=loop_)

    in_flight = 0
    peak = 0
    got: list[int] = []

    async def callback(d, meta=None):
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        got.append(meta["seq"])
        in_flight -= 1

    previous_factory = loop.get_task_factory()
    loop.set_task_factory(factory)
    try:
        sub = await subscribe_stream_with_limits(
            _mock_group(fake),
            callback,
            concurrency=1,
            batch_size=100,
            max_buffered_messages=200,
        )
        try:
            await wait_for(lambda: len(got) == 100, timeout=5.0)
            await sub.stop()
            assert sorted(got) == list(range(1, 101))
            assert peak == 1
            assert len(fake.updates) <= 4
            assert counts.get(callback.__qualname__, 0) == 0
            worker_starts = counts.get(
                "StreamSubscription._run_worker", 0
            )
            assert 1 <= worker_starts <= 4
        finally:
            await sub.stop()
    finally:
        loop.set_task_factory(previous_factory)

async def test_released_batches_drop_payload_and_ready_references():
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page(
            [(None, [i], f"{i:032x}") for i in range(1, 9)],
            lease_ms=30000,
        )
    )
    fake.fetch_handler = lambda: None

    held = asyncio.Event()
    started = 0

    async def callback(_d, meta=None):
        nonlocal started
        started += 1
        await held.wait()

    sub = await subscribe_stream_with_limits(_mock_group(fake), callback, batch_size=8)
    inner = sub._stop_fn.__self__
    try:
        await wait_for(lambda: started == 8, timeout=3.0)
        batches = list(inner._batches.values())
        assert len(batches) == 8
        held.set()
        await sub.stop()
        assert inner._buffered_messages == 0
        assert inner._buffered_bytes == 0
        assert all(b.messages == [] for b in batches)
        assert all(
            slot is None for slot in inner._ready[: inner._ready_head]
        )
    finally:
        held.set()
        await sub.stop()

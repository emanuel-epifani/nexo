from __future__ import annotations

import asyncio

from nexo.errors import ErrorCode
from tests.utils.wait_for import wait_for

from tests.unit.stream.executor.helpers import _DISP_CHECKPOINT, _DISP_RELEASE, _FakeStreamConnection, _mock_group, _mock_page, EPOCH_2, RECEIPT_A, RECEIPT_B, RECEIPT_C, RECEIPT_D

async def test_coalesces_ready_acks_while_another_key_is_blocked():
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page(
            [(b"a", [1], RECEIPT_A), (b"b", [2], RECEIPT_B), (b"c", [3], RECEIPT_C)]
        )
    )
    held_c = asyncio.Event()

    async def callback(_d, meta):
        if meta["key"] == b"b":
            await asyncio.sleep(0)
        if meta["key"] == b"c":
            await held_c.wait()

    sub = await _mock_group(fake).subscribe(callback, concurrency=3)
    try:
        await wait_for(lambda: bool(fake.updates), timeout=3.0)
        assert [update["items"] for update in fake.updates] == [
            [
                {"receipt": RECEIPT_A, "completed": 1, "flags": _DISP_CHECKPOINT},
                {"receipt": RECEIPT_B, "completed": 1, "flags": _DISP_CHECKPOINT},
            ]
        ]
    finally:
        held_c.set()
        await sub.stop()


async def test_stale_batch_fenced_without_rejoin():
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page(
            [
                (b"a", [1, 2], RECEIPT_A),
                (b"b", [10, 11], RECEIPT_B),
            ],
            lease_ms=60,
        )
    )
    fake.fetch_queue.append(_mock_page([(b"c", [12], RECEIPT_C)], lease_ms=60))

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

    got_a: list[int] = []
    got_b: list[int] = []
    held_a = asyncio.Event()
    first_a = True

    async def callback(_d, meta=None):
        nonlocal first_a
        seq = meta["seq"]
        if meta["key"] == b"a":
            got_a.append(seq)
            if first_a:
                first_a = False
                await held_a.wait()
        else:
            got_b.append(seq)

    sub = await _mock_group(fake).subscribe(callback, callback_timeout_ms=5000)
    try:
        await wait_for(lambda: fenced_a, timeout=3.0)
        await wait_for(lambda: sorted(got_b) == [10, 11, 12], timeout=3.0)
        assert len(fake.joins) == 1
        held_a.set()
        await asyncio.sleep(0.05)
        assert got_a == [1]
    finally:
        held_a.set()
        await sub.stop()

async def test_accepts_successor_before_previous_update_response():

    fake = _FakeStreamConnection()
    fake.fetch_queue.append(_mock_page([(b"a", [1], RECEIPT_A)]))
    loop = asyncio.get_running_loop()
    fetch_gate = loop.create_future()
    reply_gate = loop.create_future()
    fetches_seen = 0

    async def fetch_handler():
        nonlocal fetches_seen
        fetches_seen += 1
        if fetches_seen == 1:
            await fetch_gate
            return _mock_page([(b"a", [2], RECEIPT_B)])
        return None

    first = True

    async def update_handler(items):
        nonlocal first
        if first:
            first = False
            assert items == [
                {"receipt": RECEIPT_A, "completed": 1, "flags": _DISP_CHECKPOINT}
            ]
            fetch_gate.set_result(None)
            await reply_gate
        return []

    fake.fetch_handler = fetch_handler
    fake.update_handler = update_handler
    got: list[int] = []

    async def callback(_d, meta=None):
        got.append(meta["seq"])

    sub = await _mock_group(fake).subscribe(callback, concurrency=2)
    try:
        await wait_for(lambda: got == [1, 2], timeout=3.0)
        assert len(fake.fetches) >= 2
        assert fake.joins == [fake.epoch]
        assert sub.error is None
        reply_gate.set_result(None)
        await wait_for(
            lambda: any(
                i["receipt"] == RECEIPT_B and i["completed"] == 1
                for u in fake.updates
                for i in u["items"]
            ),
            timeout=3.0,
        )
    finally:
        if not reply_gate.done():
            reply_gate.set_result(None)
        await sub.stop()

async def test_waits_for_uncooperative_callback_before_regranted_key():
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page([(b"a", [1], RECEIPT_A), (b"b", [10], RECEIPT_C)])
    )
    loop = asyncio.get_running_loop()
    regrant_gate = loop.create_future()
    regrant_calls = 0

    async def fetch_handler():
        nonlocal regrant_calls
        if regrant_calls == 0:
            regrant_calls = 1
            await regrant_gate
            return _mock_page([(b"a", [2], RECEIPT_B)])
        if regrant_calls == 1:
            regrant_calls = 2
            return _mock_page([(b"b", [11], RECEIPT_D)])
        return None

    fake.fetch_handler = fetch_handler
    held_a = asyncio.Event()
    cancellation_seen = asyncio.Event()
    got_a: list[int] = []
    got_b: list[int] = []
    in_flight = 0
    peak = 0
    a_in_flight = 0
    a_peak = 0
    first_a = True

    async def callback(_d, meta=None):
        nonlocal in_flight, peak, a_in_flight, a_peak, first_a
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            seq = meta["seq"]
            if meta["key"] == b"a":
                a_in_flight += 1
                a_peak = max(a_peak, a_in_flight)
                try:
                    got_a.append(seq)
                    if first_a:
                        first_a = False
                        while not held_a.is_set():
                            try:
                                await held_a.wait()
                            except asyncio.CancelledError:
                                cancellation_seen.set()
                finally:
                    a_in_flight -= 1
            else:
                got_b.append(seq)
        finally:
            in_flight -= 1

    sub = await _mock_group(fake).subscribe(
        callback, concurrency=2, callback_timeout_ms=5000
    )
    try:
        await wait_for(lambda: got_a == [1] and got_b == [10], timeout=3.0)
        regrant_gate.set_result(None)
        await wait_for(lambda: sorted(got_b) == [10, 11], timeout=3.0)
        await asyncio.sleep(0.1)
        await wait_for(lambda: cancellation_seen.is_set(), timeout=3.0)
        assert got_a == [1]
        assert sub.error is None
        held_a.set()
        await wait_for(lambda: got_a == [1, 2], timeout=3.0)
        assert a_peak == 1
        assert peak <= 2
        assert fake.joins == [fake.epoch]
        assert all(
            not (i["receipt"] == RECEIPT_A and i["completed"] > 0)
            for u in fake.updates
            for i in u["items"]
        )
        await wait_for(
            lambda: any(
                i["receipt"] == RECEIPT_B and i["completed"] == 1
                for u in fake.updates
                for i in u["items"]
            ),
            timeout=3.0,
        )
    finally:
        held_a.set()
        await sub.stop()

async def test_waits_for_uncooperative_callback_before_regranted_key_across_epoch_reset():
    from nexo.errors import FencedError

    fake = _FakeStreamConnection()
    fake.fetch_queue.append(_mock_page([(b"a", [1], RECEIPT_A)]))
    fake.next_join_epochs.extend([fake.epoch, EPOCH_2])
    phase = 0
    a_started = asyncio.Event()

    async def fetch_handler():
        nonlocal phase
        if phase == 0:
            await a_started.wait()
            phase = 1
            return FencedError("epoch is fenced")
        if phase == 1:
            phase = 2
            return _mock_page(
                [(b"a", [1], RECEIPT_B), (b"b", [10], RECEIPT_C)]
            )
        return None

    fake.fetch_handler = fetch_handler
    held_a = asyncio.Event()
    cancellation_seen = asyncio.Event()
    got_a: list[int] = []
    got_b: list[int] = []
    a_in_flight = 0
    a_peak = 0
    first_a = True

    async def callback(_d, meta=None):
        nonlocal a_in_flight, a_peak, first_a
        if meta["key"] == b"a":
            a_in_flight += 1
            a_peak = max(a_peak, a_in_flight)
            try:
                got_a.append(meta["seq"])
                if first_a:
                    first_a = False
                    a_started.set()
                    while not held_a.is_set():
                        try:
                            await held_a.wait()
                        except asyncio.CancelledError:
                            cancellation_seen.set()
            finally:
                a_in_flight -= 1
        else:
            got_b.append(meta["seq"])

    sub = await _mock_group(fake).subscribe(
        callback, concurrency=2, callback_timeout_ms=5000
    )
    try:
        await wait_for(
            lambda: fake.joins == [fake.epoch, EPOCH_2], timeout=3.0
        )
        await wait_for(lambda: got_b == [10], timeout=3.0)
        await asyncio.sleep(0.1)
        await wait_for(lambda: cancellation_seen.is_set(), timeout=3.0)
        assert got_a == [1]
        assert sub.error is None
        held_a.set()
        await wait_for(lambda: got_a == [1, 1], timeout=3.0)
        assert a_peak == 1
        assert all(
            u["epoch"] != EPOCH_2
            or all(i["receipt"] != RECEIPT_A for i in u["items"])
            for u in fake.updates
        )
    finally:
        held_a.set()
        await sub.stop()

async def test_releases_unstarted_blocked_batch_during_stop():

    fake = _FakeStreamConnection()
    fake.fetch_queue.append(_mock_page([(b"a", [1], RECEIPT_A)]))
    loop = asyncio.get_running_loop()
    regrant_gate = loop.create_future()
    regrant_sent = False

    async def fetch_handler():
        nonlocal regrant_sent
        if not regrant_sent:
            regrant_sent = True
            await regrant_gate
            return _mock_page([(b"a", [2], RECEIPT_B)])
        return None

    fake.fetch_handler = fetch_handler
    held_a = asyncio.Event()
    cancellation_seen = asyncio.Event()
    got_a: list[int] = []

    async def callback(_d, meta=None):
        if meta["key"] == b"a":
            got_a.append(meta["seq"])
            if meta["seq"] == 1:
                while not held_a.is_set():
                    try:
                        await held_a.wait()
                    except asyncio.CancelledError:
                        cancellation_seen.set()

    sub = await _mock_group(fake).subscribe(
        callback, concurrency=2, callback_timeout_ms=5000
    )
    try:
        await wait_for(lambda: got_a == [1], timeout=3.0)
        regrant_gate.set_result(None)
        await wait_for(lambda: cancellation_seen.is_set(), timeout=3.0)
        await asyncio.sleep(0.1)
        assert got_a == [1]
        await sub.stop()
        assert got_a == [1]
        held_a.set()
        await asyncio.sleep(0.1)
        assert got_a == [1]
        assert any(
            i["receipt"] == RECEIPT_B
            and i["completed"] == 0
            and (i["flags"] == _DISP_RELEASE) != 0
            for u in fake.updates
            for i in u["items"]
        )
    finally:
        held_a.set()

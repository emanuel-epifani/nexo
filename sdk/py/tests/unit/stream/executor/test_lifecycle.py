from __future__ import annotations

import asyncio

import pytest

from nexo.errors import ErrorCode
from tests.utils.limits import subscribe_stream_with_limits
from tests.utils.wait_for import wait_for

from tests.unit.stream.executor.helpers import _DISP_CHECKPOINT, _DISP_RELEASE, _FakeStreamConnection, _mock_group, _mock_page, EPOCH_2, RECEIPT_A, RECEIPT_B, RECEIPT_C

async def test_renews_held_batch_through_coalesced_updates():

    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page([(b"a", [1], RECEIPT_A)], lease_ms=90)
    )

    held = asyncio.Event()
    sub = await subscribe_stream_with_limits(
        _mock_group(fake),
        lambda _d: held.wait(), callback_timeout_ms=1000
    )
    try:
        await wait_for(
            lambda: len(
                [
                    u
                    for u in fake.updates
                    if any(
                        i["receipt"] == RECEIPT_A
                        and i["completed"] == 0
                        and i["flags"] == _DISP_CHECKPOINT
                        for i in u["items"]
                    )
                ]
            )
            >= 2,
            timeout=3.0,
        )
        held.set()
        await wait_for(
            lambda: any(
                i["receipt"] == RECEIPT_A and i["completed"] == 1 and i["flags"] == _DISP_CHECKPOINT
                for u in fake.updates
                for i in u["items"]
            ),
            timeout=3.0,
        )
    finally:
        held.set()
        await sub.stop()

async def test_rejoins_with_new_epoch_after_session_fence():
    from nexo.errors import FencedError

    fake = _FakeStreamConnection()
    fake.fetch_queue.append(
        _mock_page(
            [
                (b"a", [1, 2], RECEIPT_A),
                (b"b", [10], RECEIPT_B),
            ]
        )
    )
    fake.next_join_epochs.extend([fake.epoch, EPOCH_2])
    a_started = asyncio.Event()
    phase = 0

    async def fetch_handler():
        nonlocal phase
        if phase == 0:
            await a_started.wait()
            phase = 1
            return FencedError("epoch is fenced")
        if phase == 1:
            phase = 2
            return _mock_page([(b"a", [1, 2], RECEIPT_C)])
        return None

    fake.fetch_handler = fetch_handler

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
                a_started.set()
                await held_a.wait()
        else:
            got_b.append(seq)

    sub = await _mock_group(fake).subscribe(callback)
    try:
        await wait_for(
            lambda: fake.joins == [fake.epoch, EPOCH_2], timeout=3.0
        )
        held_a.set()
        await wait_for(lambda: len(got_a) >= 3, timeout=3.0)
        assert got_b == [10]
        await asyncio.sleep(0.05)
        assert any(
            i["receipt"] == RECEIPT_C
            for u in fake.updates
            if u["epoch"] == EPOCH_2
            for i in u["items"]
        )
        assert all(
            all(i["receipt"] == RECEIPT_C for i in u["items"])
            for u in fake.updates
            if u["epoch"] == EPOCH_2
        )
        assert got_a == [1, 1, 2]
    finally:
        held_a.set()
        await sub.stop()

async def test_stop_during_pending_fetch_leaves_without_waiting_long_poll():

    fake = _FakeStreamConnection()
    fake.fetch_queue.append(_mock_page([(b"a", [1, 2], RECEIPT_A)]))

    got: list[int] = []
    held = asyncio.Event()

    async def callback(_d, meta=None):
        got.append(meta["seq"])
        await held.wait()

    sub = await subscribe_stream_with_limits(
        _mock_group(fake),
        callback, batch_size=4, wait_ms=20000
    )
    await wait_for(lambda: got == [1], timeout=3.0)
    await wait_for(lambda: fake.pending_fetch is not None, timeout=3.0)

    loop = asyncio.get_running_loop()
    started = loop.time()
    stopping = asyncio.create_task(sub.stop())
    await asyncio.sleep(0)
    held.set()
    await stopping
    assert loop.time() - started < 5.0

    last_update = len(fake.order) - 1 - fake.order[::-1].index("update")
    leave_idx = fake.order.index("leave")
    assert -1 < last_update < leave_idx
    assert len(fake.leaves) == 1
    assert any(
        i["receipt"] == RECEIPT_A
        and i["completed"] == 1
        and i["flags"] == _DISP_RELEASE
        for u in fake.updates
        for i in u["items"]
    )
    assert got == [1]

async def test_leaves_once_on_fatal_update_outcome_with_pending_fetch():
    fake = _FakeStreamConnection()
    fake.fetch_queue.append(_mock_page([(b"a", [1], RECEIPT_A)]))

    def update_handler(items):
        return [{"receipt": f["receipt"], "code": ErrorCode.INVALID_ARGUMENT} for f in items]

    fake.update_handler = update_handler

    sub = await _mock_group(fake).subscribe(
        lambda _d: None
    )
    await wait_for(
        lambda: sub.error is not None and "rejected" in str(sub.error),
        timeout=5.0,
    )
    await wait_for(lambda: len(fake.leaves) == 1, timeout=3.0)
    with pytest.raises(Exception, match="rejected"):
        await asyncio.wait_for(sub.wait_closed(), timeout=3.0)
    with pytest.raises(Exception):
        await sub.stop()

async def test_leaves_member_whose_join_completes_during_stop():
    from nexo.errors import FencedError

    fake = _FakeStreamConnection()
    fake.fetch_queue.append(FencedError("epoch is fenced"))
    fake.next_join_epochs.extend([fake.epoch, EPOCH_2])
    loop = asyncio.get_running_loop()
    fake.join_hold = loop.create_future()
    sub = await _mock_group(fake).subscribe(lambda _d: None)
    await wait_for(
        lambda: fake.joins == [fake.epoch, EPOCH_2], timeout=3.0
    )

    stopping = asyncio.ensure_future(sub.stop())
    await asyncio.sleep(0.05)
    assert not any(c == "consumer-2" for c, _ in fake.leaves)
    fake.join_hold.set_result(None)
    await asyncio.wait_for(stopping, timeout=5.0)

    assert ("consumer-2", EPOCH_2) in fake.leaves

async def test_reports_unsettled_join_during_teardown_and_leaves_late_member():
    from nexo.errors import FencedError

    fake = _FakeStreamConnection()
    fake.fetch_queue.append(FencedError("epoch is fenced"))
    fake.next_join_epochs.extend([fake.epoch, EPOCH_2])
    loop = asyncio.get_running_loop()
    fake.join_hold = loop.create_future()
    sub = await _mock_group(fake).subscribe(lambda _d: None)
    await wait_for(
        lambda: fake.joins == [fake.epoch, EPOCH_2], timeout=3.0
    )

    with pytest.raises(Exception, match="join did not settle"):
        await sub.stop()
    await wait_for(lambda: sub.error is not None, timeout=1.0)
    fake.join_hold.set_result(None)
    await wait_for(
        lambda: ("consumer-2", EPOCH_2) in fake.leaves, timeout=3.0
    )

async def test_cleanup_storage_bounded_across_repeated_resets():
    from nexo.errors import FencedError

    fake = _FakeStreamConnection()
    epochs = [str(i + 1).zfill(32) for i in range(21)]
    fake.next_join_epochs.extend(epochs)
    resets = 0
    final_sent = False

    def fetch_handler():
        nonlocal resets, final_sent
        if resets >= 20:
            if not final_sent:
                final_sent = True
                return _mock_page([(b"a", [1], RECEIPT_C)])
            return None
        resets += 1
        return FencedError("epoch is fenced")

    fake.fetch_handler = fetch_handler

    got: list[int] = []
    sub = await _mock_group(fake).subscribe(
        lambda _d, meta=None: got.append(meta["seq"])
    )
    inner = sub._stop_fn.__self__
    try:
        await wait_for(lambda: len(fake.joins) == 21, timeout=8.0)
        await wait_for(lambda: got == [1], timeout=3.0)
        await wait_for(lambda: len(fake.leaves) == 20, timeout=3.0)
        await wait_for(
            lambda: any(
                u["epoch"] == epochs[20]
                and any(i["receipt"] == RECEIPT_C for i in u["items"])
                for u in fake.updates
            ),
            timeout=3.0,
        )
        assert all(u["epoch"] in epochs for u in fake.updates)
        assert inner._cleanup_task is None or isinstance(
            inner._cleanup_task, asyncio.Task
        )
        assert not hasattr(inner, "_cleanup_tasks")
        assert sub.error is None
    finally:
        await sub.stop()

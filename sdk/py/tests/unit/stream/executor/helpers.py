from __future__ import annotations

import asyncio
import types

from nexo import (
    NotConnectedError,
)
from nexo.errors import ErrorCode
from tests.unit.stream.helpers import _page_response
from nexo.wire import wire_codec

class _FakeStreamConnection:
    def __init__(self) -> None:
        self.is_connected = True
        self.session_id = "mock-session"
        self.joins: list[str] = []
        self.leaves: list[tuple[str, str]] = []
        self.updates: list[dict] = []
        self.fetches: list[dict] = []
        self.order: list[str] = []
        self.pending_fetch: asyncio.Future | None = None
        self.fetch_queue: list = []
        self.fetch_handler = None
        self.update_handler = None
        self.next_join_epochs: list[str] = []
        self.join_hold: asyncio.Future | None = None
        self.epoch = "e" * 32
        self.stream = types.SimpleNamespace(
            JoinGroup=self._join,
            LeaveGroup=self._leave,
            Fetch=self._fetch,
            UpdateBatches=self._update,
        )

    def track(self, subscription):
        return subscription

    async def invoke(self, method, request, *, timeout_ms=None):
        from nexo.errors import NotConnectedError

        if not self.is_connected:
            raise NotConnectedError()
        return await method(request)

    async def _join(self, request, *, timeout=None):
        self.order.append("join")
        epoch = (
            self.next_join_epochs.pop(0) if self.next_join_epochs else self.epoch
        )
        self.joins.append(epoch)
        member = f"consumer-{len(self.joins)}"
        if self.join_hold is not None and len(self.joins) > 1:
            await self.join_hold
        return wire_codec.JoinGroupResponse(
            ack_floor=0,
            epoch=bytes.fromhex(epoch),
            consumer_id=member,
        )

    async def _leave(self, request, *, timeout=None):
        from nexo.errors import NotMemberError

        self.order.append("leave")
        identity = request.identity
        self.leaves.append((identity.consumer_id, identity.epoch.hex()))
        pending = self.pending_fetch
        if pending is not None and not pending.done():
            self.pending_fetch = None
            pending.set_exception(NotMemberError("member left"))
        return wire_codec.LeaveGroupResponse()

    async def _fetch(self, request, *, timeout=None):
        self.order.append("fetch")
        limits = request.limits
        self.fetches.append(
            {
                "max_messages": limits.max_messages,
                "max_key_messages": limits.max_key_messages,
                "max_key_batches": limits.max_key_batches,
                "max_bytes": limits.max_bytes,
                "wait_ms": request.wait_ms,
            }
        )
        nxt = (
            self.fetch_queue.pop(0)
            if self.fetch_queue
            else self.fetch_handler() if self.fetch_handler is not None else None
        )
        if asyncio.isfuture(nxt) or asyncio.iscoroutine(nxt):
            nxt = await nxt
        if isinstance(nxt, BaseException):
            raise nxt
        if nxt is not None:
            return nxt
        loop = asyncio.get_running_loop()
        self.pending_fetch = loop.create_future()
        return await self.pending_fetch

    async def _update(self, request, *, timeout=None):
        from nexo.errors import ErrorCode

        self.order.append("update")
        identity = request.identity
        items = [
            {
                "receipt": u.receipt.hex(),
                "completed": u.completed,
                "flags": u.disposition,
            }
            for u in request.updates
        ]
        self.updates.append(
            {"consumer": identity.consumer_id, "epoch": identity.epoch.hex(), "items": items}
        )
        failures = []
        if self.update_handler is not None:
            failures = self.update_handler(items)
            if asyncio.isfuture(failures) or asyncio.iscoroutine(failures):
                failures = await failures
        return wire_codec.UpdateBatchesResponse(
            failures=[
                wire_codec.UpdateFailure(
                    receipt=bytes.fromhex(f["receipt"]),
                    code=wire_codec.UPDATE_FAILURE_CODE_FENCED
                    if f["code"] == ErrorCode.FENCED
                    else wire_codec.UPDATE_FAILURE_CODE_UNSPECIFIED,
                )
                for f in failures
            ]
        )

def _mock_page(batches, lease_ms=30000):
    return _page_response(batches, lease_ms)

_DISP_CHECKPOINT = wire_codec.BATCH_DISPOSITION_CHECKPOINT
_DISP_RETRY = wire_codec.BATCH_DISPOSITION_RETRY
_DISP_RELEASE = wire_codec.BATCH_DISPOSITION_RELEASE

RECEIPT_A = "a" * 32
RECEIPT_B = "b" * 32
RECEIPT_C = "c" * 32
RECEIPT_D = "d" * 32
EPOCH_2 = "2" * 32

def _mock_group(conn):
    from nexo.brokers.stream import NexoStreamGroup
    from nexo.utils.logger import Logger

    return NexoStreamGroup(conn, "s", "g", Logger(level="OFF"))

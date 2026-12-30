"""TCP transport + session lifecycle over the custom framed protocol.

One socket carries every operation: requests are pipelined and matched to
responses by correlation id, pubsub deliveries arrive as PUSH frames on the
same stream. SessionHello (the first request) binds the client-chosen
session_id to the socket — its closure tears down every session-scoped
binding server-side, so reconnect re-binds the same id and brokers restore
their state via 'on_reconnect'."""

from __future__ import annotations

import asyncio
import json
import re
import socket
import uuid
from typing import Any, Awaitable, Callable, Optional, TypeVar

from .config import NexoConnectionConfig
from .errors import (
    ConnectionClosedError,
    NexoError,
    NotConnectedError,
    ProtocolError,
    RequestTimeoutError,
    server_error,
)
from .data import decode_data
from .subscription import Subscription
from .utils.logger import Logger
from .wire import wire_codec as _wc
from .wire.wire_codec import Cursor, Writer

ResT = TypeVar("ResT")

PROTOCOL_VERSION = _wc.PROTOCOL_VERSION
PUSHES_PER_TURN = 1024


def _nexo_to_legacy_code(code: int) -> int:
    return {
        int(_wc.NEXO_ERROR_CODE_INTERNAL): 0x00,
        int(_wc.NEXO_ERROR_CODE_INVALID_ARGUMENT): 0x01,
        int(_wc.NEXO_ERROR_CODE_RESOURCE_NOT_FOUND): 0x02,
        int(_wc.NEXO_ERROR_CODE_RESOURCE_CONFIG_CONFLICT): 0x03,
        int(_wc.NEXO_ERROR_CODE_NOT_AUTHORIZED): 0x04,
        int(_wc.NEXO_ERROR_CODE_FENCED): 0x05,
        int(_wc.NEXO_ERROR_CODE_NOT_MEMBER): 0x06,
        int(_wc.NEXO_ERROR_CODE_STORAGE_ERROR): 0x08,
        int(_wc.NEXO_ERROR_CODE_NO_SESSION): 0x0A,
    }.get(int(code), 0x09)


def _decode_error(c: Cursor) -> NexoError:
    detail = _wc.decode_error_detail(c)
    details = json.loads(detail.details.decode("utf-8")) if detail.details else None
    return server_error(_nexo_to_legacy_code(detail.code), detail.message, details=details)


def _frame(frame_type: int, correlation_id: int, meta: int, body: bytes) -> bytes:
    w = Writer()
    _wc.encode_frame_header(
        w,
        _wc.FrameHeader(
            version=PROTOCOL_VERSION,
            frame_type=_wc.FrameType(frame_type),
            meta=meta,
            correlation_id=correlation_id,
            payload_len=len(body),
        ),
    )
    return w.finish() + body


# Stub method tables: method name → op name. The op id goes in
# the frame meta byte; bodies are encoded with the generated codec, whose
# request type name is the op name plus a Request suffix (stream_publish
# maps onto StreamServicePublishRequest).
_STORE_METHODS = {
    "MapSet": "map_set",
    "MapGet": "map_get",
    "MapDelete": "map_delete",
    "MapIncrement": "map_increment",
    "MapClearAll": "map_clear_all",
    "MapClearPrefix": "map_clear_prefix",
}
_QUEUE_METHODS = {
    "CreateQueue": "create_queue",
    "Push": "push",
    "Consume": "consume",
    "Ack": "ack",
    "Nack": "nack",
    "RenewLeases": "renew_leases",
    "StopWaiting": "stop_waiting",
    "QueueExists": "queue_exists",
    "DescribeQueue": "describe_queue",
    "DeleteQueue": "delete_queue",
    "PeekDlq": "peek_dlq",
    "MoveToQueue": "move_to_queue",
    "DeleteDlq": "delete_dlq",
    "PurgeDlq": "purge_dlq",
}
_PUBSUB_METHODS = {
    "Publish": "publish",
    "Subscribe": "subscribe",
    "Unsubscribe": "unsubscribe",
}
_STREAM_METHODS = {
    "CreateStream": "create_stream",
    "Publish": "stream_publish",
    "Fetch": "fetch",
    "JoinGroup": "join_group",
    "UpdateBatch": "update_batch",
    "UpdateBatches": "update_batches",
    "Seek": "seek",
    "StreamExists": "stream_exists",
    "DescribeStream": "describe_stream",
    "DeleteStream": "delete_stream",
    "LeaveGroup": "leave_group",
    "PeekDls": "peek_dls",
    "MoveToStream": "move_to_stream",
    "DeleteDls": "delete_dls",
    "PurgeDls": "purge_dls",
}

def _request_encoder(request: Any) -> Callable[[Writer, Any], None]:
    name = type(request).__name__  # e.g. MapSetRequest
    snake = re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()
    return getattr(_wc, f"encode_{snake}")


class _UnaryStub:
    """Unary-stub surface: `stub.Method(request, timeout=...)` returns
    an awaitable resolving to the typed wire response."""

    def __init__(self, session: "NexoSession", methods: dict[str, str]) -> None:
        self._session = session
        self._methods = methods

    def __getattr__(self, name: str) -> Callable[..., Awaitable[Any]]:
        op = self._methods[name]

        def call(request: Any, timeout: Optional[float] = None) -> Awaitable[Any]:
            return self._session._rpc(op, request, timeout)

        return call


class NexoSession:
    def __init__(self, config: NexoConnectionConfig, logger: Logger) -> None:
        self._config = config
        self._logger = logger
        self.is_connected = False
        self.session_id = str(uuid.uuid4())
        self.on_push: Optional[Callable[[str, Any, Optional[str]], None]] = None
        self.on_reconnect: Optional[Callable[[], Awaitable[None] | None]] = None
        self._subscriptions: set[Subscription[Any]] = set()
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._pump_task: Optional[asyncio.Task] = None
        self._pending: dict[int, asyncio.Future] = {}
        self._next_id = 1
        self._should_reconnect = True
        self._reconnecting = False

        self._store = _UnaryStub(self, _STORE_METHODS)
        self._queue = _UnaryStub(self, _QUEUE_METHODS)
        self._pubsub = _UnaryStub(self, _PUBSUB_METHODS)
        self._stream = _UnaryStub(self, _STREAM_METHODS)

    @property
    def store(self) -> _UnaryStub:
        return self._store

    @property
    def queue(self) -> _UnaryStub:
        return self._queue

    @property
    def pubsub(self) -> _UnaryStub:
        return self._pubsub

    @property
    def stream(self) -> _UnaryStub:
        return self._stream

    async def connect(self) -> None:
        self._should_reconnect = True
        await self._open_socket()

    async def _open_socket(self) -> None:
        reader, writer = await asyncio.open_connection(self._config.host, self._config.port)
        if not self._should_reconnect:
            writer.close()
            raise NotConnectedError()
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._reader, self._writer = reader, writer
        self._pump_task = asyncio.create_task(self._pump(reader))
        # SessionHello must be the first frame: binds session_id and attaches
        # this socket's pubsub push queue.
        await self._rpc(
            "session_hello",
            _wc.SessionHello(session_id=self.session_id),
            self._config.request_timeout_ms / 1000.0,
        )
        self.is_connected = True

    async def _pump(self, reader: asyncio.StreamReader) -> None:
        pushes = 0
        try:
            while True:
                header = await reader.readexactly(_wc.FRAME_HEADER_SIZE)
                h = _wc.decode_frame_header(Cursor(header))
                if h.version != PROTOCOL_VERSION:
                    raise ProtocolError(f"Unsupported protocol version 0x{h.version:02x}")
                body = await reader.readexactly(h.payload_len)
                if h.frame_type == _wc.FRAME_TYPE_PUSH_PUBSUB:
                    push = _wc.decode_pub_sub_message(Cursor(body))
                    if self.on_push is not None:
                        self.on_push(push.topic, decode_data(push.payload), push.replay_pattern)
                    pushes += 1
                    if pushes % PUSHES_PER_TURN == 0:
                        # Frames already received are read without suspending:
                        # let the callbacks run before their queue fills up.
                        await asyncio.sleep(0)
                    continue
                if h.frame_type != _wc.FRAME_TYPE_RESPONSE:
                    raise ProtocolError(f"Unknown frame type 0x{int(h.frame_type):02x}")
                future = self._pending.pop(h.correlation_id, None)
                if future is not None and not future.done():
                    future.set_result((h.meta, body))
        except Exception as error:
            if self.is_connected:
                self._logger.warn("Connection lost", error)
        finally:
            was_connected = self.is_connected
            self.is_connected = False
            self._writer = None
            self._fail_all(ConnectionClosedError())
            if was_connected and self._should_reconnect and not self._reconnecting:
                self._reconnecting = True
                asyncio.create_task(self._reconnect_loop())

    async def _reconnect_loop(self) -> None:
        self._logger.warn("Connection closed. Reconnecting.")
        try:
            while self._should_reconnect and not self.is_connected:
                await asyncio.sleep(self._config.reconnect_delay_ms / 1000.0)
                if not self._should_reconnect:
                    break
                try:
                    await self._open_socket()
                    if self.on_reconnect is not None:
                        result = self.on_reconnect()
                        if asyncio.iscoroutine(result):
                            await result
                except Exception:
                    pass
        finally:
            self._reconnecting = False

    def drop_connection(self) -> None:
        """Close the socket to simulate transport loss: the server tears
        down every session-scoped binding and the SDK reconnects,
        exercising the same restore path as a real crash. Used by the
        reconnection test suites."""
        if self._writer is not None:
            self._writer.close()

    def _fail_all(self, error: Exception) -> None:
        pending = list(self._pending.values())
        self._pending.clear()
        for future in pending:
            if not future.done():
                future.set_exception(error)

    async def _rpc(
        self,
        op: str,
        request: Any,
        timeout: Optional[float],
    ) -> Any:
        writer = self._writer
        if writer is None:
            raise NotConnectedError()
        w = Writer()
        _request_encoder(request)(w, request)
        body = w.finish()
        correlation_id = self._next_id & 0xFFFFFFFF
        self._next_id += 1
        future: asyncio.Future = asyncio.get_event_loop().create_future()
        self._pending[correlation_id] = future
        try:
            writer.write(_frame(_wc.FRAME_TYPE_REQUEST, correlation_id, _wc.OP_IDS[op], body))
            await writer.drain()
            meta, body = await asyncio.wait_for(asyncio.shield(future), timeout)
        except asyncio.TimeoutError:
            self._pending.pop(correlation_id, None)
            future.cancel()
            raise RequestTimeoutError(int((timeout or 0) * 1000))
        except asyncio.CancelledError:
            self._pending.pop(correlation_id, None)
            future.cancel()
            raise
        except (ConnectionError, BrokenPipeError) as error:
            self._pending.pop(correlation_id, None)
            future.cancel()
            raise ConnectionClosedError() from error

        cursor = Cursor(body)
        if meta == _wc.META_ERROR:
            raise _decode_error(cursor)
        return _wc.RES_DECODERS[op](cursor)

    async def invoke(
        self,
        method: Callable[..., Awaitable[ResT]],
        request: Any,
        *,
        timeout_ms: Optional[int] = None,
    ) -> ResT:
        """Invoke a unary stub method, mapping broker/transport errors onto
        the SDK's public exception hierarchy."""
        if not self.is_connected:
            raise NotConnectedError()
        timeout = (timeout_ms if timeout_ms is not None else self._config.request_timeout_ms) / 1000.0
        return await method(request, timeout=timeout)

    def invoke_fire_and_forget(self, method: Any, request: Any) -> None:
        if not self.is_connected:
            return
        call = method(request, timeout=self._config.request_timeout_ms / 1000.0)

        async def run() -> None:
            try:
                await call
            except ConnectionClosedError:
                pass
            except Exception as error:
                self._logger.error("fire-and-forget call failed", error)

        asyncio.create_task(run())

    def disconnect(self) -> None:
        self._should_reconnect = False
        self.is_connected = False
        if self._pump_task is not None:
            self._pump_task.cancel()
            self._pump_task = None
        if self._writer is not None:
            self._writer.close()
            self._writer = None
        self._fail_all(ConnectionClosedError())
        for subscription in self._subscriptions:
            self._stop_tracked(subscription)

    def track(self, subscription: Subscription[Any]) -> Subscription[Any]:
        """Tie a subscription to this session: an explicit disconnect stops it."""
        self._subscriptions.add(subscription)
        subscription.completion.add_done_callback(
            lambda _: self._subscriptions.discard(subscription)
        )
        if not self._should_reconnect:
            self._stop_tracked(subscription)
        return subscription

    def _stop_tracked(self, subscription: Subscription[Any]) -> None:
        async def stop() -> None:
            try:
                await subscription.stop()
            except Exception as error:
                self._logger.warn("Subscription did not stop cleanly", error)

        subscription.completion.get_loop().create_task(stop())

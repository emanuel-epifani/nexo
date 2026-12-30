from __future__ import annotations

from typing import Any, Generic, Literal
from ...config import DEFAULT_CONFIG
from ...session import NexoSession
from ...subscription import Subscription
from ...utils.logger import Logger
from .types import StreamHandler, T
from .commands import StreamCommands
from .subscription import StreamSubscription
from .dls import NexoStreamDLS
from .limits import STREAM_MAX_FETCH_BATCH_SIZE, STREAM_MAX_KEY_BATCH_SIZE


class NexoStreamGroup(Generic[T]):
    def __init__(
        self,
        conn: NexoSession,
        stream_name: str,
        name: str,
        logger: Logger,
    ) -> None:
        if not name:
            raise ValueError("Consumer group is required")
        self._conn = conn
        self._stream_name = stream_name
        self.name = name
        self._logger = logger
        self._dls = NexoStreamDLS(conn, stream_name, name)

    @property
    def dls(self) -> NexoStreamDLS:
        return self._dls

    async def subscribe(
        self,
        callback: StreamHandler[T],
        *,
        batch_size: int = DEFAULT_CONFIG.stream.batch_size,
        key_batch_size: int = DEFAULT_CONFIG.stream.key_batch_size,
        wait_ms: int = DEFAULT_CONFIG.stream.wait_ms,
        concurrency: int = DEFAULT_CONFIG.stream.concurrency,
        stop_timeout_ms: int = DEFAULT_CONFIG.stream.stop_timeout_ms,
        callback_timeout_ms: int = DEFAULT_CONFIG.stream.callback_timeout_ms,
        max_buffered_messages: int | None = None,
        max_buffered_bytes: int = DEFAULT_CONFIG.stream.max_buffered_bytes,
    ) -> Subscription[T]:
        resolved_buffered_messages = (
            2 * batch_size if max_buffered_messages is None else max_buffered_messages
        )

        def _positive_timer(value: Any) -> bool:
            return (
                isinstance(value, int)
                and not isinstance(value, bool)
                and 1 <= value <= 0x7FFFFFFF
            )

        if (
            not isinstance(batch_size, int)
            or isinstance(batch_size, bool)
            or batch_size < 1
            or batch_size > STREAM_MAX_FETCH_BATCH_SIZE
        ):
            raise ValueError(
                "batch_size must be an integer between 1 and "
                f"{STREAM_MAX_FETCH_BATCH_SIZE}"
            )
        if (
            not isinstance(key_batch_size, int)
            or isinstance(key_batch_size, bool)
            or key_batch_size < 1
            or key_batch_size > STREAM_MAX_KEY_BATCH_SIZE
        ):
            raise ValueError(
                "key_batch_size must be an integer between 1 and "
                f"{STREAM_MAX_KEY_BATCH_SIZE}"
            )
        if not _positive_timer(wait_ms):
            raise ValueError("wait_ms must be a positive integer")
        if (
            not isinstance(concurrency, int)
            or isinstance(concurrency, bool)
            or concurrency < 1
            or concurrency > STREAM_MAX_FETCH_BATCH_SIZE
        ):
            raise ValueError(
                "concurrency must be an integer between 1 and "
                f"{STREAM_MAX_FETCH_BATCH_SIZE}"
            )
        if not _positive_timer(stop_timeout_ms):
            raise ValueError("stop_timeout_ms must be a positive integer")
        if not _positive_timer(callback_timeout_ms):
            raise ValueError("callback_timeout_ms must be a positive integer")
        if (
            not isinstance(resolved_buffered_messages, int)
            or isinstance(resolved_buffered_messages, bool)
            or resolved_buffered_messages < 1
            or resolved_buffered_messages > 2 * STREAM_MAX_FETCH_BATCH_SIZE
        ):
            raise ValueError(
                "max_buffered_messages must be an integer between 1 and "
                f"{2 * STREAM_MAX_FETCH_BATCH_SIZE}"
            )
        if (
            not isinstance(max_buffered_bytes, int)
            or isinstance(max_buffered_bytes, bool)
            or max_buffered_bytes < 60
            or max_buffered_bytes > 0xFFFFFFFF
        ):
            raise ValueError(
                "max_buffered_bytes must be an integer between 60 and 4294967295"
            )

        consumer = StreamSubscription[T](
            self._conn,
            self._stream_name,
            self.name,
            self._logger,
            callback,
            batch_size,
            key_batch_size,
            wait_ms,
            concurrency,
            stop_timeout_ms,
            callback_timeout_ms,
            resolved_buffered_messages,
            max_buffered_bytes,
        )
        await consumer.start()
        return self._conn.track(
            Subscription(
                stop_fn=consumer.stop,
                active_fn=lambda: consumer._active,
                completion=consumer.completion,
                error_fn=lambda: consumer._fatal_error,
            )
        )

    async def seek(self, target: Literal["beginning", "end"]) -> None:
        if target not in ("beginning", "end"):
            raise ValueError(f"Invalid seek target: {target!r}")
        await StreamCommands.seek(
            self._conn,
            self._stream_name,
            self.name,
            target,
        )

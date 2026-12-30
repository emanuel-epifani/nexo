from __future__ import annotations

from typing import Generic, Literal
from ...config import DEFAULT_CONFIG
from ...session import NexoSession
from ...subscription import Subscription
from ...utils.logger import Logger
from .types import StreamHandler, T
from .commands import StreamCommands
from .subscription import StreamConsumerLimits, StreamSubscription
from .dls import NexoStreamDLS
from .limits import STREAM_MAX_FETCH_BATCH_SIZE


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
        concurrency: int = DEFAULT_CONFIG.stream.concurrency,
    ) -> Subscription[T]:
        """Run `callback` for each event, up to `concurrency` at a time."""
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
        # One batch at work and the next one ready, each large enough to keep
        # every callback busy.
        batch_size = max(DEFAULT_CONFIG.stream.min_batch_size, concurrency)
        return await self._consume(
            callback,
            StreamConsumerLimits(
                concurrency=concurrency,
                batch_size=batch_size,
                max_buffered_messages=2 * batch_size,
            ),
        )

    async def _consume(
        self,
        callback: StreamHandler[T],
        limits: StreamConsumerLimits,
    ) -> Subscription[T]:
        """Apart from `concurrency`, the limits are ours to choose: only tests
        set them."""
        consumer = StreamSubscription[T](
            self._conn,
            self._stream_name,
            self.name,
            self._logger,
            callback,
            limits,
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

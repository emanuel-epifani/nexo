from __future__ import annotations

from typing import Any, Callable

from nexo.brokers.queue import NexoQueue, _ConsumerLimits
from nexo.brokers.stream import NexoStreamGroup
from nexo.brokers.stream.subscription import StreamConsumerLimits


async def subscribe_queue_with_limits(
    queue: NexoQueue, callback: Callable[..., Any], **limits: int
):
    """Subscribe with limits that the public API does not expose."""
    return await queue._consume(callback, _ConsumerLimits(**limits))


async def subscribe_stream_with_limits(
    group: NexoStreamGroup, callback: Callable[..., Any], **limits: int
):
    """Subscribe with limits that the public API does not expose."""
    if "batch_size" in limits:
        limits.setdefault("max_buffered_messages", 2 * limits["batch_size"])
    return await group._consume(callback, StreamConsumerLimits(**limits))

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Generic
from ...session import NexoSession
from ...utils.logger import Logger
from .. import ProvisionResult
from .types import StreamDefinition, StreamPublishItem, T
from .commands import StreamCommands
from .group import NexoStreamGroup
from .limits import STREAM_MAX_PUBLISH_BATCH


class NexoStream(Generic[T]):
    def __init__(self, conn: NexoSession, name: str, logger: Logger) -> None:
        self._conn = conn
        self.name = name
        self._logger = logger

    async def publish(
        self,
        data: T,
        *,
        key: str | bytes | None = None,
    ) -> int:
        return await StreamCommands.publish(
            self._conn,
            self.name,
            data,
            key=key,
        )

    async def publish_batch(
        self,
        items: Sequence[StreamPublishItem[T] | Mapping[str, Any]],
    ) -> list[int]:
        if not items:
            return []
        if len(items) > STREAM_MAX_PUBLISH_BATCH:
            raise ValueError(
                f"Publish batch too large: {len(items)} items "
                f"(max: {STREAM_MAX_PUBLISH_BATCH})"
            )
        normalized: list[StreamPublishItem[Any]] = []
        for item in items:
            if isinstance(item, StreamPublishItem):
                normalized_item = item
            elif isinstance(item, Mapping):
                if "options" in item:
                    raise TypeError("Stream batch options must be direct item fields")
                if "data" not in item:
                    raise ValueError("Stream batch item requires data")
                normalized_item = StreamPublishItem(
                    data=item["data"],
                    key=item.get("key"),
                )
            else:
                raise TypeError("Stream batch items must be StreamPublishItem or mapping")
            if normalized_item.key is not None and not isinstance(
                normalized_item.key,
                (str, bytes),
            ):
                raise TypeError("Stream key must be str, bytes, or None")
            normalized.append(normalized_item)
        return await StreamCommands.publish_batch(self._conn, self.name, normalized)

    def group(self, name: str) -> NexoStreamGroup[T]:
        return NexoStreamGroup(self._conn, self.name, name, self._logger)


class NexoStreamFacade:
    def __init__(self, conn: NexoSession, logger: Logger) -> None:
        self._conn = conn
        self._logger = logger

    async def create(
        self,
        name: str,
        *,
        max_age_ms: int | None = None,
        max_bytes: int | None = None,
    ) -> ProvisionResult[StreamDefinition]:
        return await StreamCommands.create(
            self._conn,
            name,
            max_age_ms=max_age_ms,
            max_bytes=max_bytes,
        )

    async def describe(self, name: str) -> StreamDefinition:
        return await StreamCommands.describe(self._conn, name)

    async def get(self, name: str) -> NexoStream[Any]:
        await self.describe(name)
        return NexoStream(self._conn, name, self._logger)

    async def exists(self, name: str) -> bool:
        return await StreamCommands.exists(self._conn, name)

    async def delete(self, name: str) -> None:
        await StreamCommands.delete(self._conn, name)

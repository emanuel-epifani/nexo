from __future__ import annotations

from typing import Any, Optional, TypeVar

from ..data import decode_data, encode_data
from ..session import NexoSession
from ..wire import wire_codec

T = TypeVar("T")


class NexoMap:
    def __init__(self, session: NexoSession) -> None:
        self._session = session

    async def set(
        self,
        key: str,
        value: Any,
        *,
        ttl: Optional[int] = None,
    ) -> None:
        request = wire_codec.MapSetRequest(
            key=key,
            value=encode_data(value),
        )
        if ttl is not None:
            request.ttl_seconds = ttl
        await self._session.invoke(self._session.store.MapSet, request)

    async def get(self, key: str) -> T | None:
        response = await self._session.invoke(
            self._session.store.MapGet,
            wire_codec.MapGetRequest(key=key),
        )
        if response.value is None:
            return None
        return decode_data(response.value)

    async def delete(self, key: str) -> None:
        await self._session.invoke(
            self._session.store.MapDelete,
            wire_codec.MapDeleteRequest(key=key),
        )

    async def incr(self, key: str, delta: int = 1) -> int:
        response = await self._session.invoke(
            self._session.store.MapIncrement,
            wire_codec.MapIncrementRequest(key=key, delta=delta),
        )
        return int(response.value)

    async def clear_all(self) -> int:
        response = await self._session.invoke(
            self._session.store.MapClearAll,
            wire_codec.MapClearAllRequest(),
        )
        return int(response.deleted)

    async def clear_with_prefix(self, prefix: str) -> int:
        response = await self._session.invoke(
            self._session.store.MapClearPrefix,
            wire_codec.MapClearPrefixRequest(prefix=prefix),
        )
        return int(response.deleted)


class NexoStore:
    def __init__(self, session: NexoSession) -> None:
        self.map = NexoMap(session)

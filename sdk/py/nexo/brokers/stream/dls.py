from __future__ import annotations

from ...session import NexoSession
from .types import DLSEntry
from .commands import StreamCommands


class NexoStreamDLS:
    def __init__(
        self,
        conn: NexoSession,
        stream_name: str,
        group_name: str,
    ) -> None:
        self._conn = conn
        self._stream_name = stream_name
        self._group_name = group_name

    async def peek(
        self,
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> list[DLSEntry]:
        return await StreamCommands.peek_dls(
            self._conn,
            self._stream_name,
            self._group_name,
            limit,
            offset,
        )

    async def replay(self, seq: int) -> None:
        await StreamCommands.move_to_stream(
            self._conn,
            self._stream_name,
            self._group_name,
            seq,
        )

    async def delete(self, seq: int) -> None:
        await StreamCommands.delete_dls(
            self._conn,
            self._stream_name,
            self._group_name,
            seq,
        )

    async def purge(self) -> int:
        return await StreamCommands.purge_dls(
            self._conn,
            self._stream_name,
            self._group_name,
        )

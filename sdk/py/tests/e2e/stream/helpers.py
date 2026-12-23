from __future__ import annotations

from nexo import NexoClient

async def create_stream(nexo: NexoClient, name: str, **retention):
    await nexo.stream.create(name, **retention)
    return await nexo.stream.get(name)

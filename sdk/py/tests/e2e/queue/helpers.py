from __future__ import annotations

from nexo import NexoClient

async def create_queue(nexo: NexoClient, name: str, **options):
    await nexo.queue.create(name, **options)
    return await nexo.queue.get(name)

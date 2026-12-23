from __future__ import annotations

import uuid

from nexo import (
    NexoClient,
)
from tests.e2e.stream.helpers import create_stream

# @scenario stream_peek_dls_empty
async def test_peek_dls_empty_returns_empty(nexo: NexoClient):
    name = f"stream-dls-empty-{uuid.uuid4()}"
    group = "g-dls-empty"
    stream = await create_stream(nexo, name)
    sub = await stream.group(group).subscribe(lambda _: None)
    await sub.stop()
    dls = stream.group(group).dls
    entries = await dls.peek(limit=10, offset=0)
    assert entries == []
    assert callable(dls.replay)
    assert callable(dls.delete)
    await nexo.stream.delete(name)

# @scenario stream_purge_dls_empty
async def test_purge_dls_empty_returns_zero(nexo: NexoClient):
    name = f"stream-dls-purge-empty-{uuid.uuid4()}"
    group = "g-dls-purge"
    stream = await create_stream(nexo, name)
    sub = await stream.group(group).subscribe(lambda _: None)
    await sub.stop()
    count = await stream.group(group).dls.purge()
    assert count == 0
    await nexo.stream.delete(name)

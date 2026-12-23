from __future__ import annotations

import asyncio
import uuid

import pytest

from nexo import NexoClient
from nexo.errors import InvalidArgumentError

# @scenario store_ttl_expiration
async def test_ttl_expiration(nexo: NexoClient):
    key = f"ttl:{uuid.uuid4()}"
    await nexo.store.map.set(key, "temp", ttl=1)

    assert await nexo.store.map.get(key) == "temp"

    await asyncio.sleep(1.2)

    assert await nexo.store.map.get(key) is None

# @scenario store_ttl_zero_rejected
async def test_ttl_zero_is_error(nexo: NexoClient):
    key = f"ttl0:{uuid.uuid4()}"
    with pytest.raises(Exception):
        await nexo.store.map.set(key, "val", ttl=0)
    assert await nexo.store.map.get(key) is None

# @scenario store_no_ttl_persistent
async def test_no_ttl_is_persistent(nexo: NexoClient):
    key = f"persist:{uuid.uuid4()}"
    await nexo.store.map.set(key, "forever")

    await asyncio.sleep(0.2)
    assert await nexo.store.map.get(key) == "forever"

# @scenario store_invalid_ttl_preserves_value
async def test_invalid_ttl_preserves_value(nexo: NexoClient):
    key = f"ttlinv:{uuid.uuid4()}"
    await nexo.store.map.set(key, "original")
    with pytest.raises(InvalidArgumentError):
        await nexo.store.map.set(key, "replacement", ttl=0)
    assert await nexo.store.map.get(key) == "original"
    await nexo.store.map.delete(key)

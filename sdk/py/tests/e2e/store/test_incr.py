from __future__ import annotations

import uuid

import pytest

from nexo import NexoClient
from tests.utils.wait_for import wait_for

# @scenario store_incr_new_key
async def test_incr_new_key_from_zero(nexo: NexoClient):
    key = f"incr:new:{uuid.uuid4()}"
    result = await nexo.store.map.incr(key)
    assert result == 1
    await nexo.store.map.delete(key)

# @scenario store_incr_existing
async def test_incr_existing_integer(nexo: NexoClient):
    key = f"incr:existing:{uuid.uuid4()}"
    await nexo.store.map.set(key, 10)
    result = await nexo.store.map.incr(key, 5)
    assert result == 15
    await nexo.store.map.delete(key)

# @scenario store_incr_negative
async def test_incr_negative_delta(nexo: NexoClient):
    key = f"incr:neg:{uuid.uuid4()}"
    await nexo.store.map.set(key, 10)
    result = await nexo.store.map.incr(key, -3)
    assert result == 7
    await nexo.store.map.delete(key)

# @scenario store_incr_non_integer
async def test_incr_non_integer_errors(nexo: NexoClient):
    key = f"incr:str:{uuid.uuid4()}"
    await nexo.store.map.set(key, "hello")
    with pytest.raises(Exception):
        await nexo.store.map.incr(key, 1)
    await nexo.store.map.delete(key)

# @scenario store_incr_preserves_ttl
async def test_incr_preserves_ttl(nexo: NexoClient):
    key = f"incr:ttl:{uuid.uuid4()}"
    await nexo.store.map.set(key, 5, ttl=1)
    await nexo.store.map.incr(key, 1)
    # Incr must not clear the TTL: still present right away, gone after expiry
    assert await nexo.store.map.get(key) == 6
    async def gone():
        assert await nexo.store.map.get(key) is None

    await wait_for(gone, timeout=3.0)

# @scenario store_incr_negative_new
async def test_incr_negative_on_new_key(nexo: NexoClient):
    key = f"incr:negnew:{uuid.uuid4()}"
    result = await nexo.store.map.incr(key, -5)
    assert result == -5
    await nexo.store.map.delete(key)

# @scenario store_incr_get_returns_int
async def test_incr_get_returns_int(nexo: NexoClient):
    key = f"incr:gettype:{uuid.uuid4()}"
    await nexo.store.map.incr(key, 42)
    result = await nexo.store.map.get(key)
    assert result == 42
    assert isinstance(result, int)
    await nexo.store.map.delete(key)


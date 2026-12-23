from __future__ import annotations

import uuid

from nexo import NexoClient

# @scenario store_basic_crud
async def test_basic_crud(nexo: NexoClient):
    key = f"crud:{uuid.uuid4()}"
    value = "persistent_value"

    await nexo.store.map.set(key, value)
    result = await nexo.store.map.get(key)
    assert result == value

    await nexo.store.map.delete(key)
    assert await nexo.store.map.get(key) is None

# @scenario store_get_nonexistent
async def test_get_nonexistent_returns_none(nexo: NexoClient):
    key = f"missing:{uuid.uuid4()}"
    assert await nexo.store.map.get(key) is None

# @scenario store_del_nonexistent
async def test_del_nonexistent_is_idempotent(nexo: NexoClient):
    key = f"del-missing:{uuid.uuid4()}"
    await nexo.store.map.delete(key)
    assert await nexo.store.map.get(key) is None

# @scenario store_overwrite
async def test_overwrite_existing_key(nexo: NexoClient):
    key = f"overwrite:{uuid.uuid4()}"
    await nexo.store.map.set(key, "first")
    assert await nexo.store.map.get(key) == "first"

    await nexo.store.map.set(key, "second")
    assert await nexo.store.map.get(key) == "second"

    await nexo.store.map.delete(key)

# @scenario store_large_value
async def test_large_value_1mb(nexo: NexoClient):
    key = f"large:{uuid.uuid4()}"
    large_value = "x" * (1024 * 1024)
    await nexo.store.map.set(key, large_value)
    result = await nexo.store.map.get(key)
    assert result == large_value
    await nexo.store.map.delete(key)


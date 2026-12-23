from __future__ import annotations

import uuid

import pytest

from nexo import (
    NexoClient,
    NotConnectedError,
    ProvisionOutcome,
    ResourceConfigurationConflictError,
    ResourceNotFoundError,
)
from tests.e2e.stream.helpers import create_stream

# @scenario stream_exists
async def test_exists_true_after_create_false_before(nexo: NexoClient):
    name = f"stream-exists-{uuid.uuid4()}"
    assert await nexo.stream.exists(name) is False
    await nexo.stream.create(name)
    assert await nexo.stream.exists(name) is True
    await nexo.stream.delete(name)
    assert await nexo.stream.exists(name) is False

# @scenario stream_create_idempotent
async def test_create_idempotent(nexo: NexoClient):
    name = f"stream-idempotent-{uuid.uuid4()}"
    created = await nexo.stream.create(
        name,
        max_age_ms=1234,
        max_bytes=5678,
    )
    unchanged = await nexo.stream.create(
        name,
        max_age_ms=1234,
        max_bytes=5678,
    )

    assert created.status is ProvisionOutcome.CREATED
    assert unchanged.status is ProvisionOutcome.UNCHANGED
    assert unchanged.definition == created.definition
    assert await nexo.stream.describe(name) == created.definition
    await nexo.stream.delete(name)

# @scenario stream_config_conflict_typed
async def test_create_config_conflict_is_typed(nexo: NexoClient):
    name = f"stream-conflict-{uuid.uuid4()}"
    await nexo.stream.create(name, max_age_ms=1000)

    with pytest.raises(ResourceConfigurationConflictError) as caught:
        await nexo.stream.create(name, max_age_ms=1001)

    assert caught.value.details["resourceKind"] == "stream"
    assert caught.value.details["resourceName"] == name
    assert caught.value.details["differences"] == [
        {"path": "config.retention.maxAgeMs", "requested": 1001, "actual": 1000}
    ]
    await nexo.stream.delete(name)

# @scenario stream_invalid_name
async def test_reject_invalid_stream_name(nexo: NexoClient):
    with pytest.raises(Exception, match="Invalid stream name"):
        await nexo.stream.create("../outside")

# @scenario stream_get_missing
async def test_get_nonexistent_stream_fails(nexo: NexoClient):
    name = f"stream-get-missing-{uuid.uuid4()}"
    with pytest.raises(ResourceNotFoundError):
        await nexo.stream.get(name)

# @scenario stream_exists_transport_error
async def test_exists_propagates_connection_error():
    disconnected = NexoClient()
    try:
        with pytest.raises(NotConnectedError):
            await disconnected.stream.exists("stream-disconnected")
    finally:
        disconnected.disconnect()

# @scenario stream_ops_after_delete_fail
async def test_operations_after_delete_fail(nexo: NexoClient):
    name = f"stream-del-ops-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)
    await nexo.stream.delete(name)
    with pytest.raises(Exception):
        await stream.publish({"x": 1})
    with pytest.raises(Exception):
        await stream.group("g-del").subscribe(lambda _: None)

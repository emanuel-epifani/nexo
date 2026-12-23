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
from tests.e2e.queue.helpers import create_queue

# @scenario queue_exists
async def test_exists_true_after_create_false_before(nexo: NexoClient):
    q_name = f"queue-exists-{uuid.uuid4()}"
    assert await nexo.queue.exists(q_name) is False
    await nexo.queue.create(q_name)
    assert await nexo.queue.exists(q_name) is True
    await nexo.queue.delete(q_name)
    assert await nexo.queue.exists(q_name) is False

# @scenario queue_create_idempotent
async def test_create_idempotent(nexo: NexoClient):
    q_name = f"queue-idempotent-{uuid.uuid4()}"
    created = await nexo.queue.create(
        q_name,
        visibility_timeout_ms=1234,
        max_deliveries=7,
    )
    unchanged = await nexo.queue.create(
        q_name,
        visibility_timeout_ms=1234,
        max_deliveries=7,
    )

    assert created.status is ProvisionOutcome.CREATED
    assert unchanged.status is ProvisionOutcome.UNCHANGED
    assert unchanged.definition == created.definition
    assert await nexo.queue.describe(q_name) == created.definition
    await nexo.queue.delete(q_name)

# @scenario queue_config_conflict_typed
async def test_create_config_conflict_is_typed(nexo: NexoClient):
    q_name = f"queue-conflict-{uuid.uuid4()}"
    await nexo.queue.create(q_name, max_deliveries=2)

    with pytest.raises(ResourceConfigurationConflictError) as caught:
        await nexo.queue.create(q_name, max_deliveries=3)

    assert caught.value.details["resourceKind"] == "queue"
    assert caught.value.details["resourceName"] == q_name
    assert caught.value.details["differences"] == [
        {"path": "config.maxDeliveries", "requested": 3, "actual": 2}
    ]
    await nexo.queue.delete(q_name)

# @scenario queue_get_missing
async def test_get_nonexistent_queue_fails(nexo: NexoClient):
    q_name = f"queue-get-missing-{uuid.uuid4()}"
    with pytest.raises(ResourceNotFoundError):
        await nexo.queue.get(q_name)

# @scenario queue_exists_transport_error
async def test_exists_propagates_connection_error():
    disconnected = NexoClient()
    try:
        with pytest.raises(NotConnectedError):
            await disconnected.queue.exists("queue-disconnected")
    finally:
        disconnected.disconnect()

# @scenario queue_push_deleted_fails
async def test_push_deleted_queue_fails(nexo: NexoClient):
    q_name = f"queue-push-deleted-{uuid.uuid4()}"
    q = await create_queue(nexo, q_name)
    await nexo.queue.delete(q_name)
    with pytest.raises(Exception):
        await q.push("data")


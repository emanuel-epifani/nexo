from __future__ import annotations

import asyncio
import signal
import uuid

import pytest

from nexo import NexoClient
from nexo.errors import ConnectionClosedError, RequestTimeoutError
from nexo.wire import wire_codec

# @scenario conn_reject_pending_on_disconnect
async def test_reject_pending_requests_on_disconnect():
    client = await NexoClient.connect()
    q_name = f"disconnect-pending-{uuid.uuid4()}"
    await client.queue.create(q_name)

    conn = client._conn

    async def consume():
        await conn.invoke(
            conn.queue.Consume,
            wire_codec.ConsumeRequest(queue=q_name, batch_size=1, wait_ms=5000),
            timeout_ms=10000,
        )

    consume_task = asyncio.create_task(consume())

    await asyncio.sleep(0.1)

    client.disconnect()

    with pytest.raises(ConnectionClosedError):
        await consume_task

# @scenario conn_signal_listeners
async def test_signal_listeners_registered_and_removed():
    # Python signal handlers are process-global, so we verify
    # that disconnect restores the default handler.
    client = await NexoClient.connect()

    # Client should have replaced SIGINT with a custom handler
    current = signal.getsignal(signal.SIGINT)
    assert current is not signal.SIG_DFL

    client.disconnect()

    # After disconnect, default handler should be restored
    assert signal.getsignal(signal.SIGINT) is signal.SIG_DFL
    assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL

# @scenario conn_multiple_clients_listeners
async def test_multiple_clients_independent_listeners():
    client_a = await NexoClient.connect()
    client_b = await NexoClient.connect()

    # Both connected
    assert client_a._conn.is_connected
    assert client_b._conn.is_connected

    client_a.disconnect()
    assert client_a._conn.is_connected is False
    assert client_b._conn.is_connected  # B still connected

    client_b.disconnect()
    assert client_b._conn.is_connected is False

# @scenario conn_request_timeout
async def test_request_timeout():
    client = await NexoClient.connect()
    q_name = f"timeout-{uuid.uuid4()}"
    await client.queue.create(q_name)

    conn = client._conn
    with pytest.raises(RequestTimeoutError):
        await conn.invoke(
            conn.queue.Consume,
            wire_codec.ConsumeRequest(queue=q_name, batch_size=1, wait_ms=500),
            timeout_ms=50,
        )

    # The session must survive a timed-out request
    assert await client.queue.exists(q_name)
    await client.queue.delete(q_name)
    client.disconnect()

# @scenario conn_fire_and_forget_disconnected
async def test_fire_and_forget_when_disconnected():
    client = await NexoClient.connect()
    conn = client._conn
    client.disconnect()

    calls = 0

    def spy(request, *, timeout=None):
        nonlocal calls
        calls += 1

    conn.invoke_fire_and_forget(spy, wire_codec.ConsumeRequest(queue="q", batch_size=1, wait_ms=0))
    assert calls == 0

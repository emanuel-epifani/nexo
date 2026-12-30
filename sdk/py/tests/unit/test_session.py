from __future__ import annotations

import asyncio

import pytest

from nexo.config import DEFAULT_CONFIG, NexoConnectionConfig
from nexo.errors import NotConnectedError
from nexo.session import NexoSession
from nexo.subscription import Subscription
from nexo.utils.logger import Logger
from nexo.wire import wire_codec


class _SilentWriter:
    def write(self, _: bytes) -> None: ...

    async def drain(self) -> None: ...


async def test_cancelled_request_keeps_asyncio_semantics():
    session = NexoSession(DEFAULT_CONFIG.connection, Logger(level="OFF"))
    session.is_connected = True
    session._writer = _SilentWriter()
    request = wire_codec.SubscribeRequest(session_id="s", topic="t")

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(
            session.invoke(session.pubsub.Subscribe, request), timeout=0.05
        )

    assert not session._pending


async def test_disconnect_while_opening_closes_socket(monkeypatch):
    client_closed = asyncio.Event()

    async def accept(reader, writer):
        await reader.read()
        client_closed.set()
        writer.close()

    server = await asyncio.start_server(accept, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    session = NexoSession(
        NexoConnectionConfig(host="127.0.0.1", port=port), Logger(level="OFF")
    )
    open_connection = asyncio.open_connection

    async def disconnect_once_open(*args):
        streams = await open_connection(*args)
        session.disconnect()
        return streams

    monkeypatch.setattr(asyncio, "open_connection", disconnect_once_open)

    with pytest.raises(NotConnectedError):
        await session.connect()
    await asyncio.wait_for(client_closed.wait(), timeout=2)
    server.close()


async def test_subscription_registered_after_disconnect_is_stopped():
    session = NexoSession(DEFAULT_CONFIG.connection, Logger(level="OFF"))
    session.disconnect()
    completion = asyncio.get_running_loop().create_future()

    async def stop() -> None:
        completion.set_result(None)

    subscription = session.track(
        Subscription(stop, lambda: True, completion, lambda: None)
    )

    await asyncio.wait_for(subscription.wait_closed(), timeout=2)
    assert not subscription.active

from __future__ import annotations

import asyncio
import types

from nexo.wire import wire_codec

class _FakePubSubConnection:
    def __init__(self) -> None:
        self.is_connected = True
        self.session_id = "mock-session"
        self.on_push = None
        self.on_reconnect = None
        self.unsub_sent = asyncio.Event()
        self.pubsub = types.SimpleNamespace(
            Subscribe=self._subscribe,
            Unsubscribe=self._unsubscribe,
        )

    async def invoke(self, method, request, *, timeout_ms=None):
        return await method(request)

    async def _subscribe(self, request, *, timeout=None):
        return wire_codec.SubscribeResponse()

    async def _unsubscribe(self, request, *, timeout=None):
        self.unsub_sent.set()
        return wire_codec.UnsubscribeResponse()

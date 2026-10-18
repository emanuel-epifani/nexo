import json
import os

import nats
from nats.js.api import StorageType, StreamConfig


def create_nats_system():
    return _NatsSystem()


class _NatsSystem:
    name = "jetstream"

    async def setup(self) -> None:
        self.nc = await nats.connect(os.environ.get("NATS_URL", "127.0.0.1:4222"))
        self.js = self.nc.jetstream()
        try:
            await self.js.add_stream(
                StreamConfig(name="BENCH", subjects=["bench"], storage=StorageType.FILE)
            )
        except Exception:
            pass

    async def push(self, i: int) -> None:
        # js.publish resolves on PubAck = the server stored the message.
        await self.js.publish(
            "bench", json.dumps({"orderId": i, "amount": 99.99}).encode()
        )

    async def teardown(self) -> None:
        await self.nc.drain()

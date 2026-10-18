import os

from nexo.client import NexoClient


def create_nexo_system():
    return _NexoSystem()


class _NexoSystem:
    name = "nexo"

    async def setup(self) -> None:
        self.client = await NexoClient.connect(
            host=os.environ.get("NEXO_HOST", "127.0.0.1"),
            port=int(os.environ.get("NEXO_PORT", "7654")),
        )
        await self.client.stream.create("bench-stream")
        self.stream = await self.client.stream.get("bench-stream")

    async def push(self, i: int) -> None:
        await self.stream.publish({"orderId": i, "amount": 99.99})

    async def teardown(self) -> None:
        self.client.disconnect()

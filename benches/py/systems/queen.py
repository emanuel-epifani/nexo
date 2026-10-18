import os
import time

import aiohttp

PARTITION = "p0"


def create_queen_system():
    return _QueenSystem()


class _QueenSystem:
    name = "queen(http)"

    async def setup(self) -> None:
        # Fresh queue per run: push cost on Queen grows with queue depth.
        self.queue = f"bench-{int(time.time() * 1000)}"
        base = os.environ.get("QUEEN_URL", "http://127.0.0.1:6632")
        connector = aiohttp.TCPConnector(limit=200, keepalive_timeout=60)
        self.http = aiohttp.ClientSession(base, connector=connector)
        try:
            async with self.http.post("/api/v1/configure", json={"queue": self.queue}) as res:
                res.raise_for_status()
        except Exception:
            pass

    async def push(self, i: int) -> None:
        # transactionId is Queen's idempotency key: unique per message,
        # otherwise the push is treated as a retry and dropped.
        async with self.http.post(
            "/api/v1/push",
            json={
                "items": [{
                    "queue": self.queue,
                    "partition": PARTITION,
                    "transactionId": f"bench-{i}",
                    "payload": {"orderId": i, "amount": 99.99},
                }]
            },
        ) as res:
            res.raise_for_status()

    async def teardown(self) -> None:
        await self.http.close()

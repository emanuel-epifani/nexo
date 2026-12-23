from __future__ import annotations

import asyncio

import pytest

from nexo import NexoPubSub

from nexo.utils.logger import Logger
from tests.utils.wait_for import wait_for
from tests.unit.pubsub.helpers import _FakePubSubConnection

@pytest.mark.asyncio

@pytest.mark.parametrize("wildcard", ["#", "+/value", "routing/+", "routing/#"])
async def test_wildcard_remove_and_readd(wildcard: str):
    conn = _FakePubSubConnection()
    broker = NexoPubSub(conn, Logger(level="OFF"))

    exact_received: list = []
    wild_received: list = []
    wild_topics: list = []

    sub_exact = await broker.topic("routing/value").subscribe(exact_received.append)
    sub_wild = None
    sub_wild2 = None
    try:
        broker._enqueue("routing/value", 1)
        await wait_for(lambda: exact_received == [1])
        assert wild_received == []

        def wild_handler(data, meta):
            wild_received.append(data)
            wild_topics.append(meta["topic"])

        sub_wild = await broker.pattern(wildcard).subscribe(wild_handler)
        broker._enqueue("routing/value", 2)
        await wait_for(lambda: wild_received == [2])

        await sub_wild.stop()
        broker._enqueue("routing/value", 3)
        await wait_for(lambda: exact_received == [1, 2, 3])
        await asyncio.sleep(0.05)
        assert wild_received == [2]

        sub_wild2 = await broker.pattern(wildcard).subscribe(wild_handler)
        broker._enqueue("routing/value", 4)
        await wait_for(lambda: wild_received == [2, 4])

        assert exact_received == [1, 2, 3, 4]
        assert wild_received == [2, 4]
        assert wild_topics == ["routing/value", "routing/value"]
    finally:
        await sub_exact.stop()
        if sub_wild is not None:
            await sub_wild.stop()
        if sub_wild2 is not None:
            await sub_wild2.stop()

from __future__ import annotations

import uuid

from nexo import (
    NexoClient,
)
from tests.utils.wait_for import wait_for
from tests.e2e.stream.helpers import create_stream

# @scenario stream_independent_groups
async def test_independent_consumer_groups(nexo: NexoClient):
    name = f"stream-groups-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    client_a = await NexoClient.connect()
    client_b = await NexoClient.connect()

    try:
        recv_a: list = []
        recv_b: list = []

        sub_a = await (await client_a.stream.get(name)).group("group_A").subscribe(lambda d: recv_a.append(d))
        sub_b = await (await client_b.stream.get(name)).group("group_B").subscribe(lambda d: recv_b.append(d))

        await stream.publish({"msg": "hello"})

        await wait_for(lambda: len(recv_a) == 1 and len(recv_b) == 1)

        await sub_a.stop()
        await sub_b.stop()
    finally:
        client_a.disconnect()
        client_b.disconnect()

# @scenario stream_same_group_distribution
async def test_same_group_no_duplicates(nexo: NexoClient):
    name = f"parallel-consumers-{uuid.uuid4()}"
    group = "parallel_group"
    stream = await create_stream(nexo, name)

    client_a = await NexoClient.connect()
    client_b = await NexoClient.connect()

    try:
        received_a: set[int] = set()
        received_b: set[int] = set()

        def cb_a(d):
            if d["id"] in received_a:
                raise Exception(f"Duplicate in A: {d['id']}")
            received_a.add(d["id"])

        def cb_b(d):
            if d["id"] in received_b:
                raise Exception(f"Duplicate in B: {d['id']}")
            received_b.add(d["id"])

        sub_a = await (await client_a.stream.get(name)).group(group).subscribe(cb_a)
        sub_b = await (await client_b.stream.get(name)).group(group).subscribe(cb_b)

        for i in range(100):
            await stream.publish({"id": i})

        await wait_for(lambda: len(received_a) + len(received_b) == 100, timeout=10.0)

        overlap = received_a & received_b
        assert len(overlap) == 0

        await sub_a.stop()
        await sub_b.stop()
    finally:
        client_a.disconnect()
        client_b.disconnect()

# @scenario stream_history_sync
async def test_history_sync_new_group_from_beginning(nexo: NexoClient):
    name = f"stream-history-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    for i in range(5):
        await stream.publish({"i": i})

    received: list = []
    sub = await stream.group("history-group").subscribe(lambda d: received.append(d))

    await wait_for(lambda: len(received) == 5)
    assert received[0]["i"] == 0
    assert received[4]["i"] == 4

    await sub.stop()

# @scenario stream_resubscribe_after_stop
async def test_resubscribe_same_group_after_stop(nexo: NexoClient):
    name = f"stream-resub-{uuid.uuid4()}"
    group = "g-resub"
    stream = await create_stream(nexo, name)

    recv1: list = []
    sub1 = await stream.group(group).subscribe(lambda d: recv1.append(d))
    await stream.publish({"i": 1})
    await stream.publish({"i": 2})
    await wait_for(lambda: len(recv1) == 2)
    await sub1.stop()

    await stream.publish({"i": 3})

    recv2: list = []
    sub2 = await stream.group(group).subscribe(lambda d: recv2.append(d))
    await wait_for(lambda: len(recv2) == 1)
    assert recv2[0]["i"] == 3
    await sub2.stop()

    await nexo.stream.delete(name)

# @scenario stream_multi_groups_simultaneous
async def test_multiple_groups_simultaneous_delivery(nexo: NexoClient):
    name = f"stream-multi-groups-{uuid.uuid4()}"
    stream = await create_stream(nexo, name)

    client_a = await NexoClient.connect()
    client_b = await NexoClient.connect()
    try:
        recv_a: list = []
        recv_b: list = []
        recv_c: list = []

        sub_a = await (await client_a.stream.get(name)).group("multi-a").subscribe(lambda d: recv_a.append(d))
        sub_b = await (await client_b.stream.get(name)).group("multi-b").subscribe(lambda d: recv_b.append(d))
        sub_c = await stream.group("multi-c").subscribe(lambda d: recv_c.append(d))

        for i in range(5):
            await stream.publish({"i": i})

        await wait_for(lambda: len(recv_a) == 5 and len(recv_b) == 5 and len(recv_c) == 5)

        await sub_a.stop()
        await sub_b.stop()
        await sub_c.stop()
    finally:
        client_a.disconnect()
        client_b.disconnect()

    await nexo.stream.delete(name)


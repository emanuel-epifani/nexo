"""Same measurement shape as benches/src/runner.ts: warmup, sequential
ops with p50/p99, then 50 concurrent workers on the same op."""

import asyncio
import sys
import time

from systems.nats import create_nats_system
from systems.nexo import create_nexo_system
from systems.queen import create_queen_system

WARMUP = 2_000
SEQ_OPS = 10_000
CONC_OPS = 30_000
WORKERS = 50

SYSTEMS = {
    "nexo": create_nexo_system,
    "queen": create_queen_system,
    "nats": create_nats_system,
}


def pct(sorted_lat, q):
    return sorted_lat[min(len(sorted_lat) - 1, int(len(sorted_lat) * q))]


async def bench_seq(sys_obj):
    lat = []
    t0 = time.perf_counter()
    for i in range(SEQ_OPS):
        s = time.perf_counter()
        await sys_obj.push(i)
        lat.append((time.perf_counter() - s) * 1000)
    dt = time.perf_counter() - t0
    lat.sort()
    return f"{SEQ_OPS / dt:>8,.0f} ops/s  p50 {pct(lat, 0.5):.2f}ms  p99 {pct(lat, 0.99):.2f}ms"


async def bench_conc(sys_obj):
    per = CONC_OPS // WORKERS

    async def worker(w):
        for i in range(per):
            await sys_obj.push(w * per + i)

    t0 = time.perf_counter()
    await asyncio.gather(*(worker(w) for w in range(WORKERS)))
    dt = time.perf_counter() - t0
    return f"{per * WORKERS / dt:>8,.0f} ops/s  ({WORKERS} workers)"


async def main():
    for name in sys.argv[1:]:
        sys_obj = SYSTEMS.get(name)
        if sys_obj is None:
            print(f"unknown system: {name} (choices: {', '.join(SYSTEMS)})")
            sys.exit(1)
        sys_obj = sys_obj()
        await sys_obj.setup()
        for i in range(WARMUP):
            await sys_obj.push(i)
        seq = await bench_seq(sys_obj)
        conc = await bench_conc(sys_obj)
        await sys_obj.teardown()
        print(f"{sys_obj.name:<14}  seq {seq}   conc {conc}")


if __name__ == "__main__":
    asyncio.run(main())

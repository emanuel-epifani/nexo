# benches/ — cross-system comparison

Measures the one operation all three systems share: **appending one ~60B
message to a durable stream/queue and awaiting the server-side ack**
(single message per call — no batching, so it isolates per-call cost).

| System | Path measured | Durability |
|---|---|---|
| nexo | `stream.publish` → framed TCP op → SQLite WAL | default durable |
| Queen MQ | `POST /api/v1/push` → HTTP/1.1 JSON → embedded raft commit | default |
| NATS JetStream | `js.publish` → NATS protocol → file store | File storage, PubAck |

Identical for all: same payload shape (`{"orderId": i, "amount": 99.99}`),
same concurrency (sequential leg + 50 workers), same client→server hop
(clients on host, all servers behind published Docker ports).

This answers "where does nexo sit vs competitors", not the before/after
of the transport refactor — that comparison lives in
`sdk/ts/tests/brokers/test-stress.test.ts` / `sdk/py/tests/brokers/test_stress.py`
docstrings.

## Run

```bash
docker compose -f benches/docker-compose.yml up -d   # start all three
docker compose -f benches/docker-compose.yml build   # rebuilds nexo after changes

cd benches && npm install                            # TS runner
npx tsx src/runner.ts nexo queen nats                # pick any subset

cd benches/py && uv sync                             # Python runner
uv run python runner.py nexo queen nats
```

## Measured (Apple Silicon, all servers in Docker on the same host)

```
TS runner   nexo         seq 5.9k ops/s (p50 0.15ms)   conc 13.8k
            jetstream    seq 6.1k        (p50 0.16ms)   conc 47.2k
            queen(http)  seq 2.1k        (p50 0.47ms)   conc 16.5k

Py runner   nexo         seq 5.6k ops/s (p50 0.17ms)   conc 44.7k
            jetstream    seq 4.2k        (p50 0.23ms)   conc 59.0k
            queen(http)  seq 2.3k        (p50 0.40ms)   conc 20.3k
```

Reading: sequential latency is identical for nexo and JetStream. These
numbers predate the current framed-TCP transport with generated
positional codec — reruns label the system as `nexo`.

## Caveats

- Semantics differ slightly: Queen dedupes on `transactionId` (a unique key
  per message is sent to keep pushes real writes), JetStream acks on store,
  nexo on append to the stream log.
- Queen's per-push cost includes a raft commit through its HTTP JSON API —
  that is its real architecture, not a handicap we introduced.
- Queen is measured on a fresh queue per run — push cost grows with queue
  depth.
- Default configs everywhere; tuning knobs (fsync policies, batch sizes)
  are documented in each adapter file if a fairer variant is needed.

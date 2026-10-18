# NEXO - AI Engineering Guide

Project overview: see [README.md](./README.md) and [docs/guide/introduction.md](./docs/guide/introduction.md).

## Repo Map

```
protocol.json                  # wire contract — single file, single source of truth (version, enums, types, ops)
scripts/gen-wire.mjs           # codegen: protocol.json → gen/wire_codec.{rs,ts,py} (+ --check)
src/
  main.rs, lib.rs              # entrypoint, NexoEngine (holds 4 managers)
  config.rs                    # config types
  gen/wire_codec.rs            # AUTO-GENERATED: PayloadWriter/Cursor + message types + encode/decode — do not edit
  durable/                     # shared SQLite writer engine (queue + stream)
    engine.rs                  # Domain trait + writer thread (drain, tx, savepoints, effects)
    storage.rs                 # Store + Spec: WAL db lifecycle, lock file, fail-closed layout
    handle.rs                  # EngineHandle/PendingReply: async submit side for managers
    types.rs                   # CmdError, Admission, Stats, shared SQL helpers
  brokers/<broker>/            # store, queue, pub-sub, stream
    manager.rs                 # public API, returns neutral types (snapshot.rs)
    worker.rs                  # queue/stream: Domain impl for the durable engine
    domain/persistence.rs      # durable I/O (PubSub retained)
    domain/storage.rs          # queue/stream: schema + Spec + recovery over durable::Store
    domain/recipes.rs          # queue/stream: transactions over the engine's savepoints
  transport/tcp/               # custom framed transport: 11B header + positional bodies
    codec.rs                   # frame encode/decode (version, type, meta, correlation id, len)
    dispatch.rs                # op id → generated decoder → manager calls → response encode
    session.rs                 # per-connection session binding + global id registry
    connection.rs              # per-socket loop: pipelining, inline/spawned ops, push fanout
tests/                         # Rust integration tests, one file per broker
sdk/ts/src/                    # TypeScript SDK
  session.ts                   # TCP transport: socket, frame codec, pipelined rpc, push routing
  data.ts                      # client-side payload encoding (raw/string/json/int prefix)
  gen/wire_codec.ts            # AUTO-GENERATED: Writer/Cursor + message types + encode/decode — do not edit
sdk/py/nexo/                   # Python SDK package (typed, py.typed)
  session.py                   # TCP transport: asyncio streams, frame codec, pipelined rpc
  data.py                      # client-side payload encoding
  gen/wire_codec.py            # AUTO-GENERATED: Writer/Cursor + message types + encode/decode — do not edit
sdk/codec-fixtures.json        # AUTO-GENERATED canonical wire bytes per type — do not edit
sdk/integration-test-matrix.md # source of truth: test scenario IDs + TS/Python test names
tests/stress_tests.rs          # in-process manager performance tests (no TCP or SDK)
sdk/ts/tests/brokers/test-stress.test.ts # SDK end-to-end performance against local binary
sdk/py/tests/brokers/test_stress.py     # Python equivalent
docs/guide/                    # functional docs
```


**Dependency rule**: `manager.rs` must NOT import from `transport/` or any adapter layer. Adapters depend on the manager, never the reverse.

## Transport: framed TCP + positional codec

**Wire frame** (11-byte header):
`[Version:1][FrameType:1][Meta:1][CorrelationID:4 BE][PayloadLen:4 BE]` followed by a positional binary body. `FrameType`: `1` REQUEST, `2` RESPONSE, `3` PUSH_PUBSUB (`PubSubMessage` body, CorrelationID 0). `Meta` carries the op id on requests, `0` ok / `1` error on responses (error bodies are `ErrorDetail`), unused on pushes. `Version` mismatches are rejected on both ends.

**Request flow**: `SDK stub → session.invoke → frame (op id in meta) → generated decoder → dispatch match on Op enum → manager.<op>() → generated encoder → socket`. Op ids and request→response type pairs come from `protocol.json` `ops` — `OP_IDS`/`REQ_DECODERS`/`RES_DECODERS` tables are generated, never hand-maintained. Requests pipeline freely — responses match by correlation id, unordered.

**Session**: the socket IS the session. `SessionHello` must be the first request: it binds the client-chosen `session_id` to the connection (globally unique via `SessionRegistry`) and attaches the pubsub push channel. Session-scoped ops (pubsub subscribe/unsubscribe, stream join/leave/fetch/updates) must carry that same id or fail `NO_SESSION`. Socket close → pubsub + stream teardown + id release.

**Ordering**: cheap/ordering-sensitive ops run inline on the reader loop in arrival order (store ops, queue `exists`, pubsub publish/subscribe/unsubscribe — a spawned PUB could otherwise overtake a SUB written in the same TCP batch). Expensive ops (queue consume/push, stream fetch/updates) are spawned as tasks.

**Error transport**: failed ops carry `ErrorDetail` (NexoErrorCode + message + optional JSON details) in the response body with `Meta=1`; SDKs map the code onto the public error classes.

**Serialization**: positional fields in schema order — u8/bool 1B, u16 2B, u32 4B, u64/i64 8B big-endian, uuid 16B raw, string/bytes as u32 length + raw, `T?` as presence byte + value, `T[]` as u32 count + items. Arbitrary user payloads are `bytes` fields; the legacy one-byte data-type prefix (`0x00` raw, `0x01` string, `0x02` JSON, `0x03` int) is applied by `data.ts`/`data.py` before the payload enters the wire. Server stores the prefixed bytes verbatim — `map.incr` decodes the `0x03` prefix internally and returns `i64`.

**Spec conventions**: `protocol.json` holds `version`, `enums` (SCREAMING members → Rust/TS enums + Py IntEnum, first member = default), `types` (`name`→`field: type`; `T?` optional, `T[]` repeated, `uuid`, primitives, other type names), and `ops` (`name`→`id`/`req`/`res`). No unknown-field tolerance: any layout break must bump `version`. Any contract change edits `protocol.json`, then `node scripts/gen-wire.mjs` regenerates all three languages plus `sdk/codec-fixtures.json` (canonical wire bytes per type — exercised by `tests/codec_fixtures.rs`, `tests/codec-fixtures.test.ts`, `tests/test_codec_fixtures.py`) — commit spec + generated files together. `node scripts/gen-wire.mjs --check` verifies sync (used in release script and CI). The Writer/Cursor primitive runtimes are embedded in the generator as `WIRE_RS`/`WIRE_TS`/`WIRE_PY` templates and emitted verbatim at the top of each `wire_codec` file — there are no hand-written wire files; primitive semantics are edited in the generator templates, which `--check` also covers.

## Cross-Cutting Rules

- **Alignment**: any new feature/behavior change must be verified across `src/`, `sdk/ts/`, `sdk/py/`, `docs/`. State if one area is not impacted.
- **Test parity**: any new feature/behavior change requires updates in `tests/`, `sdk/ts/tests/`, `sdk/py/tests/`. `sdk/integration-test-matrix.md` is the source of truth. Every feature should have:
  - **Rust unit test** if the logic is algorithmically complex or CPU-intensive
  - **Integration tests** (Rust + all SDKs) covering happy path, edge cases, and error paths
- **Regression**: any bug fix must include a regression test in the affected broker/SDK, as a mod/describe block inside that broker's own test file — never as a standalone ad-hoc test file.
- **No leftover dev artifacts**: temporary files used during development (repro scripts, ad-hoc test files, debug harnesses, scratch configs) must be removed before committing, or folded into the proper permanent location. This applies to generated/committed files too — e.g. generated codecs and `sdk/codec-fixtures.json` must be regenerated in the same commit that changes `protocol.json`, never left stale.
- **Performance**: compare always before/after of test-stress.test.ts, test_stress.py, tests/stress_tests.rs (keep aligned benchmarks on docstring)
- **Algorithm**: only O(1) / O(log n) is acceptable. Never implement O(n)+ solutions — go back to redesign and pick better data structures.
- **Refactors**: prefer clean and robust refactors over backward compatibility while the project is pre-production. Hard breaking changes are acceptable; removed features must leave no residual references or compatibility layers.
- **Comments**: minimal and high-value only. Write "why", not "what" — if the code already says it, don't repeat it. No stale references to past refactors or old structures.

## Commit Conventions

Follow [Conventional Commits](https://www.conventionalcommits.org/) — see [docs/commit-conventions.md](./docs/commit-conventions.md) for the full legend.

**One commit per feature/refactor.** Cross-scope changes (broker + SDKs + tests + docs) go in a single commit. Use `git commit --amend` to keep squashing until the change is complete.

## Commands

```bash
cargo test --test queue_tests          # single suite (also: store_/pubsub_/stream_tests)
cargo test --release --test stress_tests stream::bench_stream_ -- --test-threads=1 --nocapture
cd sdk/ts && npm test                  # TS SDK (vitest)
cd sdk/ts && npm run build             # clean TypeScript package build
cd sdk/py && pytest                    # Python SDK (pytest)
cd sdk/py && mypy nexo                 # type checks
cd sdk/py && uv build                  # Python sdist + wheel
node scripts/gen-wire.mjs              # regenerate wire codecs for all languages
node scripts/gen-wire.mjs --check      # verify generated codecs are in sync
```

Release: `node scripts/release.js` → bumps version, runs checks, tags. Push `v*` tag → CI builds Docker, npm, PyPI, docs.

**SDK integration test safety:** `sdk/ts/tests/global-setup.ts` and `sdk/py/tests/conftest.py` fail fast if port 7654 is already bound (they never kill a foreign listener) and run the server against an isolated temporary persistence directory (queues/streams/pubsub under an `mkdtemp` dir), never the repository's `data/`.


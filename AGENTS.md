# NEXO — Agent Guide

Project overview: see [README.md](./README.md) and [docs/guide/introduction.md](./docs/guide/introduction.md).

Nexo is a single-binary, four-broker message server (store / pub-sub / queue / stream) behind one framed TCP socket, with TS + Python SDKs generated from one wire contract.

**Design intent**: single-node by choice — Nexo trades horizontal scale for developer experience (four brokers, one Docker container). Throughput is the #1 priority: maximize ops/sec, even at the expense of latency.

## Repo map

```
protocol.json             # wire contract — single source of truth (version, enums, types, ops)
scripts/gen-wire.mjs      # codegen: protocol.json → wire_codec.{rs,ts,py} + codec-fixtures.json (--check verifies sync)
src/
  main.rs                 # TCP listener (default 127.0.0.1:7654, env-driven via .env)
  lib.rs                  # NexoEngine: holds the 4 broker managers
  config.rs               # env config (dotenv), per-broker sub-configs
  brokers/mod.rs          # neutral types: BrokerError(+Kind), ProvisionOutcome/Result, name validation
  brokers/durable/        # shared SQLite writer engine: Store+Spec, writer thread, Domain trait, submit handle, shards
  brokers/<broker>/       # store | pub-sub | queue | stream — shape varies, see table below
  transport/tcp/          # codec.rs (frame) · session.rs (conn↔session_id) · dispatch.rs (op→manager) · connection.rs (loop, fanout)
  wire/wire_codec.rs      # GENERATED — never edit
test-matrix.md            # scenario catalog — single source of truth for test parity (SDK E2E + Rust)
scripts/check-test-parity.mjs  # matrix ↔ implementation parity gate
tests/                    # Rust integration: <broker>_tests/main.rs + per-behavior modules, connection_tests/ (transport), stress_tests/ per broker, common/ helpers
sdk/ts/src/               # client.ts · session.ts (socket+rpc) · brokers/*.ts (stream/ is a package: types, commands, decoder, subscription, dls, group, stream) · data.ts · errors.ts
sdk/py/nexo/              # same shape: client.py · session.py · brokers/*.py (stream/ package mirrors TS) · data.py · errors.py
sdk/{ts,py}/tests/        # e2e/ (vs real server spawned on :7654 by global-setup.ts / conftest.py) · unit/ (fakes, no server) · stress/
sdk/codec-fixtures.json   # GENERATED canonical wire bytes — never edit
benches/                  # nexo vs NATS vs Queen (docker-compose) — see benches/README.md
docs/                     # VitePress user docs (guide/, reference/)
```

### Per-broker shape

| broker | state | durable engine |
|---|---|---|
| store | in-memory map | — |
| pub-sub | in-memory radix tree | retained msgs only (redb via domain/persistence.rs) |
| queue | manager.rs (routes each queue to its shard) + worker.rs (Domain impl) | shared `brokers/durable/` + domain/: schema+recovery in storage.rs, tx in recipes.rs |
| stream | manager.rs (routes each stream to its shard; fetch/ack on the caller's task) + worker.rs (Domain impl, commits) | shared `brokers/durable/` + domain/: event log in block.rs · log.rs (cache, reader connection) · storage.rs; consumer state in delivery/ (in memory, no I/O) · group.rs · progress.rs (its rows) |

**Dependency rule**: `manager.rs` never imports from `transport/` or any adapter — managers return `Result<_, BrokerError>` and neutral types; adapters depend on managers, never the reverse.

## How the pieces fit

- **Op lifecycle**: `protocol.json` ops → generated decoders → `dispatch.rs` match → `manager.<op>()` → generated encoder → socket. Requests pipeline freely; responses match by correlation id, unordered.
- **Session**: the socket IS the session. `SessionHello` must be the first request (binds a globally-unique `session_id`, attaches the pubsub push channel). Session-scoped ops require that id or fail `NO_SESSION`. Socket close → pubsub + stream teardown + id release.
- **Inline vs spawned**: cheap/ordering-sensitive ops run inline on the reader loop (`is_inline()` in dispatch.rs) — pubsub MUST stay inline or a spawned PUB can overtake a SUB written in the same TCP batch. Expensive ops are spawned.
- **Errors**: `BrokerErrorKind` → `NexoErrorCode` in `detail()` (dispatch.rs — hand-maintained match) → `ErrorDetail` body with meta=1 → SDK error classes.
- **Wire format**: 11-byte header (`FrameHeader` in protocol.json) + positional body. Op ids, decoders and codec primitives are all emitted by gen-wire.mjs — never hand-maintained (`--check` covers the generator templates too).

## Adding a feature (new op or behavior)

1. `test-matrix.md` — declare new scenario ID row(s) first; `node scripts/check-test-parity.mjs` then lists what's missing.
2. `protocol.json`: op id + req/res types. Any layout break → bump `version` (no unknown-field tolerance).
3. `node scripts/gen-wire.mjs` — regenerates codecs + fixtures for all three languages. Commit spec + generated files together.
4. `src/brokers/<broker>/manager.rs` (+ `domain/`, `worker.rs` + `durable/` if durable) — return `BrokerError`; reuse helpers in `brokers/mod.rs` (name validation, config-conflict details).
5. `src/transport/tcp/dispatch.rs` — new `Op::` arm in `run()`; decide inline vs spawned in `is_inline()`.
6. New error code? → `NexoErrorCode` in protocol.json + `detail()` match + `errors.ts`/`errors.py`.
7. SDK surface: `sdk/ts/src/brokers/<broker>.ts`, `sdk/py/nexo/brokers/<broker>.py` (`stream/` is a package directory in both SDKs) — mirror the API shape of sibling ops.
8. Tests (all three): Rust in `tests/<broker>_tests/<behavior>.rs` via `tests/common/` helpers; TS in `sdk/ts/tests/e2e/<broker>/<behavior>.test.ts`; Python in `sdk/py/tests/e2e/<broker>/test_<behavior>.py`. Happy path + edge + error paths. Regression tests for bugfixes live in the broker's own behavior module, never standalone. Mock/fake-based SDK tests live in `sdk/*/tests/unit/` and are not matrix-tracked.
9. `docs/guide/<broker>.md` / `docs/reference/` if user-facing.
10. Run the local gate `scripts/check.sh` (codegen sync, clippy, all test suites except stress, SDK type checks). Perf-sensitive changes: before/after numbers from the three stress files.
11. One conventional commit containing spec + generated + code + tests + docs.

## Where to look first

| task | start here |
|---|---|
| understand an op's flow | `protocol.json` op → `dispatch.rs` arm → `manager.rs` → `domain/` |
| durability, recovery, transactions | `brokers/durable/engine.rs` (Domain trait) → broker `worker.rs` + `domain/storage.rs`/`recipes.rs` (stream: `domain/delivery/snapshot.rs` + `progress.rs`) |
| sessions, push fanout, pipelining | `transport/tcp/session.rs`, `connection.rs` |
| SDK call path | `sdk/*/session.{ts,py}` invoke → `brokers/<broker>.*` stub |
| which tests exist / are required | `test-matrix.md` (checked by `scripts/check-test-parity.mjs`) |
| performance expectations | docstrings in `tests/stress_tests/main.rs`, `test-stress.test.ts`, `test_stress.py` |

## Cross-cutting rules

- **Alignment**: any feature/behavior change is verified across `src/`, `sdk/ts/`, `sdk/py/`, `docs/` — state explicitly if one is not impacted.
- **Test parity**: matrix-first — declare the scenario row in `test-matrix.md` before implementing; the test's name IS the scenario ID (TS `it('<id>')`, Python `def test_<id>`, Rust `fn <id>`), no tags or annotations. `node scripts/check-test-parity.mjs` enforces exactly one implementation per language per active row and rejects any runnable test that is not a matrix scenario; unit tests (fakes/mocks) are untracked. Unit tests only for algorithmically complex logic.
- **Performance**: throughput > latency — prefer designs that maximize ops/sec (batching, amortization) even if tail latency grows. Before/after via `test-stress.test.ts`, `test_stress.py`, `tests/stress_tests/main.rs` (keep docstring benchmarks aligned). `benches/` is for cross-system comparison, not regressions.
- **Complexity**: no accidental O(n)+ scans on hot paths — pick better data structures (domain-inherent O(n) like fan-out/drain is fine).
- **Lint**: only checks that catch likely bugs (clippy `style`/`complexity` are off; `unwrap_used`, `todo`, `unimplemented`, `dbg_macro`, `unsafe_code` are denied — Cargo.toml) — `cargo clippy --all-targets -- -D warnings` must be clean.
- **Refactors**: prefer clean breaks over compat layers while pre-production. Removed features leave no residual references.
- **No dev artifacts**: repro scripts, ad-hoc tests, debug harnesses removed or folded into permanent locations; generated files never left stale.
- **Comments**: minimal, "why" not "what".

## Commands

```bash
scripts/check.sh                   # local gate: codegen sync + clippy + tests (no stress) + SDK type checks
cargo run                          # local server on 127.0.0.1:7654 (env via .env, see config.rs)
cargo clippy --all-targets -- -D warnings  # lint — must be clean
cargo test --test queue_tests      # one Rust suite (also store_/pubsub_/stream_/connection_tests, stress_tests, codec_fixtures)
node scripts/check-test-parity.mjs # matrix ↔ test parity gate
cargo test --release --test stress_tests <name> -- --test-threads=1 --nocapture  # stress, Rust (skipped by plain `cargo test`)
cd sdk/ts && npm test -- tests/stress -t '<name>'   # stress, TS
cd sdk/py && uv run pytest -s tests/stress -k <name>  # stress, Python
cd sdk/ts && npm test              # vitest: `unit` project (no server) + `server` project E2E/stress (spawns server on :7654)
cd sdk/ts && npm run build
cd sdk/py && uv run pytest         # pytest: tests/unit without server, tests/e2e + tests/stress spawn server on :7654
cd sdk/py && uv run mypy nexo && uv build
node scripts/gen-wire.mjs          # regenerate wire codecs + fixtures
node scripts/gen-wire.mjs --check  # verify generated files in sync (CI/release gate)
```

Release: `node scripts/release.js` → bump/checks/tag; pushing `v*` triggers CI (Docker, npm, PyPI, docs).

**SDK test safety**: `global-setup.ts` / `conftest.py` fail fast if :7654 is already bound and use isolated `mkdtemp` persistence — never the repo's `data/`.

## Commits

[Conventional Commits](https://www.conventionalcommits.org/) — `type(scope): description`, lowercase, no period (`feat|fix|perf|refactor|chore|docs|test|ci|build`; scope = broker name, `transport`, `sdk-ts`, `sdk-py`, `docs`, `ci`, or none for cross-cutting).

- **Never commit without explicit approval** — propose the message and wait for the ok.
- **One commit per feature/refactor** — cross-scope changes (broker + SDKs + tests + docs) in a single commit; once approved, `git commit --amend` keeps squashing until complete.

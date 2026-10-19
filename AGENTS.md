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
  brokers/<broker>/       # store | pub-sub | queue | stream — shape varies, see table below
  durable/                # shared SQLite WAL writer engine (queue + stream only)
  transport/tcp/          # codec.rs (frame) · session.rs (conn↔session_id) · dispatch.rs (op→manager) · connection.rs (loop, fanout)
  gen/wire_codec.rs       # GENERATED — never edit
tests/                    # Rust integration tests: one file per broker + common/ helpers + stress_tests.rs
sdk/ts/src/               # client.ts · session.ts (socket+rpc) · brokers/*.ts (stubs) · data.ts · errors.ts
sdk/py/nexo/              # same shape: client.py · session.py · brokers/*.py · data.py · errors.py
sdk/{ts,py}/tests/        # E2E vs real server (spawned on :7654 by global-setup.ts / conftest.py)
sdk/integration-test-matrix.md  # scenario IDs → test names; parity source of truth
sdk/codec-fixtures.json   # GENERATED canonical wire bytes — never edit
benches/                  # nexo vs NATS vs Queen (docker-compose) — see benches/README.md
docs/                     # VitePress user docs (guide/, reference/)
```

### Per-broker shape

| broker | state | durable engine |
|---|---|---|
| store | in-memory map | — |
| pub-sub | in-memory radix tree | retained msgs only (redb via domain/persistence.rs) |
| queue | manager.rs + worker.rs (Domain impl) | SQLite WAL via durable/ (domain/: schema+recovery in storage.rs, tx in recipes.rs) |
| stream | same as queue | same |

**Dependency rule**: `manager.rs` never imports from `transport/` or any adapter — managers return `Result<_, BrokerError>` and neutral types; adapters depend on managers, never the reverse.

## How the pieces fit

- **Op lifecycle**: `protocol.json` ops → generated decoders → `dispatch.rs` match → `manager.<op>()` → generated encoder → socket. Requests pipeline freely; responses match by correlation id, unordered.
- **Session**: the socket IS the session. `SessionHello` must be the first request (binds a globally-unique `session_id`, attaches the pubsub push channel). Session-scoped ops require that id or fail `NO_SESSION`. Socket close → pubsub + stream teardown + id release.
- **Inline vs spawned**: cheap/ordering-sensitive ops run inline on the reader loop (`is_inline()` in dispatch.rs) — pubsub MUST stay inline or a spawned PUB can overtake a SUB written in the same TCP batch. Expensive ops are spawned.
- **Errors**: `BrokerErrorKind` → `NexoErrorCode` in `detail()` (dispatch.rs — hand-maintained match) → `ErrorDetail` body with meta=1 → SDK error classes.
- **Wire format**: 11-byte header (`FrameHeader` in protocol.json) + positional body. Op ids, decoders and codec primitives are all emitted by gen-wire.mjs — never hand-maintained (`--check` covers the generator templates too).

## Adding a feature (new op or behavior)

1. `protocol.json`: op id + req/res types. Any layout break → bump `version` (no unknown-field tolerance).
2. `node scripts/gen-wire.mjs` — regenerates codecs + fixtures for all three languages. Commit spec + generated files together.
3. `src/brokers/<broker>/manager.rs` (+ `domain/`, `worker.rs` if durable) — return `BrokerError`; reuse helpers in `brokers/mod.rs` (name validation, config-conflict details).
4. `src/transport/tcp/dispatch.rs` — new `Op::` arm in `run()`; decide inline vs spawned in `is_inline()`.
5. New error code? → `NexoErrorCode` in protocol.json + `detail()` match + `errors.ts`/`errors.py`.
6. SDK surface: `sdk/ts/src/brokers/<broker>.ts`, `sdk/py/nexo/brokers/<broker>.py` — mirror the API shape of sibling ops.
7. `sdk/integration-test-matrix.md` — new scenario ID row(s).
8. Tests (all three): `tests/<broker>_tests.rs` via `tests/common/` helpers; `sdk/ts/tests/brokers/test-*.test.ts`; `sdk/py/tests/brokers/test_*.py`. Happy path + edge + error paths. Regression tests for bugfixes live in the broker's own test file, never standalone.
9. `docs/guide/<broker>.md` / `docs/reference/` if user-facing.
10. Run the local gate `scripts/check.sh` (codegen sync, clippy, all test suites, SDK type checks). Perf-sensitive changes: before/after numbers from the three stress files.
11. One conventional commit containing spec + generated + code + tests + docs.

## Where to look first

| task | start here |
|---|---|
| understand an op's flow | `protocol.json` op → `dispatch.rs` arm → `manager.rs` → `domain/` |
| durability, recovery, transactions | `durable/engine.rs` (Domain trait) → broker `worker.rs` + `domain/storage.rs`/`recipes.rs` |
| sessions, push fanout, pipelining | `transport/tcp/session.rs`, `connection.rs` |
| SDK call path | `sdk/*/session.{ts,py}` invoke → `brokers/<broker>.*` stub |
| which tests exist / are required | `sdk/integration-test-matrix.md` |
| performance expectations | docstrings in `tests/stress_tests.rs`, `test-stress.test.ts`, `test_stress.py` |

## Cross-cutting rules

- **Alignment**: any feature/behavior change is verified across `src/`, `sdk/ts/`, `sdk/py/`, `docs/` — state explicitly if one is not impacted.
- **Test parity**: Rust + both SDKs per the matrix. Unit tests only for algorithmically complex logic.
- **Performance**: throughput > latency — prefer designs that maximize ops/sec (batching, amortization) even if tail latency grows. Before/after via `test-stress.test.ts`, `test_stress.py`, `tests/stress_tests.rs` (keep docstring benchmarks aligned). `benches/` is for cross-system comparison, not regressions.
- **Complexity**: no accidental O(n)+ scans on hot paths — pick better data structures (domain-inherent O(n) like fan-out/drain is fine).
- **Lint**: strict clippy/rustc denies (`unwrap_used`, `todo`, `unimplemented`, `dbg_macro`, `unsafe_code` — Cargo.toml) — `cargo clippy --all-targets` must be clean.
- **Refactors**: prefer clean breaks over compat layers while pre-production. Removed features leave no residual references.
- **No dev artifacts**: repro scripts, ad-hoc tests, debug harnesses removed or folded into permanent locations; generated files never left stale.
- **Comments**: minimal, "why" not "what".

## Commands

```bash
scripts/check.sh                   # local gate: codegen sync + clippy + tests + SDK type checks
cargo run                          # local server on 127.0.0.1:7654 (env via .env, see config.rs)
cargo clippy --all-targets         # lint — must be clean
cargo test --test queue_tests      # one Rust suite (also store_/pubsub_/stream_tests, codec_fixtures)
cargo test --release --test stress_tests <name> -- --test-threads=1 --nocapture
cd sdk/ts && npm test              # vitest E2E (spawns server on :7654)
cd sdk/ts && npm run build
cd sdk/py && pytest                # pytest E2E (spawns server on :7654)
cd sdk/py && mypy nexo && uv build
node scripts/gen-wire.mjs          # regenerate wire codecs + fixtures
node scripts/gen-wire.mjs --check  # verify generated files in sync (CI/release gate)
```

Release: `node scripts/release.js` → bump/checks/tag; pushing `v*` triggers CI (Docker, npm, PyPI, docs).

**SDK test safety**: `global-setup.ts` / `conftest.py` fail fast if :7654 is already bound and use isolated `mkdtemp` persistence — never the repo's `data/`.

## Commits

[Conventional Commits](https://www.conventionalcommits.org/) — `type(scope): description`, lowercase, no period (`feat|fix|perf|refactor|chore|docs|test|ci|build`; scope = broker name, `transport`, `sdk-ts`, `sdk-py`, `docs`, `ci`, or none for cross-cutting).

- **Never commit without explicit approval** — propose the message and wait for the ok.
- **One commit per feature/refactor** — cross-scope changes (broker + SDKs + tests + docs) in a single commit; once approved, `git commit --amend` keeps squashing until complete.

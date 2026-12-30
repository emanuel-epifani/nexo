#!/usr/bin/env bash
# Local verification gate — what a complete change must pass before commit.
# Stress tests are excluded: run them individually when measuring performance.
# For partial runs use the individual commands listed in AGENTS.md.
set -euo pipefail
cd "$(dirname "$0")/.."

step() { printf '\n== %s ==\n' "$1"; }

step "wire codegen sync" && node scripts/gen-wire.mjs --check
step "test parity" && node scripts/check-test-parity.mjs
step "clippy" && cargo clippy --all-targets -- -D warnings
step "rust tests" && cargo test
step "sdk/ts typecheck" && (cd sdk/ts && npx tsc --noEmit)
step "sdk/ts tests" && (cd sdk/ts && npm test -- --exclude 'tests/stress/**')
step "sdk/py typecheck" && (cd sdk/py && uv run mypy nexo)
step "sdk/py tests" && (cd sdk/py && uv run pytest --ignore=tests/stress)

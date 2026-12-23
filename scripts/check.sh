#!/usr/bin/env bash
# Local verification gate — what a complete change must pass before commit.
# For partial runs use the individual commands listed in AGENTS.md.
set -euo pipefail
cd "$(dirname "$0")/.."

step() { printf '\n== %s ==\n' "$1"; }

step "wire codegen sync" && node scripts/gen-wire.mjs --check
step "test parity" && node scripts/check-test-parity.mjs
step "test parity self-tests" && node --test scripts/check-test-parity.test.mjs
step "clippy" && cargo clippy --all-targets
step "rust tests" && cargo test
step "sdk/ts typecheck" && (cd sdk/ts && npx tsc --noEmit)
step "sdk/ts tests" && (cd sdk/ts && npm test)
step "sdk/py typecheck" && (cd sdk/py && mypy nexo)
step "sdk/py tests" && (cd sdk/py && pytest)

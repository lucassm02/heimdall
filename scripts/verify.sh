#!/usr/bin/env bash
set -euo pipefail

cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
if [[ -n "${SENTRY_TEST_PG_URL:-}" ]]; then
  cargo test -p sentry-connectors -- --ignored
fi
cargo build --workspace
bash scripts/smoke.sh

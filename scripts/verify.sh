#!/usr/bin/env bash
set -euo pipefail

cargo fmt --all
python3 -m json.tool docs/contracts/rest-v1.openapi.json >/dev/null
if [[ ! -f console/dist/index.html ]]; then
  echo 'build the console first: cd console && npm ci && npm run build' >&2
  exit 1
fi
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
if [[ -n "${SENTRY_TEST_PG_URL:-}" ]]; then
  if [[ -n "${SENTRY_TEST_MYSQL_PORT:-}" && -n "${SENTRY_TEST_MARIADB_PORT:-}" ]]; then
    cargo test -p sentry-connectors -- --ignored
  else
    cargo test -p sentry-connectors -- --ignored --skip mysql::
  fi
fi
cargo build --workspace
bash scripts/smoke.sh

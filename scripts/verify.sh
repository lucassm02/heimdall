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
  ignored_args=(--ignored)
  if [[ -z "${SENTRY_TEST_MYSQL_PORT:-}" || -z "${SENTRY_TEST_MARIADB_PORT:-}" ]]; then
    ignored_args+=(--skip mysql::)
  fi
  if [[ -z "${SENTRY_TEST_ORACLE_PORT:-}" ]]; then
    ignored_args+=(--skip oracle::)
  fi
  if [[ -z "${SENTRY_TEST_CASSANDRA_PORT:-}" ]]; then
    ignored_args+=(--skip cassandra::)
  fi
  if [[ -z "${SENTRY_TEST_DYNAMODB_PORT:-}" ]]; then
    ignored_args+=(--skip dynamodb::)
  fi
  if [[ -z "${SENTRY_TEST_ELASTICSEARCH_PORT:-}" ]]; then
    ignored_args+=(--skip elasticsearch::tests::real_elasticsearch)
  fi
  if [[ -z "${SENTRY_TEST_OPENSEARCH_PORT:-}" ]]; then
    ignored_args+=(--skip elasticsearch::tests::real_opensearch)
  fi
  if [[ -z "${SENTRY_TEST_GRAPHQL_PORT:-}" ]]; then
    ignored_args+=(--skip graphql::)
  fi
  if [[ -z "${SENTRY_TEST_SOAP_PORT:-}" ]]; then
    ignored_args+=(--skip soap::)
  fi
  if [[ -z "${SENTRY_TEST_GRPC_PORT:-}" ]]; then
    ignored_args+=(--skip grpc::)
  fi
  cargo test -p sentry-connectors -- "${ignored_args[@]}"
fi
cargo build --workspace
bash scripts/smoke.sh

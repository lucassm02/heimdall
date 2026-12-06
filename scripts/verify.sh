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
if [[ -n "${HEIMDALL_TEST_PG_URL:-}" ]]; then
  ignored_args=(--ignored)
  if [[ -z "${HEIMDALL_TEST_MYSQL_PORT:-}" || -z "${HEIMDALL_TEST_MARIADB_PORT:-}" ]]; then
    ignored_args+=(--skip mysql::)
  fi
  if [[ -z "${HEIMDALL_TEST_ORACLE_PORT:-}" ]]; then
    ignored_args+=(--skip oracle::)
  fi
  if [[ -z "${HEIMDALL_TEST_CASSANDRA_PORT:-}" ]]; then
    ignored_args+=(--skip cassandra::)
  fi
  if [[ -z "${HEIMDALL_TEST_DYNAMODB_PORT:-}" ]]; then
    ignored_args+=(--skip dynamodb::)
  fi
  if [[ -z "${HEIMDALL_TEST_ELASTICSEARCH_PORT:-}" ]]; then
    ignored_args+=(--skip elasticsearch::tests::real_elasticsearch)
  fi
  if [[ -z "${HEIMDALL_TEST_OPENSEARCH_PORT:-}" ]]; then
    ignored_args+=(--skip elasticsearch::tests::real_opensearch)
  fi
  if [[ -z "${HEIMDALL_TEST_GRAPHQL_PORT:-}" ]]; then
    ignored_args+=(--skip graphql::)
  fi
  if [[ -z "${HEIMDALL_TEST_SOAP_PORT:-}" ]]; then
    ignored_args+=(--skip soap::)
  fi
  if [[ -z "${HEIMDALL_TEST_GRPC_PORT:-}" ]]; then
    ignored_args+=(--skip grpc::)
  fi
  cargo test -p heimdall-connectors -- "${ignored_args[@]}"
fi
cargo build --workspace
bash scripts/smoke.sh

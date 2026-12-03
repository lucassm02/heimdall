#!/usr/bin/env bash
set -euo pipefail

smoke_dir=$(mktemp -d)
smoke_pid=''
cleanup() {
  if [[ -n "$smoke_pid" ]]; then
    kill "$smoke_pid" 2>/dev/null || true
    wait "$smoke_pid" 2>/dev/null || true
  fi
  rm -rf "$smoke_dir"
}
trap cleanup EXIT

export SENTRY_DATA_DIR="$smoke_dir/data"
export SENTRY_BIND='127.0.0.1:18080'
export SENTRY_WORKER_BIN="$PWD/target/debug/sentry-worker"

start_service() {
  "$PWD/target/debug/sentry-service" >"$smoke_dir/service.log" 2>&1 &
  smoke_pid=$!
  for _ in {1..50}; do
    if curl --fail --silent http://127.0.0.1:18080/health/ready | grep -q '"status":"ready"'; then
      return 0
    fi
    if ! kill -0 "$smoke_pid" 2>/dev/null; then
      cat "$smoke_dir/service.log"
      return 1
    fi
    sleep 0.1
  done
  cat "$smoke_dir/service.log"
  return 1
}

start_service
kill -0 "$smoke_pid"
curl --fail --silent http://127.0.0.1:18080/health/live | grep -q '"status":"alive"'
kill "$smoke_pid"
wait "$smoke_pid" 2>/dev/null || true
smoke_pid=''
start_service
curl --fail --silent http://127.0.0.1:18080/health/live | grep -q '"status":"alive"'
kill "$smoke_pid"
wait "$smoke_pid" 2>/dev/null || true
smoke_pid=''

export SENTRY_BIND='invalid'
if "$PWD/target/debug/sentry-service" >"$smoke_dir/invalid.log" 2>&1; then
  echo 'invalid configuration unexpectedly started' >&2
  exit 1
fi

export SENTRY_BIND='127.0.0.1:18080'
export SENTRY_CONFIG_VERSION='2'
if "$PWD/target/debug/sentry-service" >"$smoke_dir/invalid-version.log" 2>&1; then
  echo 'unsupported configuration version unexpectedly started' >&2
  exit 1
fi

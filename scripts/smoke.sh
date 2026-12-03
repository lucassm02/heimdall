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
export SENTRY_MASTER_KEY_B64
SENTRY_MASTER_KEY_B64=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
"$PWD/target/debug/sentry-service" bootstrap >"$smoke_dir/bootstrap"
admin_token=$(sed -n 's/.* token=\([[:xdigit:]]*\)$/\1/p' "$smoke_dir/bootstrap")
[[ ${#admin_token} -eq 64 ]]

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
agent_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"kind":"agent","display_name":"Smoke agent","roles":["execute"]}' http://127.0.0.1:18080/v1/identities)
agent_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$agent_response")
[[ -n "$agent_id" ]]
token_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/identities/$agent_id/tokens)
agent_token=$(sed -n 's/.*"token":"\([[:xdigit:]]*\)".*/\1/p' <<<"$token_response")
[[ ${#agent_token} -eq 64 ]]
session_response=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -X POST http://127.0.0.1:18080/v1/sessions)
session_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$session_response")
[[ -n "$session_id" ]]
curl --fail --silent -H "Authorization: Bearer $agent_token" -X POST http://127.0.0.1:18080/v1/sessions/$session_id/revoke >/dev/null
session_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/sessions/$session_id)
[[ "$session_status" == 404 ]]

if [[ -n "${SENTRY_TEST_PG_URL:-}" ]]; then
  if [[ ! "$SENTRY_TEST_PG_URL" =~ ^postgres://([^:]+):([^@]+)@([^:]+):([0-9]+)/([^/]+)$ ]]; then
    echo 'SENTRY_TEST_PG_URL must use a simple username, password, host, port and database' >&2
    exit 1
  fi
  pg_user=${BASH_REMATCH[1]}
  pg_password=${BASH_REMATCH[2]}
  pg_host=${BASH_REMATCH[3]}
  pg_port=${BASH_REMATCH[4]}
  pg_database=${BASH_REMATCH[5]}
  connection_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"name\":\"Smoke PostgreSQL\",\"endpoint\":{\"host\":\"$pg_host\",\"port\":$pg_port,\"database\":\"$pg_database\",\"username\":\"$pg_user\"},\"password\":\"sentry-synthetic-secret-01\"}" http://127.0.0.1:18080/v1/connections)
  connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$connection_response")
  [[ -n "$connection_id" ]]
  [[ "$connection_response" != *sentry-synthetic-secret-01* ]]
  denied_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/connections/$connection_id)
  [[ "$denied_status" == 404 ]]
  failed_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$connection_id/test)
  [[ "$failed_test" == '{"ok":false}' ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"password\":\"$pg_password\"}" http://127.0.0.1:18080/v1/connections/$connection_id/rotate >/dev/null
  passed_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$connection_id/test)
  [[ "$passed_test" == '{"ok":true}' ]]
  if grep -q 'sentry-synthetic-secret-01' "$smoke_dir/service.log" "$SENTRY_DATA_DIR/sentry.db"; then
    echo 'synthetic secret leaked into logs or database' >&2
    exit 1
  fi
fi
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

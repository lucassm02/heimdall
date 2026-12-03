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

session_response=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -X POST http://127.0.0.1:18080/v1/sessions)
session_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$session_response")
approver_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"kind":"operator","display_name":"Smoke approver","roles":["approve"]}' http://127.0.0.1:18080/v1/identities)
approver_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$approver_response")
approver_token_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/identities/$approver_id/tokens)
approver_token=$(sed -n 's/.*"token":"\([[:xdigit:]]*\)".*/\1/p' <<<"$approver_token_response")
[[ ${#approver_token} -eq 64 ]]
policy_connection_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Policy test","endpoint":{"host":"127.0.0.1","port":5432,"database":"test","username":"test"},"password":"sentry-synthetic-secret-02"}' http://127.0.0.1:18080/v1/connections)
policy_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$policy_connection_response")
[[ "$policy_connection_response" != *sentry-synthetic-secret-02* ]]
curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$policy_connection_id/grants >/dev/null
curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$approver_id\",\"role\":\"approve\"}" http://127.0.0.1:18080/v1/connections/$policy_connection_id/grants >/dev/null
operation_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Read orders","template":{"table":"orders","columns":["id","status"],"parameters":[{"name":"customer_id","column":"customer_id","kind":"integer","min":1,"max":1000}],"limit":100}}' http://127.0.0.1:18080/v1/connections/$policy_connection_id/operations)
operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$operation_response")
[[ -n "$operation_id" ]]
deadline_epoch=$(( $(date +%s) + 3600 ))
request_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$policy_connection_id\",\"operation_id\":\"$operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"support\",\"idempotency_key\":\"smoke-unknown\",\"deadline_epoch\":$deadline_epoch}"
request_response=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$request_body" http://127.0.0.1:18080/v1/requests)
request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$request_response")
[[ "$request_response" == *'"state":"awaiting_approval"'* ]]
retry_response=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$request_body" http://127.0.0.1:18080/v1/requests)
[[ "$retry_response" == *"$request_id"* ]]
conflict_body=${request_body/\"customer_id\":7/\"customer_id\":8}
conflict_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$conflict_body" http://127.0.0.1:18080/v1/requests)
[[ "$conflict_status" == 409 ]]
approval_response=$(curl --fail --silent -H "Authorization: Bearer $approver_token" -X POST http://127.0.0.1:18080/v1/requests/$request_id/approve)
[[ "$approval_response" == *'"state":"queued"'* ]]
second_approval=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $approver_token" -X POST http://127.0.0.1:18080/v1/requests/$request_id/approve)
[[ "$second_approval" == 409 ]]
policy_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$policy_connection_id/policy)
[[ "$policy_response" == *'"version":2'* ]]
auto_body=${request_body/smoke-unknown/smoke-auto}
auto_response=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$auto_body" http://127.0.0.1:18080/v1/requests)
[[ "$auto_response" == *'"state":"queued"'* ]]
history_response=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/connections/$policy_connection_id/history)
[[ "$history_response" == *'"kind":"operator_decided"'* ]]
if grep -q 'sentry-synthetic-secret-02' "$smoke_dir/service.log" "$SENTRY_DATA_DIR/sentry.db"; then
  echo 'policy test secret leaked into logs or database' >&2
  exit 1
fi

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
  "$PWD/target/debug/sentry-pg-fixture" seed "$SENTRY_TEST_PG_URL"
  reader_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"name\":\"Read only PostgreSQL\",\"endpoint\":{\"host\":\"$pg_host\",\"port\":$pg_port,\"database\":\"$pg_database\",\"username\":\"sentry_reader\"},\"password\":\"sentry_reader_test\"}" http://127.0.0.1:18080/v1/connections)
  reader_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$reader_response")
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$reader_id/grants >/dev/null
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$approver_id\",\"role\":\"approve\"}" http://127.0.0.1:18080/v1/connections/$reader_id/grants >/dev/null
  read_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Read test orders","template":{"table":"sentry_test_orders","columns":["id","status"],"parameters":[{"name":"customer_id","column":"customer_id","kind":"integer","min":1,"max":1000}],"limit":10}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  read_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$read_operation")
  wait_state() {
    local id=$1 desired=$2 body
    for _ in {1..100}; do
      body=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/requests/$id)
      if [[ "$body" == *"\"state\":\"$desired\""* ]]; then return 0; fi
      sleep 0.1
    done
    echo "request $id did not reach $desired: $body" >&2
    cat "$smoke_dir/service.log" >&2
    return 1
  }
  read_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$reader_id\",\"operation_id\":\"$read_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"smoke\",\"idempotency_key\":\"spec03-denied\",\"deadline_epoch\":$deadline_epoch}"
  denied_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$read_body" http://127.0.0.1:18080/v1/requests)
  denied_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$denied_request")
  curl --fail --silent -H "Authorization: Bearer $approver_token" -X POST http://127.0.0.1:18080/v1/requests/$denied_id/deny | grep -q '"state":"denied"'
  denied_events=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/requests/$denied_id/events)
  [[ "$denied_events" != *job_reserved* ]]

  approved_body=${read_body/spec03-denied/spec03-approved}
  approved_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$approved_body" http://127.0.0.1:18080/v1/requests)
  approved_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$approved_request")
  curl --fail --silent -H "Authorization: Bearer $approver_token" -X POST http://127.0.0.1:18080/v1/requests/$approved_id/approve >/dev/null
  wait_state "$approved_id" completed
  approved_rows=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/results/$approved_id/rows)
  [[ "$approved_rows" == *'"id":1'* && "$approved_rows" == *'"status":"open"'* && "$approved_rows" != *customer_id* ]]
  if grep -q '"status":"open"' "$SENTRY_DATA_DIR/sentry.db"; then
    echo 'result row leaked into SQLite plaintext' >&2
    exit 1
  fi
  streamed_events=$(curl --silent --max-time 2 -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/requests/$approved_id/stream || true)
  [[ "$streamed_events" == *'event: progress'* && "$streamed_events" == *'"kind":"completed"'* ]]

  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$read_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$reader_id/policy >/dev/null
  auto_body=${read_body/spec03-denied/spec03-preapproved}
  auto_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$auto_body" http://127.0.0.1:18080/v1/requests)
  auto_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$auto_request")
  wait_state "$auto_id" completed

  slow_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Slow test read","template":{"table":"sentry_slow_orders","columns":["id","status"],"parameters":[],"limit":10}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  slow_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$slow_operation")
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$read_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$slow_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$reader_id/policy >/dev/null
  slow_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$reader_id\",\"operation_id\":\"$slow_id\",\"revision\":1,\"parameters\":{},\"purpose\":\"smoke\",\"idempotency_key\":\"spec03-cancel\",\"deadline_epoch\":$deadline_epoch}"
  slow_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$slow_body" http://127.0.0.1:18080/v1/requests)
  cancel_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$slow_request")
  wait_state "$cancel_id" executing
  for _ in {1..50}; do
    [[ $("$PWD/target/debug/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") -gt 0 ]] && break
    sleep 0.1
  done
  [[ $("$PWD/target/debug/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") -gt 0 ]]
  curl --fail --silent -H "Authorization: Bearer $agent_token" -X POST http://127.0.0.1:18080/v1/requests/$cancel_id/cancel >/dev/null
  wait_state "$cancel_id" cancelled_confirmed
  [[ $("$PWD/target/debug/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") == 0 ]]
  reuse_body=${read_body/spec03-denied/spec03-reuse}
  reuse_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$reuse_body" http://127.0.0.1:18080/v1/requests)
  reuse_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$reuse_request")
  wait_state "$reuse_id" completed

  crash_body=${slow_body/spec03-cancel/spec03-worker-crash}
  crash_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$crash_body" http://127.0.0.1:18080/v1/requests)
  crash_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$crash_request")
  wait_state "$crash_id" executing
  for _ in {1..50}; do
    [[ $("$PWD/target/debug/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") -gt 0 ]] && break
    sleep 0.1
  done
  worker_to_kill=$(pgrep -P "$smoke_pid" -f sentry-worker | tail -n 1)
  [[ -n "$worker_to_kill" ]]
  kill -9 "$worker_to_kill"
  wait_state "$crash_id" outcome_unknown
  crash_events=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/requests/$crash_id/events)
  [[ "$crash_events" == *outcome_unknown* ]]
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
if [[ -n "${crash_id:-}" ]]; then
  wait_state "$crash_id" outcome_unknown
  restarted_events=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/requests/$crash_id/events)
  [[ $(grep -o '"kind":"job_reserved"' <<<"$restarted_events" | wc -l) == 1 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"retry":false}' http://127.0.0.1:18080/v1/requests/$crash_id/reconcile >/dev/null
  wait_state "$crash_id" failed
fi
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

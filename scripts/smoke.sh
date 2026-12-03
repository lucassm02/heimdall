#!/usr/bin/env bash
set -euo pipefail

smoke_dir=$(mktemp -d)
build_dir="${CARGO_TARGET_DIR:-$PWD/target}/${SENTRY_BUILD_PROFILE:-debug}"
smoke_pid=''
http_pid=''
http_test_pid=''
echo_pid=''
advisor_pid=''
restored_pid=''
cleanup() {
  if [[ -n "$restored_pid" ]]; then
    kill "$restored_pid" 2>/dev/null || true
    wait "$restored_pid" 2>/dev/null || true
  fi
  if [[ -n "$advisor_pid" ]]; then
    kill "$advisor_pid" 2>/dev/null || true
    wait "$advisor_pid" 2>/dev/null || true
  fi
  if [[ -n "$smoke_pid" ]]; then
    kill "$smoke_pid" 2>/dev/null || true
    wait "$smoke_pid" 2>/dev/null || true
  fi
  if [[ -n "$http_pid" ]]; then
    kill "$http_pid" 2>/dev/null || true
    wait "$http_pid" 2>/dev/null || true
  fi
  if [[ -n "$http_test_pid" ]]; then
    kill "$http_test_pid" 2>/dev/null || true
    wait "$http_test_pid" 2>/dev/null || true
  fi
  if [[ -n "$echo_pid" ]]; then
    kill "$echo_pid" 2>/dev/null || true
    wait "$echo_pid" 2>/dev/null || true
  fi
  if [[ "${SENTRY_SMOKE_KEEP:-0}" == 1 ]]; then echo "smoke artifacts: $smoke_dir" >&2; else rm -rf "$smoke_dir"; fi
}
trap cleanup EXIT
trap 'status=$?; echo "smoke failed at line $LINENO (status $status)" >&2; tail -35 "$smoke_dir/service.log" >&2' ERR

export SENTRY_DATA_DIR="$smoke_dir/data"
export SENTRY_SQLITE_ALLOWED_ROOT="$smoke_dir/external"
mkdir -p "$SENTRY_SQLITE_ALLOWED_ROOT"
python3 - "$SENTRY_SQLITE_ALLOWED_ROOT/orders.db" <<'PY'
import sqlite3
import sys
db = sqlite3.connect(sys.argv[1])
db.executescript("CREATE TABLE orders(id INTEGER PRIMARY KEY, customer_id INTEGER, status TEXT, paid INTEGER); INSERT INTO orders VALUES (1,7,'open',0),(2,7,'paid',1),(3,8,'open',0)")
db.close()
PY
export SENTRY_BIND='127.0.0.1:18080'
if [[ -n "${SENTRY_TEST_RISK_ADVISOR_PORT:-}" ]]; then
  export SENTRY_RISK_ADVISOR_URL="http://127.0.0.1:$SENTRY_TEST_RISK_ADVISOR_PORT/v1/analyze"
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/risk_advisor_fixture.py >"$smoke_dir/risk-advisor.log" 2>&1 &
  advisor_pid=$!
  for _ in {1..50}; do
    if bash -c "echo > /dev/tcp/127.0.0.1/$SENTRY_TEST_RISK_ADVISOR_PORT" 2>/dev/null; then break; fi
    sleep 0.1
  done
  bash -c "echo > /dev/tcp/127.0.0.1/$SENTRY_TEST_RISK_ADVISOR_PORT"
fi
export SENTRY_WORKER_BIN="$build_dir/sentry-worker"
export SENTRY_MASTER_KEY_B64
SENTRY_MASTER_KEY_B64=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
"$build_dir/sentry-service" bootstrap >"$smoke_dir/bootstrap"
admin_token=$(sed -n 's/.* token=\([[:xdigit:]]*\)$/\1/p' "$smoke_dir/bootstrap")
[[ ${#admin_token} -eq 64 ]]
ln -s "$SENTRY_DATA_DIR/sentry.db" "$SENTRY_SQLITE_ALLOWED_ROOT/internal-alias.db"
ln "$SENTRY_DATA_DIR/sentry.db" "$SENTRY_SQLITE_ALLOWED_ROOT/internal-hardlink.db"
python3 - "$SENTRY_DATA_DIR/sentry.db" "$SENTRY_SQLITE_ALLOWED_ROOT/internal-backup.db" <<'PY'
import sqlite3
import sys
source = sqlite3.connect(sys.argv[1])
backup = sqlite3.connect(sys.argv[2])
source.backup(backup)
backup.close()
source.close()
PY

start_service() {
  "$build_dir/sentry-service" >"$smoke_dir/service.log" 2>&1 &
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
python3 scripts/http_fixture.py >"$smoke_dir/http.log" 2>&1 &
http_pid=$!
HTTP_FIXTURE_PORT=18082 HTTP_FIXTURE_SECRET=http-test-secret python3 scripts/http_fixture.py >"$smoke_dir/http-test.log" 2>&1 &
http_test_pid=$!
SENTRY_ECHO_TOKEN=sentry-echo-test-secret "$build_dir/sentry-connector-echo" >"$smoke_dir/echo.log" 2>&1 &
echo_pid=$!
for _ in {1..50}; do
  if ! kill -0 "$echo_pid" 2>/dev/null; then cat "$smoke_dir/echo.log"; exit 1; fi
  if curl --fail --silent --max-time 2 http://127.0.0.1:18083/manifest | grep -q '"kind":"local_echo"'; then break; fi
  sleep 0.1
done
curl --fail --silent --max-time 2 http://127.0.0.1:18083/manifest | grep -q '"contract_version":1'
for _ in {1..50}; do
  if curl --fail --silent http://127.0.0.1:18081/metrics >/dev/null && curl --fail --silent http://127.0.0.1:18082/metrics >/dev/null; then break; fi
  sleep 0.1
done
curl --fail --silent http://127.0.0.1:18081/metrics >/dev/null
curl --fail --silent http://127.0.0.1:18082/metrics >/dev/null
kill -0 "$smoke_pid"
curl --fail --silent http://127.0.0.1:18080/health/live | grep -q '"status":"alive"'
curl --fail --silent http://127.0.0.1:18080/console/ | grep -q 'Sentry · Console de operações'
curl --fail --silent http://127.0.0.1:18080/console/favicon.svg | grep -q '<svg'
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
policy_connection_response=$(curl --fail --silent --show-error --retry 3 --retry-all-errors --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Policy test","endpoint":{"host":"127.0.0.1","port":5432,"database":"test","username":"test"},"password":"sentry-synthetic-secret-02"}' http://127.0.0.1:18080/v1/connections)
policy_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$policy_connection_response")
[[ "$policy_connection_response" != *sentry-synthetic-secret-02* ]]
curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$policy_connection_id/grants >/dev/null
curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$approver_id\",\"role\":\"approve\"}" http://127.0.0.1:18080/v1/connections/$policy_connection_id/grants >/dev/null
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
PYTHONDONTWRITEBYTECODE=1 python3 scripts/spec06_client_smoke.py pending "$agent_token" "$approver_token" "$request_id" "$request_body"
console_profile=$(curl --fail --silent -H "Authorization: Bearer $approver_token" http://127.0.0.1:18080/v1/console/me)
[[ "$console_profile" == *'"kind":"operator"'* && "$console_profile" == *'"approve"'* ]]
console_agent_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/console/requests)
[[ "$console_agent_status" == 403 ]]
console_connections=$(curl --fail --silent -H "Authorization: Bearer $approver_token" http://127.0.0.1:18080/v1/console/connections)
[[ "$console_connections" == *"$policy_connection_id"* && "$console_connections" != *sentry-synthetic-secret-02* ]]
console_operations=$(curl --fail --silent -H "Authorization: Bearer $approver_token" http://127.0.0.1:18080/v1/console/connections/$policy_connection_id/operations)
[[ "$console_operations" == *"$operation_id"* ]]
console_queue=$(curl --fail --silent -H "Authorization: Bearer $approver_token" 'http://127.0.0.1:18080/v1/console/requests?state=awaiting_approval')
[[ "$console_queue" == *"$request_id"* && "$console_queue" != *'"customer_id":7'* ]]
console_detail=$(curl --fail --silent -H "Authorization: Bearer $approver_token" http://127.0.0.1:18080/v1/console/requests/$request_id)
[[ "$console_detail" == *'"protected_parameters":["customer_id"]'* && "$console_detail" == *'"risk_hint":"review_required"'* && "$console_detail" != *'"customer_id":7'* ]]
if [[ -n "${SENTRY_TEST_RISK_ADVISOR_PORT:-}" ]]; then
  advisor_agent_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/console/requests/$request_id/risk-advice)
  [[ "$advisor_agent_status" == 403 ]]
  advisor_ready=$(curl --fail --silent -H "Authorization: Bearer $approver_token" http://127.0.0.1:18080/v1/console/requests/$request_id/risk-advice)
  python3 - "$console_detail" "$advisor_ready" <<'PY'
import json
import sys
detail, response = map(json.loads, sys.argv[1:])
assert response["decision"] == detail["decision"]
assert response["advice"]["status"] == "ready"
assert response["advice"]["model_level"] == "high"
assert response["advice"]["divergent"] is True
assert response["advice"]["reason_codes"] == ["fixture_disagreement"]
PY
fi
conflict_body=${request_body/\"customer_id\":7/\"customer_id\":8}
conflict_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$conflict_body" http://127.0.0.1:18080/v1/requests)
[[ "$conflict_status" == 409 ]]
second_operator=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"kind":"operator","display_name":"Second approver","roles":["approve"]}' http://127.0.0.1:18080/v1/identities)
second_operator_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$second_operator")
second_token_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/identities/$second_operator_id/tokens)
second_token=$(sed -n 's/.*"token":"\([[:xdigit:]]*\)".*/\1/p' <<<"$second_token_response")
curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$second_operator_id\",\"role\":\"approve\"}" http://127.0.0.1:18080/v1/connections/$policy_connection_id/grants >/dev/null
curl --silent -o "$smoke_dir/decision-1.json" -w '%{http_code}' -H "Authorization: Bearer $approver_token" -X POST http://127.0.0.1:18080/v1/requests/$request_id/approve >"$smoke_dir/decision-1.status" &
decision_pid_1=$!
curl --silent -o "$smoke_dir/decision-2.json" -w '%{http_code}' -H "Authorization: Bearer $second_token" -X POST http://127.0.0.1:18080/v1/requests/$request_id/approve >"$smoke_dir/decision-2.status" &
decision_pid_2=$!
wait "$decision_pid_1" "$decision_pid_2"
decision_status_1=$(cat "$smoke_dir/decision-1.status")
decision_status_2=$(cat "$smoke_dir/decision-2.status")
[[ "$decision_status_1 $decision_status_2" == '200 409' || "$decision_status_1 $decision_status_2" == '409 200' ]]
[[ $(grep -l '"state":"queued"' "$smoke_dir"/decision-*.json | wc -l) == 1 ]]
console_after_decision=$(curl --fail --silent -H "Authorization: Bearer $second_token" http://127.0.0.1:18080/v1/console/requests/$request_id)
[[ "$console_after_decision" == *'"decision":"authorized"'* ]]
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
  if [[ "${SENTRY_SKIP_PG_SEED:-0}" != 1 ]]; then
    "$build_dir/sentry-pg-fixture" seed "$SENTRY_TEST_PG_URL"
  fi
  reader_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"name\":\"Read only PostgreSQL\",\"endpoint\":{\"host\":\"$pg_host\",\"port\":$pg_port,\"database\":\"$pg_database\",\"username\":\"sentry_reader\"},\"password\":\"sentry_reader_test\"}" http://127.0.0.1:18080/v1/connections)
  reader_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$reader_response")
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$reader_id/grants >/dev/null
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$approver_id\",\"role\":\"approve\"}" http://127.0.0.1:18080/v1/connections/$reader_id/grants >/dev/null
  read_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Read test orders","template":{"table":"sentry_test_orders","columns":["id","status"],"parameters":[{"name":"customer_id","column":"customer_id","kind":"integer","min":1,"max":1000}],"limit":10}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  read_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$read_operation")
  test_target_response=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"name\":\"Segregated simulation\",\"endpoint\":{\"host\":\"$pg_host\",\"port\":$pg_port,\"database\":\"sentry_simulation\",\"username\":\"sentry_sim_reader\"},\"password\":\"sentry_sim_reader_test\",\"test_target\":true}" http://127.0.0.1:18080/v1/connections)
  test_target_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$test_target_response")
  [[ "$test_target_response" == *'"test_target":true'* && "$test_target_response" != *sentry_sim_reader_test* ]]
  test_grant_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$test_target_id/grants)
  [[ "$test_grant_status" == 400 ]]
  simulation_body="{\"test_connection_id\":\"$test_target_id\",\"parameters\":{\"customer_id\":7}}"
  wrong_target_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"test_connection_id\":\"$reader_id\",\"parameters\":{\"customer_id\":7}}" http://127.0.0.1:18080/v1/operations/$read_id/revisions/1/simulate)
  [[ "$wrong_target_status" == 400 ]]
  simulation_agent_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$simulation_body" http://127.0.0.1:18080/v1/operations/$read_id/revisions/1/simulate)
  [[ "$simulation_agent_status" == 403 ]]
  test_count_before=$("$build_dir/sentry-pg-fixture" simulation_count "${SENTRY_TEST_PG_URL%/*}/sentry_simulation")
  simulation_response=$(curl --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "$simulation_body" http://127.0.0.1:18080/v1/operations/$read_id/revisions/1/simulate)
  if [[ "$simulation_response" != *'"outcome":"completed"'* || "$simulation_response" != *'"inspected_rows":2'* || "$simulation_response" != *'"predicted_effect":"read_only_on_test_target"'* ]]; then
    echo "simulation failed: $simulation_response" >&2
    exit 1
  fi
  simulation_history=$(curl --fail --silent -H "Authorization: Bearer $admin_token" http://127.0.0.1:18080/v1/console/operations/$read_id/simulations)
  [[ "$simulation_history" == *'"inspected_rows":2'* && "$simulation_history" == *"$test_target_id"* ]]
  test_count_after=$("$build_dir/sentry-pg-fixture" simulation_count "${SENTRY_TEST_PG_URL%/*}/sentry_simulation")
  [[ "$test_count_before" == 3 && "$test_count_after" == 3 ]]
  revision_history=$(curl --fail --silent -H "Authorization: Bearer $admin_token" http://127.0.0.1:18080/v1/console/operations/$read_id/revisions)
  [[ "$revision_history" == *'"revision":1'* && "$revision_history" == *'"author_id":'* && "$revision_history" == *'"capacity":"read"'* ]]
  wait_state() {
    local id=$1 desired=$2 body
    for ((i=0; i<${SENTRY_TEST_WAIT_LOOPS:-100}; i++)); do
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
  if [[ -n "${SENTRY_TEST_RISK_ADVISOR_PORT:-}" ]]; then
    advisor_denied=$(curl --fail --silent -H "Authorization: Bearer $approver_token" http://127.0.0.1:18080/v1/console/requests/$denied_id/risk-advice)
    [[ "$advisor_denied" == *'"decision":"denied"'* && "$advisor_denied" == *'"divergent":true'* ]]
    denied_after_advice=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/requests/$denied_id)
    [[ "$denied_after_advice" == *'"state":"denied"'* ]]
    kill "$advisor_pid"
    wait "$advisor_pid" 2>/dev/null || true
    advisor_pid=''
    advisor_unavailable=$(curl --fail --silent -H "Authorization: Bearer $approver_token" http://127.0.0.1:18080/v1/console/requests/$denied_id/risk-advice)
    [[ "$advisor_unavailable" == *'"status":"unavailable"'* && "$advisor_unavailable" == *'"decision":"denied"'* ]]
  fi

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
  resumed_events=$(curl --silent --max-time 2 -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/requests/$approved_id/stream?after=1" || true)
  [[ "$resumed_events" == *'"kind":"completed"'* && "$resumed_events" != *'id: 1'* ]]

  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$read_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$reader_id/policy >/dev/null
  auto_body=${read_body/spec03-denied/spec03-preapproved}
  auto_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$auto_body" http://127.0.0.1:18080/v1/requests)
  auto_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$auto_request")
  wait_state "$auto_id" completed

  sensitive_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Inspected row","template":{"table":"sentry_sensitive_rows","columns":["id","public_name","secret","payload"],"aliases":{"public_name":"display_name"},"parameters":[],"limit":10}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  sensitive_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sensitive_operation")
  huge_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Oversized cell","template":{"table":"sentry_sensitive_rows","columns":["huge_text"],"parameters":[],"limit":10}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  huge_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$huge_operation")
  error_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Synthetic database error","template":{"table":"sentry_error_rows","columns":["secret"],"parameters":[],"limit":10}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  error_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$error_operation")
  bulk_dataset_rows=${SENTRY_TEST_BULK_ROWS:-10000}
  bulk_rows=${SENTRY_TEST_BULK_OUTPUT_ROWS:-$bulk_dataset_rows}
  [[ "$bulk_rows" -ge 1 && "$bulk_rows" -le "$bulk_dataset_rows" ]]
  bulk_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"name\":\"Bulk stream\",\"template\":{\"table\":\"sentry_bulk_rows\",\"columns\":[\"id\",\"status\"],\"parameters\":[],\"limit\":$bulk_rows}}" http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  bulk_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$bulk_operation")
  [[ -n "$sensitive_id" && -n "$huge_id" && -n "$bulk_id" && -n "$error_id" ]]
  bulk_status_action=${SENTRY_BENCH_STATUS_ACTION:-allow}
  [[ "$bulk_status_action" == allow || "$bulk_status_action" == mask ]]
  inspection_policy="{\"rules\":[{\"operation_id\":\"$read_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$sensitive_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$huge_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$bulk_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$error_id\",\"revision\":1,\"class\":\"preapproved\"}],\"result\":{\"fields\":[{\"path\":[\"id\"],\"action\":\"allow\"},{\"path\":[\"status\"],\"action\":\"$bulk_status_action\"},{\"path\":[\"public_name\"],\"action\":\"allow\"},{\"path\":[\"secret\"],\"action\":\"mask\"},{\"path\":[\"payload\",\"safe\"],\"action\":\"allow\"},{\"path\":[\"payload\",\"secret\"],\"action\":\"remove\"},{\"path\":[\"huge_text\"],\"action\":\"allow\"}]}}"
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "$inspection_policy" http://127.0.0.1:18080/v1/connections/$reader_id/policy >/dev/null
  inspected_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$reader_id\",\"operation_id\":\"$sensitive_id\",\"revision\":1,\"parameters\":{},\"purpose\":\"inspection\",\"idempotency_key\":\"spec04-inspected\",\"deadline_epoch\":$deadline_epoch}"
  inspected_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$inspected_body" http://127.0.0.1:18080/v1/requests)
  inspected_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$inspected_request")
  wait_state "$inspected_request_id" completed
  inspected_rows=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/results/$inspected_request_id/rows)
  [[ "$inspected_rows" == *'"display_name":"visible"'* && "$inspected_rows" == *'"secret":"***"'* && "$inspected_rows" == *'"safe":"allowed"'* ]]
  operator_preview=$(curl --fail --silent -H "Authorization: Bearer $approver_token" "http://127.0.0.1:18080/v1/results/$inspected_request_id/page?limit=10&max_bytes=4096")
  [[ "$operator_preview" == *'"secret":"***"'* && "$operator_preview" == *'"safe":"allowed"'* && "$operator_preview" != *SENTINEL* ]]
  [[ "$inspected_rows" != *SENTINEL* && "$inspected_rows" != *unexpected* && "$inspected_rows" != *public_name* ]]
  inspected_metadata=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/results/$inspected_request_id)
  inspected_events=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/requests/$inspected_request_id/events)
  [[ "$inspected_metadata" != *SENTINEL* && "$inspected_events" != *SENTINEL* ]]
  if grep -q 'SENTINEL_TOP\|SENTINEL_NESTED\|SENTINEL_UNEXPECTED' "$SENTRY_DATA_DIR/sentry.db" "$smoke_dir/service.log"; then
    echo 'inspected sentinel leaked into persistence or logs' >&2
    exit 1
  fi
  huge_body=${inspected_body/$sensitive_id/$huge_id}
  huge_body=${huge_body/spec04-inspected/spec04-oversized}
  huge_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$huge_body" http://127.0.0.1:18080/v1/requests)
  huge_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$huge_request")
  wait_state "$huge_request_id" failed
  huge_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/results/$huge_request_id/rows)
  [[ "$huge_status" == 404 ]]
  error_body=${inspected_body/$sensitive_id/$error_id}
  error_body=${error_body/spec04-inspected/spec04-error}
  error_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$error_body" http://127.0.0.1:18080/v1/requests)
  error_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$error_request")
  wait_state "$error_request_id" failed
  error_events=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/requests/$error_request_id/events)
  [[ "$error_events" != *SENTINEL_ERROR* ]]
  if grep -q 'SENTINEL_ERROR' "$smoke_dir/service.log" "$SENTRY_DATA_DIR/sentry.db"; then
    echo 'database error text leaked into logs or persistence' >&2
    exit 1
  fi
  bulk_body=${inspected_body/$sensitive_id/$bulk_id}
  bulk_body=${bulk_body/spec04-inspected/spec04-bulk}
  (
    while kill -0 "$smoke_pid" 2>/dev/null; do
      service_rss=$(awk '/VmRSS:/ {print $2}' "/proc/$smoke_pid/status" 2>/dev/null || true)
      worker_rss=0
      for worker_to_sample in $(pgrep -P "$smoke_pid" -f sentry-worker || true); do
        candidate_rss=$(awk '/VmRSS:/ {print $2}' "/proc/$worker_to_sample/status" 2>/dev/null || true)
        if [[ "${candidate_rss:-0}" -gt "$worker_rss" ]]; then worker_rss=$candidate_rss; fi
      done
      printf '%s %s\n' "${service_rss:-0}" "${worker_rss:-0}"
      sleep 0.02
    done
  ) >"$smoke_dir/rss.samples" &
  rss_sampler_pid=$!
  bulk_start_ns=$(date +%s%N)
  bulk_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$bulk_body" http://127.0.0.1:18080/v1/requests)
  bulk_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$bulk_request")
  wait_state "$bulk_request_id" completed
  bulk_end_ns=$(date +%s%N)
  bulk_rows_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/results/$bulk_request_id/rows)
  [[ "$bulk_rows_status" == 413 ]]
  bulk_stream_start_ns=$(date +%s%N)
  bulk_ttfb_s=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -o "$smoke_dir/bulk.ndjson" -w '%{time_starttransfer}' http://127.0.0.1:18080/v1/results/$bulk_request_id/stream)
  bulk_stream_end_ns=$(date +%s%N)
  grep -q "\"complete\":true,\"row_count\":$bulk_rows" "$smoke_dir/bulk.ndjson"
  [[ $(grep -c '"sequence":' "$smoke_dir/bulk.ndjson") -gt 1 ]]
  curl --silent --limit-rate 1k --max-time 1 -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/results/$bulk_request_id/stream >/dev/null || true
  kill "$rss_sampler_pid" 2>/dev/null || true
  wait "$rss_sampler_pid" 2>/dev/null || true
  read -r max_service_rss max_worker_rss < <(awk '{if($1>s)s=$1;if($2>w)w=$2} END {print s+0,w+0}' "$smoke_dir/rss.samples")
  bulk_ttfb_ms=$(awk -v seconds="$bulk_ttfb_s" 'BEGIN {printf "%.0f",seconds*1000}')
  echo "inspection benchmark: dataset_rows=$bulk_dataset_rows rows=$bulk_rows result_bytes=$(wc -c <"$smoke_dir/bulk.ndjson") first_safe_ms=$(( (bulk_stream_start_ns-bulk_start_ns)/1000000 + bulk_ttfb_ms )) execution_ms=$(( (bulk_end_ns-bulk_start_ns)/1000000 )) delivery_ms=$(( (bulk_stream_end_ns-bulk_start_ns)/1000000 )) peak_service_rss_kib=$max_service_rss peak_worker_rss_kib=$max_worker_rss"
  [[ "$max_service_rss" -lt 262144 && "$max_worker_rss" -lt 262144 ]]
  curl --fail --silent http://127.0.0.1:18080/health/ready | grep -q '"status":"ready"'

  first_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$bulk_request_id/page?limit=50&tokenizer=cl100k_base&max_tokens=600")
  page_cursor=$(sed -n 's/.*"next_cursor":"\([^"]*\)".*/\1/p' <<<"$first_page")
  reported_tokens=$(sed -n 's/.*"tokens":\([0-9]*\).*/\1/p' <<<"$first_page")
  reported_bytes=$(sed -n 's/.*"bytes":\([0-9]*\).*/\1/p' <<<"$first_page")
  actual_tokens=$(printf '%s' "$first_page" | "$build_dir/sentry-token-count")
  actual_bytes=$(printf '%s' "$first_page" | wc -c)
  [[ -n "$page_cursor" && "$reported_tokens" == "$actual_tokens" && "$reported_bytes" == "$actual_bytes" && "$actual_tokens" -le 600 ]]
  [[ "$first_page" == *'"partial":true'* && "$first_page" == *'"truncated":true'* ]]
  second_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$bulk_request_id/page?cursor=$page_cursor&tokenizer=cl100k_base&max_tokens=600")
  [[ "$second_page" == *'"rows":['* && "$second_page" != "$first_page" ]]
  other_cursor_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $approver_token" "http://127.0.0.1:18080/v1/results/$bulk_request_id/page?cursor=$page_cursor")
  [[ "$other_cursor_status" == 400 ]]
  unknown_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$bulk_request_id/page?limit=50&max_bytes=1024")
  [[ "$unknown_page" == *'"tokenizer":"unknown"'* && "$unknown_page" == *'"estimated":true'* ]]

  listing_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Masked status listing","template":{"table":"sentry_status_totals","columns":["id","status","customer_id"],"parameters":[],"limit":1001}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  listing_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$listing_operation")
  group_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Status totals","template":{"table":"sentry_status_totals","columns":["status","count"],"parameters":[],"limit":10,"transform":{"kind":"group_count","by":"status","min_group_size":2}}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  group_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$group_operation")
  count_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Total count","template":{"table":"sentry_status_totals","columns":["count"],"parameters":[],"limit":1,"transform":{"kind":"count","min_count":2}}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  count_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$count_operation")
  rare_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Thresholded count","template":{"table":"sentry_status_totals","columns":["count"],"parameters":[{"name":"status","column":"status","kind":"text","max_length":16}],"limit":1,"transform":{"kind":"count","min_count":2}}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  rare_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$rare_operation")
  [[ -n "$listing_id" && -n "$group_id" && -n "$count_id" && -n "$rare_id" ]]
  aggregate_policy="{\"rules\":[{\"operation_id\":\"$listing_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$group_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$count_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$rare_id\",\"revision\":1,\"class\":\"preapproved\"}],\"result\":{\"fields\":[{\"path\":[\"id\"],\"action\":\"allow\"},{\"path\":[\"status\"],\"action\":\"allow\"},{\"path\":[\"customer_id\"],\"action\":\"mask\"},{\"path\":[\"count\"],\"action\":\"allow\"}]}}"
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "$aggregate_policy" http://127.0.0.1:18080/v1/connections/$reader_id/policy >/dev/null
  reference_totals=$("$build_dir/sentry-pg-fixture" status_totals "$SENTRY_TEST_PG_URL")
  [[ "$reference_totals" == *'closed=500'* && "$reference_totals" == *'open=500'* && "$reference_totals" == *'rare=1'* ]]
  transform_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$reader_id\",\"operation_id\":\"$group_id\",\"revision\":1,\"parameters\":{},\"purpose\":\"status totals\",\"idempotency_key\":\"spec05-group\",\"deadline_epoch\":$deadline_epoch}"
  group_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$transform_body" http://127.0.0.1:18080/v1/requests)
  group_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$group_request")
  wait_state "$group_request_id" completed
  group_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$group_request_id/page?tokenizer=cl100k_base")
  [[ $(grep -o '"count":500' <<<"$group_page" | wc -l) == 2 && "$group_page" == *'"status":"closed"'* && "$group_page" == *'"status":"open"'* && "$group_page" != *'"status":"rare"'* ]]
  [[ "$group_page" == *'"kind":"thresholded_groups"'* && "$group_page" == *'"partial":true'* && "$group_page" != *customer_id* ]]
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/spec06_client_smoke.py result "$agent_token" "$approver_token" "$group_request_id"
  count_body=${transform_body/$group_id/$count_id}
  count_body=${count_body/spec05-group/spec05-count}
  count_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$count_body" http://127.0.0.1:18080/v1/requests)
  count_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$count_request")
  wait_state "$count_request_id" completed
  count_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$count_request_id/page?tokenizer=cl100k_base")
  [[ "$count_page" == *'"count":1001'* && "$count_page" == *'"partial":false'* ]]
  rare_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$reader_id\",\"operation_id\":\"$rare_id\",\"revision\":1,\"parameters\":{\"status\":\"rare\"},\"purpose\":\"status totals\",\"idempotency_key\":\"spec05-rare\",\"deadline_epoch\":$deadline_epoch}"
  rare_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$rare_body" http://127.0.0.1:18080/v1/requests)
  rare_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$rare_request")
  wait_state "$rare_request_id" completed
  rare_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$rare_request_id/page?tokenizer=cl100k_base")
  [[ "$rare_page" == *'"count":null'* && "$rare_page" == *'"partial":true'* ]]
  listing_body=${transform_body/$group_id/$listing_id}
  listing_body=${listing_body/spec05-group/spec05-listing}
  listing_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$listing_body" http://127.0.0.1:18080/v1/requests)
  listing_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$listing_request")
  wait_state "$listing_request_id" completed
  curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/results/$listing_request_id/stream >"$smoke_dir/listing.ndjson"
  [[ $(grep -o '"customer_id":"\*\*\*"' "$smoke_dir/listing.ndjson" | wc -l) == 1001 ]]
  listing_tokens=$("$build_dir/sentry-token-count" <"$smoke_dir/listing.ndjson")
  aggregate_tokens=$(printf '%s' "$group_page" | "$build_dir/sentry-token-count")
  reduction_pct=$(( 100 - aggregate_tokens * 100 / listing_tokens ))
  echo "preprocessing benchmark: tokenizer=cl100k_base listing_tokens=$listing_tokens aggregate_tokens=$aggregate_tokens reduction_pct=$reduction_pct"
  [[ "$reduction_pct" -ge 90 ]]

  slow_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Slow test read","template":{"table":"sentry_slow_orders","columns":["id","status"],"parameters":[],"limit":10}}' http://127.0.0.1:18080/v1/connections/$reader_id/operations)
  slow_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$slow_operation")
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$read_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$slow_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$reader_id/policy >/dev/null
  revoked_result_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/results/$bulk_request_id/stream)
  [[ "$revoked_result_status" == 404 ]]
  # A previous run kills its worker with -9; PostgreSQL finishes that pg_sleep(15) on its own.
  for _ in {1..300}; do
    [[ $("$build_dir/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") == 0 ]] && break
    sleep 0.1
  done
  slow_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$reader_id\",\"operation_id\":\"$slow_id\",\"revision\":1,\"parameters\":{},\"purpose\":\"smoke\",\"idempotency_key\":\"spec03-cancel\",\"deadline_epoch\":$deadline_epoch}"
  slow_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$slow_body" http://127.0.0.1:18080/v1/requests)
  cancel_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$slow_request")
  wait_state "$cancel_id" executing
  for _ in {1..50}; do
    [[ $("$build_dir/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") -gt 0 ]] && break
    sleep 0.1
  done
  [[ $("$build_dir/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") -gt 0 ]]
  curl --fail --silent -H "Authorization: Bearer $agent_token" -X POST http://127.0.0.1:18080/v1/requests/$cancel_id/cancel >/dev/null
  wait_state "$cancel_id" cancelled_confirmed
  for _ in {1..50}; do
    [[ $("$build_dir/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") == 0 ]] && break
    sleep 0.1
  done
  [[ $("$build_dir/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") == 0 ]]
  reuse_body=${read_body/spec03-denied/spec03-reuse}
  reuse_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$reuse_body" http://127.0.0.1:18080/v1/requests)
  reuse_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$reuse_request")
  wait_state "$reuse_id" completed

  crash_body=${slow_body/spec03-cancel/spec03-worker-crash}
  crash_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$crash_body" http://127.0.0.1:18080/v1/requests)
  crash_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$crash_request")
  wait_state "$crash_id" executing
  for _ in {1..50}; do
    [[ $("$build_dir/sentry-pg-fixture" active "$SENTRY_TEST_PG_URL") -gt 0 ]] && break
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
http_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"kind":"http","name":"Controlled REST API","endpoint":{"scheme":"http","host":"127.0.0.1","port":18081,"base_path":"/api"},"password":"http-smoke-secret"}' http://127.0.0.1:18080/v1/connections)
http_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_connection")
[[ -n "$http_connection_id" && "$http_connection" == *'"kind":"http"'* && "$http_connection" != *http-smoke-secret* ]]
curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$http_connection_id/grants >/dev/null
curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$approver_id\",\"role\":\"approve\"}" http://127.0.0.1:18080/v1/connections/$http_connection_id/grants >/dev/null
http_get_operation=$(curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"GET order","template":{"method":"get","path":"/orders","headers":{},"parameters":[{"name":"id","kind":"integer","max_length":null}],"response_fields":["status"],"max_request_bytes":1024,"max_response_bytes":4096,"timeout_ms":1000,"effect":"read"}}' http://127.0.0.1:18080/v1/connections/$http_connection_id/operations)
http_get_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_get_operation")
[[ -n "$http_get_id" ]]
http_policy=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$http_get_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$http_connection_id/policy)
[[ "$http_policy" == *'"version":2'* ]]
wait_http_state() {
  local id=$1 desired=$2 body
  for _ in {1..100}; do
    body=$(curl --fail --silent -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/requests/$id)
    [[ "$body" == *"\"state\":\"$desired\""* ]] && return 0
    sleep 0.1
  done
  echo "HTTP request $id did not reach $desired: $body" >&2
  return 1
}
http_deadline=$(( $(date +%s) + 5 ))
http_get_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$http_connection_id\",\"operation_id\":\"$http_get_id\",\"revision\":1,\"parameters\":{\"id\":7},\"purpose\":\"http smoke\",\"idempotency_key\":\"http-get\",\"deadline_epoch\":$http_deadline}"
http_get_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$http_get_body" http://127.0.0.1:18080/v1/requests)
http_get_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_get_request")
wait_http_state "$http_get_request_id" completed
http_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$http_get_request_id/page?limit=10&max_bytes=4096")
[[ "$http_page" == *'"status":"open"'* && "$http_page" == *'"transform":"http_response"'* ]]
http_post_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"POST order","template":{"method":"post","path":"/orders","headers":{},"parameters":[{"name":"id","kind":"integer","max_length":null}],"response_fields":["status"],"max_request_bytes":1024,"max_response_bytes":4096,"timeout_ms":1000,"effect":"external_write","send_idempotency_key":true}}' http://127.0.0.1:18080/v1/connections/$http_connection_id/operations)
http_post_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_post_operation")
http_test_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"kind":"http","name":"Segregated REST test","endpoint":{"scheme":"http","host":"127.0.0.1","port":18082,"base_path":"/api"},"password":"http-test-secret","test_target":true}' http://127.0.0.1:18080/v1/connections)
http_test_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_test_connection")
[[ -n "$http_test_id" && "$http_test_connection" == *'"test_target":true'* && "$http_test_connection" != *http-test-secret* ]]
http_test_grant_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$http_test_id/grants)
[[ "$http_test_grant_status" == 400 ]]
http_simulation_body="{\"test_connection_id\":\"$http_test_id\",\"parameters\":{\"id\":9}}"
http_prod_before=$(curl --fail --silent http://127.0.0.1:18081/metrics)
http_simulation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "$http_simulation_body" http://127.0.0.1:18080/v1/operations/$http_post_id/revisions/1/simulate)
[[ "$http_simulation" == *'"outcome":"completed"'* && "$http_simulation" == *'"predicted_effect":"external_write_on_test_target"'* ]]
[[ $(curl --fail --silent http://127.0.0.1:18081/metrics) == "$http_prod_before" ]]
[[ $(curl --fail --silent http://127.0.0.1:18082/metrics) == *'"writes":1'* ]]
curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$http_post_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$http_connection_id/policy >/dev/null
http_post_body=${http_get_body/\"operation_id\":\"$http_get_id\"/\"operation_id\":\"$http_post_id\"}
http_post_body=${http_post_body/http-get/http-post}
http_post_deadline=$(( $(date +%s) + 5 ))
http_post_body=${http_post_body/$http_deadline/$http_post_deadline}
http_post_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$http_post_body" http://127.0.0.1:18080/v1/requests)
http_post_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_post_request")
wait_http_state "$http_post_request_id" completed
[[ $(curl --fail --silent http://127.0.0.1:18081/metrics) == *'"writes":1'* ]]
http_slow_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"POST slow order","template":{"method":"post","path":"/slow","headers":{},"parameters":[{"name":"id","kind":"integer","max_length":null}],"response_fields":["status"],"max_request_bytes":1024,"max_response_bytes":4096,"timeout_ms":200,"effect":"external_write","send_idempotency_key":true}}' http://127.0.0.1:18080/v1/connections/$http_connection_id/operations)
http_slow_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_slow_operation")
curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$http_slow_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$http_connection_id/policy >/dev/null
http_slow_body=${http_get_body/\"operation_id\":\"$http_get_id\"/\"operation_id\":\"$http_slow_id\"}
http_slow_body=${http_slow_body/http-get/http-slow}
http_slow_deadline=$(( $(date +%s) + 5 ))
http_slow_body=${http_slow_body/$http_deadline/$http_slow_deadline}
http_slow_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$http_slow_body" http://127.0.0.1:18080/v1/requests)
http_slow_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_slow_request")
wait_http_state "$http_slow_request_id" outcome_unknown
retry_write_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"retry":true}' http://127.0.0.1:18080/v1/requests/$http_slow_request_id/reconcile)
[[ "$retry_write_status" == 409 ]]
sleep 1.2
[[ $(curl --fail --silent http://127.0.0.1:18081/metrics) == *'"writes":2'* ]]
http_redirect_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"GET redirect","template":{"method":"get","path":"/redirect","headers":{},"parameters":[],"response_fields":["status"],"max_request_bytes":1024,"max_response_bytes":4096,"timeout_ms":1000,"effect":"read"}}' http://127.0.0.1:18080/v1/connections/$http_connection_id/operations)
http_redirect_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_redirect_operation")
curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$http_redirect_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$http_connection_id/policy >/dev/null
http_redirect_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$http_connection_id\",\"operation_id\":\"$http_redirect_id\",\"revision\":1,\"parameters\":{},\"purpose\":\"redirect test\",\"idempotency_key\":\"http-redirect\",\"deadline_epoch\":$(( $(date +%s) + 5 ))}"
http_redirect_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$http_redirect_body" http://127.0.0.1:18080/v1/requests)
http_redirect_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$http_redirect_request")
wait_http_state "$http_redirect_request_id" failed
[[ $(curl --fail --silent http://127.0.0.1:18081/metrics) == *'"leak_hits":0'* ]]
curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$http_connection_id/revoke >/dev/null
http_revoked_body=${http_get_body/http-get/http-revoked}
http_revoked_body=${http_revoked_body/$http_deadline/$(( $(date +%s) + 5 ))}
http_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$http_revoked_body" http://127.0.0.1:18080/v1/requests)
[[ "$http_revoked_status" == 403 || "$http_revoked_status" == 404 ]]
echo_wrong_status=$(curl --silent -o /dev/null -w '%{http_code}' -H 'Authorization: Bearer wrong' 'http://127.0.0.1:18083/echo?message=safe')
[[ "$echo_wrong_status" == 401 ]]
echo_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"kind":"http","name":"SDK echo example","endpoint":{"scheme":"http","host":"127.0.0.1","port":18083,"base_path":"/"},"password":"sentry-echo-test-secret"}' http://127.0.0.1:18080/v1/connections)
echo_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$echo_connection")
[[ -n "$echo_connection_id" ]]
curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$echo_connection_id/grants >/dev/null
echo_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"SDK echo read","template":{"method":"get","path":"/echo","headers":{},"parameters":[{"name":"message","kind":"text","max_length":128}],"response_fields":["message"],"max_request_bytes":1024,"max_response_bytes":4096,"timeout_ms":1000,"effect":"read"}}' http://127.0.0.1:18080/v1/connections/$echo_connection_id/operations)
echo_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$echo_operation")
[[ -n "$echo_operation_id" ]]
echo_bad_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Undeclared write","template":{"method":"post","path":"/echo","headers":{},"parameters":[],"response_fields":["message"],"max_request_bytes":1024,"max_response_bytes":4096,"timeout_ms":1000,"effect":"read"}}' http://127.0.0.1:18080/v1/connections/$echo_connection_id/operations)
[[ "$echo_bad_status" == 400 ]]
curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$echo_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$echo_connection_id/policy >/dev/null
echo_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$echo_connection_id\",\"operation_id\":\"$echo_operation_id\",\"revision\":1,\"parameters\":{\"message\":\"safe\"},\"purpose\":\"SDK conformance\",\"idempotency_key\":\"sdk-echo\",\"deadline_epoch\":$(( $(date +%s) + 5 ))}"
echo_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$echo_body" http://127.0.0.1:18080/v1/requests)
echo_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$echo_request")
wait_http_state "$echo_request_id" completed
echo_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$echo_request_id/page?limit=10&max_bytes=4096")
[[ "$echo_page" == *'"message":"safe"'* ]]
curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$echo_connection_id/revoke >/dev/null
echo_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$echo_request_id/page?limit=10&max_bytes=4096")
[[ "$echo_revoked_status" == 404 ]]
for refused_file in "$SENTRY_SQLITE_ALLOWED_ROOT/internal-alias.db" "$SENTRY_SQLITE_ALLOWED_ROOT/internal-hardlink.db" "$SENTRY_SQLITE_ALLOWED_ROOT/internal-backup.db" "$SENTRY_DATA_DIR/sentry.db"; do
  sqlite_refused_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"sqlite\",\"name\":\"Blocked alias\",\"endpoint\":{\"path\":\"$refused_file\"}}" http://127.0.0.1:18080/v1/connections)
  [[ "$sqlite_refused_status" == 400 ]]
done
sqlite_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"sqlite\",\"name\":\"External SQLite\",\"endpoint\":{\"path\":\"$SENTRY_SQLITE_ALLOWED_ROOT/orders.db\"}}" http://127.0.0.1:18080/v1/connections)
sqlite_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqlite_connection")
[[ -n "$sqlite_connection_id" && "$sqlite_connection" == *'"kind":"sqlite"'* ]]
curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$sqlite_connection_id/grants >/dev/null
curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$approver_id\",\"role\":\"approve\"}" http://127.0.0.1:18080/v1/connections/$sqlite_connection_id/grants >/dev/null
sqlite_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"SQLite orders","template":{"table":"orders","columns":[{"name":"id","kind":"integer"},{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"parameters":[{"name":"customer_id","column":"customer_id","kind":"integer","max_length":null}],"limit":10,"timeout_ms":1000}}' http://127.0.0.1:18080/v1/connections/$sqlite_connection_id/operations)
sqlite_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqlite_operation")
[[ -n "$sqlite_operation_id" ]]
sqlite_system_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"SQLite system table","template":{"table":"sqlite_master","columns":[{"name":"name","kind":"text"}],"parameters":[],"limit":10,"timeout_ms":1000}}' http://127.0.0.1:18080/v1/connections/$sqlite_connection_id/operations)
[[ "$sqlite_system_status" == 400 ]]
curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$sqlite_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$sqlite_connection_id/policy >/dev/null
sqlite_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$sqlite_connection_id\",\"operation_id\":\"$sqlite_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"sqlite smoke\",\"idempotency_key\":\"sqlite-get\",\"deadline_epoch\":$(( $(date +%s) + 5 ))}"
sqlite_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$sqlite_body" http://127.0.0.1:18080/v1/requests)
sqlite_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqlite_request")
wait_http_state "$sqlite_request_id" completed
sqlite_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$sqlite_request_id/page?limit=10&max_bytes=4096")
[[ "$sqlite_page" == *'"status":"open"'* && "$sqlite_page" == *'"status":"paid"'* && "$sqlite_page" == *'"paid":true'* ]]
curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$sqlite_connection_id/revoke >/dev/null
sqlite_revoked_body=${sqlite_body/sqlite-get/sqlite-revoked}
sqlite_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$sqlite_revoked_body" http://127.0.0.1:18080/v1/requests)
[[ "$sqlite_revoked_status" == 403 || "$sqlite_revoked_status" == 404 ]]
if [[ -n "${SENTRY_TEST_MONGO_PORT:-}" ]]; then
  mongo_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"mongo\",\"name\":\"Controlled MongoDB\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_MONGO_PORT,\"database\":\"sentry_test\",\"username\":\"sentry_reader\"},\"password\":\"SentryMongoReader2026\"}" http://127.0.0.1:18080/v1/connections)
  mongo_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$mongo_connection")
  [[ -n "$mongo_connection_id" && "$mongo_connection" == *'"kind":"mongo"'* && "$mongo_connection" != *SentryMongoReader2026* ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$mongo_connection_id/grants >/dev/null
  mongo_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"MongoDB orders","template":{"collection":"orders","columns":[{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"parameters":[{"name":"customer_id","field":"customer_id","kind":"integer"}],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$mongo_connection_id/operations)
  mongo_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$mongo_operation")
  [[ -n "$mongo_operation_id" ]]
  mongo_system_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"System collection","template":{"collection":"system.users","columns":[{"name":"user","kind":"text"}],"parameters":[],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$mongo_connection_id/operations)
  [[ "$mongo_system_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$mongo_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$mongo_connection_id/policy >/dev/null
  mongo_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$mongo_connection_id\",\"operation_id\":\"$mongo_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"mongo smoke\",\"idempotency_key\":\"mongo-get\",\"deadline_epoch\":$(( $(date +%s) + 10 ))}"
  mongo_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$mongo_body" http://127.0.0.1:18080/v1/requests)
  mongo_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$mongo_request")
  wait_http_state "$mongo_request_id" completed
  mongo_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$mongo_request_id/page?limit=10&max_bytes=4096")
  [[ "$mongo_page" == *'"status":"open"'* && "$mongo_page" == *'"status":"paid"'* && "$mongo_page" == *'"paid":true'* ]]
  mongo_aggregate=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"MongoDB counts","template":{"collection":"orders","columns":[{"name":"status","kind":"text"},{"name":"total","kind":"integer"}],"parameters":[{"name":"customer_id","field":"customer_id","kind":"integer"}],"limit":10,"timeout_ms":5000,"count_by":{"source_field":"status","count_field":"total","scan_limit":10}}}' http://127.0.0.1:18080/v1/connections/$mongo_connection_id/operations)
  mongo_aggregate_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$mongo_aggregate")
  [[ -n "$mongo_aggregate_id" ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$mongo_aggregate_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$mongo_connection_id/policy >/dev/null
  mongo_aggregate_body=${mongo_body/$mongo_operation_id/$mongo_aggregate_id}
  mongo_aggregate_body=${mongo_aggregate_body/mongo-get/mongo-aggregate}
  mongo_aggregate_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$mongo_aggregate_body" http://127.0.0.1:18080/v1/requests)
  mongo_aggregate_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$mongo_aggregate_request")
  wait_http_state "$mongo_aggregate_request_id" completed
  mongo_aggregate_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$mongo_aggregate_request_id/page?limit=10&max_bytes=4096")
  [[ "$mongo_aggregate_page" == *'"total":1'* && "$mongo_aggregate_page" == *'"partial":true'* && "$mongo_aggregate_page" == *'"kind":"bounded_scan"'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$mongo_connection_id/revoke >/dev/null
  mongo_revoked_body=${mongo_aggregate_body/mongo-aggregate/mongo-revoked}
  mongo_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$mongo_revoked_body" http://127.0.0.1:18080/v1/requests)
  [[ "$mongo_revoked_status" == 403 || "$mongo_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_REDIS_PORT:-}" && -n "${SENTRY_TEST_MEMCACHED_PORT:-}" ]]; then
  for kv_kind in redis memcached; do
    if [[ "$kv_kind" == redis ]]; then
      kv_port=$SENTRY_TEST_REDIS_PORT
      kv_secret=',"password":"SentryRedis2026"'
      kv_command=mget
    else
      kv_port=$SENTRY_TEST_MEMCACHED_PORT
      kv_secret=''
      kv_command=get
    fi
    kv_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"$kv_kind\",\"name\":\"Controlled $kv_kind\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$kv_port}$kv_secret}" http://127.0.0.1:18080/v1/connections)
    kv_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$kv_connection")
    [[ -n "$kv_connection_id" && "$kv_connection" == *"\"kind\":\"$kv_kind\""* && "$kv_connection" != *SentryRedis2026* ]]
    curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$kv_connection_id/grants >/dev/null
    kv_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"name\":\"$kv_kind read\",\"template\":{\"command\":\"$kv_command\",\"key_prefix\":\"orders:\",\"max_keys\":2,\"max_value_bytes\":1024,\"timeout_ms\":1000}}" http://127.0.0.1:18080/v1/connections/$kv_connection_id/operations)
    kv_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$kv_operation")
    [[ -n "$kv_operation_id" ]]
    kv_bad_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Bad command","template":{"command":"flushall","key_prefix":"orders:","max_keys":2,"max_value_bytes":1024,"timeout_ms":1000}}' http://127.0.0.1:18080/v1/connections/$kv_connection_id/operations)
    [[ "$kv_bad_status" == 400 ]]
    curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$kv_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$kv_connection_id/policy >/dev/null
    kv_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$kv_connection_id\",\"operation_id\":\"$kv_operation_id\",\"revision\":1,\"parameters\":{\"keys\":[\"7\",\"8\"]},\"purpose\":\"key value smoke\",\"idempotency_key\":\"$kv_kind-get\",\"deadline_epoch\":$(( $(date +%s) + 5 ))}"
    kv_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$kv_body" http://127.0.0.1:18080/v1/requests)
    kv_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$kv_request")
    wait_http_state "$kv_request_id" completed
    kv_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$kv_request_id/page?limit=10&max_bytes=4096")
    [[ "$kv_page" == *'"key":"orders:7"'* && "$kv_page" == *'"value":"open"'* && "$kv_page" == *'"key":"orders:8"'* && "$kv_page" == *'"value":"paid"'* ]]
    curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$kv_connection_id/revoke >/dev/null
    kv_revoked_body=${kv_body/$kv_kind-get/$kv_kind-revoked}
    kv_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$kv_revoked_body" http://127.0.0.1:18080/v1/requests)
    [[ "$kv_revoked_status" == 403 || "$kv_revoked_status" == 404 ]]
  done
fi
if [[ -n "${SENTRY_TEST_ELASTICSEARCH_PORT:-}" ]]; then
  elastic_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"elasticsearch\",\"name\":\"Controlled Elasticsearch\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_ELASTICSEARCH_PORT}}" http://127.0.0.1:18080/v1/connections)
  elastic_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$elastic_connection")
  [[ -n "$elastic_connection_id" && "$elastic_connection" == *'"kind":"elasticsearch"'* ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$elastic_connection_id/grants >/dev/null
  elastic_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Elasticsearch orders","template":{"index":"orders-test","fields":[{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"parameters":[{"name":"customer_id","field":"customer_id","kind":"integer"}],"from":0,"size":10,"timeout_ms":3000}}' http://127.0.0.1:18080/v1/connections/$elastic_connection_id/operations)
  elastic_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$elastic_operation")
  [[ -n "$elastic_operation_id" ]]
  elastic_bad_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Wildcard index","template":{"index":"orders-*","fields":[{"name":"status","kind":"text"}],"parameters":[],"from":0,"size":10,"timeout_ms":3000}}' http://127.0.0.1:18080/v1/connections/$elastic_connection_id/operations)
  [[ "$elastic_bad_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$elastic_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$elastic_connection_id/policy >/dev/null
  elastic_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$elastic_connection_id\",\"operation_id\":\"$elastic_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"search smoke\",\"idempotency_key\":\"elastic-search\",\"deadline_epoch\":$(( $(date +%s) + 7 ))}"
  elastic_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$elastic_body" http://127.0.0.1:18080/v1/requests)
  elastic_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$elastic_request")
  wait_http_state "$elastic_request_id" completed
  elastic_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$elastic_request_id/page?limit=10&max_bytes=4096")
  [[ "$elastic_page" == *'"status":"open"'* && "$elastic_page" == *'"status":"paid"'* && "$elastic_page" == *'"paid":true'* ]]
  elastic_terms=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Elasticsearch terms","template":{"index":"orders-test","fields":[{"name":"status","kind":"text"},{"name":"count","kind":"integer"}],"parameters":[{"name":"customer_id","field":"customer_id","kind":"integer"}],"from":0,"size":10,"timeout_ms":3000,"terms":{"field":"status","key_field":"status","count_field":"count","size":2,"shard_size":2}}}' http://127.0.0.1:18080/v1/connections/$elastic_connection_id/operations)
  elastic_terms_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$elastic_terms")
  [[ -n "$elastic_terms_id" ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$elastic_terms_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$elastic_connection_id/policy >/dev/null
  elastic_terms_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$elastic_connection_id\",\"operation_id\":\"$elastic_terms_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"search terms smoke\",\"idempotency_key\":\"elastic-terms\",\"deadline_epoch\":$(( $(date +%s) + 7 ))}"
  elastic_terms_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$elastic_terms_body" http://127.0.0.1:18080/v1/requests)
  elastic_terms_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$elastic_terms_request")
  wait_http_state "$elastic_terms_request_id" completed
  elastic_terms_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$elastic_terms_request_id/page?limit=10&max_bytes=4096")
  [[ "$elastic_terms_page" == *'"count":1'* && "$elastic_terms_page" == *'"partial":true'* && "$elastic_terms_page" == *'"kind":"terms_buckets"'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$elastic_connection_id/revoke >/dev/null
  elastic_revoked_body=${elastic_terms_body/elastic-terms/elastic-revoked}
  elastic_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$elastic_revoked_body" http://127.0.0.1:18080/v1/requests)
  [[ "$elastic_revoked_status" == 403 || "$elastic_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_OPENSEARCH_PORT:-}" ]]; then
  open_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"opensearch\",\"name\":\"Controlled OpenSearch\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_OPENSEARCH_PORT}}" http://127.0.0.1:18080/v1/connections)
  open_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$open_connection")
  [[ -n "$open_connection_id" && "$open_connection" == *'"kind":"opensearch"'* ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$open_connection_id/grants >/dev/null
  open_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"OpenSearch orders","template":{"index":"orders-test","fields":[{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"parameters":[{"name":"customer_id","field":"customer_id","kind":"integer"}],"from":0,"size":10,"timeout_ms":3000}}' http://127.0.0.1:18080/v1/connections/$open_connection_id/operations)
  open_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$open_operation")
  [[ -n "$open_operation_id" ]]
  open_bad_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Wildcard index","template":{"index":"orders-*","fields":[{"name":"status","kind":"text"}],"parameters":[],"from":0,"size":10,"timeout_ms":3000}}' http://127.0.0.1:18080/v1/connections/$open_connection_id/operations)
  [[ "$open_bad_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$open_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$open_connection_id/policy >/dev/null
  open_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$open_connection_id\",\"operation_id\":\"$open_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"search smoke\",\"idempotency_key\":\"open-search\",\"deadline_epoch\":$(( $(date +%s) + 7 ))}"
  open_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$open_body" http://127.0.0.1:18080/v1/requests)
  open_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$open_request")
  wait_http_state "$open_request_id" completed
  open_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$open_request_id/page?limit=10&max_bytes=4096")
  [[ "$open_page" == *'"status":"open"'* && "$open_page" == *'"status":"paid"'* && "$open_page" == *'"paid":true'* ]]
  open_terms=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"OpenSearch terms","template":{"index":"orders-test","fields":[{"name":"status","kind":"text"},{"name":"count","kind":"integer"}],"parameters":[{"name":"customer_id","field":"customer_id","kind":"integer"}],"from":0,"size":10,"timeout_ms":3000,"terms":{"field":"status","key_field":"status","count_field":"count","size":2,"shard_size":2}}}' http://127.0.0.1:18080/v1/connections/$open_connection_id/operations)
  open_terms_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$open_terms")
  [[ -n "$open_terms_id" ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$open_terms_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$open_connection_id/policy >/dev/null
  open_terms_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$open_connection_id\",\"operation_id\":\"$open_terms_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"search terms smoke\",\"idempotency_key\":\"open-terms\",\"deadline_epoch\":$(( $(date +%s) + 7 ))}"
  open_terms_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$open_terms_body" http://127.0.0.1:18080/v1/requests)
  open_terms_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$open_terms_request")
  wait_http_state "$open_terms_request_id" completed
  open_terms_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$open_terms_request_id/page?limit=10&max_bytes=4096")
  [[ "$open_terms_page" == *'"count":1'* && "$open_terms_page" == *'"partial":true'* && "$open_terms_page" == *'"kind":"terms_buckets"'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$open_connection_id/revoke >/dev/null
  open_revoked_body=${open_terms_body/open-terms/open-revoked}
  open_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$open_revoked_body" http://127.0.0.1:18080/v1/requests)
  [[ "$open_revoked_status" == 403 || "$open_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_MSSQL_PORT:-}" ]]; then
  sql_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"sql_server\",\"name\":\"Controlled SQL Server\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_MSSQL_PORT,\"database\":\"sentry_test\",\"username\":\"sentry_reader\"},\"password\":\"SentryReader!2026\"}" http://127.0.0.1:18080/v1/connections)
  sql_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sql_connection")
  [[ -n "$sql_connection_id" && "$sql_connection" == *'"kind":"sql_server"'* && "$sql_connection" != *SentryReader* ]]
  sql_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$sql_connection_id/test)
  [[ "$sql_test" == '{"ok":true}' ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$sql_connection_id/grants >/dev/null
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$approver_id\",\"role\":\"approve\"}" http://127.0.0.1:18080/v1/connections/$sql_connection_id/grants >/dev/null
  sql_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"SQL Server orders","template":{"table":"orders","columns":[{"name":"id","kind":"integer"},{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"parameters":[{"name":"customer_id","column":"customer_id","kind":"integer"}],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$sql_connection_id/operations)
  sql_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sql_operation")
  [[ -n "$sql_operation_id" ]]
  sql_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe SQL","template":{"table":"orders;DROP","columns":[{"name":"id","kind":"integer"}],"parameters":[],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$sql_connection_id/operations)
  [[ "$sql_unsafe_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$sql_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$sql_connection_id/policy >/dev/null
  sql_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$sql_connection_id\",\"operation_id\":\"$sql_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"sql smoke\",\"idempotency_key\":\"sql-get\",\"deadline_epoch\":$(( $(date +%s) + 8 ))}"
  sql_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$sql_body" http://127.0.0.1:18080/v1/requests)
  sql_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sql_request")
  wait_http_state "$sql_request_id" completed
  sql_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$sql_request_id/page?limit=10&max_bytes=4096")
  [[ "$sql_page" == *'"status":"open"'* && "$sql_page" == *'"status":"paid"'* && "$sql_page" == *'"paid":true'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$sql_connection_id/revoke >/dev/null
  sql_revoked_body=${sql_body/sql-get/sql-revoked}
  sql_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$sql_revoked_body" http://127.0.0.1:18080/v1/requests)
  [[ "$sql_revoked_status" == 403 || "$sql_revoked_status" == 404 ]]
fi
for sql_kind in mysql mariadb; do
  if [[ "$sql_kind" == mysql ]]; then sql_port=${SENTRY_TEST_MYSQL_PORT:-}; else sql_port=${SENTRY_TEST_MARIADB_PORT:-}; fi
  if [[ -z "$sql_port" ]]; then continue; fi
  mysql_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"$sql_kind\",\"name\":\"Controlled $sql_kind\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$sql_port,\"database\":\"sentry_test\",\"username\":\"sentry_reader\"},\"password\":\"SentryReader2026!\"}" http://127.0.0.1:18080/v1/connections)
  mysql_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$mysql_connection")
  [[ -n "$mysql_connection_id" && "$mysql_connection" == *"\"kind\":\"$sql_kind\""* && "$mysql_connection" != *SentryReader* ]]
  mysql_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$mysql_connection_id/test)
  [[ "$mysql_test" == '{"ok":true}' ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$mysql_connection_id/grants >/dev/null
  mysql_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"MySQL family orders","template":{"table":"orders","columns":[{"name":"id","kind":"integer"},{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"parameters":[{"name":"customer_id","column":"customer_id","kind":"integer"}],"limit":10,"offset":0,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$mysql_connection_id/operations)
  mysql_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$mysql_operation")
  [[ -n "$mysql_operation_id" ]]
  mysql_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe MySQL","template":{"table":"orders;DROP","columns":[{"name":"id","kind":"integer"}],"parameters":[],"limit":10,"offset":0,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$mysql_connection_id/operations)
  [[ "$mysql_unsafe_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$mysql_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$mysql_connection_id/policy >/dev/null
  mysql_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$mysql_connection_id\",\"operation_id\":\"$mysql_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"$sql_kind smoke\",\"idempotency_key\":\"$sql_kind-get\",\"deadline_epoch\":$(( $(date +%s) + 8 ))}"
  mysql_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$mysql_body" http://127.0.0.1:18080/v1/requests)
  mysql_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$mysql_request")
  wait_http_state "$mysql_request_id" completed
  mysql_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$mysql_request_id/page?limit=10&max_bytes=4096")
  [[ "$mysql_page" == *'"status":"paid"'* && "$mysql_page" == *'"status":"pending"'* && "$mysql_page" == *'"paid":true'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$mysql_connection_id/revoke >/dev/null
  mysql_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$mysql_request_id/page?limit=10&max_bytes=4096")
  [[ "$mysql_revoked_status" == 404 ]]
done
if [[ -n "${SENTRY_TEST_ORACLE_PORT:-}" ]]; then
  oracle_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"oracle\",\"name\":\"Controlled Oracle\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_ORACLE_PORT,\"service\":\"FREEPDB1\",\"schema\":\"sentry_reader\",\"username\":\"sentry_select\"},\"password\":\"SentryOracleSelect2026\"}" http://127.0.0.1:18080/v1/connections)
  oracle_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$oracle_connection")
  [[ -n "$oracle_connection_id" && "$oracle_connection" == *'"kind":"oracle"'* && "$oracle_connection" != *SentryOracleSelect2026* ]]
  oracle_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$oracle_connection_id/test)
  [[ "$oracle_test" == '{"ok":true}' ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$oracle_connection_id/grants >/dev/null
  oracle_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Oracle orders","template":{"table":"orders","columns":[{"name":"id","kind":"integer"},{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"parameters":[{"name":"customer_id","column":"customer_id","kind":"integer"}],"limit":10,"offset":0,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$oracle_connection_id/operations)
  oracle_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$oracle_operation")
  [[ -n "$oracle_operation_id" ]]
  oracle_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe Oracle","template":{"table":"orders;DROP","columns":[{"name":"id","kind":"integer"}],"parameters":[],"limit":10,"offset":0,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$oracle_connection_id/operations)
  [[ "$oracle_unsafe_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$oracle_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$oracle_connection_id/policy >/dev/null
  oracle_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$oracle_connection_id\",\"operation_id\":\"$oracle_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"oracle smoke\",\"idempotency_key\":\"oracle-get\",\"deadline_epoch\":$(( $(date +%s) + 8 ))}"
  oracle_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$oracle_body" http://127.0.0.1:18080/v1/requests)
  oracle_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$oracle_request")
  wait_http_state "$oracle_request_id" completed
  oracle_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$oracle_request_id/page?limit=10&max_bytes=4096")
  [[ "$oracle_page" == *'"status":"paid"'* && "$oracle_page" == *'"status":"pending"'* && "$oracle_page" == *'"paid":true'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$oracle_connection_id/revoke >/dev/null
  oracle_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$oracle_request_id/page?limit=10&max_bytes=4096")
  [[ "$oracle_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_CASSANDRA_PORT:-}" ]]; then
  cassandra_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"cassandra\",\"name\":\"Controlled Cassandra\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_CASSANDRA_PORT,\"keyspace\":\"sentry_test\",\"username\":null},\"password\":\"\"}" http://127.0.0.1:18080/v1/connections)
  cassandra_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$cassandra_connection")
  [[ -n "$cassandra_connection_id" && "$cassandra_connection" == *'"kind":"cassandra"'* ]]
  cassandra_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$cassandra_connection_id/test)
  [[ "$cassandra_test" == '{"ok":true}' ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$cassandra_connection_id/grants >/dev/null
  cassandra_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Cassandra orders","template":{"table":"orders","columns":[{"name":"customer_id","kind":"integer"},{"name":"id","kind":"integer"},{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"partition_key":"customer_id","partition_parameter":"customer_id","partition_kind":"integer","limit":10,"page_size":1,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$cassandra_connection_id/operations)
  cassandra_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$cassandra_operation")
  [[ -n "$cassandra_operation_id" ]]
  cassandra_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe Cassandra","template":{"table":"orders;DROP","columns":[{"name":"id","kind":"integer"}],"partition_key":"customer_id","partition_parameter":"customer_id","partition_kind":"integer","limit":10,"page_size":1,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$cassandra_connection_id/operations)
  [[ "$cassandra_unsafe_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$cassandra_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$cassandra_connection_id/policy >/dev/null
  cassandra_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$cassandra_connection_id\",\"operation_id\":\"$cassandra_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"cassandra smoke\",\"idempotency_key\":\"cassandra-get\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}"
  cassandra_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$cassandra_body" http://127.0.0.1:18080/v1/requests)
  cassandra_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$cassandra_request")
  wait_http_state "$cassandra_request_id" completed
  cassandra_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$cassandra_request_id/page?limit=10&max_bytes=4096")
  [[ "$cassandra_page" == *'"status":"paid"'* && "$cassandra_page" == *'"status":"pending"'* && "$cassandra_page" == *'"status":"shipped"'* && "$cassandra_page" == *'"paid":true'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$cassandra_connection_id/revoke >/dev/null
  cassandra_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$cassandra_request_id/page?limit=10&max_bytes=4096")
  [[ "$cassandra_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_DYNAMODB_PORT:-}" ]]; then
  dynamodb_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"dynamodb\",\"name\":\"Controlled DynamoDB\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_DYNAMODB_PORT,\"region\":\"us-east-1\",\"access_key_id\":\"local\"},\"password\":\"local\"}" http://127.0.0.1:18080/v1/connections)
  dynamodb_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$dynamodb_connection")
  [[ -n "$dynamodb_connection_id" && "$dynamodb_connection" == *'"kind":"dynamodb"'* ]]
  dynamodb_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$dynamodb_connection_id/test)
  [[ "$dynamodb_test" == '{"ok":true}' ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$dynamodb_connection_id/grants >/dev/null
  dynamodb_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"DynamoDB orders","template":{"table":"orders","columns":[{"name":"customer_id","kind":"integer"},{"name":"id","kind":"integer"},{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"partition_key":"customer_id","partition_parameter":"customer_id","partition_kind":"integer","limit":10,"page_size":1,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$dynamodb_connection_id/operations)
  dynamodb_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$dynamodb_operation")
  [[ -n "$dynamodb_operation_id" ]]
  dynamodb_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe DynamoDB","template":{"table":"orders;DROP","columns":[{"name":"id","kind":"integer"}],"partition_key":"customer_id","partition_parameter":"customer_id","partition_kind":"integer","limit":10,"page_size":1,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$dynamodb_connection_id/operations)
  [[ "$dynamodb_unsafe_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$dynamodb_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$dynamodb_connection_id/policy >/dev/null
  dynamodb_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$dynamodb_connection_id\",\"operation_id\":\"$dynamodb_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"dynamodb smoke\",\"idempotency_key\":\"dynamodb-get\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}"
  dynamodb_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$dynamodb_body" http://127.0.0.1:18080/v1/requests)
  dynamodb_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$dynamodb_request")
  wait_http_state "$dynamodb_request_id" completed
  dynamodb_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$dynamodb_request_id/page?limit=10&max_bytes=4096")
  [[ "$dynamodb_page" == *'"status":"paid"'* && "$dynamodb_page" == *'"status":"pending"'* && "$dynamodb_page" == *'"status":"shipped"'* && "$dynamodb_page" == *'"paid":true'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$dynamodb_connection_id/revoke >/dev/null
  dynamodb_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$dynamodb_request_id/page?limit=10&max_bytes=4096")
  [[ "$dynamodb_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_GRAPHQL_PORT:-}" ]]; then
  graphql_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"graphql\",\"name\":\"Controlled GraphQL\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_GRAPHQL_PORT,\"path\":\"/graphql\",\"bearer\":true},\"password\":\"sentry-graphql-token\"}" http://127.0.0.1:18080/v1/connections)
  graphql_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$graphql_connection")
  [[ -n "$graphql_connection_id" && "$graphql_connection" == *'"kind":"graphql"'* ]]
  graphql_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$graphql_connection_id/test)
  [[ "$graphql_test" == '{"ok":true}' ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$graphql_connection_id/grants >/dev/null
  graphql_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"GraphQL orders","template":{"root_field":"orders","limit_argument":"limit","arguments":[{"name":"customer_id","kind":"integer","max_length":null}],"fields":[{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$graphql_connection_id/operations)
  graphql_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$graphql_operation")
  [[ -n "$graphql_operation_id" ]]
  graphql_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe GraphQL","template":{"root_field":"__schema","limit_argument":"limit","arguments":[],"fields":[{"name":"status","kind":"text"}],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$graphql_connection_id/operations)
  [[ "$graphql_unsafe_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$graphql_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$graphql_connection_id/policy >/dev/null
  graphql_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$graphql_connection_id\",\"operation_id\":\"$graphql_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"graphql smoke\",\"idempotency_key\":\"graphql-get\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}"
  graphql_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$graphql_body" http://127.0.0.1:18080/v1/requests)
  graphql_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$graphql_request")
  wait_http_state "$graphql_request_id" completed
  graphql_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$graphql_request_id/page?limit=10&max_bytes=4096")
  [[ "$graphql_page" == *'"status":"paid"'* && "$graphql_page" == *'"status":"pending"'* && "$graphql_page" == *'"paid":true'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$graphql_connection_id/revoke >/dev/null
  graphql_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$graphql_request_id/page?limit=10&max_bytes=4096")
  [[ "$graphql_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_SOAP_PORT:-}" ]]; then
  soap_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"soap\",\"name\":\"Controlled SOAP\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_SOAP_PORT,\"path\":\"/soap\",\"username\":\"sentry\"},\"password\":\"soap-test-secret\"}" http://127.0.0.1:18080/v1/connections)
  soap_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$soap_connection")
  [[ -n "$soap_connection_id" && "$soap_connection" == *'"kind":"soap"'* ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$soap_connection_id/grants >/dev/null
  soap_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"SOAP orders","template":{"effect":"read","namespace":"urn:sentry:orders","action":"urn:sentry:orders:List","operation":"ListOrders","limit_argument":"limit","parameters":[{"name":"customer_id","kind":"integer","max_length":null}],"fields":[{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$soap_connection_id/operations)
  soap_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$soap_operation")
  [[ -n "$soap_operation_id" ]]
  soap_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe SOAP","template":{"effect":"read","namespace":"urn:sentry:orders","action":"urn:sentry:orders:List\r\nX-Evil: true","operation":"ListOrders","limit_argument":"limit","parameters":[],"fields":[{"name":"status","kind":"text"}],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$soap_connection_id/operations)
  [[ "$soap_unsafe_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$soap_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$soap_connection_id/policy >/dev/null
  soap_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$soap_connection_id\",\"operation_id\":\"$soap_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"soap smoke\",\"idempotency_key\":\"soap-get\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}"
  soap_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$soap_body" http://127.0.0.1:18080/v1/requests)
  soap_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$soap_request")
  wait_http_state "$soap_request_id" completed
  soap_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$soap_request_id/page?limit=10&max_bytes=4096")
  [[ "$soap_page" == *'"status":"paid"'* && "$soap_page" == *'"status":"pending"'* && "$soap_page" == *'"paid":true'* ]]
  soap_slow_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"SOAP slow orders","template":{"effect":"read","namespace":"urn:sentry:orders","action":"urn:sentry:orders:List","operation":"ListOrders","limit_argument":"limit","parameters":[{"name":"customer_id","kind":"integer","max_length":null}],"fields":[{"name":"status","kind":"text"},{"name":"paid","kind":"boolean"}],"limit":10,"timeout_ms":200}}' http://127.0.0.1:18080/v1/connections/$soap_connection_id/operations)
  soap_slow_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$soap_slow_operation")
  [[ -n "$soap_slow_id" ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$soap_slow_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$soap_connection_id/policy >/dev/null
  soap_slow_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$soap_connection_id\",\"operation_id\":\"$soap_slow_id\",\"revision\":1,\"parameters\":{\"customer_id\":77},\"purpose\":\"soap uncertain smoke\",\"idempotency_key\":\"soap-unknown\",\"deadline_epoch\":$(( $(date +%s) + 5 ))}"
  soap_slow_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$soap_slow_body" http://127.0.0.1:18080/v1/requests)
  soap_slow_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$soap_slow_request")
  wait_http_state "$soap_slow_request_id" outcome_unknown
  soap_retry_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"retry":true}' http://127.0.0.1:18080/v1/requests/$soap_slow_request_id/reconcile)
  [[ "$soap_retry_status" == 409 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"retry":false}' http://127.0.0.1:18080/v1/requests/$soap_slow_request_id/reconcile >/dev/null
  wait_http_state "$soap_slow_request_id" failed
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$soap_connection_id/revoke >/dev/null
  soap_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$soap_request_id/page?limit=10&max_bytes=4096")
  [[ "$soap_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_GRPC_PORT:-}" ]]; then
  grpc_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"grpc\",\"name\":\"Controlled gRPC\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_GRPC_PORT,\"bearer\":true},\"password\":\"sentry-grpc-token\"}" http://127.0.0.1:18080/v1/connections)
  grpc_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$grpc_connection")
  [[ -n "$grpc_connection_id" && "$grpc_connection" == *'"kind":"grpc"'* ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$grpc_connection_id/grants >/dev/null
  grpc_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"gRPC orders","template":{"service":"sentry.orders.v1.OrderService","method":"ListOrders","effect":"read","fields":["status","paid"],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$grpc_connection_id/operations)
  grpc_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$grpc_operation")
  [[ -n "$grpc_operation_id" ]]
  grpc_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe gRPC","template":{"service":"sentry.orders.v1.OrderService","method":"DeleteOrders","effect":"read","fields":["status"],"limit":10,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$grpc_connection_id/operations)
  [[ "$grpc_unsafe_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$grpc_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$grpc_connection_id/policy >/dev/null
  grpc_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$grpc_connection_id\",\"operation_id\":\"$grpc_operation_id\",\"revision\":1,\"parameters\":{\"customer_id\":7},\"purpose\":\"grpc smoke\",\"idempotency_key\":\"grpc-get\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}"
  grpc_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$grpc_body" http://127.0.0.1:18080/v1/requests)
  grpc_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$grpc_request")
  wait_http_state "$grpc_request_id" completed
  grpc_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$grpc_request_id/page?limit=10&max_bytes=4096")
  [[ "$grpc_page" == *'"status":"paid"'* && "$grpc_page" == *'"status":"pending"'* && "$grpc_page" == *'"paid":true'* ]]
  grpc_slow_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"gRPC slow orders","template":{"service":"sentry.orders.v1.OrderService","method":"ListOrders","effect":"read","fields":["status","paid"],"limit":10,"timeout_ms":200}}' http://127.0.0.1:18080/v1/connections/$grpc_connection_id/operations)
  grpc_slow_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$grpc_slow_operation")
  [[ -n "$grpc_slow_id" ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$grpc_slow_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$grpc_connection_id/policy >/dev/null
  grpc_slow_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$grpc_connection_id\",\"operation_id\":\"$grpc_slow_id\",\"revision\":1,\"parameters\":{\"customer_id\":77},\"purpose\":\"grpc uncertain smoke\",\"idempotency_key\":\"grpc-unknown\",\"deadline_epoch\":$(( $(date +%s) + 5 ))}"
  grpc_slow_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$grpc_slow_body" http://127.0.0.1:18080/v1/requests)
  grpc_slow_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$grpc_slow_request")
  wait_http_state "$grpc_slow_request_id" outcome_unknown
  grpc_retry_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"retry":true}' http://127.0.0.1:18080/v1/requests/$grpc_slow_request_id/reconcile)
  [[ "$grpc_retry_status" == 409 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"retry":false}' http://127.0.0.1:18080/v1/requests/$grpc_slow_request_id/reconcile >/dev/null
  wait_http_state "$grpc_slow_request_id" failed
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$grpc_connection_id/revoke >/dev/null
  grpc_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$grpc_request_id/page?limit=10&max_bytes=4096")
  [[ "$grpc_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_MINIO_PORT:-}" ]]; then
  for storage_kind in s3 minio; do
    storage_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"$storage_kind\",\"name\":\"Controlled $storage_kind\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_MINIO_PORT,\"region\":\"us-east-1\",\"access_key_id\":\"minioadmin\"},\"password\":\"minioadmin\"}" http://127.0.0.1:18080/v1/connections)
    storage_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$storage_connection")
    [[ -n "$storage_connection_id" && "$storage_connection" == *"\"kind\":\"$storage_kind\""* ]]
    storage_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$storage_connection_id/test)
    [[ "$storage_test" == '{"ok":true}' ]]
    curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$storage_connection_id/grants >/dev/null
    storage_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Fixed object read","template":{"bucket":"sentry-fixture","key":"reports/one.txt","max_object_bytes":64,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$storage_connection_id/operations)
    storage_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$storage_operation")
    [[ -n "$storage_operation_id" ]]
    storage_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe object path","template":{"bucket":"sentry-fixture","key":"reports/../secret","max_object_bytes":64,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$storage_connection_id/operations)
    [[ "$storage_unsafe_status" == 400 ]]
    curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$storage_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$storage_connection_id/policy >/dev/null
    storage_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$storage_connection_id\",\"operation_id\":\"$storage_operation_id\",\"revision\":1,\"parameters\":{},\"purpose\":\"storage smoke\",\"idempotency_key\":\"$storage_kind-get\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}"
    storage_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$storage_body" http://127.0.0.1:18080/v1/requests)
    storage_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$storage_request")
    wait_http_state "$storage_request_id" completed
    storage_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$storage_request_id/page?limit=10&max_bytes=4096")
    [[ "$storage_page" == *'"content":"private fixture"'* && "$storage_page" == *'"size_bytes":15'* ]]
    curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$storage_connection_id/revoke >/dev/null
    storage_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$storage_request_id/page?limit=10&max_bytes=4096")
    [[ "$storage_revoked_status" == 404 ]]
  done
fi
if [[ -n "${SENTRY_TEST_SFTP_PORT:-}" ]]; then
  sftp_connection_body=$(python3 - "$SENTRY_TEST_SFTP_PORT" "$SENTRY_TEST_SFTP_USERNAME" "$SENTRY_TEST_SFTP_ROOT" "$SENTRY_TEST_SFTP_HOST_KEY_SHA256" "$SENTRY_TEST_SFTP_PRIVATE_KEY_FILE" <<'PY'
import json
import pathlib
import sys

port, username, root, host_hash, key_file = sys.argv[1:]
print(json.dumps({
    "kind": "sftp",
    "name": "Controlled SFTP",
    "endpoint": {
        "host": "127.0.0.1",
        "port": int(port),
        "username": username,
        "root": root,
        "host_key_sha256": host_hash,
    },
    "password": pathlib.Path(key_file).read_text(),
}))
PY
)
  sftp_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "$sftp_connection_body" http://127.0.0.1:18080/v1/connections)
  sftp_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sftp_connection")
  [[ -n "$sftp_connection_id" && "$sftp_connection" == *'"kind":"sftp"'* ]]
  sftp_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$sftp_connection_id/test)
  [[ "$sftp_test" == '{"ok":true}' ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$sftp_connection_id/grants >/dev/null
  sftp_operation=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Fixed SFTP read","template":{"path":"reports/one.txt","max_object_bytes":64,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$sftp_connection_id/operations)
  sftp_operation_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sftp_operation")
  [[ -n "$sftp_operation_id" ]]
  sftp_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe SFTP path","template":{"path":"reports/../secret","max_object_bytes":64,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$sftp_connection_id/operations)
  [[ "$sftp_unsafe_status" == 400 ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"rules\":[{\"operation_id\":\"$sftp_operation_id\",\"revision\":1,\"class\":\"preapproved\"}]}" http://127.0.0.1:18080/v1/connections/$sftp_connection_id/policy >/dev/null
  sftp_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$sftp_connection_id\",\"operation_id\":\"$sftp_operation_id\",\"revision\":1,\"parameters\":{},\"purpose\":\"sftp smoke\",\"idempotency_key\":\"sftp-get\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}"
  sftp_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$sftp_body" http://127.0.0.1:18080/v1/requests)
  sftp_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sftp_request")
  wait_http_state "$sftp_request_id" completed
  sftp_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$sftp_request_id/page?limit=10&max_bytes=4096")
  [[ "$sftp_page" == *'"content":"private fixture"'* && "$sftp_page" == *'"size_bytes":15'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$sftp_connection_id/revoke >/dev/null
  sftp_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$sftp_request_id/page?limit=10&max_bytes=4096")
  [[ "$sftp_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_SQS_PORT:-}" ]]; then
  sqs_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"sqs\",\"name\":\"Controlled SQS\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_SQS_PORT,\"region\":\"us-east-1\",\"access_key_id\":\"test\"},\"password\":\"test\"}" http://127.0.0.1:18080/v1/connections)
  sqs_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqs_connection")
  [[ -n "$sqs_connection_id" && "$sqs_connection" == *'"kind":"sqs"'* ]]
  sqs_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$sqs_connection_id/test)
  [[ "$sqs_test" == '{"ok":true}' ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$sqs_connection_id/grants >/dev/null
  sqs_publish=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Publish SQS message","template":{"queue_name":"sentry-fixture","action":"publish","max_message_bytes":1024,"timeout_ms":5000,"visibility_timeout_seconds":null,"message_group_id":null}}' http://127.0.0.1:18080/v1/connections/$sqs_connection_id/operations)
  sqs_publish_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqs_publish")
  sqs_consume=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Consume SQS message","template":{"queue_name":"sentry-fixture","action":"consume","max_message_bytes":1024,"timeout_ms":5000,"visibility_timeout_seconds":30,"message_group_id":null}}' http://127.0.0.1:18080/v1/connections/$sqs_connection_id/operations)
  sqs_consume_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqs_consume")
  sqs_ack=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Acknowledge SQS message","template":{"queue_name":"sentry-fixture","action":"acknowledge","max_message_bytes":1024,"timeout_ms":5000,"visibility_timeout_seconds":null,"message_group_id":null}}' http://127.0.0.1:18080/v1/connections/$sqs_connection_id/operations)
  sqs_ack_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqs_ack")
  [[ -n "$sqs_publish_id" && -n "$sqs_consume_id" && -n "$sqs_ack_id" ]]
  sqs_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe SQS action","template":{"queue_name":"sentry-fixture","action":"delete_queue","max_message_bytes":1024,"timeout_ms":5000,"visibility_timeout_seconds":null,"message_group_id":null}}' http://127.0.0.1:18080/v1/connections/$sqs_connection_id/operations)
  [[ "$sqs_unsafe_status" == 400 ]]
  sqs_policy="{\"rules\":[{\"operation_id\":\"$sqs_publish_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$sqs_consume_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$sqs_ack_id\",\"revision\":1,\"class\":\"preapproved\"}],\"result\":{\"fields\":[{\"path\":[\"message_id\"],\"action\":\"allow\"},{\"path\":[\"body\"],\"action\":\"mask\"},{\"path\":[\"receipt_handle\"],\"action\":\"allow\"},{\"path\":[\"acknowledged\"],\"action\":\"allow\"}]}}"
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "$sqs_policy" http://127.0.0.1:18080/v1/connections/$sqs_connection_id/policy >/dev/null
  sqs_publish_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$sqs_connection_id\",\"operation_id\":\"$sqs_publish_id\",\"revision\":1,\"parameters\":{\"body\":\"private fixture\"},\"purpose\":\"sqs publish smoke\",\"idempotency_key\":\"sqs-publish\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}"
  sqs_publish_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$sqs_publish_body" http://127.0.0.1:18080/v1/requests)
  sqs_publish_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqs_publish_request")
  wait_http_state "$sqs_publish_request_id" completed
  sqs_consume_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$sqs_connection_id\",\"operation_id\":\"$sqs_consume_id\",\"revision\":1,\"parameters\":{},\"purpose\":\"sqs consume smoke\",\"idempotency_key\":\"sqs-consume\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}"
  sqs_consume_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$sqs_consume_body" http://127.0.0.1:18080/v1/requests)
  sqs_consume_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqs_consume_request")
  wait_http_state "$sqs_consume_request_id" completed
  sqs_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$sqs_consume_request_id/page?limit=10&max_bytes=4096")
  [[ "$sqs_page" != *'private fixture'* ]]
  sqs_receipt_handle=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["rows"][0]["receipt_handle"])' "$sqs_page")
  [[ -n "$sqs_receipt_handle" ]]
  sqs_ack_body=$(python3 - "$session_id" "$sqs_connection_id" "$sqs_ack_id" "$sqs_receipt_handle" <<'PY'
import json
import sys
import time
session, connection, operation, handle = sys.argv[1:]
print(json.dumps({"session_id": session, "connection_id": connection, "operation_id": operation, "revision": 1, "parameters": {"receipt_handle": handle}, "purpose": "sqs ack smoke", "idempotency_key": "sqs-ack", "deadline_epoch": int(time.time()) + 9}))
PY
)
  sqs_ack_request=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$sqs_ack_body" http://127.0.0.1:18080/v1/requests)
  sqs_ack_request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$sqs_ack_request")
  wait_http_state "$sqs_ack_request_id" completed
  sqs_ack_page=$(curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$sqs_ack_request_id/page?limit=10&max_bytes=4096")
  [[ "$sqs_ack_page" == *'"acknowledged":true'* ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$sqs_connection_id/revoke >/dev/null
  sqs_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$sqs_consume_request_id/page?limit=10&max_bytes=4096")
  [[ "$sqs_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_RABBIT_PORT:-}" ]]; then
  rabbit_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"rabbitmq\",\"name\":\"Controlled RabbitMQ\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_RABBIT_PORT,\"username\":\"sentry\"},\"password\":\"sentrypass\"}" http://127.0.0.1:18080/v1/connections)
  rabbit_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$rabbit_connection")
  [[ -n "$rabbit_connection_id" && "$rabbit_connection" == *'"kind":"rabbitmq"'* ]]
  rabbit_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$rabbit_connection_id/test)
  [[ "$rabbit_test" == '{"ok":true}' ]]
  curl --fail --silent --show-error --retry 3 --retry-delay 1 -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$rabbit_connection_id/grants >/dev/null
  rabbit_publish=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Rabbit publish","template":{"queue":"sentry_fixture","action":"publish","max_message_bytes":1024,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$rabbit_connection_id/operations)
  rabbit_publish_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$rabbit_publish")
  rabbit_consume=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Rabbit consume","template":{"queue":"sentry_fixture","action":"consume","max_message_bytes":1024,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$rabbit_connection_id/operations)
  rabbit_consume_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$rabbit_consume")
  rabbit_confirm=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Rabbit consume and confirm","template":{"queue":"sentry_fixture","action":"consume_confirm","max_message_bytes":1024,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$rabbit_connection_id/operations)
  rabbit_confirm_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$rabbit_confirm")
  [[ -n "$rabbit_publish_id" && -n "$rabbit_consume_id" && -n "$rabbit_confirm_id" ]]
  rabbit_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe Rabbit action","template":{"queue":"sentry_fixture","action":"purge","max_message_bytes":1024,"timeout_ms":5000}}' http://127.0.0.1:18080/v1/connections/$rabbit_connection_id/operations)
  [[ "$rabbit_unsafe_status" == 400 ]]
  rabbit_policy="{\"rules\":[{\"operation_id\":\"$rabbit_publish_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$rabbit_consume_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$rabbit_confirm_id\",\"revision\":1,\"class\":\"preapproved\"}],\"result\":{\"fields\":[{\"path\":[\"confirmed\"],\"action\":\"allow\"},{\"path\":[\"body\"],\"action\":\"mask\"},{\"path\":[\"redelivered\"],\"action\":\"allow\"},{\"path\":[\"acknowledged\"],\"action\":\"allow\"}]}}"
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "$rabbit_policy" http://127.0.0.1:18080/v1/connections/$rabbit_connection_id/policy >/dev/null
  rabbit_run() {
    local operation_id=$1 parameters=$2 idempotency=$3 response request_id
    response=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "{\"session_id\":\"$session_id\",\"connection_id\":\"$rabbit_connection_id\",\"operation_id\":\"$operation_id\",\"revision\":1,\"parameters\":$parameters,\"purpose\":\"rabbit smoke\",\"idempotency_key\":\"$idempotency\",\"deadline_epoch\":$(( $(date +%s) + 9 ))}" http://127.0.0.1:18080/v1/requests)
    request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$response")
    wait_http_state "$request_id" completed
    printf '%s' "$request_id" >"$smoke_dir/rabbit-last-request-id"
    curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$request_id/page?limit=10&max_bytes=4096"
  }
  rabbit_publish_page=$(rabbit_run "$rabbit_publish_id" '{"body":"private fixture"}' rabbit-publish)
  [[ "$rabbit_publish_page" == *'"confirmed":true'* ]]
  rabbit_consume_page=$(rabbit_run "$rabbit_consume_id" '{}' rabbit-consume)
  [[ "$rabbit_consume_page" == *'"acknowledged":false'* && "$rabbit_consume_page" != *'private fixture'* ]]
  rabbit_confirm_page=$(rabbit_run "$rabbit_confirm_id" '{}' rabbit-confirm)
  [[ "$rabbit_confirm_page" == *'"acknowledged":true'* && "$rabbit_confirm_page" != *'private fixture'* ]]
  rabbit_confirm_request_id=$(cat "$smoke_dir/rabbit-last-request-id")
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$rabbit_connection_id/revoke >/dev/null
  rabbit_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$rabbit_confirm_request_id/page?limit=10&max_bytes=4096")
  [[ "$rabbit_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_KAFKA_PORT:-}" ]]; then
  kafka_connection=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"kind\":\"kafka\",\"name\":\"Controlled Kafka\",\"endpoint\":{\"host\":\"127.0.0.1\",\"port\":$SENTRY_TEST_KAFKA_PORT},\"password\":\"\"}" http://127.0.0.1:18080/v1/connections)
  kafka_connection_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$kafka_connection")
  [[ -n "$kafka_connection_id" && "$kafka_connection" == *'"kind":"kafka"'* ]]
  kafka_test=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$kafka_connection_id/test)
  [[ "$kafka_test" == '{"ok":true}' ]]
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "{\"identity_id\":\"$agent_id\",\"role\":\"execute\"}" http://127.0.0.1:18080/v1/connections/$kafka_connection_id/grants >/dev/null
  kafka_publish=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Kafka publish","template":{"topic":"sentry_gateway_fixture","action":"publish","group_id":null,"max_message_bytes":1024,"timeout_ms":15000}}' http://127.0.0.1:18080/v1/connections/$kafka_connection_id/operations)
  kafka_publish_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$kafka_publish")
  kafka_consume=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Kafka consume","template":{"topic":"sentry_gateway_fixture","action":"consume","group_id":"sentry_gateway_group","max_message_bytes":1024,"timeout_ms":15000}}' http://127.0.0.1:18080/v1/connections/$kafka_connection_id/operations)
  kafka_consume_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$kafka_consume")
  kafka_confirm=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Kafka consume and confirm","template":{"topic":"sentry_gateway_fixture","action":"consume_confirm","group_id":"sentry_gateway_group","max_message_bytes":1024,"timeout_ms":15000}}' http://127.0.0.1:18080/v1/connections/$kafka_connection_id/operations)
  kafka_confirm_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$kafka_confirm")
  [[ -n "$kafka_publish_id" && -n "$kafka_consume_id" && -n "$kafka_confirm_id" ]]
  kafka_unsafe_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d '{"name":"Unsafe Kafka action","template":{"topic":"sentry_gateway_fixture","action":"delete_topic","group_id":null,"max_message_bytes":1024,"timeout_ms":15000}}' http://127.0.0.1:18080/v1/connections/$kafka_connection_id/operations)
  [[ "$kafka_unsafe_status" == 400 ]]
  kafka_policy="{\"rules\":[{\"operation_id\":\"$kafka_publish_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$kafka_consume_id\",\"revision\":1,\"class\":\"preapproved\"},{\"operation_id\":\"$kafka_confirm_id\",\"revision\":1,\"class\":\"preapproved\"}],\"result\":{\"fields\":[{\"path\":[\"body\"],\"action\":\"mask\"},{\"path\":[\"partition\"],\"action\":\"allow\"},{\"path\":[\"offset\"],\"action\":\"allow\"},{\"path\":[\"committed\"],\"action\":\"allow\"}]}}"
  curl --fail --silent -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "$kafka_policy" http://127.0.0.1:18080/v1/connections/$kafka_connection_id/policy >/dev/null
  kafka_run() {
    local operation_id=$1 parameters=$2 idempotency=$3 response request_id
    response=$(curl --fail --silent -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "{\"session_id\":\"$session_id\",\"connection_id\":\"$kafka_connection_id\",\"operation_id\":\"$operation_id\",\"revision\":1,\"parameters\":$parameters,\"purpose\":\"kafka smoke\",\"idempotency_key\":\"$idempotency\",\"deadline_epoch\":$(( $(date +%s) + 20 ))}" http://127.0.0.1:18080/v1/requests)
    request_id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$response")
    wait_http_state "$request_id" completed
    printf '%s' "$request_id" >"$smoke_dir/kafka-last-request-id"
    curl --fail --silent -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$request_id/page?limit=10&max_bytes=4096"
  }
  kafka_publish_page=$(kafka_run "$kafka_publish_id" '{"body":"private fixture"}' kafka-publish)
  [[ "$kafka_publish_page" == *'"partition":0'* ]]
  kafka_consume_page=$(kafka_run "$kafka_consume_id" '{}' kafka-consume)
  [[ "$kafka_consume_page" == *'"committed":false'* && "$kafka_consume_page" != *'private fixture'* ]]
  kafka_confirm_page=$(kafka_run "$kafka_confirm_id" '{}' kafka-confirm)
  [[ "$kafka_confirm_page" == *'"committed":true'* && "$kafka_confirm_page" != *'private fixture'* ]]
  kafka_confirm_request_id=$(cat "$smoke_dir/kafka-last-request-id")
  curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/connections/$kafka_connection_id/revoke >/dev/null
  kafka_revoked_status=$(curl --silent -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $agent_token" "http://127.0.0.1:18080/v1/results/$kafka_confirm_request_id/page?limit=10&max_bytes=4096")
  [[ "$kafka_revoked_status" == 404 ]]
fi
if [[ -n "${SENTRY_TEST_PG_URL:-}" ]]; then
  curl --silent --max-time 3 --limit-rate 16 -H "Authorization: Bearer $agent_token" http://127.0.0.1:18080/v1/results/$listing_request_id/stream >/dev/null &
  slow_consumer_pid=$!
  sleep 0.2
fi
control_started_ms=$(date +%s%3N)
control_metrics=$(curl --fail --silent -H "Authorization: Bearer $admin_token" http://127.0.0.1:18080/v1/control/metrics)
[[ "$control_metrics" == *'"name":"sqlite_commit"'* && "$control_metrics" == *'"wal_bytes":'* ]]
[[ $(( $(date +%s%3N) - control_started_ms )) -lt 3000 ]]
if [[ -n "${slow_consumer_pid:-}" ]]; then wait "$slow_consumer_pid" || true; fi
control_suspended=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/control/dispatch/suspend)
[[ "$control_suspended" == *'"suspended":true'* ]]
if [[ -n "${SENTRY_TEST_PG_URL:-}" ]]; then
  control_body="{\"session_id\":\"$session_id\",\"connection_id\":\"$reader_id\",\"operation_id\":\"$read_id\",\"revision\":1,\"parameters\":{\"customer_id\":99},\"purpose\":\"suspension check\",\"idempotency_key\":\"spec11-suspended\",\"deadline_epoch\":$(( $(date +%s) + 3600 ))}"
  control_blocked=$(curl --silent -w '%{http_code}' -H "Authorization: Bearer $agent_token" -H 'Content-Type: application/json' -d "$control_body" http://127.0.0.1:18080/v1/requests)
  [[ "$control_blocked" == *'"code":"dispatch_suspended"'* && "$control_blocked" == *503 ]]
  breaker_status=$(curl --fail --silent -H "Authorization: Bearer $admin_token" http://127.0.0.1:18080/v1/connections/$reader_id/breaker)
  [[ "$breaker_status" == *'"consecutive_failures":'* ]]
fi
control_resumed=$(curl --fail --silent -H "Authorization: Bearer $admin_token" -X POST http://127.0.0.1:18080/v1/control/dispatch/resume)
[[ "$control_resumed" == *'"suspended":false'* ]]
"$build_dir/sentry-service" backup "$smoke_dir/online-backup.db" >"$smoke_dir/backup.log"
[[ -s "$smoke_dir/online-backup.db" ]]
if env -u SENTRY_MASTER_KEY_B64 "$build_dir/sentry-service" restore "$smoke_dir/online-backup.db" "$smoke_dir/no-key-restore" >/dev/null 2>&1; then
  echo 'restore without the separately held vault key unexpectedly succeeded' >&2
  exit 1
fi
"$build_dir/sentry-service" restore "$smoke_dir/online-backup.db" "$smoke_dir/restored" >"$smoke_dir/restore.log"
[[ "$(cat "$smoke_dir/restore.log")" == *'dispatch suspended'* ]]
python3 - "$smoke_dir/online-backup.db" "$smoke_dir/restored/sentry.db" <<'PY'
import sqlite3, sys
source, restored = [sqlite3.connect(path) for path in sys.argv[1:]]
for table in ('policies', 'audit_events', 'requests', 'connections'):
    source_count = source.execute(f'SELECT count(*) FROM {table}').fetchone()[0]
    restored_count = restored.execute(f'SELECT count(*) FROM {table}').fetchone()[0]
    assert source_count == restored_count, (table, source_count, restored_count)
assert restored.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
assert restored.execute('SELECT suspended FROM dispatch_control WHERE id=1').fetchone()[0] == 1
source.close(); restored.close()
PY
restored_port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
SENTRY_DATA_DIR="$smoke_dir/restored" SENTRY_BIND="127.0.0.1:$restored_port" "$build_dir/sentry-service" >"$smoke_dir/restored-service.log" 2>&1 &
restored_pid=$!
for _ in {1..50}; do
  if curl --fail --silent "http://127.0.0.1:$restored_port/health/ready" | grep -q '"status":"ready"'; then break; fi
  if ! kill -0 "$restored_pid" 2>/dev/null; then cat "$smoke_dir/restored-service.log" >&2; exit 1; fi
  sleep 0.1
done
restored_dispatch=$(curl --fail --silent --show-error --retry 3 --retry-all-errors --retry-delay 1 -H "Authorization: Bearer $admin_token" "http://127.0.0.1:$restored_port/v1/control/dispatch")
[[ "$restored_dispatch" == *'"suspended":true'* ]]
kill "$restored_pid"
wait "$restored_pid" 2>/dev/null || true
restored_pid=''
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
if "$build_dir/sentry-service" >"$smoke_dir/invalid.log" 2>&1; then
  echo 'invalid configuration unexpectedly started' >&2
  exit 1
fi

export SENTRY_BIND='127.0.0.1:18080'
export SENTRY_CONFIG_VERSION='2'
if "$build_dir/sentry-service" >"$smoke_dir/invalid-version.log" 2>&1; then
  echo 'unsupported configuration version unexpectedly started' >&2
  exit 1
fi

# Sentry

AI Execution Gateway. The implementation follows the [development plan](docs/PLANO.md) and its numbered specs.

## Current increment

Specs 00–02 establish a headless Rust service, a separate worker, versioned SQLite storage, authenticated identities, connection grants, an encrypted secret vault, and versioned operation policies. An agent can submit a typed read request; the service records a deterministic decision and queues authorized work atomically with its audit event. The worker can test a loopback PostgreSQL connection. The job dispatcher and PostgreSQL operation execution arrive in spec 03.

## Run locally

```sh
cargo build --workspace
export SENTRY_MASTER_KEY_FILE="$PWD/.secrets/master.key"
mkdir -p .secrets && chmod 700 .secrets
head -c 32 /dev/urandom | base64 > "$SENTRY_MASTER_KEY_FILE"
chmod 600 "$SENTRY_MASTER_KEY_FILE"
cargo run -p sentry-service -- bootstrap
cargo run -p sentry-service
curl http://127.0.0.1:8080/health/ready
```

The default data directory is `./data`, created with mode `0700`; the database file uses mode `0600`. The service refuses an existing directory or database file accessible by other users. Set `SENTRY_DATA_DIR` to use another location, `SENTRY_BIND` to change the listener, and `SENTRY_WORKER_BIN` to point at the worker executable if it is not next to the service executable. The environment configuration contract is version 1 (`SENTRY_CONFIG_VERSION=1`); unknown versions or invalid settings stop startup before the listener opens.

The master key must decode to 32 bytes. `SENTRY_MASTER_KEY_FILE` takes precedence over `SENTRY_MASTER_KEY_B64`, and the file must be a regular, private file with mode `0600`. The key stays outside SQLite. Back it up separately, with access restricted to operators; restore it alongside the SQLite data before starting the service. A missing or wrong key stops startup. The current key version has no online rekey command, so losing the key makes existing connection secrets unrecoverable. Bootstrap prints an administrator bearer token only once; store it in a password manager. Tokens are stored as hashes and expire after 90 days.

Administrators create operator or agent identities, issue and revoke tokens, create and rotate connections, and grant access to each connection. Agents can create and revoke their own sessions. `execute`, `approve`, and `administer` are distinct roles; agents receive only `execute`. A connection grant is required for non-administrators to read a connection, its history, or result metadata. The connection test endpoint currently supports PostgreSQL on `localhost`, `127.0.0.1`, or `::1` only; it runs `SELECT 1` in the worker and returns only `{"ok":true|false}`. Remote PostgreSQL targets require a later TLS implementation. Keep the API behind a trusted local or TLS-terminating proxy when exposing it beyond the host, because bearer tokens use the HTTP Authorization header.

Operation templates are structured reads with a table, selected columns, typed equality parameters and a row limit. Administrators create them at `POST /v1/connections/{id}/operations` and create immutable revisions at `POST /v1/operations/{id}/revisions`. A versioned policy is posted to `/v1/connections/{id}/policy` as `{"rules":[{"operation_id":"...","revision":1,"class":"preapproved"}]}`. Automatic authorization classes require an explicit revision; a new revision needs a new policy version. Agents submit to `POST /v1/requests` with a session, connection, operation, revision, typed parameters, purpose, idempotency key and Unix deadline. An unknown operation within scope waits at `awaiting_approval`; an operator with the connection's `approve` grant calls `POST /v1/requests/{id}/approve` or `/deny`. `GET /v1/requests/{id}` and the connection history show the decision without protected parameters. An authorized request creates one durable `ready` job; no operation is sent to PostgreSQL yet.

Example API calls after saving the bootstrap token as `SENTRY_ADMIN_TOKEN`:

```sh
curl -H "Authorization: Bearer $SENTRY_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"kind":"agent","display_name":"Agent A","roles":["execute"]}' \
  http://127.0.0.1:8080/v1/identities
curl -H "Authorization: Bearer $SENTRY_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"Local PostgreSQL","endpoint":{"host":"127.0.0.1","port":5432,"database":"app","username":"app"},"password":"replace-me"}' \
  http://127.0.0.1:8080/v1/connections
```

```sh
export SENTRY_MASTER_KEY_B64=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
docker compose run --rm sentry sentry-service bootstrap
docker compose up --build -d sentry
docker compose --profile test up -d postgres-test
```

The SQLite volume is persistent. Preserve the same `SENTRY_MASTER_KEY_B64` for every restart and restore; store it outside Compose and the database. The Compose service maps only host loopback port 8080. PostgreSQL is an external test target on host port 5433 and is never used for service metadata. Keep the test profile off production deployments.

## Verify

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace
bash scripts/smoke.sh
```

CI runs the separately marked connector connectivity test and the connection rotation smoke flow against PostgreSQL 16. To run them locally, start the Compose test profile, set `SENTRY_TEST_PG_URL=postgres://sentry_test:sentry_test@127.0.0.1:5433/sentry_test`, then run `bash scripts/verify.sh`.

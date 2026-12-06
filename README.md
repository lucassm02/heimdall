# Heimdall

![Heimdall — AI Execution Gateway](docs/referencia/identidade/png/heimdall-horizontal-dark.png)

AI Execution Gateway. The implementation follows the [development plan](docs/PLANO.md) and its numbered specs.

Agent-facing contracts: [REST OpenAPI v1](docs/contracts/rest-v1.openapi.json), [MCP 2025-11-25](docs/contracts/mcp-2025-11-25.md), and the [Python reference client](sdk/python/heimdall_client.py). Connector authors can use the [versioned SDK contract](docs/contracts/connector-sdk-v1.md).

## Renamed from Sentry

Up to 0.5.0 this project was called Sentry. Everything now uses the Heimdall name: binaries (`heimdall-service`, `heimdall-worker`), environment variables (`HEIMDALL_*`), MCP tools (`heimdall_*`) and the database file (`heimdall.db`). When upgrading:

- Rename any `SENTRY_*` variable to `HEIMDALL_*`.
- Register the MCP server again in Claude Code or Codex under the name `heimdall`. The console shows the commands.
- Existing data is kept: the service renames `sentry.db` on first start, and the desktop app moves its data folder from the old app id.
- On Windows the new installer installs a separate app. Uninstall Sentry after the first Heimdall launch.

## Current increment

Specs 00–12 establish a Rust gateway, isolated workers, versioned SQLite storage, authenticated identities, connection grants, an encrypted secret vault, versioned operation and result policies, durable job reservations, inspected streams, bounded result pages, cancellation, a shared REST/MCP agent contract, and a browser/Tauri operator console. The supported destination kinds are PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, Cassandra, DynamoDB, HTTP, GraphQL, SOAP, gRPC, S3, MinIO, SFTP, SQS, RabbitMQ, Kafka, external SQLite, MongoDB, Redis, Memcached, Elasticsearch and OpenSearch; see each [capability sheet](docs/connectors). An agent submits a typed request; the service records a deterministic decision and queues authorized work atomically with its audit event. Two dispatcher slots enforce resource budgets, and the operator can suspend dispatch through a durable kill switch. Spec 12 adds the connector SDK and certifies the remaining integrations against local fixtures (hosted AWS S3 and SQS are deferred); spec 13 is the in-progress release candidate. See the [capability matrix](docs/connectors/README.md) and the [release record](docs/implementation/13.md).

The version 1 operation template supports `{"kind":"rows"}` (the default), `{"kind":"count","min_count":2}` and `{"kind":"group_count","by":"status","min_group_size":2}`. Count and grouped count execute in PostgreSQL only after the exact operation revision and output fields are authorized. Counts below the threshold are suppressed; grouped results allow at most 1,000 groups and report partial coverage. `GET /v1/results/{id}/page` returns at most 100 rows with a versioned schema, coverage, truncation, units and an encrypted cursor valid for ten minutes. The cursor is bound to the caller, connection, revision and policy; each page is independently authorized. `tokenizer=cl100k_base&max_tokens=4000` enforces the token budget over the complete JSON response. Unknown tokenizers use a hard `max_bytes` limit (512 to 65,536), label tokens as estimates, and return HTTP 413 when a single row cannot fit.

## Run locally

For the browser console, run `npm ci && npm run build` in `console/` before starting the gateway, then open `http://127.0.0.1:47821/console/` and sign in with the console password (the desktop app asks for it on first launch; `heimdall-service reset-password` clears a forgotten one). The [console guide](console/README.md) covers browser development, Tauri, scoped views, protected previews and reconnection. Docker Compose builds the console automatically.

```sh
cargo build --workspace
export HEIMDALL_MASTER_KEY_FILE="$PWD/.secrets/master.key"
mkdir -p .secrets && chmod 700 .secrets
head -c 32 /dev/urandom | base64 > "$HEIMDALL_MASTER_KEY_FILE"
chmod 600 "$HEIMDALL_MASTER_KEY_FILE"
cargo run -p heimdall-service -- bootstrap
cargo run -p heimdall-service
curl http://127.0.0.1:47821/health/ready
```

The default data directory is `./data`, created with mode `0700`; the database file uses mode `0600`. The service refuses an existing directory or database file accessible by other users. Set `HEIMDALL_DATA_DIR` to use another location, `HEIMDALL_BIND` to change the listener, and `HEIMDALL_WORKER_BIN` to point at the worker executable if it is not next to the service executable. The environment configuration contract is version 1 (`HEIMDALL_CONFIG_VERSION=1`); unknown versions or invalid settings stop startup before the listener opens.

The master key must decode to 32 bytes. `HEIMDALL_MASTER_KEY_FILE` takes precedence over `HEIMDALL_MASTER_KEY_B64`, and the file must be a regular, private file with mode `0600`. The key stays outside SQLite. Back it up separately, with access restricted to operators; restore it alongside the SQLite data before starting the service. A missing or wrong key stops startup. The current key version has no online rekey command, so losing the key makes existing connection secrets unrecoverable. Bootstrap prints an administrator bearer token only once; store it in a password manager. Tokens are stored as hashes and expire after 90 days.

Administrators create operator or agent identities, issue and revoke tokens, create and rotate connections, and tag them. Agents can create and revoke their own sessions. `execute`, `approve`, and `administer` are distinct roles; agents receive only `execute`. A connection is open by default: any identity with the role may use or approve on it. A **restricted** connection (`POST /v1/connections/{id}/settings` with `"restricted": true`) requires a per-identity grant; segregated test targets are never open. Connections created before schema version 8 were made restricted so their grants keep applying.

Each connection can hold named **variables** (`POST /v1/connections/{id}/variables` with `name` and `value`, `DELETE …/variables/{name}`): values go to the vault like connection passwords, and agents and the console only ever see names. An agent passes `{"$var": "NAME"}` as a parameter value; the value reaches only the worker job. The console shows the parameter values an agent sent, with variable references by name.

The console signs in its single local user with a password stored as an Argon2id hash (`POST /v1/console/login` returns a 12-hour token; `POST /v1/console/password` sets or changes it; `POST /v1/console/logout` revokes the session). Changing the password ends every password session; an optional hint, shown on the sign-in screen, must not contain the password. After five consecutive wrong passwords sign-in waits 1, 2, 4 … up to 60 minutes per attempt (`GET /v1/console/auth` reports the wait). The owner can opt in to erasing all data after 5–100 consecutive failures (`POST /v1/console/protection`) or erase it on demand (`POST /v1/console/wipe`, password required): connections, vault secrets and variables, operations, requests, results, audit and access tokens are deleted and the console asks for a new password. The connection test endpoint supports PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, Cassandra, DynamoDB and GraphQL on loopback; it probes the target in the worker and returns only `{"ok":true|false}`. Remote database targets require a later TLS implementation or an authenticated local tunnel. Keep the API behind a trusted local or TLS-terminating proxy when exposing it beyond the host, because bearer tokens use the HTTP Authorization header.

Operation templates are structured reads with a table, selected columns, optional source-to-output `aliases`, typed equality parameters and a row limit of at most 10 million. Administrators create them at `POST /v1/connections/{id}/operations` and create immutable revisions at `POST /v1/operations/{id}/revisions`. A versioned policy is posted to `/v1/connections/{id}/policy` as `{"rules":[{"operation_id":"...","revision":1,"class":"preapproved"}],"result":{"fields":[{"path":["secret"],"action":"mask"},{"path":["payload","safe"],"action":"allow"}]}}`. Output paths name source columns, even when an alias is used. Allowed scalar columns remain available under a policy without `result.fields`; JSON leaves require explicit paths, and unclassified JSON and arrays are suppressed. Automatic authorization classes require an explicit revision; a new revision needs a new policy version. Agents submit to `POST /v1/requests` with a session, connection, operation, revision, typed parameters, purpose, idempotency key and Unix deadline. An unknown operation within scope waits at `awaiting_approval`; an operator with the `approve` role (and, on a restricted connection, its `approve` grant) calls `POST /v1/requests/{id}/approve` or `/deny`. A refused request never enters the worker queue.

`GET /v1/requests/{id}` returns the current state. `GET /v1/requests/{id}/events` returns the audited progress history, and `/stream` exposes the same progress as SSE. `POST /v1/requests/{id}/cancel` records the request to cancel; the recorded outcome follows each connector's documented cancellation guarantee. A concurrent natural completion can still finish as `completed`. `GET /v1/results/{id}` returns metadata, while `/rows` decrypts inspected results for an authorized caller when they fit within 1,000 rows and 1 MiB. `/stream` delivers larger completed results as NDJSON batches followed by `{"complete":true,"row_count":...}`. Source cells are capped at 64 KiB, batches at 64 KiB and an execution's inspected result at 16 MiB; encrypted batches are stored in SQLite and released only after global validation. A late failure records an incomplete result without exposing staged rows. A new policy version invalidates access to older results. If a worker disappears after dispatch, the job stays at `outcome_unknown`; an administrator explicitly resolves it with `POST /v1/requests/{id}/reconcile` and `{"retry":true}` or `{"retry":false}`. Retry is available only for the read-only templates in this increment.

Example API calls after saving the bootstrap token as `HEIMDALL_ADMIN_TOKEN`:

```sh
curl -H "Authorization: Bearer $HEIMDALL_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"kind":"agent","display_name":"Agent A","roles":["execute"]}' \
  http://127.0.0.1:47821/v1/identities
curl -H "Authorization: Bearer $HEIMDALL_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"Local PostgreSQL","endpoint":{"host":"127.0.0.1","port":5432,"database":"app","username":"app"},"password":"replace-me"}' \
  http://127.0.0.1:47821/v1/connections
```

```sh
export HEIMDALL_MASTER_KEY_B64=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
docker compose run --rm heimdall heimdall-service bootstrap
docker compose up --build -d heimdall
docker compose --profile test up -d postgres-test
```

The SQLite volume is persistent. Preserve the same `HEIMDALL_MASTER_KEY_B64` for every restart and restore; store it outside Compose and the database. The Compose service maps only host loopback port 47821. PostgreSQL is an external test target on host port 5433 and is never used for service metadata. Keep the test profile off production deployments.

## Verify

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace
bash scripts/smoke.sh
```

CI runs connector conformance and API smoke against PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, Cassandra, DynamoDB, MongoDB, Redis, Memcached, Elasticsearch, OpenSearch, GraphQL, SOAP and gRPC in separate jobs where needed. To run the PostgreSQL flow locally, start the Compose test profile, set `HEIMDALL_TEST_PG_URL=postgres://heimdall_test:heimdall_test@127.0.0.1:5433/heimdall_test`, then run `bash scripts/verify.sh`. Each connector sheet documents its fixture and test environment. Set `HEIMDALL_TEST_BULK_ROWS` to 100000, 1000000 or 10000000 and increase `HEIMDALL_TEST_WAIT_LOOPS` to repeat the memory test at larger volumes.

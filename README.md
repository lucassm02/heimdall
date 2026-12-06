<p align="center">
  <img src="docs/referencia/identidade/png/heimdall-horizontal-dark.png" alt="Heimdall — AI Execution Gateway" width="560">
</p>

<p align="center"><strong>Trust the agent. Control the execution.</strong></p>

<p align="center">
  <a href="https://github.com/lucassm02/heimdall/releases/latest">Download</a> ·
  <a href="#getting-started">Getting started</a> ·
  <a href="#what-heimdall-can-do">Capabilities</a> ·
  <a href="#for-developers">For developers</a>
</p>

---

Heimdall lets AI agents like Claude Code and Codex work on your real databases, APIs and queues **without handing them your credentials and without losing control**.

The agent writes the query or command it needs. Heimdall holds it, shows it to you, and runs it only after you approve. Passwords stay in Heimdall's encrypted vault, every run is recorded, and you can cancel anything while it runs.

```
  Agent (Claude Code, Codex…)            You
          │  "UPDATE orders SET …"        │
          ▼                               ▼
  ┌───────────────────── Heimdall ─────────────────────┐
  │  1. receives the command over MCP                  │
  │  2. checks your rules: always allow / always block │
  │  3. otherwise waits for your approval  ◄── console │
  │  4. runs it in an isolated worker with the vault   │
  │     credentials, records it, lets you cancel it    │
  │  5. returns the result to the agent                │
  └────────────────────────────────────────────────────┘
          │
          ▼
  PostgreSQL · SQL Server · MySQL · Oracle · MongoDB · Redis · Kafka · S3 · HTTP …
```

## Why

Giving an agent a connection string is all or nothing: it can read and change everything, and nobody sees what it did. Not giving it access means you copy query results by hand.

Heimdall sits in between. The agent has **full freedom to write any command**, and **you keep the last word** on whether it runs. Commands you trust can be allowed once and for all, so the agent stops asking about them.

## What Heimdall can do

**Approval**
- **One queue for everything.** Every command an agent wants to run shows up under **Pedidos**, with the exact SQL or request, the connection, the agent and the reason it gave.
- **Approve, deny, or decide for good.** Besides *Aprovar* and *Recusar*, you can choose **Permitir sempre** or **Bloquear sempre**. The rule applies to that exact command only: any change, even an extra space, asks again. You'll find these rules in the connection's **Comandos** tab, where you can review or remove them and register new ones ahead of time.
- **Still in control after approval.** Allowed commands still appear in the history, and anything under **Executando** can be cancelled.
- **Desktop notifications.** The app stays in the system tray and notifies you when a request is waiting. Clicking the notification opens that request.

**Connections**
- **23 kinds of connection**, all with free-form commands that read and write:

  | Family | Kinds |
  | --- | --- |
  | SQL databases | PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, SQLite, Cassandra |
  | Document and key-value | MongoDB, Redis, Memcached, DynamoDB |
  | Search | Elasticsearch, OpenSearch |
  | APIs | HTTP/REST, GraphQL, SOAP, gRPC |
  | Storage and files | S3, MinIO, SFTP |
  | Messaging | Kafka, RabbitMQ, SQS |

- **Credentials the agent never sees.** Passwords and named **variables** (API keys, tokens) are encrypted in the vault. The agent refers to a variable by name, as `{"$var": "API_KEY"}`, and only the worker receives the value.
- **Connection test.** Check the host, port and credentials from the console before the agent uses them.

**Safety**
- **Isolated execution.** Each command runs in a separate worker process with memory and CPU limits. A stuck or heavy command doesn't take Heimdall down.
- **Full audit trail.** Who asked, what ran, who approved, how long it took and how many rows came back.
- **Emergency stop.** One button (*Pausar todas as execuções*) cancels what is running and empties the queue.
- **Protected console.** A password with growing waits after wrong attempts, and an optional wipe of all data after too many failures.
- **Local by default.** Heimdall listens only on `127.0.0.1`. You can open it to your network from the settings, optionally limited to an IP allowlist.

**Agents**
- **MCP for Claude Code, Codex, Claude Desktop, Cursor and others**, plus a REST API for your own scripts.
- **One token per agent.** Revoke a token to cut that agent's access at once.
- **WSL support.** Agents running inside WSL reach Heimdall on Windows through a built-in bridge, set up with one click.
- **Large results handled for the agent.** Results are paginated, can be cut to a token budget, and sensitive fields can be masked before the agent sees them.

## Getting started

### 1. Install

Download the installer for your system from the [latest release](https://github.com/lucassm02/heimdall/releases/latest):

| System | File |
| --- | --- |
| Windows | `Heimdall_<version>_x64_pt-BR.msi` (or `en-US`) |
| Debian, Ubuntu | `Heimdall_<version>_amd64.deb` |
| Other Linux | `Heimdall_<version>_amd64.AppImage` |

The installers are not signed, so Windows may show a SmartScreen warning: choose *More info → Run anyway*. You can check the downloads against `SHA256SUMS`.

### 2. First launch

Open Heimdall. On first launch it creates its encrypted vault and asks you for a **console password**. That password protects the console and your saved credentials. If you forget it, run `heimdall-service reset-password`.

The console opens at `http://127.0.0.1:47821/console/`. Closing the window keeps Heimdall running in the tray. Use **Sair e parar o gateway** in the tray menu to stop it.

### 3. Add a connection

Go to **Conexões → Criar conexão**, pick the kind, fill in the host and credentials, and test the connection.

### 4. Connect your agent

In **Configurações → Tokens de acesso**, create a token for the agent. The console shows the exact command for each client. For Claude Code:

```bash
claude mcp add --transport http --scope user heimdall http://127.0.0.1:47821/mcp --header "Authorization: Bearer <token>"
```

For Codex, add this to `~/.codex/config.toml` and put the token in the `HEIMDALL_AGENT_TOKEN` environment variable:

```toml
[mcp_servers.heimdall]
url = "http://127.0.0.1:47821/mcp"
bearer_token_env_var = "HEIMDALL_AGENT_TOKEN"
```

**Using WSL?** Enable **Configurações → Habilitar compatibilidade com WSL** and click **Configurar no WSL**. Heimdall registers itself in Claude Code and Codex inside WSL through `heimdall-service.exe mcp-stdio`, with no network setup.

### 5. Ask the agent

Ask in plain words, for example *"How many orders are still open in the staging database?"*. The agent lists the connections, writes the query and sends it to Heimdall. You get a notification and approve it under **Pedidos**, and the agent reads the result.

## Day to day

| You want to… | Do this |
| --- | --- |
| Approve or deny a command | **Pedidos → Pendentes**, then *Aprovar* or *Recusar* |
| Stop being asked about a command | Choose **Permitir sempre** when you approve it |
| Make sure a command never runs | Choose **Bloquear sempre**, or register it in the connection's **Comandos** tab |
| Stop something that's running | **Pedidos → Executando → Cancelar** |
| See what ran and who approved it | **Pedidos → Concluídos**, then open the request |
| Give the agent a secret without showing it | Connection → **Variáveis**, then tell the agent the variable name |
| Cut an agent's access | **Configurações → Tokens de acesso → Revogar** |
| Stop all execution right away | **Configurações → Pausar todas as execuções** |

## MCP tools

These are the tools an agent gets once connected:

| Tool | What it does |
| --- | --- |
| `heimdall_list_connections` | Lists the connections the agent may use, with the command fields for each kind |
| `heimdall_run_command` | Runs a command the agent wrote. It waits for approval unless the command is always allowed |
| `heimdall_get_request` | Follows a request: waiting, running, done, denied or cancelled |
| `heimdall_get_result_page` | Reads the result page by page, optionally within a token budget |
| `heimdall_get_events` | Reads the request's history after a reconnect |
| `heimdall_cancel_request` | Cancels a request |
| `heimdall_list_operations`, `heimdall_open_session`, `heimdall_submit_request` | Pre-defined operations with typed parameters, for teams that want them |

## Upgrading from Sentry

Up to 0.5.0 this project was called Sentry. Your data is kept: the service renames `sentry.db` on first start, and the desktop app moves its data folder from the old app id. After upgrading:

- Register the MCP server again under the name `heimdall`. The console shows the commands.
- Rename any `SENTRY_*` environment variable to `HEIMDALL_*`.
- On Windows, the Heimdall installer installs a separate app. Uninstall Sentry after Heimdall's first launch.

---

## For developers

Heimdall is a Rust workspace (`crates/`) with a React console (`console/`) and a Tauri desktop shell (`console/src-tauri/`). The service talks to isolated worker processes that hold the connectors.

- Agent contracts: [REST OpenAPI v1](docs/contracts/rest-v1.openapi.json), [MCP 2025-11-25](docs/contracts/mcp-2025-11-25.md) and the [Python reference client](sdk/python/heimdall_client.py).
- Connector authors: the [connector SDK contract](docs/contracts/connector-sdk-v1.md) and the [capability matrix](docs/connectors/README.md), with one sheet per connector.
- Console and desktop: the [console guide](console/README.md).
- Operations, backup and restore: the [operator guide](docs/operations/release-1.0.md).
- Design history: the [development plan](docs/PLANO.md) and its numbered specs.

### Run from source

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

### Verify

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace
bash scripts/smoke.sh
```

CI runs connector conformance and API smoke against PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, Cassandra, DynamoDB, MongoDB, Redis, Memcached, Elasticsearch, OpenSearch, GraphQL, SOAP and gRPC in separate jobs where needed. To run the PostgreSQL flow locally, start the Compose test profile, set `HEIMDALL_TEST_PG_URL=postgres://heimdall_test:heimdall_test@127.0.0.1:5433/heimdall_test`, then run `bash scripts/verify.sh`. Each connector sheet documents its fixture and test environment. Set `HEIMDALL_TEST_BULK_ROWS` to 100000, 1000000 or 10000000 and increase `HEIMDALL_TEST_WAIT_LOOPS` to repeat the memory test at larger volumes.

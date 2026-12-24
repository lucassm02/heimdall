<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo/heimdall-horizontal-transparent-3840.png">
    <img src="docs/assets/logo/heimdall-horizontal-dark-1536.png" alt="Heimdall — AI Execution Gateway" width="560">
  </picture>
</p>

<p align="center"><strong>Trust the agent. Control the execution.</strong></p>

<p align="center">
  <a href="https://github.com/lucassm02/heimdall/releases/latest"><img alt="Latest release" src="https://img.shields.io/github/v/release/lucassm02/heimdall?include_prereleases&label=release"></a>
  <img alt="Windows and Linux" src="https://img.shields.io/badge/platform-Windows%20%7C%20Linux-38BDF8">
  <img alt="MCP" src="https://img.shields.io/badge/MCP-2025--11--25-1596C7">
</p>

<p align="center">
  <a href="https://github.com/lucassm02/heimdall/releases/latest">Download</a> ·
  <a href="#see-it-in-action">See it in action</a> ·
  <a href="#getting-started">Getting started</a> ·
  <a href="#what-heimdall-can-do">Capabilities</a> ·
  <a href="#for-developers">For developers</a>
</p>

---

**Heimdall lets AI agents such as Claude Code and Codex work on your real databases, APIs and queues without ever holding your credentials, and nothing runs until you say so.**

The agent writes the SQL query, HTTP call or Redis command it needs. Heimdall holds it and shows it to you exactly as written, with the reason the agent gave. It runs only after you approve, with credentials from an encrypted vault the agent never sees. Every run is recorded, and you can cancel anything while it runs.

<p align="center">
  <img src="docs/assets/screenshots/requests.png" alt="The Requests screen with three commands waiting for approval: a Redis DEL, a POST to a payments API and an UPDATE on a production PostgreSQL database" width="900">
</p>

<table>
  <tr>
    <td width="33%" valign="top"><h3>🛡️ You approve</h3>Every command the agent writes waits for you, shown exactly as it will run, with the reason the agent gave.</td>
    <td width="33%" valign="top"><h3>🔐 It never sees secrets</h3>Passwords and API keys stay in an encrypted vault. The agent refers to them by name only.</td>
    <td width="33%" valign="top"><h3>⏹️ You can stop it</h3>Anything running can be cancelled, and one button pauses every execution.</td>
  </tr>
  <tr>
    <td valign="top"><h3>✅ Decide once</h3><em>Always allow</em> and <em>Always block</em> remember one exact command, so trusted work stops asking.</td>
    <td valign="top"><h3>🔌 24 kinds of connection</h3>SQL, NoSQL, search, REST, GraphQL, SOAP, gRPC, SSH, S3, SFTP, Kafka, RabbitMQ and SQS, reading and writing.</td>
    <td valign="top"><h3>📜 Everything on record</h3>Who asked, who approved, what ran and what came back, on your own machine.</td>
  </tr>
</table>

## Why Heimdall

Today you choose between two bad options:

- **Give the agent a connection string.** It can read and change everything, and you only learn what it did afterwards, if at all.
- **Don't give it access.** You copy query results into the chat by hand, and the agent is only half useful.

Heimdall is the third option. The agent has **full freedom to write any command** on any connection you register, and **you keep the last word** on whether it runs. Commands you trust can be allowed once and for all, so the agent stops asking about them.

```
  Claude Code / Codex                                   You
        │  heimdall_run_command                           │
        │  "UPDATE orders SET status = 'refunded' …"      │  notification
        ▼                                                 ▼
  ┌──────────────────────────── Heimdall ────────────────────────────┐
  │  1. Always blocked?  ─────────────────────────►  denied at once  │
  │  2. Always allowed?  ─────────────────────────►  runs at once    │
  │  3. Otherwise waits in Requests until you approve or deny it     │
  │  4. Runs in an isolated worker with the vault credentials        │
  │  5. Records who asked, who approved, what ran and what came back │
  └──────────────────────────────────────────────────────────────────┘
        │
        ▼
  PostgreSQL · SQL Server · MySQL · Oracle · MongoDB · Redis · Kafka · S3 · REST APIs …
```

## See it in action

### 1. Ask the agent in plain words

> **You:** Customer 1907 asked for a refund of order 48213 (ticket SUP-1204). Mark the order as refunded, refund the payment and end their session.

The agent lists the connections it may use with `heimdall_list_connections`, then writes three commands. It never sees a password: for the payments API key it refers to a vault **variable** by name.

```jsonc
// heimdall_run_command, as sent by the agent
{
  "connection_id": "…",            // "Orders — production" (PostgreSQL)
  "command": {
    "statement": "UPDATE orders\nSET status = 'refunded', refunded_at = now()\nWHERE id = 48213 AND customer_id = 1907"
  },
  "purpose": "Customer 1907 asked for a refund of order 48213 in ticket SUP-1204. Mark it as refunded.",
  "risk": {
    "level": "moderate",
    "reason": "Changes one row in production, found by its primary key. Reversible by setting the status back."
  }
}
```

```jsonc
{
  "connection_id": "…",            // "Payments API" (REST)
  "command": {
    "method": "POST",
    "path": "/refunds",
    "headers": { "Authorization": { "$var": "PAYMENTS_API_KEY" } },   // filled in by Heimdall, never shown to the agent
    "body": "{\"order_id\": 48213, \"amount\": 189.90, \"reason\": \"SUP-1204\"}"
  },
  "purpose": "Refund $189.90 for order 48213 in the payment gateway.",
  "risk": { "level": "high", "reason": "Moves real money to the customer; a refund can't be undone from here." }
}
```

### 2. You review exactly what will run

All three land under **Requests**, and the desktop app raises a notification. Each command arrives with the agent's **objective** (what it wants and why) and its own **risk** assessment: low, moderate or high, with the reason. Heimdall's MCP instructions tell agents how to judge it. Open a request to see the full command, the connection, both blocks and the timeline. Then choose:

| Button | What happens |
| --- | --- |
| **Approve** | Runs this request once |
| **Always allow** | Runs it and remembers this exact command: next time it runs without asking |
| **Deny** | Denies this request once |
| **Always block** | Denies it and refuses this exact command from now on |

<p align="center">
  <img src="docs/assets/screenshots/request-review.png" alt="A pending UPDATE on the production orders table, with the buttons Approve, Always allow, Deny and Always block" width="900">
</p>

### 3. It runs, and you can still stop it

An approved command goes to an isolated worker. While it runs it stays under **Running**, with a **Cancel** button, even when it was allowed for good.

<p align="center">
  <img src="docs/assets/screenshots/running.png" alt="A long query running, with a Cancel button" width="900">
</p>

### 4. The agent gets the result, and you get the record

The agent reads the rows with `heimdall_get_result_page`, page by page and within a token budget if it asks for one. You see the same result, plus the full timeline: when it was evaluated, who approved it, when it ran and what came back.

<p align="center">
  <img src="docs/assets/screenshots/request-result.png" alt="A completed request with its SQL, its timeline and the five result rows delivered to the agent" width="900">
</p>

```jsonc
// heimdall_get_result_page (abridged)
{
  "rows": [
    { "name": "Emma Walsh",  "city": "Austin", "orders": 15, "total": 8428.5 },
    { "name": "Henry Patel", "city": "Boston", "orders": 14, "total": 8106.6 }
  ],
  "coverage": { "partial": false, "truncated": false, "emitted_rows": 5, "stored_rows": 5 },
  "next_cursor": null
}
```

### 5. Decide once for commands you trust

Each connection has a **Commands** tab with every command you allowed or blocked for good. You can remove a rule at any time, or register commands ahead of time, before the agent ever asks.

<table>
  <tr>
    <td><img src="docs/assets/screenshots/rule-allowed.png" alt="The SQLite shop connection with a SELECT that is always allowed"></td>
    <td><img src="docs/assets/screenshots/rule-blocked.png" alt="The production PostgreSQL connection with DROP TABLE audit_log always blocked"></td>
  </tr>
  <tr>
    <td align="center"><em>A report query, always allowed</em></td>
    <td align="center"><em><code>DROP TABLE audit_log</code>, always blocked</em></td>
  </tr>
</table>

Rules match **one exact command**. `SELECT … LIMIT 5` being allowed says nothing about `SELECT … LIMIT 6`. That's deliberate: an allowed command can't be stretched into something else.

## What Heimdall can do

**Approval**
- **One queue for everything.** Every command shows up under **Requests** with the exact text, the connection, the agent and the reason it gave. Filter by state, connection or agent.
- **Exact allow and block rules,** created from a request or registered ahead of time.
- **Control after approval.** Allowed commands still appear in the history, anything running can be cancelled, and **Pause all runs** stops everything at once.
- **English, Portuguese or Spanish.** The console starts in English; pick another language under **Settings → Language**.
- **Desktop notifications.** The app stays in the system tray and tells you when a request is waiting. Clicking the notification opens that request.

**Connections**
- **24 kinds of connection**, all with free-form commands that read and write:

  | Family | Kinds | The agent sends |
  | --- | --- | --- |
  | SQL databases | PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, SQLite, Cassandra | `{"statement": "SELECT …"}` |
  | Document and key-value | MongoDB | `{"command": {"find": "orders", "filter": {…}}}` |
  | | Redis | `{"args": ["GET", "orders:42"]}` |
  | | Memcached | `{"command": "get orders:42"}` |
  | | DynamoDB | `{"action": "Query", "payload": {…}}` |
  | Search | Elasticsearch, OpenSearch | `{"method": "POST", "path": "/orders/_search", "body": "…"}` |
  | APIs | HTTP/REST | `{"method": "GET", "path": "/orders?status=open"}` |
  | | GraphQL | `{"query": "{ orders { id } }"}` |
  | | SOAP | `{"action": "…", "envelope": "<soap:Envelope>…"}` |
  | | gRPC | `{"method": "/shop.Orders/Get", "message": {"id": 7}}` |
  | | Any of the four, by name | `{"call": "getOrder", "params": {"id": 7}}` |
  | Servers | SSH | `{"command": "systemctl status nginx"}` |
  | Storage and files | S3, MinIO | `{"method": "GET", "path": "/bucket/report.csv"}` |
  | | SFTP | `{"action": "read", "path": "/exports/today.csv"}` |
  | Messaging | Kafka | `{"action": "consume", "topic": "orders", "max_messages": 10}` |
  | | RabbitMQ | `{"action": "publish", "exchange": "…", "routing_key": "…", "body": "…"}` |
  | | SQS | `{"action": "SendMessage", "payload": {…}}` |

- **Credentials the agent never sees.** Connection passwords and named **variables** (API keys, tokens) stay encrypted in the vault. The agent writes `{"$var": "NAME"}`, and only the worker receives the value.
- **API calls from the documentation.** Paste the address of an API and Heimdall reads its calls (OpenAPI, Postman, cURL, WSDL, gRPC reflection, GraphQL). Each one asks, runs alone, runs within limits or is blocked. See [API connections](docs/connectors/api-calls.md).
- **Batch sends.** One message or API call for each row of a query, up to 1,000, with a single approval that shows every one of them. RabbitMQ, Kafka, SQS and APIs. See [batch sends](docs/connectors/batch.md).
- **Tags.** Mark connections as `production` or `staging` so the agent picks the right one.

**Safety**
- **Isolated execution.** Each command runs in a separate worker process with memory and CPU limits. A stuck or heavy command doesn't take Heimdall down.
- **Full audit trail.** Who asked, what ran, who approved, how long it took and how much came back.
- **Protected console.** A password with growing waits after wrong attempts, and an optional wipe of all data after too many failures.
- **Local by default.** Heimdall listens only on `127.0.0.1`. You can open it to your network from the settings, optionally limited to an IP allowlist.

**Agents**
- **MCP for Claude Code, Codex, Claude Desktop, Cursor and others,** plus a REST API for your own scripts.
- **One token per agent.** Revoke a token to cut that agent's access at once.
- **WSL support.** Agents running inside WSL reach Heimdall on Windows through a built-in bridge, set up with one click.
- **Large results handled for the agent.** Results are paginated and can be cut to a token budget.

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

Open Heimdall. On first launch it creates its encrypted vault and asks you for a **console password**, which protects the console and your saved credentials. If you forget it, run `heimdall-service reset-password`.

<p align="center">
  <img src="docs/assets/screenshots/login.png" alt="The Heimdall sign-in screen with the logo and a password field" width="600">
</p>

The console lives at `http://127.0.0.1:47821/console/`. Closing the window keeps Heimdall running in the tray. To stop it, use **Sair e parar o gateway** in the tray menu.

### 3. Add a connection

Go to **Connections → New connection**, pick the service, fill in the address and credentials, and test the connection.

<p align="center">
  <img src="docs/assets/screenshots/new-connection.png" alt="The New connection dialog listing relational databases, NoSQL and search services and APIs" width="900">
</p>

### 4. Connect your agent

In **Settings → Access tokens**, create a token for the agent. The console then shows the exact setup command for Claude Code, Codex and other clients, with the token already filled in.

<p align="center">
  <img src="docs/assets/screenshots/settings.png" alt="Settings with the language choice, two access tokens and the Claude Code setup command" width="900">
</p>

For Claude Code:

```bash
claude mcp add --transport http --scope user heimdall http://127.0.0.1:47821/mcp --header "Authorization: Bearer <token>"
```

For Codex, add this to `~/.codex/config.toml` and put the token in the `HEIMDALL_AGENT_TOKEN` environment variable:

```toml
[mcp_servers.heimdall]
url = "http://127.0.0.1:47821/mcp"
bearer_token_env_var = "HEIMDALL_AGENT_TOKEN"
```

**Using WSL?** Enable **Settings → Enable WSL compatibility** and click **Set up in WSL**. Heimdall registers itself in Claude Code and Codex inside WSL through `heimdall-service.exe mcp-stdio`, with no network setup.

### 5. Ask

Try *"How many orders are still open in the staging database?"* and approve the query when it shows up.

## Day to day

| You want to… | Do this |
| --- | --- |
| Approve or deny a command | **Requests → Waiting for you**, then *Approve* or *Deny* |
| Decide a batch of related commands | **Requests → Waiting for you → Approve all** or **Deny all** (follows the filters) |
| Change a connection's address or password | Open the connection → **Edit**; leave the password blank to keep it |
| Approve from the agent's chat | **Settings → Agent approval**: the agent asks you first and Heimdall records your answer |
| Stop being asked about a command | Choose **Always allow** when you approve it |
| Make sure a command never runs | Choose **Always block**, or register it in the connection's **Commands** tab |
| Allow a command before the agent asks | Connection → **Commands → Add command** |
| Stop something that's running | **Requests → Running → Cancel** |
| See what ran and who approved it | **Requests → Completed**, then open the request |
| Give the agent a secret without showing it | Connection → **Variables**, then tell the agent the variable's name |
| Cut an agent's access | **Settings → Access tokens → Revoke** |
| Change the console language | **Settings → Language** |
| Stop all execution right away | **Settings → Pause all runs** |

<p align="center">
  <img src="docs/assets/screenshots/rule-form.png" alt="Registering a command ahead of time, with Always allow or Always block" width="900">
</p>

## MCP tools

| Tool | What it does |
| --- | --- |
| `heimdall_list_connections` | Lists the connections the agent may use, your notes on them, their tags, variable names and the command fields for each kind |
| `heimdall_run_command` | Runs a command the agent wrote. It waits for approval unless the command is always allowed |
| `heimdall_wait_request` | Holds the call while one or more requests wait for approval and run, and returns the first rows, so the agent never asks "did you approve?" |
| `heimdall_describe_structure` | Lists tables, columns and types with fixed commands Heimdall writes. You can let these run without asking, per connection |
| `heimdall_request_pattern`, `heimdall_wait_pattern` | Asks you to let a family of similar commands run without approval: one command where only marked values change, or simple SELECTs on named tables |
| `heimdall_export_result`, `heimdall_release_export` | Only with **Settings → Result files** on: writes a result to a private JSONL or CSV file the agent queries, deleted when the agent is done or after the hours you choose |
| `heimdall_get_request` | Follows a request: waiting, running, done, denied or cancelled |
| `heimdall_get_result_page` | Reads the result page by page, optionally within a token budget |
| `heimdall_get_events` | Reads the request's history after a reconnect |
| `heimdall_cancel_request` | Cancels a request |
| `heimdall_approve_request` | Only with **Settings → Agent approval** on: the agent approves after you agree in the chat (a yes/no box or a typed answer), and Heimdall records your answer |
| `heimdall_list_operations`, `heimdall_open_session`, `heimdall_submit_request` | Pre-defined operations with typed parameters, for teams that want them |

## How your data is protected

- **The agent never holds a credential.** Passwords and variables are encrypted with a key stored outside the database. The agent only sees names and addresses.
- **Nothing runs without a decision.** Either you approve the request, or an exact rule you created allows it.
- **Results go to the agent through Heimdall.** It never connects to the target itself, so revoking its token cuts access immediately.
- **Everything is on your machine.** No cloud service and no telemetry. The gateway listens on `127.0.0.1` unless you change it.

## FAQ

**Does the agent need to know SQL or the API?** It writes the command itself, as it would in a terminal. `heimdall_list_connections` tells it which fields each kind of connection expects.

**Does cancelling stop the query on the database?** Yes for free-form commands on PostgreSQL (cancel request), SQL Server (TDS Attention), MySQL and MariaDB (`KILL QUERY`), SQLite (engine interrupt) and MongoDB (`killOp`), and on Oracle when the connection user may run `ALTER SYSTEM CANCEL SQL`. The request then ends as *Cancelled*, confirmed by the server. Other kinds stop waiting locally and the target may still finish the call.

**What if I approve something by mistake?** Cancel it under **Running**. For good measure, use **Always block** on it, and pause everything from **Settings** if needed.

**Can I use Heimdall without the desktop app?** Yes. Run `heimdall-service` directly, or use Docker Compose. See [For developers](#for-developers).

**I forgot the console password.** Run `heimdall-service reset-password`. Your connections and history are kept.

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
- Operations, backup and restore: the [operator guide](docs/operations/operator-guide.md).
- Brand: the [brand guide](docs/brand.md) and the logos, icons and banner in [`docs/assets`](docs/assets).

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

The console signs in its single local user with a password stored as an Argon2id hash (`POST /v1/console/login` returns a 12-hour token; `POST /v1/console/password` sets or changes it; `POST /v1/console/logout` revokes the session). Changing the password ends every password session; an optional hint, shown on the sign-in screen, must not contain the password. After five consecutive wrong passwords sign-in waits 1, 2, 4 … up to 60 minutes per attempt (`GET /v1/console/auth` reports the wait). The owner can opt in to erasing all data after 5–100 consecutive failures (`POST /v1/console/protection`) or erase it on demand (`POST /v1/console/wipe`, password required): connections, vault secrets and variables, operations, requests, results, audit and access tokens are deleted and the console asks for a new password. The connection test endpoint supports PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, Cassandra, DynamoDB and GraphQL on loopback; it probes the target in the worker and returns only `{"ok":true|false}`. PostgreSQL connections take an optional `ssl_mode` with libpq's names: `disable`, `prefer` (the console's default), `require` and `verify-full`, which also checks the certificate against the system's trusted roots and the host name. MySQL and MariaDB take `ssl_mode` (`disabled`, `required`, `verify_identity`); MongoDB takes `tls`, `auth_source` and `replica_set`; Elasticsearch, OpenSearch, GraphQL, SOAP, S3, MinIO, DynamoDB and SQS take `https`. Redis, Memcached, RabbitMQ (amqps), gRPC, Cassandra and Kafka take `tls`: `require` encrypts without checking the certificate, `verify` also checks it against the system's trusted roots and the host name. Redis also takes `username` (ACL) and `database`; RabbitMQ `virtual_host`; Cassandra `datacenter`; Kafka `sasl_mechanism` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`) with `username` and the connection's password; SFTP `auth` (`password`, or `key` for an unencrypted private key). Keep the API behind a trusted local or TLS-terminating proxy when exposing it beyond the host, because bearer tokens use the HTTP Authorization header.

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

---

<p align="center">
  <img src="docs/assets/icon/heimdall-icon-transparent-128.png" alt="" width="64"><br>
  <strong>Heimdall</strong> · Trust the agent. Control the execution.
</p>

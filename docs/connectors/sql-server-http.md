# SQL Server and HTTP connector sheet

Version tested: Heimdall workspace `0.1.0` on 2026-12-03, `mssql` 3.0.0, `reqwest` 0.13.5, Microsoft SQL Server 2022 Developer container (`sha256:4525e3efac9f3e241cb003bb2ff2a82818b502f37e12049d788b1a9fa7e13b7f`). This sheet describes the available subset, not every operation supported by the underlying services.

| Capability | SQL Server | HTTP REST |
| --- | --- | --- |
| Destination | Explicit host and port, database and SQL login | Explicit IPv4/IPv6 literal, port and safe base path |
| Transport security | `encryption`: `required` (default), `strict` (TDS 8), `on`, `off` (login only) or `not_supported`; `trust_server_certificate` skips certificate validation (unset trusts only on loopback); `read_only` sends ApplicationIntent=ReadOnly | Scheme `http` or `https` |
| Authentication | SQL login with encrypted password in the Heimdall vault | Bearer token in the Heimdall vault |
| Authorized operations | Bounded `SELECT TOP` on one `dbo` table with typed equality filters | GET as read; POST as declared external write; fixed safe path and static `x-` headers |
| Result | Streamed rows, typed integer/text/boolean fields, shared inspector, encrypted pages | One JSON object with exact approved response fields, shared inspector, encrypted page |
| Limit | 10,000 rows, 20 fields, 16 parameters, 30-second template timeout, shared 64 KiB batch cap | 16 parameters, 1 MiB response cap, 64 KiB safe row cap, 30-second timeout |
| Cancellation | Worker requests server Attention through the driver and confirms the connection is usable after the abandoned response is flushed | Local cancellation only; a POST after dispatch has an uncertain remote outcome |
| Retry | Read may be reconciled after unknown worker loss | GET may be reconciled; POST is never automatically replayed after an uncertain outcome |

## Local conformance environment

Start PostgreSQL and SQL Server test services with `docker compose --profile test --profile test-sql up -d --wait postgres-test sqlserver-test`. Set `HEIMDALL_TEST_MSSQL_CONTAINER` to `docker compose ps -q sqlserver-test`, then run `bash scripts/sqlserver_fixture.sh`. The fixture creates `heimdall_test`, three synthetic orders and a login granted only `SELECT` on `dbo.orders`. Set `HEIMDALL_TEST_PG_URL=postgres://heimdall_test:heimdall_test@127.0.0.1:5433/heimdall_test` and `HEIMDALL_TEST_MSSQL_PORT=14333` before `bash scripts/verify.sh`. The CI workflow runs the same SQL fixture in an official SQL Server service container, executes the real-server cancellation test, and includes SQL Server in the API smoke flow.

The SQL Server endpoint accepts only loopback addresses. The driver currently trusts the server certificate for that local endpoint; use an authenticated local tunnel when the server is elsewhere. Grant the SQL login only the table reads required by the approved templates. Heimdall validates the template before dispatch, but database permissions remain a second boundary. Native SQL Server pagination, writes, Windows authentication and non-loopback certificate validation are outside this connector subset.

HTTP does not follow redirects or use environment proxies. The destination is validated as a literal IP again inside the worker before it receives the token. The caller must declare whether a POST forwards the idempotency key; the remote API's deduplication behavior cannot be verified by Heimdall. HTTP connection probing is unavailable until the operator defines an authorized health operation; simulation can execute a revision on a separate test destination with its own credential.

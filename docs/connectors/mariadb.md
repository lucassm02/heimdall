# MariaDB connector sheet

Version tested: Heimdall workspace `0.1.0` on 2026-12-03, `mysql_async` 0.37.1, MariaDB 11.8 container `mariadb@sha256:f9c8e1499321d4fef75cd16828bfa6e64a108710ab50c27a27e27812f22afc24`.

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit host and port, database and SQL login |
| Authentication | Password encrypted in the Heimdall vault; use a database login granted only `SELECT` |
| Operation | One table, up to 20 declared integer, text or boolean columns, up to 16 typed equality filters, prepared values, fixed `LIMIT` and `OFFSET` |
| Result | InnoDB repeatable-read, read-only transaction; rows pass the shared inspector before encrypted result pages |
| Limits | 10,000 rows, 1,000,000 maximum offset, 30-second template timeout, 64 KiB per cell and batch, 16 MiB inspected result |
| Cancellation | Local only: the worker drops its connection; it does not claim server confirmation |
| Retry | Read requests may be reconciled after worker loss; no write operation is exposed |

The template orders by its first projected column. Operators must project a unique, stable key first when using offsets. Each offset operation runs in its own snapshot, so writes between page requests can shift rows. The result metadata marks a full `LIMIT` page as partial. For a single request, InnoDB's consistent snapshot gives repeatable reads. Non-InnoDB tables do not have that guarantee. The connector does not expose native cursors, writes or non-loopback transport.

## Conformance environment

Start the two test services with `docker compose --profile test --profile test-mysql up -d --wait postgres-test mysql-test mariadb-test`. Set `HEIMDALL_TEST_MYSQL_CONTAINER` and `HEIMDALL_TEST_MARIADB_CONTAINER` to the IDs from `docker compose ps -q mysql-test` and `docker compose ps -q mariadb-test`, then run `bash scripts/mysql_fixture.sh`. The fixture creates three synthetic orders, a 70,000-byte text cell and a read-only `heimdall_reader` login in each server. Set `HEIMDALL_TEST_MYSQL_PORT=13306`, `HEIMDALL_TEST_MARIADB_PORT=13307` and the PostgreSQL test URL before `bash scripts/verify.sh`. The individual real-service test checks wrong credentials, prepared filtering, a second offset, result masking, typed inspected rows, a missing table after dispatch, local cancellation and oversized-cell refusal. The API smoke verifies connection probing, an unsafe template rejected before dispatch, grants, policy, worker execution, result inspection and revocation. The `mysql_mariadb` CI job repeats the fixture, direct test and API smoke.

This local subset does not verify production TLS trust or a remote network path; an authenticated local tunnel is required for a remote database.

# Oracle connector sheet

Version tested: Heimdall workspace `0.1.0` on 2026-12-03, Oracle Rust thin driver `oracledb` 26.0.0-beta.6 and Oracle Free image `gvenzl/oracle-free:23.26.4-slim` (`sha256:48a3d9db7fa7c2a2fdbdf5fff7502c93e807349a2d625718fe61668cc3daa844`).

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit host, port, service and schema |
| Authentication | Password encrypted in the Heimdall vault; use a login granted only `CREATE SESSION` and `SELECT` on approved tables |
| Operation | One schema-qualified table, up to 20 integer, text or numeric boolean columns, up to 16 typed equality filters with positional binds, fixed `OFFSET` and `FETCH NEXT` |
| Result | One Oracle read-only transaction per request; rows pass the shared inspector before encrypted result pages |
| Limits | 10,000 rows, 1,000,000 maximum offset, 30-second template timeout, 64 KiB per text cell and batch, 16 MiB inspected result |
| Cancellation | Local worker cancellation checked between rows; a blocked server call can run until the configured call timeout |
| Retry | Read requests can be reconciled after worker loss; no write operation is exposed |

Identifiers are validated before SQL is built. Text columns use a `LENGTHB` guard and reject an oversized value; the implemented text subset is `CHAR`/`VARCHAR2`, with other types failing conversion. Integer columns accept integral `NUMBER` values within signed 64-bit range. Boolean columns use `NUMBER(1)` values 0 and 1. The first projected column defines order, so operators must choose a unique, stable key before using offsets. Oracle's read-only transaction gives one consistent snapshot for a request; separate page requests may see intervening commits. A full `FETCH NEXT` page is marked partial in result metadata.

## Conformance environment

Run Oracle Free on loopback port `11521` with `ORACLE_PASSWORD=HeimdallOracleTest2026`, `APP_USER=heimdall_reader` and `APP_USER_PASSWORD=HeimdallOracleReader2026`, then set `HEIMDALL_TEST_ORACLE_CONTAINER` to its container ID and run `bash scripts/oracle_fixture.sh`. The fixture creates three synthetic orders and a separate `heimdall_select` login with only `CREATE SESSION` and `SELECT` on `heimdall_reader.orders`. Set `HEIMDALL_TEST_ORACLE_PORT=11521` for the ignored real-service test and API smoke. The direct test covers wrong credentials, typed filtered rows, an offset page, masking, a missing table after dispatch and local cancellation. The API smoke covers connection probing, an unsafe template rejected before dispatch, grant and policy checks, worker execution, result inspection and revocation.

The local test does not certify a remote Oracle network path, TLS trust, CLOB/BLOB handling or production-scale planner behavior. A remote database currently requires an authenticated local tunnel. This sheet records the supported local subset; the remaining Oracle production scenarios are pending.

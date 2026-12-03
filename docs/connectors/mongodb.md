# MongoDB connector sheet

Version tested: Sentry workspace `0.1.0`, official Rust driver `mongodb` 3.10.2 and MongoDB `8.0` container on 2026-12-03.

| Capability | Available subset |
| --- | --- |
| Destination | Explicit loopback IP and port, one database, one credential |
| Authentication | MongoDB username and encrypted password; authentication source is the declared database |
| Operations | Bounded `find` with typed equality filters and exact inclusion projection, or a generated count-by pipeline |
| Aggregation stages | Fixed `$match`, `$limit` of scanned inputs, `$group` by one scalar field, `$project` of group and count, `$limit` of output groups |
| Result | Native integer, real, text and boolean scalar values, shared inspector, encrypted pages |
| Limits | 10,000 output rows, 10,000 scanned documents for count-by, 20 fields, 16 filters, 30-second template timeout, one document per driver batch and shared 64 KiB safe batch cap |
| Cancellation | Stops local delivery after the current driver call completes; MongoDB `maxTimeMS` bounds server execution, but no remote cancellation confirmation is claimed |
| Retry | Read-only execution can be reconciled after an unknown worker outcome; writes are unsupported |

The template cannot contain arbitrary MQL or a free-form aggregation stage. Collection, field, parameter and output names use a restricted identifier grammar. `_id` is excluded from normal projections. The worker rejects missing or extra fields, unexpected BSON types and oversized text before the shared inspector can deliver a row. The connector sets `directConnection=true` to keep the declared loopback server as its only destination. Give the MongoDB account only `read` on the approved database. Count-by values cover at most the declared `scan_limit`, so they are partial if more matching documents exist.

## Local conformance

Start the MongoDB fixture with `docker compose --profile test-mongo up -d --wait mongo-test`, set `SENTRY_TEST_MONGO_CONTAINER` to the container ID, then run `bash scripts/mongo_fixture.sh`. Set `SENTRY_TEST_MONGO_PORT=27018` and the PostgreSQL test environment before `bash scripts/verify.sh`. The real-service test checks filtered projection, generated aggregation, native values, authentication failure, closed port and oversized text. The API smoke flow checks policy-authorized result paging, private credential handling and refusal of an invalid system collection before dispatch. Unit tests cover the plan limits and unexpected fields.

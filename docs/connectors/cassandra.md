# Cassandra connector sheet

Version tested: Sentry workspace `0.1.0` on 2026-12-03, Scylla Rust driver `1.9.0` and Apache Cassandra image `cassandra:5.0` (`sha256:2f273c245a9252da83fae68a926036c4ed7988c69a847c7b6e73e8f802eada31`).

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit loopback host, port and keyspace; optional username/password stored in the vault |
| Operation | Prepared `SELECT` from one table, equality on one partition key, up to 20 integer, text or boolean columns; no filtering or writes |
| Paging | Driver pages of 1–256 rows; at most 10,000 rows per request; Sentry result pages remain separately authorized |
| Consistency | `QUORUM` for reads; the single-node conformance fixture uses replication factor 1 |
| Limits | 30-second template timeout, 64 KiB per text cell and emitted batch, 16 MiB inspected result |
| Cancellation | Local worker cancellation checked while waiting for rows; an in-flight driver call can complete before cancellation is observed |
| Retry | Read requests can be reconciled after worker loss; no consume or write operation is exposed |

Identifiers are validated before CQL is built. The partition value is a typed bind parameter. The driver deserializes each row before the connector validates the cell limit, so a very large source cell can briefly occupy worker memory; it is never released as an inspected result. An oversized cell fails the entire request. The fixture uses a clustering key and verifies its three ordered rows across driver pages of one row. The implementation does not promise a snapshot across Cassandra pages: concurrent writes may change what the request observes. `QUORUM` alone does not establish strong consistency without a compatible write consistency and replication setup.

## Conformance environment

Run `cassandra:5.0` on loopback port `9042` with `MAX_HEAP_SIZE=512M` and `HEAP_NEWSIZE=100M`. Set `SENTRY_TEST_CASSANDRA_CONTAINER` to its container ID and run `bash scripts/cassandra_fixture.sh`, then set `SENTRY_TEST_CASSANDRA_PORT=9042` for the ignored real-service test and API smoke. The fixture creates a replication-factor-one keyspace, a synthetic orders table and one oversized text cell. The direct test covers a prepared partition read, driver paging, typed rows, masking, oversized-cell refusal and pre-start cancellation. The API smoke covers connection probing, an unsafe template rejected before dispatch, grant and policy checks, worker execution, inspected result pages and revocation.

The local test does not certify remote transport, TLS trust, authentication, a multi-node consistency setup or production-scale paging behavior. A remote cluster currently requires an authenticated local tunnel. These scenarios remain pending.

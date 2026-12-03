# Redis and Memcached connector sheet

Version tested: Sentry workspace `0.1.0`, Redis `7.4-alpine` and Memcached `1.6-alpine` containers on 2026-12-03. The connector implements a small read-only subset of RESP and the Memcached text protocol.

| Capability | Redis | Memcached |
| --- | --- | --- |
| Destination | Explicit loopback IP and port | Explicit loopback IP and port |
| Authentication | Password stored encrypted; `AUTH` before each lookup | No protocol authentication; loopback access only |
| Commands | `GET` for one key, or `MGET` for up to 16 keys | Text `get` for up to 16 keys |
| Key scope | Fixed approved prefix plus validated suffixes; no wildcard, SCAN or arbitrary command | Same |
| Values | UTF-8 text or null for absent key; `key` and `value` pass the shared inspector | Same |
| Limits | 16 keys, 16 KiB per value, 10-second template timeout, 250-byte complete key | Same |
| Cancellation | Drops the local socket/future; remote interruption is not confirmed | Same |
| Retry | Read-only lookup can be reconciled after unknown worker loss | Same |

The worker checks each response length before allocating the value buffer. Unexpected RESP frames, Memcached flags other than zero, duplicate or unrequested keys, malformed line endings, binary values, and oversized values fail the operation. A failed read releases no result page. Keep both services local or behind an authenticated local tunnel. The Memcached protocol has no credential in this subset; network isolation is required. Set a Redis account or password with only the intended read commands and key prefix where supported by its ACL.

## Local conformance

Start the test services with `docker compose --profile test-kv up -d redis-test memcached-test`; set `SENTRY_TEST_REDIS_PORT=6380` and `SENTRY_TEST_MEMCACHED_PORT=11212`, then run `bash scripts/key_value_fixture.sh`. The fixture writes two small synthetic values and an oversized value. The real-service test checks both reads, oversized response rejection, local cancellation, closed port and wrong Redis password. The API smoke flow checks policy-authorized result paging and refuses `FLUSHALL` before dispatch. Unit tests cover command, key and volume limits. Simulation and connection probing are unsupported for these connectors.

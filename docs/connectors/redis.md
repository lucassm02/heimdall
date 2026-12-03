# Redis connector sheet

Version tested: Sentry workspace `0.1.0`, Redis `7.4-alpine` on 2026-12-03. The [shared protocol matrix](redis-memcached.md) describes conformance commands.

| Capability | Redis subset |
| --- | --- |
| Destination | One explicit loopback IP and port |
| Authentication | Password encrypted by Sentry; `AUTH` before lookup |
| Commands | `GET` on one key, or `MGET` on at most 16 keys; no SCAN, scripts, writes or arbitrary commands |
| Key scope | Approved literal prefix and validated suffix; complete key at most 250 bytes |
| Result | UTF-8 text or null per key, inspected `key`/`value` rows and encrypted pages |
| Limits | 16 KiB per value, 10-second timeout, 64 KiB safe batch cap and shared result cap |
| Cancellation | Closes the local request; remote interruption is not confirmed |
| Retry | Read lookup can be reconciled; writes are unsupported |

The worker rejects oversized RESP bulk lengths before allocating and fails on malformed frames. Real-service conformance covers native values, wrong password, oversized response, closed port and local cancellation. The API smoke flow rejects `FLUSHALL` before dispatch and verifies inspected paging. Use a Redis ACL that limits the account to approved read commands and key prefix.

# Memcached connector sheet

Version tested: Sentry workspace `0.1.0`, Memcached `1.6-alpine` on 2026-12-03. The [shared protocol matrix](redis-memcached.md) describes conformance commands.

| Capability | Memcached subset |
| --- | --- |
| Destination | One explicit loopback IP and port |
| Authentication | None in the text-protocol subset; isolate the local service |
| Commands | Text `get` for at most 16 declared keys; no storage, deletion, statistics or arbitrary commands |
| Key scope | Approved literal prefix and validated suffix; complete key at most 250 bytes |
| Result | UTF-8 text or null per key, inspected `key`/`value` rows and encrypted pages |
| Limits | 16 KiB per value, 10-second timeout, 64 KiB safe batch cap and shared result cap |
| Cancellation | Closes the local request; remote interruption is not confirmed |
| Retry | Read lookup can be reconciled; writes are unsupported |

The worker rejects a declared value length above the cap before allocating, nonzero flags, duplicate or unrequested keys and malformed responses. Real-service conformance covers native values, oversized response, closed port and local cancellation. The API smoke flow rejects `FLUSHALL` before dispatch and verifies inspected paging. Use an authenticated local tunnel if the service is remote.

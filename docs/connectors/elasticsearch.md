# Elasticsearch connector sheet

Version tested: Sentry workspace `0.1.0`, Elasticsearch `8.17.0` container, REST `_search` API on 2026-12-03.

| Capability | Available subset |
| --- | --- |
| Destination | Explicit loopback IP and port over HTTP; one declared index per operation |
| Authentication | Optional Basic username/password stored encrypted, or an isolated local test service without authentication |
| Operations | Typed equality filters and exact `_source` field projection; a bounded `from`/`size` page, or a generated single-field terms aggregation |
| Index and page limits | Literal lowercase index name, no wildcard; at most 100 hits per page and `from + size` at most 1,000 |
| Aggregation limits | At most 20 terms buckets; shard size at most 100; no nested, scripted or user-supplied aggregation DSL |
| Execution limits | 10-second timeout, `terminate_after` 10,000 documents per shard, 1 MiB response cap and shared inspected result limits |
| Cancellation | Stops the local request and delivery; does not claim that the remote search was cancelled |
| Retry | Read-only search may be reconciled after an unknown worker outcome |

The worker uses a fixed `_search` path, sends no environment proxy traffic and follows no redirects. It checks `timed_out`, `terminated_early` and shard failures before inspecting any row. The response must contain exactly the declared scalar fields; oversized text, unexpected types or fields fail the operation. Terms counts and omitted buckets can be partial, so the gateway marks aggregation coverage as partial. `from`/`size` pagination has no point-in-time snapshot and may shift while the index changes. Query cost depends on mapping, shard count, index cardinality and filter selectivity despite the limits. For remote production clusters, use an authenticated local tunnel; this subset only connects to loopback HTTP.

## Local conformance

Start `docker compose --profile test-search up -d --wait elasticsearch-test`, set `SENTRY_TEST_ELASTICSEARCH_PORT=9201` and run `bash scripts/elasticsearch_fixture.sh`. The fixture creates an index with a keyword status field and four synthetic orders, including an oversized value. The real-service test checks filtered projection, bounded pagination, terms aggregation, oversized value rejection and closed port. The API smoke flow verifies authorization, inspected paging, terms coverage and rejection of a wildcard index before dispatch. Unit tests cover cost bounds, failed shards and unexpected fields. Connection probing and segregated simulation are unsupported for this connector.

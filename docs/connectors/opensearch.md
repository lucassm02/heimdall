# OpenSearch connector sheet

Version tested: Sentry workspace `0.1.0` on 2026-12-03, OpenSearch `3.10.1` container (`sha256:02358b2be62b268a404a54581184d027ac0dfa8f875be15fe4c4fa3f8884f464`) over its REST `_search` API. The OpenSearch connection kind uses the same bounded transport and inspector as the separately tested Elasticsearch connector.

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit loopback IP and port over HTTP; one declared index per operation |
| Authentication | Optional Basic username/password stored encrypted, or an isolated local test service without authentication |
| Operations | Typed equality filters and exact `_source` field projection; a bounded `from`/`size` page, or a generated single-field terms aggregation |
| Index and page limits | Literal lowercase index name, no wildcard; at most 100 hits per page and `from + size` at most 1,000 |
| Aggregation limits | At most 20 terms buckets; shard size at most 100; no nested, scripted or user-supplied aggregation DSL |
| Execution limits | 10-second timeout, `terminate_after` 10,000 documents per shard, 1 MiB response cap and shared inspected result limits |
| Cancellation | Stops the local request and delivery; does not claim that the remote search was cancelled |
| Retry | Read-only search may be reconciled after an unknown worker outcome |

The worker sends a fixed [OpenSearch search request](https://docs.opensearch.org/latest/api-reference/search-apis/search/) without environment proxy traffic or redirects. It checks timeout, early termination and shard failures before inspecting any row. The response must contain exactly the declared scalar fields; oversized text, unexpected types or fields fail the operation. Terms counts and omitted buckets can be partial, so the gateway marks aggregation coverage as partial. `from`/`size` pagination has no point-in-time snapshot and may shift while the index changes. Query cost still depends on mapping, shard count, index cardinality and filter selectivity. For remote clusters, use an authenticated local tunnel; this subset connects only to loopback HTTP.

## Local conformance

Run the pinned image with `discovery.type=single-node`, `DISABLE_SECURITY_PLUGIN=true`, `DISABLE_INSTALL_DEMO_CONFIG=true` and a 512 MiB Java heap on loopback port `19200`. Set `SENTRY_TEST_OPENSEARCH_PORT=19200` and run `bash scripts/opensearch_fixture.sh`. The fixture creates an index with a keyword status field and four synthetic orders, including an oversized value. The direct real-service test checks filtered projection, bounded pagination, terms aggregation, oversized-value refusal and a closed port. The API smoke covers authorization, inspected paging, terms coverage, wildcard-index rejection and revocation. Connection probing and segregated simulation are unsupported for this connector.

The local test does not certify remote transport, TLS trust, OpenSearch Security plugin credentials, multiple shards or production-scale planner behavior. These scenarios remain pending.

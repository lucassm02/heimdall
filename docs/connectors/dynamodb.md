# DynamoDB connector sheet

Version tested: Sentry workspace `0.1.0` on 2026-12-03, AWS SDK for Rust `aws-sdk-dynamodb` 1.141.0 and DynamoDB Local image `amazon/dynamodb-local@sha256:6ada631ec7aa5fc83446855eb17233e3dad184fec47477e8140c6c569cfe0c86`.

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit loopback host, port and AWS region; access key ID in connection metadata and secret key encrypted in the vault |
| Operation | Signed `Query` on one table with one typed partition-key equality and up to 20 projected scalar attributes; no index, scan or write operation |
| Paging | `LastEvaluatedKey` passed as `ExclusiveStartKey`, with 1–256 requested items per API call and 10,000 items per Sentry request |
| Consistency | `ConsistentRead=true` on the table; pages are separate read operations, not a cross-page snapshot |
| Limits | 30-second template timeout, 64 KiB per text cell and emitted batch, 16 MiB inspected result |
| Cancellation | The pending SDK request is dropped on local cancellation; the remote read may already have completed |
| Retry | SDK retries disabled for this operation; read requests can be reconciled after worker loss |

The table, attribute and parameter names are validated. The key value is bound through `ExpressionAttributeValues`, and projected names use `ExpressionAttributeNames`. Only signed 64-bit numbers, strings, booleans and null/missing attributes are accepted in the declared output. Nested values, sets and binary attributes fail closed. The SDK materializes an item before the connector validates the cell limit, so a large source attribute can briefly occupy worker memory; it is never released as an inspected result. An oversized value fails the entire request.

The connector uses DynamoDB's [strongly consistent table reads](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.ReadConsistency.html) and follows [query pagination](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Query.Pagination.html) until the continuation key is absent or the authorized item limit is reached. DynamoDB caps an individual service page at 1 MiB even when the item count limit is larger. Strong consistency applies to each read and does not stop later writes from changing subsequent pages. A full Sentry limit is marked partial in the result metadata.

## Conformance environment

Run the pinned DynamoDB Local image on loopback port `18000` with its in-memory database and set `SENTRY_TEST_DYNAMODB_PORT=18000`. `bash scripts/dynamodb_fixture.sh` creates a synthetic orders table with numeric partition and sort keys, three rows in one partition and one oversized text value in another. The fixture uses a dummy local SigV4 header; production requests use the AWS SDK signer. The direct test covers a strongly consistent partition query, one-item service pages, typed rows, masking, oversized-cell refusal and pre-start cancellation. The API smoke covers connection probing, unsafe-template rejection, grants and policy, worker execution, inspected result pages and revocation.

The connection probe calls `ListTables`, so its credential needs that permission in addition to `Query` for execution. The local test does not certify AWS-hosted transport, TLS trust, temporary session tokens, IAM roles, global tables, secondary indexes, throughput cost or production-scale paging behavior. These scenarios remain pending.

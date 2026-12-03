# Kafka connector sheet

Version under test: Sentry workspace `0.1.0`, `rdkafka` `0.38.0` with bundled librdkafka `2.16.0`, and Apache Kafka `4.3.1` in the local fixture.

| Capability | Supported subset |
| --- | --- |
| Destination | Exact loopback bootstrap host and port; advertised brokers must match it; one existing literal topic with partition `0` only |
| Authentication | None in this local subset; connection stores a vault sentinel and rejects a supplied password |
| Publish | One UTF-8 message; broker acknowledgement from all replicas and idempotent producer enabled; request idempotency key used as message key |
| Consume | One message in an explicit consumer group with automatic offset commit disabled; result inspected; offset remains uncommitted |
| Consume and confirm | Separate approved `consume_confirm` revision reads, inspects and synchronously commits the next offset |
| Result | Publish returns partition and offset; consume returns body, partition, offset and committed flag through the shared inspector |
| Bounds | 64 KiB maximum message, lower per-operation cap, 30-second timeout, 64 KiB shared batch bound and one partition |
| Cancellation | Local cancellation before dispatch; after publish or commit starts, effect may be uncertain |

Commit is deliberately coupled to a fresh read in the same worker. A standalone commit of an earlier request could skip messages because each execution uses a new consumer, and Kafka commits advance an offset rather than acknowledging a message ID. The single-partition restriction makes that ordering explicit. A broker commit can precede persistence of the safe result; a failure in that window is `outcome_unknown` and requires reconciliation. Producer idempotence applies within one producer session and does not deduplicate repeated Sentry requests after restart.

The connector rejects topic creation, deletion, arbitrary partition selection, remote brokers, TLS, SASL, multi-partition topics, batch reads and transactions. The direct real-service test covers publish, masked consume without commit, subsequent consume with commit and topic validation. The gateway smoke covers connection probe, unsafe-action refusal, grant, policy, inspected results and revocation. The dedicated `kafka` CI job repeats both against the pinned broker. The isolated Kafka execution worker has a 1 GiB virtual address-space ceiling because librdkafka reserves thread stacks and buffers; this is a virtual allocation limit, not observed resident memory.

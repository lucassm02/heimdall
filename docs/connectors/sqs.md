# SQS connector sheet

Version under test: Sentry workspace `0.1.0`, `aws-sdk-sqs` `1.100.0`, and ElasticMQ Native `1.6.16` for local SQS protocol conformance. AWS-hosted SQS certification remains pending because no AWS test account or scoped credentials are available.

| Capability | Supported subset |
| --- | --- |
| Destination | One named queue on an explicit loopback SQS-compatible endpoint and region |
| Authentication | Access key ID in connection metadata; secret access key encrypted in the vault; AWS SigV4 SDK transport |
| Operations | Separate approved `publish`, `consume`, and `acknowledge` revisions; one message per operation |
| Publish | UTF-8 body from a typed parameter, at most 64 KiB at connector level and within the gateway's 16 KiB serialized-parameter budget; optional FIFO group and idempotency-key deduplication |
| Consume | One message, zero wait time, explicit visibility timeout of at least 30 seconds; result has `message_id`, `body`, and `receipt_handle` |
| Acknowledge | Deletes one message by its opaque receipt handle; returns `acknowledged` |
| Inspection | Every result row passes the shared allow, mask, or remove policy before delivery; receipt handles require an explicit allow rule if the policy restricts fields |
| Bounds | At most 64 KiB per message, lower per-operation cap, 30-second operation timeout, shared 64 KiB batch limit |
| Retry | SDK retries disabled; standard queues are at least once; FIFO sends use the request idempotency key as deduplication ID |
| Cancellation | Pre-dispatch cancellation is local; cancellation or timeout after any queue action starts is `outcome_unknown` |

The connector obtains the queue URL by its approved name and reconstructs a URL for the configured loopback endpoint only after validating the local service response. It never follows an arbitrary URL returned by the queue server. A receive changes message visibility before result inspection. If inspection refuses a message, the message becomes visible again after the visibility timeout; it is not acknowledged. The request is marked `outcome_unknown` because the remote visibility state changed. Acknowledgement is a separate authorized operation. Receipt handles are opaque, short-lived credentials and must be handled as sensitive parameters. The worker writes no message body or handle to diagnostic events.

The connection probe calls `ListQueues`; production permissions can be narrower than this local subset only if probing is disabled. Queue creation, deletion, purge, batch operations, long polling, remote endpoints, TLS trust, temporary credentials and AWS-hosted transport are outside this local subset. The direct ignored test covers publish, masked consume, acknowledge, empty queue and action-specific parameters. The gateway smoke covers probe, unsafe-template refusal, grants, policy, execution, inspected result and revocation. The dedicated `sqs` CI job repeats both tests on ElasticMQ Native.

# RabbitMQ connector sheet

Version under test: Sentry workspace `0.1.0`, `lapin` `2.5.5` over AMQP 0-9-1, and RabbitMQ `4.1.8-management-alpine` in the local fixture.

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit loopback AMQP host and port, root vhost, one literal existing queue, default exchange |
| Authentication | Declared username in connection metadata; password encrypted in the vault |
| Publish | One persistent UTF-8 message routed to the queue with `mandatory=true`; waits for a publisher confirm |
| Consume | `basic.get` reads one message without auto-ack, inspects it, then nacks with requeue |
| Consume and confirm | Separate approved `consume_confirm` revision reads and inspects one message, then acknowledges it on the same channel |
| Result | Publish returns `confirmed`; consume returns `body`, `redelivered`, `acknowledged`; all fields pass the shared inspector |
| Bounds | At most 64 KiB per message, lower per-operation cap, 30-second timeout, shared 64 KiB batch limit; gateway publish parameters also fit its 16 KiB serialized budget |
| Retry | No automatic retry after dispatch; publish and acknowledgement can have uncertain effects after a lost response |
| Cancellation | Pre-dispatch local cancellation; after publish or receive starts the outcome can be unknown |

RabbitMQ delivery tags are scoped to the channel that receives a message. Sentry starts a separate isolated worker for each operation, so an acknowledgement cannot be sent by a later request on another channel. `consume_confirm` explicitly combines the read and acknowledgement in one authorized revision; `consume` instead requeues the message. Inspection happens before acknowledgement. A broker acknowledgement can still precede persistence of the safe result in the gateway; if the worker or service fails in that window, the result is `outcome_unknown` and an operator must reconcile. A publisher confirm means the broker accepted the message, not that an application consumed it.

The connection probe verifies authentication but does not declare a queue. Templates reject arbitrary exchange names, routing keys and unknown actions. Queue creation, purge, delete, fanout, consumers with long-lived channels, cross-request acknowledgements, remote endpoints, TLS and multi-node quorum behaviour are outside this local subset. The direct real-service test covers wrong credentials, publish confirm, masked consume with requeue, consume and confirm, empty queue and action-specific parameters. The gateway smoke covers probe, unsafe-action refusal, grants, policy, inspected results and revocation. The dedicated `rabbitmq` CI job repeats both tests against the pinned broker image.

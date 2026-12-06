# Heimdall 1.0

Self-hosted gateway with scoped operation templates, deterministic authorization, isolated workers, inspected results, durable audit history, an operator console and a versioned connector SDK.

The release provides a Linux service archive, a container image and a Linux desktop console package. The desktop console connects to a running local service. See the [operator guide](operations/release-1.0.md) for installation, backup, restore and reconciliation.

Connector capabilities and limits are recorded in the [individual sheets](connectors). In particular, the Kafka subset is local, unauthenticated and single-partition; RabbitMQ acknowledgements are channel-scoped; hosted AWS S3 and SQS certification requires separate scoped-account evidence.

The precise artifacts, checksums, tested version and publication decision are tracked in the [release record](implementation/13.md). This file is a draft until that record says `Publication decision: approved`.

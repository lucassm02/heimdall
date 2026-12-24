# Connector capability matrix

Frozen for 1.0: a change here needs a new contract revision. Each row summarises the linked sheet, which stays authoritative. "Local evidence" means a pinned fixture and a real-service test, not a hosted service.

| Technology | Effect | Cancellation guarantee | Certification |
| --- | --- | --- | --- |
| PostgreSQL | Bounded reads, counts and grouped counts | Server-side cancel, confirmed | Local evidence |
| [SQL Server](sql-server-http.md) | Bounded reads | Server Attention, connection verified reusable | Local evidence |
| [HTTP](sql-server-http.md) | Declared requests; POST has uncertain outcome after dispatch | Local only | Local evidence |
| [MySQL](mysql.md), [MariaDB](mariadb.md) | Bounded reads | Local only | Local evidence |
| [Oracle](oracle.md) | Bounded reads | Local; blocked call ends at timeout | Local evidence |
| [Cassandra](cassandra.md) | Single-partition reads | Local; in-flight call may complete | Local evidence |
| [DynamoDB](dynamodb.md) | Single-table `Query` | Local; remote read may complete | Local evidence |
| [SQLite](sqlite.md) | Bounded reads | Local statement interrupt | Local evidence |
| [MongoDB](mongodb.md) | Bounded `find` and count-by | Local; `maxTimeMS` bounds the server | Local evidence |
| [Redis](redis.md), [Memcached](memcached.md) | Bounded reads | Local only | Local evidence |
| [Elasticsearch](elasticsearch.md), [OpenSearch](opensearch.md) | Bounded search and terms aggregation | Local only | Local evidence |
| [HTTP, GraphQL, SOAP and gRPC calls](api-calls.md) | Calls read from the API's documentation, each with its own permission | Local; the remote side may finish | Unit tests and a local end-to-end run |
| [Batch sends](batch.md) to RabbitMQ, Kafka, SQS and APIs | One message or call per row of a result, one approval | Between groups; what left stays sent | Unit tests and a local end-to-end run |
| [GraphQL](graphql.md) | One root list field | Local only | Local evidence |
| [SOAP](soap.md) | Declared read action | Unknown after send | Local evidence |
| [gRPC](grpc.md) | Declared unary read | Local | Local evidence |
| [S3](s3.md), [MinIO](minio.md) | Literal-object `GetObject` | Local only | MinIO local evidence; **hosted S3 pending** |
| [SFTP](sftp.md) | Literal-path read under a root | Local only | Local evidence |
| [SSH](ssh.md) | Free shell commands | Server-side stop, confirmed where `/proc` exists | Local evidence |
| [SQS](sqs.md) | Separate publish, consume, acknowledge | `outcome_unknown` after dispatch | ElasticMQ local evidence; **hosted SQS pending** |
| [RabbitMQ](rabbitmq.md) | Publish, consume with requeue, consume and confirm | Unknown after dispatch | Local evidence |
| [Kafka](kafka.md) | Publish, consume, consume and commit; single partition | Unknown after dispatch | Local evidence |

Hosted AWS S3 and SQS are deferred and must be listed as known limitations in the 1.0 notes. Unsupported capabilities are marked in the API and the console, and a connector never accepts an operation without a matching policy.

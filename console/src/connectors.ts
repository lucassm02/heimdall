/**
 * Connection kinds the gateway accepts (`POST /v1/connections`, see `create_connection`
 * in crates/heimdall-service/src/api.rs) and the endpoint fields each one needs.
 * `secret` is sent as `password` and goes straight to the vault.
 */
import { t } from './i18n'

export type FieldSpec = { key: string; label: string; type?: 'text' | 'number' | 'select' | 'checkbox'; value: string | number | boolean; options?: string[]; labels?: string[]; optional?: boolean; hint?: string; advanced?: boolean }
export type ConnectorSpec = { kind: string; name: string; group: string; summary: string; fields: FieldSpec[]; secret?: { label: string; optional?: boolean } }

const host = (value = '127.0.0.1'): FieldSpec => ({ key: 'host', label: t('Address'), value, hint: t('Server name or IP.') })
const port = (value: number): FieldSpec => ({ key: 'port', label: t('Port'), type: 'number', value })
const text = (key: string, label: string, value = '', extra: Partial<FieldSpec> = {}): FieldSpec => ({ key, label, value, ...extra })
const sql = (kind: string, name: string, portValue: number, summary: string, advanced: FieldSpec[] = []): ConnectorSpec => ({
  kind, name, group: t('Relational databases'), summary,
  fields: [host(), port(portValue), text('database', t('Database')), text('username', t('User')), ...advanced],
  secret: { label: t('Password') },
})
const sqlServerOptions: FieldSpec[] = [
  { key: 'encryption', label: t('Encryption'), type: 'select', value: 'required', advanced: true,
    options: ['required', 'strict', 'on', 'off', 'not_supported'],
    labels: [t('Required'), t('Strict (TDS 8, SQL Server 2022+)'), t('If the server supports it'), t('Sign-in only'), t('Off')] },
  { key: 'trust_server_certificate', label: t('Trust the server certificate'), type: 'checkbox', value: false, advanced: true,
    hint: t('Accepts a self-signed certificate without checking it. Use only on a trusted network.') },
  { key: 'read_only', label: t('Read-only (ApplicationIntent=ReadOnly)'), type: 'checkbox', value: false, advanced: true,
    hint: t('Routes to read replicas in an Availability Group.') },
]

export const connectors: ConnectorSpec[] = [
  sql('postgres', 'PostgreSQL', 5432, t('Any SQL: queries, changes and DDL.')),
  sql('mysql', 'MySQL', 3306, t('Any SQL: queries, changes and DDL.')),
  sql('mariadb', 'MariaDB', 3306, t('Any SQL: queries, changes and DDL.')),
  sql('sql_server', 'SQL Server', 1433, t('Any T-SQL, with server-side cancellation.'), sqlServerOptions),
  { kind: 'oracle', name: 'Oracle', group: t('Relational databases'), summary: t('Any SQL or PL/SQL in a service.'), fields: [host(), port(1521), text('service', t('Service')), text('schema', t('Schema')), text('username', t('User'))], secret: { label: t('Password') } },
  { kind: 'sqlite', name: 'SQLite', group: t('Relational databases'), summary: t('A local file inside the allowed folder, read and write.'), fields: [text('path', t('Absolute file path'), '', { hint: t('Must be inside the file root the gateway allows.') })] },
  { kind: 'mongo', name: 'MongoDB', group: t('NoSQL and search'), summary: t('Any database command (find, aggregate, update…).'), fields: [host(), port(27017), text('database', t('Database')), text('username', t('User'))], secret: { label: t('Password') } },
  { kind: 'cassandra', name: 'Cassandra', group: t('NoSQL and search'), summary: t('Any CQL in a keyspace.'), fields: [host(), port(9042), text('keyspace', t('Keyspace')), text('username', t('User'), '', { optional: true })], secret: { label: t('Password'), optional: true } },
  { kind: 'dynamodb', name: 'DynamoDB', group: t('NoSQL and search'), summary: t('Any DynamoDB API action.'), fields: [host(), port(8000), text('region', t('Region'), 'us-east-1'), text('access_key_id', t('Access key ID'))], secret: { label: t('Secret access key') } },
  { kind: 'redis', name: 'Redis', group: t('NoSQL and search'), summary: t('Any Redis command.'), fields: [host(), port(6379)], secret: { label: t('Password') } },
  { kind: 'memcached', name: 'Memcached', group: t('NoSQL and search'), summary: t('get, set, delete and other commands.'), fields: [host(), port(11211)] },
  { kind: 'elasticsearch', name: 'Elasticsearch', group: t('NoSQL and search'), summary: t("Any call to the cluster's REST API."), fields: [host(), port(9200), text('username', t('User'), '', { optional: true })], secret: { label: t('Password'), optional: true } },
  { kind: 'opensearch', name: 'OpenSearch', group: t('NoSQL and search'), summary: t("Any call to the cluster's REST API."), fields: [host(), port(9200), text('username', t('User'), '', { optional: true })], secret: { label: t('Password'), optional: true } },
  { kind: 'http', name: 'REST API', group: t('APIs'), summary: t('Any method and path under the base URL.'), fields: [{ key: 'scheme', label: t('Protocol'), type: 'select', value: 'http', options: ['http', 'https'] }, text('host', t('IP'), '127.0.0.1', { hint: t('Use an explicit IP, not a domain name.') }), port(8081), text('base_path', t('Base path'), '/api')], secret: { label: t('Bearer token'), optional: true } },
  { kind: 'graphql', name: 'GraphQL', group: t('APIs'), summary: t('Any query or mutation.'), fields: [host(), port(4000), text('path', t('Path'), '/graphql'), { key: 'bearer', label: t('Send bearer token'), type: 'checkbox', value: false }], secret: { label: t('Bearer token'), optional: true } },
  { kind: 'soap', name: 'SOAP', group: t('APIs'), summary: t('Any SOAP envelope.'), fields: [host(), port(8082), text('path', t('Path'), '/soap'), text('username', t('User'), '', { optional: true })], secret: { label: t('Password'), optional: true } },
  { kind: 'grpc', name: 'gRPC', group: t('APIs'), summary: t('Unary methods with a protobuf message.'), fields: [host(), port(50051), { key: 'bearer', label: t('Send bearer token'), type: 'checkbox', value: false }], secret: { label: t('Bearer token'), optional: true } },
  { kind: 's3', name: 'Amazon S3', group: t('Files and queues'), summary: t('List, read, write and delete objects.'), fields: [host(), port(9000), text('region', t('Region'), 'us-east-1'), text('access_key_id', t('Access key ID'))], secret: { label: t('Secret access key') } },
  { kind: 'minio', name: 'MinIO', group: t('Files and queues'), summary: t('List, read, write and delete objects.'), fields: [host(), port(9000), text('region', t('Region'), 'us-east-1'), text('access_key_id', t('Access key ID'))], secret: { label: t('Secret access key') } },
  { kind: 'sftp', name: 'SFTP', group: t('Files and queues'), summary: t('List, read, write, move and delete files.'), fields: [host(), port(22), text('username', t('User')), text('root', t('Root folder'), '/'), text('host_key_sha256', t('Host key fingerprint (SHA-256)'))], secret: { label: t('Password') } },
  { kind: 'sqs', name: 'SQS', group: t('Files and queues'), summary: t('Any SQS API action.'), fields: [host(), port(9324), text('region', t('Region'), 'us-east-1'), text('access_key_id', t('Access key ID'))], secret: { label: t('Secret access key') } },
  { kind: 'rabbitmq', name: 'RabbitMQ', group: t('Files and queues'), summary: t('Publish and read messages.'), fields: [host(), port(5672), text('username', t('User'))], secret: { label: t('Password') } },
  { kind: 'kafka', name: 'Kafka', group: t('Files and queues'), summary: t('Produce and consume messages on a topic.'), fields: [host(), port(9092)] },
]

export const connectorName = (kind: string) => connectors.find(item => item.kind === kind)?.name ?? kind


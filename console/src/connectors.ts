/**
 * Connection kinds the gateway accepts (`POST /v1/connections`, see `create_connection`
 * in crates/heimdall-service/src/api.rs) and the endpoint fields each one needs.
 * `secret` is sent as `password` and goes straight to the vault.
 */
import { t } from './i18n'

export type FieldSpec = { key: string; label: string; type?: 'text' | 'number' | 'select' | 'checkbox'; value: string | number | boolean; options?: string[]; labels?: string[]; optional?: boolean; hint?: string; advanced?: boolean }
export type ConnectorSpec = { kind: string; name: string; group: string; summary: string; fields: FieldSpec[]; secret?: { label: string; optional?: boolean; when?: { key: string; value: string; label: string; multiline: boolean } } }

const host = (value = '127.0.0.1'): FieldSpec => ({ key: 'host', label: t('Address'), value, hint: t('Server name or IP.') })
const port = (value: number): FieldSpec => ({ key: 'port', label: t('Port'), type: 'number', value })
/** The form offers to read it from the server; the operator still compares it. */
const hostKey = (): FieldSpec => ({ key: 'host_key_sha256', label: t('Host key fingerprint'), value: '', hint: t('Heimdall only signs in if the server shows this key. Compare it with the one your SSH client already knows (ssh-keygen -F address -l) or ask who runs the server.') })
const text = (key: string, label: string, value = '', extra: Partial<FieldSpec> = {}): FieldSpec => ({ key, label, value, ...extra })
const https = (): FieldSpec => ({ key: 'https', label: t('Use HTTPS'), type: 'checkbox', value: false, advanced: true, hint: t('Managed and cloud services usually require it.') })
// Heimdall's TLS modes for the connectors without a driver-specific setting.
const tls = (hint = t('Managed and cloud services usually require it.')): FieldSpec => ({ key: 'tls', label: 'TLS', type: 'select', value: '', optional: true, advanced: true,
  options: ['', 'require', 'verify'],
  labels: [t('Off'), t('Required, without checking the certificate'), t('Required, checking the certificate and host name')], hint })
const mysqlOptions: FieldSpec[] = [
  { key: 'ssl_mode', label: t('SSL'), type: 'select', value: 'disabled', advanced: true,
    options: ['disabled', 'required', 'verify_identity'],
    labels: [t('Off'), t('Required, without checking the certificate'), t('Required, checking the certificate and host name')] },
]
const sql = (kind: string, name: string, portValue: number, summary: string, advanced: FieldSpec[] = []): ConnectorSpec => ({
  kind, name, group: t('Relational databases'), summary,
  fields: [host(), port(portValue), text('database', t('Database'), '', { optional: true, hint: t('Empty: one login for every database it can reach; each command names its database.') }), text('username', t('User')), ...advanced],
  secret: { label: t('Password') },
})
const sqlServerOptions: FieldSpec[] = [
  { key: 'encryption', label: t('Encryption'), type: 'select', value: 'required', advanced: true,
    options: ['required', 'strict', 'on', 'off', 'not_supported'],
    labels: [t('Required'), t('Strict (TDS 8, SQL Server 2022+)'), t('If the server supports it'), t('Sign-in only'), t('Off')] },
  { key: 'trust_server_certificate', label: t('Trust the server certificate'), type: 'checkbox', value: false, advanced: true,
    hint: t('Accepts a self-signed certificate without checking it. Use only on a trusted network.') },
  { key: 'read_only', label: t('Prefer a read replica (ApplicationIntent=ReadOnly)'), type: 'checkbox', value: false, advanced: true,
    hint: t('Sends the connection to a read replica in an Availability Group. It does not block writes: without a replica, commands can still change data.') },
]

// libpq's sslmode; prefer is libpq's own default and works with or without TLS on the server.
const postgresOptions: FieldSpec[] = [
  { key: 'ssl_mode', label: t('SSL'), type: 'select', value: 'prefer', advanced: true,
    options: ['prefer', 'require', 'verify-full', 'disable'],
    labels: [t('If the server supports it'), t('Required, without checking the certificate'), t('Required, checking the certificate and host name'), t('Off')],
    hint: t('Managed databases (RDS, Azure, Supabase) usually require SSL.') },
]

// API kinds have no fields here: ApiFields (Calls.tsx) asks for the address and the sign-in.
export const connectors: ConnectorSpec[] = [
  sql('postgres', 'PostgreSQL', 5432, t('Any SQL: queries, changes and DDL.'), postgresOptions),
  sql('mysql', 'MySQL', 3306, t('Any SQL: queries, changes and DDL.'), mysqlOptions),
  sql('mariadb', 'MariaDB', 3306, t('Any SQL: queries, changes and DDL.'), mysqlOptions),
  sql('sql_server', 'SQL Server', 1433, t('Any T-SQL, with server-side cancellation.'), sqlServerOptions),
  { kind: 'oracle', name: 'Oracle', group: t('Relational databases'), summary: t('Any SQL or PL/SQL in a service.'), fields: [host(), port(1521), text('service', t('Service')), text('schema', t('Schema')), text('username', t('User'))], secret: { label: t('Password') } },
  { kind: 'sqlite', name: 'SQLite', group: t('Relational databases'), summary: t('A local file inside the allowed folder, read and write.'), fields: [text('path', t('Absolute file path'), '', { hint: t('Must be inside the file root the gateway allows.') })] },
  { kind: 'mongo', name: 'MongoDB', group: t('NoSQL and search'), summary: t('Any database command (find, aggregate, update…).'), fields: [host(), port(27017), text('database', t('Database'), '', { optional: true, hint: t('Empty: one login for every database it can reach; each command names its database.') }), text('username', t('User')),
    text('auth_source', t('Authentication database'), '', { optional: true, advanced: true, hint: t('Where the user is defined, often admin. Empty uses the database above, or admin when there is none.') }),
    text('replica_set', t('Replica set'), '', { optional: true, advanced: true, hint: t('Name of the replica set, to find its members. Empty talks only to this address.') }),
    { key: 'tls', label: t('Use TLS'), type: 'checkbox', value: false, advanced: true, hint: t('Needed for MongoDB Atlas and most managed services.') }], secret: { label: t('Password') } },
  { kind: 'cassandra', name: 'Cassandra', group: t('NoSQL and search'), summary: t('Any CQL in a keyspace.'), fields: [host(), port(9042), text('keyspace', t('Keyspace')), text('username', t('User'), '', { optional: true }),
    text('datacenter', t('Local datacenter'), '', { optional: true, advanced: true, hint: t('Nodes in this datacenter are tried first. Empty treats every node the same.') }), tls()], secret: { label: t('Password'), optional: true } },
  { kind: 'dynamodb', name: 'DynamoDB', group: t('NoSQL and search'), summary: t('Any DynamoDB API action.'), fields: [host(), port(8000), text('region', t('Region'), 'us-east-1'), text('access_key_id', t('Access key ID')), https()], secret: { label: t('Secret access key') } },
  { kind: 'redis', name: 'Redis', group: t('NoSQL and search'), summary: t('Any Redis command.'), fields: [host(), port(6379),
    text('username', t('User'), '', { optional: true, advanced: true, hint: t('ACL user (Redis 6+). Empty uses the default user.') }),
    { key: 'database', label: t('Database number'), type: 'number', value: 0, advanced: true, hint: t('The SELECT index; 0 is the default.') }, tls(t('Managed Redis (ElastiCache, Azure, Upstash) usually requires it.'))], secret: { label: t('Password') } },
  { kind: 'memcached', name: 'Memcached', group: t('NoSQL and search'), summary: t('get, set, delete and other commands.'), fields: [host(), port(11211), tls()] },
  { kind: 'elasticsearch', name: 'Elasticsearch', group: t('NoSQL and search'), summary: t("Any call to the cluster's REST API."), fields: [host(), port(9200), text('username', t('User'), '', { optional: true }), https()], secret: { label: t('Password'), optional: true } },
  { kind: 'opensearch', name: 'OpenSearch', group: t('NoSQL and search'), summary: t("Any call to the cluster's REST API."), fields: [host(), port(9200), text('username', t('User'), '', { optional: true }), https()], secret: { label: t('Password'), optional: true } },
  { kind: 'http', name: 'REST API', group: t('APIs'), summary: t('Any HTTP API, with its list of calls.'), fields: [] },
  { kind: 'graphql', name: 'GraphQL', group: t('APIs'), summary: t('Queries and mutations, read from the API itself.'), fields: [] },
  { kind: 'soap', name: 'SOAP', group: t('APIs'), summary: t('Services with a WSDL. Heimdall writes the XML.'), fields: [] },
  { kind: 'grpc', name: 'gRPC', group: t('APIs'), summary: t('Service methods, sent and read as JSON.'), fields: [] },
  { kind: 's3', name: 'Amazon S3', group: t('Files and queues'), summary: t('List, read, write and delete objects.'), fields: [host(), port(9000), text('region', t('Region'), 'us-east-1'), text('access_key_id', t('Access key ID')), https()], secret: { label: t('Secret access key') } },
  { kind: 'minio', name: 'MinIO', group: t('Files and queues'), summary: t('List, read, write and delete objects.'), fields: [host(), port(9000), text('region', t('Region'), 'us-east-1'), text('access_key_id', t('Access key ID')), https()], secret: { label: t('Secret access key') } },
  { kind: 'ssh', name: 'SSH', group: t('Servers'), summary: t('Any shell command on a Linux or Unix server.'), fields: [host(''), port(22), text('username', t('User')),
    { key: 'auth', label: t('Sign in with'), type: 'select', value: 'key', options: ['key', 'password'], labels: [t('Private key'), t('Password')] }, hostKey()],
    secret: { label: t('Password'), when: { key: 'auth', value: 'key', label: t('Private key (PEM or OpenSSH, without a passphrase)'), multiline: true } } },
  { kind: 'sftp', name: 'SFTP', group: t('Files and queues'), summary: t('List, read, write, move and delete files.'), fields: [host(), port(22), text('username', t('User')), text('root', t('Root folder'), '', { hint: t('An absolute folder other than /, such as /home/user. Commands stay inside it.') }), hostKey(),
    { key: 'auth', label: t('Sign in with'), type: 'select', value: 'password', options: ['password', 'key'], labels: [t('Password'), t('Private key')] }],
    secret: { label: t('Password'), when: { key: 'auth', value: 'key', label: t('Private key (PEM or OpenSSH, without a passphrase)'), multiline: true } } },
  { kind: 'sqs', name: 'SQS', group: t('Files and queues'), summary: t('Any SQS API action.'), fields: [host(), port(9324), text('region', t('Region'), 'us-east-1'), text('access_key_id', t('Access key ID')), https()], secret: { label: t('Secret access key') } },
  { kind: 'rabbitmq', name: 'RabbitMQ', group: t('Files and queues'), summary: t('Publish and read messages.'), fields: [host(), port(5672), text('username', t('User')), text('virtual_host', t('Virtual host'), '/', { advanced: true, hint: t('The vhost the user may use; / is the default.') }), tls(t('Uses amqps; the usual port is 5671.'))], secret: { label: t('Password') } },
  { kind: 'kafka', name: 'Kafka', group: t('Files and queues'), summary: t('Produce and consume messages on a topic.'), fields: [host(), port(9092), tls(),
    { key: 'sasl_mechanism', label: t('SASL authentication'), type: 'select', value: '', optional: true, advanced: true, options: ['', 'PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'], labels: [t('Off'), 'PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'], hint: t('Confluent Cloud uses PLAIN; MSK and Redpanda usually use SCRAM.') },
    text('username', t('SASL user'), '', { optional: true, advanced: true })],
    secret: { label: t('SASL password'), optional: true } },
]

export const connectorName = (kind: string) => connectors.find(item => item.kind === kind)?.name ?? kind


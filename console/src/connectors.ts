/**
 * Connection kinds the gateway accepts (`POST /v1/connections`, see `create_connection`
 * in crates/heimdall-service/src/api.rs) and the endpoint fields each one needs.
 * `secret` is sent as `password` and goes straight to the vault.
 */
export type FieldSpec = { key: string; label: string; type?: 'text' | 'number' | 'select' | 'checkbox'; value: string | number | boolean; options?: string[]; labels?: string[]; optional?: boolean; hint?: string; advanced?: boolean }
export type ConnectorSpec = { kind: string; name: string; group: string; summary: string; fields: FieldSpec[]; secret?: { label: string; optional?: boolean } }

const host = (value = '127.0.0.1'): FieldSpec => ({ key: 'host', label: 'Endereço', value, hint: 'Nome ou IP do servidor.' })
const port = (value: number): FieldSpec => ({ key: 'port', label: 'Porta', type: 'number', value })
const text = (key: string, label: string, value = '', extra: Partial<FieldSpec> = {}): FieldSpec => ({ key, label, value, ...extra })
const sql = (kind: string, name: string, portValue: number, summary: string, advanced: FieldSpec[] = []): ConnectorSpec => ({
  kind, name, group: 'Bancos relacionais', summary,
  fields: [host(), port(portValue), text('database', 'Banco'), text('username', 'Usuário'), ...advanced],
  secret: { label: 'Senha' },
})
const sqlServerOptions: FieldSpec[] = [
  { key: 'encryption', label: 'Criptografia', type: 'select', value: 'required', advanced: true,
    options: ['required', 'strict', 'on', 'off', 'not_supported'],
    labels: ['Obrigatória', 'Estrita (TDS 8, SQL Server 2022+)', 'Se o servidor suportar', 'Só no login', 'Desligada'] },
  { key: 'trust_server_certificate', label: 'Confiar no certificado do servidor', type: 'checkbox', value: false, advanced: true,
    hint: 'Aceita certificado autoassinado sem validar. Use só em rede confiável.' },
  { key: 'read_only', label: 'Somente leitura (ApplicationIntent=ReadOnly)', type: 'checkbox', value: false, advanced: true,
    hint: 'Direciona para réplicas de leitura em um Availability Group.' },
]

export const connectors: ConnectorSpec[] = [
  sql('postgres', 'PostgreSQL', 5432, 'Leitura parametrizada com cancelamento confirmado no servidor.'),
  sql('mysql', 'MySQL', 3306, 'Leitura parametrizada em tabelas aprovadas.'),
  sql('mariadb', 'MariaDB', 3306, 'Leitura parametrizada em tabelas aprovadas.'),
  sql('sql_server', 'SQL Server', 1433, 'Leitura parametrizada com cancelamento no servidor.', sqlServerOptions),
  { kind: 'oracle', name: 'Oracle', group: 'Bancos relacionais', summary: 'Leitura em um schema e serviço definidos.', fields: [host(), port(1521), text('service', 'Serviço'), text('schema', 'Schema'), text('username', 'Usuário')], secret: { label: 'Senha' } },
  { kind: 'sqlite', name: 'SQLite', group: 'Bancos relacionais', summary: 'Arquivo local, somente leitura, dentro da pasta permitida.', fields: [text('path', 'Caminho absoluto do arquivo', '', { hint: 'Precisa estar na raiz de arquivos permitida pelo gateway.' })] },
  { kind: 'mongo', name: 'MongoDB', group: 'NoSQL e busca', summary: 'Consultas com campos projetados e filtros tipados.', fields: [host(), port(27017), text('database', 'Banco'), text('username', 'Usuário')], secret: { label: 'Senha' } },
  { kind: 'cassandra', name: 'Cassandra', group: 'NoSQL e busca', summary: 'Leitura por chave em um keyspace.', fields: [host(), port(9042), text('keyspace', 'Keyspace'), text('username', 'Usuário', '', { optional: true })], secret: { label: 'Senha', optional: true } },
  { kind: 'dynamodb', name: 'DynamoDB', group: 'NoSQL e busca', summary: 'Endpoint local compatível com DynamoDB.', fields: [host(), port(8000), text('region', 'Região', 'us-east-1'), text('access_key_id', 'Access key ID')], secret: { label: 'Secret access key' } },
  { kind: 'redis', name: 'Redis', group: 'NoSQL e busca', summary: 'GET e MGET em um prefixo de chaves.', fields: [host(), port(6379)], secret: { label: 'Senha' } },
  { kind: 'memcached', name: 'Memcached', group: 'NoSQL e busca', summary: 'GET em um prefixo de chaves, sem credencial.', fields: [host(), port(11211)] },
  { kind: 'elasticsearch', name: 'Elasticsearch', group: 'NoSQL e busca', summary: 'Busca em um índice com página limitada.', fields: [host(), port(9200), text('username', 'Usuário', '', { optional: true })], secret: { label: 'Senha', optional: true } },
  { kind: 'opensearch', name: 'OpenSearch', group: 'NoSQL e busca', summary: 'Busca em um índice com página limitada.', fields: [host(), port(9200), text('username', 'Usuário', '', { optional: true })], secret: { label: 'Senha', optional: true } },
  { kind: 'http', name: 'API REST', group: 'APIs', summary: 'Chamadas HTTP com caminho e cabeçalhos fixados na operação.', fields: [{ key: 'scheme', label: 'Protocolo', type: 'select', value: 'http', options: ['http', 'https'] }, text('host', 'IP', '127.0.0.1', { hint: 'Use um IP explícito, não um nome de domínio.' }), port(8081), text('base_path', 'Caminho base', '/api')], secret: { label: 'Token bearer', optional: true } },
  { kind: 'graphql', name: 'GraphQL', group: 'APIs', summary: 'Consultas GraphQL declaradas na operação.', fields: [host(), port(4000), text('path', 'Caminho', '/graphql'), { key: 'bearer', label: 'Enviar token bearer', type: 'checkbox', value: false }], secret: { label: 'Token bearer', optional: true } },
  { kind: 'soap', name: 'SOAP', group: 'APIs', summary: 'Ações SOAP declaradas na operação.', fields: [host(), port(8082), text('path', 'Caminho', '/soap'), text('username', 'Usuário', '', { optional: true })], secret: { label: 'Senha', optional: true } },
  { kind: 'grpc', name: 'gRPC', group: 'APIs', summary: 'Métodos unários declarados na operação.', fields: [host(), port(50051), { key: 'bearer', label: 'Enviar token bearer', type: 'checkbox', value: false }], secret: { label: 'Token bearer', optional: true } },
  { kind: 's3', name: 'Amazon S3', group: 'Arquivos e filas', summary: 'Leitura de objetos em um bucket local compatível.', fields: [host(), port(9000), text('region', 'Região', 'us-east-1'), text('access_key_id', 'Access key ID')], secret: { label: 'Secret access key' } },
  { kind: 'minio', name: 'MinIO', group: 'Arquivos e filas', summary: 'Leitura de objetos em um bucket.', fields: [host(), port(9000), text('region', 'Região', 'us-east-1'), text('access_key_id', 'Access key ID')], secret: { label: 'Secret access key' } },
  { kind: 'sftp', name: 'SFTP', group: 'Arquivos e filas', summary: 'Leitura de arquivos dentro de uma pasta raiz.', fields: [host(), port(22), text('username', 'Usuário'), text('root', 'Pasta raiz', '/'), text('host_key_sha256', 'Impressão digital da chave do host (SHA-256)')], secret: { label: 'Senha' } },
  { kind: 'sqs', name: 'SQS', group: 'Arquivos e filas', summary: 'Fila local compatível com SQS.', fields: [host(), port(9324), text('region', 'Região', 'us-east-1'), text('access_key_id', 'Access key ID')], secret: { label: 'Secret access key' } },
  { kind: 'rabbitmq', name: 'RabbitMQ', group: 'Arquivos e filas', summary: 'Publicação e leitura em filas declaradas.', fields: [host(), port(5672), text('username', 'Usuário')], secret: { label: 'Senha' } },
  { kind: 'kafka', name: 'Kafka', group: 'Arquivos e filas', summary: 'Tópico local, sem autenticação, uma partição.', fields: [host(), port(9092)] },
]

export const connectorName = (kind: string) => connectors.find(item => item.kind === kind)?.name ?? kind


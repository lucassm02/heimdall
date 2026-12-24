use crate::calls::{Mode, Prepared, CALL};
use crate::{
    batch::BATCH,
    policy::{self, Decision, PolicySet},
    store::{Principal, Store, StoreError},
};
use heimdall_connectors::cassandra::CassandraTemplate;
use heimdall_connectors::dynamodb::DynamoTemplate;
use heimdall_connectors::elasticsearch::ElasticsearchTemplate;
use heimdall_connectors::graphql::GraphQlTemplate;
use heimdall_connectors::grpc::GrpcTemplate;
use heimdall_connectors::http::HttpTemplate;
use heimdall_connectors::kafka::KafkaTemplate;
use heimdall_connectors::key_value::{KeyValueTemplate, Protocol};
use heimdall_connectors::mongo::MongoTemplate;
use heimdall_connectors::mysql::MySqlTemplate;
use heimdall_connectors::oracle::OracleTemplate;
use heimdall_connectors::rabbitmq::RabbitTemplate;
use heimdall_connectors::s3::S3Template;
use heimdall_connectors::sftp::SftpTemplate;
use heimdall_connectors::soap::SoapTemplate;
use heimdall_connectors::sql_server::SqlServerTemplate;
use heimdall_connectors::sqlite::SqliteTemplate;
use heimdall_connectors::sqs::SqsTemplate;
use heimdall_domain::{
    transform::{default_transform_version, Transform, TRANSFORM_VERSION},
    IdentityKind, Role,
};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParameterKind {
    Integer,
    Text,
    Boolean,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParameterSpec {
    pub name: String,
    pub column: String,
    pub kind: ParameterKind,
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadTemplate {
    pub table: String,
    pub columns: Vec<String>,
    #[serde(default)]
    pub aliases: BTreeMap<String, String>,
    pub parameters: Vec<ParameterSpec>,
    pub limit: u32,
    #[serde(default = "default_max_runtime_seconds")]
    pub max_runtime_seconds: u32,
    #[serde(default = "default_transform_version")]
    pub transform_version: u16,
    #[serde(default)]
    pub transform: Transform,
}

#[derive(Debug, Clone)]
pub enum OperationTemplate {
    Postgres(ReadTemplate),
    Http(HttpTemplate),
    SqlServer(SqlServerTemplate),
    MySql(MySqlTemplate),
    Oracle(OracleTemplate),
    Cassandra(CassandraTemplate),
    DynamoDb(DynamoTemplate),
    Sqlite(SqliteTemplate),
    Mongo(MongoTemplate),
    Redis(KeyValueTemplate),
    Memcached(KeyValueTemplate),
    Elasticsearch(ElasticsearchTemplate),
    OpenSearch(ElasticsearchTemplate),
    GraphQl(GraphQlTemplate),
    Soap(SoapTemplate),
    Grpc(GrpcTemplate),
    S3(S3Template),
    Minio(S3Template),
    Sftp(SftpTemplate),
    Sqs(SqsTemplate),
    RabbitMq(RabbitTemplate),
    Kafka(KafkaTemplate),
    /// The connection's free-form command: any command of this kind, approved one by one.
    Command(String),
}

/// Stored definition of a connection's free-form command operation.
pub fn command_definition() -> Value {
    serde_json::json!({ "command": true })
}

/// The free-form command operation of a connection always has this id.
pub fn command_operation_id(connection_id: &str) -> String {
    let hash = digest(format!("command:{connection_id}").as_bytes());
    format!(
        "{}-{}-{}-{}-{}",
        &hash[0..8],
        &hash[8..12],
        &hash[12..16],
        &hash[16..20],
        &hash[20..32]
    )
}

/// Maximum time a free-form command may wait for approval and run.
const COMMAND_MAX_SECONDS: i64 = 86_400;

impl OperationTemplate {
    pub fn parse(kind: &str, value: &Value) -> Result<Self, StoreError> {
        if *value == command_definition() {
            return Ok(Self::Command(kind.to_owned()));
        }
        match kind {
            "postgres" => {
                let template: ReadTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Postgres(template))
            }
            "http" => {
                let template: HttpTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Http(template))
            }
            "sql_server" => {
                let template: SqlServerTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::SqlServer(template))
            }
            "mysql" | "mariadb" => {
                let template: MySqlTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::MySql(template))
            }
            "oracle" => {
                let template: OracleTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Oracle(template))
            }
            "cassandra" => {
                let template: CassandraTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Cassandra(template))
            }
            "dynamodb" => {
                let template: DynamoTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::DynamoDb(template))
            }
            "sqlite" => {
                let template: SqliteTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Sqlite(template))
            }
            "mongo" => {
                let template: MongoTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Mongo(template))
            }
            "redis" | "memcached" => {
                let template: KeyValueTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                let protocol = if kind == "redis" {
                    Protocol::Redis
                } else {
                    Protocol::Memcached
                };
                if !template.valid(protocol) {
                    return Err(StoreError::Invalid);
                }
                Ok(if protocol == Protocol::Redis {
                    Self::Redis(template)
                } else {
                    Self::Memcached(template)
                })
            }
            "elasticsearch" | "opensearch" => {
                let template: ElasticsearchTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(if kind == "opensearch" {
                    Self::OpenSearch(template)
                } else {
                    Self::Elasticsearch(template)
                })
            }
            "graphql" => {
                let template: GraphQlTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::GraphQl(template))
            }
            "soap" => {
                let template: SoapTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Soap(template))
            }
            "grpc" => {
                let template: GrpcTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Grpc(template))
            }
            "s3" | "minio" => {
                let template: S3Template =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(if kind == "s3" {
                    Self::S3(template)
                } else {
                    Self::Minio(template)
                })
            }
            "sftp" => {
                let template: SftpTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Sftp(template))
            }
            "sqs" => {
                let template: SqsTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Sqs(template))
            }
            "rabbitmq" => {
                let template: RabbitTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::RabbitMq(template))
            }
            "kafka" => {
                let template: KafkaTemplate =
                    serde_json::from_value(value.clone()).map_err(|_| StoreError::Invalid)?;
                if !template.valid() {
                    return Err(StoreError::Invalid);
                }
                Ok(Self::Kafka(template))
            }
            _ => Err(StoreError::Unavailable),
        }
    }

    pub fn accepts(&self, parameters: &Value) -> bool {
        match self {
            Self::Postgres(value) => value.accepts(parameters),
            Self::Http(value) => value.accepts(parameters),
            Self::SqlServer(value) => value.accepts(parameters),
            Self::MySql(value) => value.accepts(parameters),
            Self::Oracle(value) => value.accepts(parameters),
            Self::Cassandra(value) => value.accepts(parameters),
            Self::DynamoDb(value) => value.accepts(parameters),
            Self::Sqlite(value) => value.accepts(parameters),
            Self::Mongo(value) => value.accepts(parameters),
            Self::Redis(value) => value.keys(parameters, Protocol::Redis).is_some(),
            Self::Memcached(value) => value.keys(parameters, Protocol::Memcached).is_some(),
            Self::Elasticsearch(value) => value.accepts(parameters),
            Self::OpenSearch(value) => value.accepts(parameters),
            Self::GraphQl(value) => value.accepts(parameters),
            Self::Soap(value) => value.accepts(parameters),
            Self::Grpc(value) => value.accepts(parameters),
            Self::S3(value) | Self::Minio(value) => value.accepts(parameters),
            Self::Sftp(value) => value.accepts(parameters),
            Self::Sqs(value) => value.accepts(parameters),
            Self::RabbitMq(value) => value.accepts(parameters),
            Self::Kafka(value) => value.accepts(parameters),
            Self::Command(kind) => {
                heimdall_connectors::command::valid(kind, parameters)
                    || heimdall_connectors::batch::valid_batch(kind, parameters)
            }
        }
    }

    pub fn max_runtime_seconds(&self) -> i64 {
        match self {
            Self::Postgres(value) => i64::from(value.max_runtime_seconds),
            Self::Http(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::SqlServer(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::MySql(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Oracle(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Cassandra(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::DynamoDb(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Sqlite(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Mongo(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Redis(value) | Self::Memcached(value) => {
                (value.timeout_ms.div_ceil(1000) + 5) as i64
            }
            Self::Elasticsearch(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::OpenSearch(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::GraphQl(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Soap(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Grpc(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::S3(value) | Self::Minio(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Sftp(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Sqs(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::RabbitMq(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Kafka(value) => (value.timeout_ms.div_ceil(1000) + 5) as i64,
            Self::Command(_) => COMMAND_MAX_SECONDS,
        }
    }
}

fn default_max_runtime_seconds() -> u32 {
    86_400
}

impl ReadTemplate {
    pub fn valid(&self) -> bool {
        self.transform_version == TRANSFORM_VERSION
            && (1..=86_400).contains(&self.max_runtime_seconds)
            && valid_identifier(&self.table)
            && !self.columns.is_empty()
            && self.columns.len() <= 20
            && self.columns.iter().all(|value| valid_identifier(value))
            && self
                .aliases
                .iter()
                .all(|(source, alias)| self.columns.contains(source) && valid_identifier(alias))
            && self
                .columns
                .iter()
                .map(|source| self.aliases.get(source).unwrap_or(source))
                .collect::<BTreeSet<_>>()
                .len()
                == self.columns.len()
            && self.columns.iter().enumerate().all(|(index, column)| {
                self.columns[..index]
                    .iter()
                    .all(|earlier| earlier != column)
            })
            && match &self.transform {
                Transform::Rows => (1..=10_000_000).contains(&self.limit),
                Transform::Count { min_count } => {
                    self.columns == ["count"]
                        && self.aliases.is_empty()
                        && self.limit == 1
                        && (2..=1000).contains(min_count)
                }
                Transform::GroupCount { by, min_group_size } => {
                    self.columns == [by.as_str(), "count"]
                        && self.aliases.is_empty()
                        && (1..=1000).contains(&self.limit)
                        && (2..=1000).contains(min_group_size)
                        && valid_identifier(by)
                }
            }
            && self.parameters.len() <= 16
            && self.parameters.iter().all(|param| {
                valid_identifier(&param.name)
                    && valid_identifier(&param.column)
                    && param.min.zip(param.max).is_none_or(|(min, max)| min <= max)
                    && param
                        .max_length
                        .is_none_or(|length| (1..=4096).contains(&length))
                    && match param.kind {
                        ParameterKind::Integer => param.max_length.is_none(),
                        ParameterKind::Text => param.min.is_none() && param.max.is_none(),
                        ParameterKind::Boolean => {
                            param.min.is_none() && param.max.is_none() && param.max_length.is_none()
                        }
                    }
            })
            && self.parameters.iter().enumerate().all(|(index, param)| {
                self.parameters[..index]
                    .iter()
                    .all(|earlier| earlier.name != param.name)
            })
    }

    pub fn accepts(&self, parameters: &Value) -> bool {
        let Some(map) = parameters.as_object() else {
            return false;
        };
        map.len() == self.parameters.len()
            && self.parameters.iter().all(|spec| {
                let Some(value) = map.get(&spec.name) else {
                    return false;
                };
                match spec.kind {
                    ParameterKind::Integer => value.as_i64().is_some_and(|number| {
                        spec.min.is_none_or(|min| number >= min)
                            && spec.max.is_none_or(|max| number <= max)
                    }),
                    ParameterKind::Text => value
                        .as_str()
                        .is_some_and(|text| text.len() <= spec.max_length.unwrap_or(4096)),
                    ParameterKind::Boolean => value.is_boolean(),
                }
            })
    }
}

fn valid_identifier(value: &str) -> bool {
    value.len() <= 63
        && value
            .as_bytes()
            .first()
            .is_some_and(|first| first.is_ascii_alphabetic() || *first == b'_')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

#[derive(Clone, Deserialize)]
pub struct SubmitInput {
    pub session_id: String,
    pub connection_id: String,
    pub operation_id: String,
    pub revision: i64,
    pub parameters: Value,
    pub purpose: String,
    pub idempotency_key: String,
    pub deadline_epoch: i64,
}

/// The agent's own reading of what its command could do: `low`, `moderate` or `high`,
/// with the reason. The operator sees it next to the command; policy never trusts it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRisk {
    pub level: String,
    pub reason: String,
}

impl AgentRisk {
    pub(crate) fn valid(&self) -> bool {
        matches!(self.level.as_str(), "low" | "moderate" | "high")
            && !self.reason.trim().is_empty()
            && self.reason.len() <= 400
    }
}

/// What an agent sends to run a command it wrote itself.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandInput {
    pub session_id: Option<String>,
    pub connection_id: String,
    pub command: Value,
    pub purpose: String,
    pub risk: AgentRisk,
    pub idempotency_key: Option<String>,
    pub deadline_epoch: Option<i64>,
}

#[derive(Serialize)]
pub struct CommandRule {
    pub id: String,
    pub connection_id: String,
    pub command: Value,
    pub decision: String,
    pub note: String,
    pub created_at: String,
}

#[derive(Clone, Default, Serialize)]
pub struct RequestRecord {
    pub id: String,
    pub correlation_id: String,
    pub connection_id: String,
    pub state: String,
    pub decision: String,
    pub reason: String,
    pub policy_version: i64,
    /// What the operator wrote for the agent when deciding.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// Why the run ended without a result.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    /// When the command reached the target (UTC) and how long it took there.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub executed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    /// How a batch ended: confirmed, failed, uncertain and not sent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch: Option<Value>,
    #[serde(skip)]
    pub is_batch: bool,
}

#[derive(Serialize)]
pub struct OperationRecord {
    pub id: String,
    pub connection_id: String,
    pub revision: i64,
}

#[derive(Serialize)]
pub struct PolicyRecord {
    pub id: String,
    pub version: i64,
}

impl Store {
    pub fn create_operation(
        &self,
        actor: &Principal,
        connection_id: &str,
        name: &str,
        template: ReadTemplate,
    ) -> Result<OperationRecord, StoreError> {
        self.create_operation_definition(
            actor,
            connection_id,
            name,
            serde_json::to_value(template).map_err(internal)?,
        )
    }

    pub fn create_operation_definition(
        &self,
        actor: &Principal,
        connection_id: &str,
        name: &str,
        definition_value: Value,
    ) -> Result<OperationRecord, StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        if name.trim().is_empty() || name.len() > 100 {
            return Err(StoreError::Invalid);
        }
        let mut db = self.db.connect().map_err(internal)?;
        // Reads precede the write; see Immediate note in store.rs grant().
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        require_scope(&tx, actor, connection_id, Role::Administer)?;
        let kind: String = tx
            .query_row(
                "SELECT kind FROM connections WHERE id=?1",
                [connection_id],
                |row| row.get(0),
            )
            .map_err(internal)?;
        OperationTemplate::parse(&kind, &definition_value)?;
        let id = Uuid::new_v4().to_string();
        let definition = serde_json::to_string(&definition_value).map_err(internal)?;
        let hash = digest(definition.as_bytes());
        tx.execute(
            "INSERT INTO operations(id,connection_id,name) VALUES (?1,?2,?3)",
            params![id, connection_id, name],
        )
        .map_err(internal)?;
        tx.execute("INSERT INTO operation_revisions(operation_id,revision,definition_json,definition_hash,author_id) VALUES (?1,1,?2,?3,?4)", params![id,definition,hash,actor.id]).map_err(internal)?;
        audit(
            &tx,
            connection_id,
            &actor.id,
            "operation_created",
            AuditMeta::new("created"),
        )?;
        tx.commit().map_err(internal)?;
        Ok(OperationRecord {
            id,
            connection_id: connection_id.into(),
            revision: 1,
        })
    }

    pub fn revise_operation(
        &self,
        actor: &Principal,
        operation_id: &str,
        template: ReadTemplate,
    ) -> Result<OperationRecord, StoreError> {
        self.revise_operation_definition(
            actor,
            operation_id,
            serde_json::to_value(template).map_err(internal)?,
        )
    }

    pub fn revise_operation_definition(
        &self,
        actor: &Principal,
        operation_id: &str,
        definition_value: Value,
    ) -> Result<OperationRecord, StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let row: Option<(String,i64,String)> = tx.query_row("SELECT o.connection_id,o.current_revision,c.kind FROM operations o JOIN connections c ON c.id=o.connection_id WHERE o.id=?1 AND c.revoked_at IS NULL", [operation_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional().map_err(internal)?;
        let Some((connection_id, current, kind)) = row else {
            return Err(StoreError::NotFound);
        };
        require_scope(&tx, actor, &connection_id, Role::Administer)?;
        OperationTemplate::parse(&kind, &definition_value)?;
        let revision = current + 1;
        let definition = serde_json::to_string(&definition_value).map_err(internal)?;
        tx.execute("INSERT INTO operation_revisions(operation_id,revision,definition_json,definition_hash,author_id) VALUES (?1,?2,?3,?4,?5)", params![operation_id,revision,definition,digest(definition.as_bytes()),actor.id]).map_err(internal)?;
        tx.execute(
            "UPDATE operations SET current_revision=?1 WHERE id=?2",
            params![revision, operation_id],
        )
        .map_err(internal)?;
        audit(
            &tx,
            &connection_id,
            &actor.id,
            "operation_revised",
            AuditMeta::new("revised"),
        )?;
        tx.commit().map_err(internal)?;
        Ok(OperationRecord {
            id: operation_id.into(),
            connection_id,
            revision,
        })
    }

    pub fn set_policy(
        &self,
        actor: &Principal,
        connection_id: &str,
        policy: PolicySet,
    ) -> Result<PolicyRecord, StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        if !policy.valid() {
            return Err(StoreError::Invalid);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        require_scope(&tx, actor, connection_id, Role::Administer)?;
        for rule in &policy.rules {
            let exists: i64 = tx
                .query_row(
                    "SELECT count(*) FROM operations WHERE id=?1 AND connection_id=?2",
                    params![rule.operation_id, connection_id],
                    |row| row.get(0),
                )
                .map_err(internal)?;
            if exists == 0 {
                return Err(StoreError::Invalid);
            }
            if let Some(revision) = rule.revision {
                let exists: i64 = tx.query_row("SELECT count(*) FROM operation_revisions WHERE operation_id=?1 AND revision=?2",params![rule.operation_id,revision],|row| row.get(0)).map_err(internal)?;
                if exists == 0 {
                    return Err(StoreError::Invalid);
                }
            }
        }
        let id = format!("default:{connection_id}");
        let latest: i64 = tx
            .query_row(
                "SELECT max(version) FROM policies WHERE id=?1",
                [&id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .map_err(internal)?
            .unwrap_or(0);
        let version = latest + 1;
        tx.execute(
            "INSERT INTO policies(id,version,connection_id,rules_json) VALUES (?1,?2,?3,?4)",
            params![
                id,
                version,
                connection_id,
                serde_json::to_string(&policy).map_err(internal)?
            ],
        )
        .map_err(internal)?;
        audit(
            &tx,
            connection_id,
            &actor.id,
            "policy_version_created",
            AuditMeta {
                version: Some(version),
                ..AuditMeta::new("created")
            },
        )?;
        tx.commit().map_err(internal)?;
        Ok(PolicyRecord { id, version })
    }

    pub fn submit_request(
        &self,
        actor: &Principal,
        input: SubmitInput,
    ) -> Result<RequestRecord, StoreError> {
        self.submit(actor, input, None, None, None, None)
    }

    pub(crate) fn submit(
        &self,
        actor: &Principal,
        input: SubmitInput,
        risk: Option<&AgentRisk>,
        source: Option<&str>,
        call: Option<&Prepared>,
        batch: Option<&Value>,
    ) -> Result<RequestRecord, StoreError> {
        // Only `submit_batch` writes one; sent as an ordinary command it would skip its rules.
        let batching = source == Some(BATCH) && batch.is_some();
        if heimdall_connectors::batch::is_batch(&input.parameters) != batching {
            return Err(StoreError::Invalid);
        }
        if risk.is_some_and(|risk| !risk.valid()) {
            return Err(StoreError::Invalid);
        }
        if actor.kind != IdentityKind::Agent || !actor.has(Role::Execute) {
            return Err(StoreError::Forbidden);
        }
        let now = epoch();
        if input.deadline_epoch <= now
            || input.deadline_epoch > now + 86_400
            || input.revision < 1
            || input.purpose.trim().is_empty()
            || input.purpose.len() > 200
            || input.idempotency_key.is_empty()
            || input.idempotency_key.len() > 128
            || serde_json::to_vec(&input.parameters)
                .map_err(internal)?
                .len()
                > if batching {
                    heimdall_connectors::batch::MAX_BYTES + 16_384
                } else {
                    16_384
                }
        {
            return Err(StoreError::Invalid);
        }
        let started = Instant::now();
        let mut db = self.db.connect().map_err(internal)?;
        let write_wait = Instant::now();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteWriteWait,
            write_wait.elapsed(),
        );
        let identity_active: i64 = tx.query_row("SELECT count(*) FROM identities i JOIN identity_roles r ON r.identity_id=i.id WHERE i.id=?1 AND i.revoked_at IS NULL AND r.role='execute'",[&actor.id],|row|row.get(0)).map_err(internal)?;
        if identity_active == 0 {
            return Err(StoreError::Forbidden);
        }
        let idem = digest(
            &serde_json::to_vec(&(
                &input.connection_id,
                &input.operation_id,
                input.revision,
                &input.parameters,
                &input.purpose,
                input.deadline_epoch,
            ))
            .map_err(internal)?,
        );
        // A retry that changes the stated risk is a different request.
        let idem = match risk {
            Some(risk) => {
                digest(&serde_json::to_vec(&(&idem, &risk.level, &risk.reason)).map_err(internal)?)
            }
            None => idem,
        };
        let session: i64 = tx.query_row("SELECT count(*) FROM sessions WHERE id=?1 AND agent_id=?2 AND revoked_at IS NULL AND expires_at>CURRENT_TIMESTAMP",params![input.session_id,actor.id],|row|row.get(0)).map_err(internal)?;
        if session == 0 {
            return Err(StoreError::Forbidden);
        }
        require_scope(&tx, actor, &input.connection_id, Role::Execute)?;
        let prior: Option<(String,String)> = tx.query_row("SELECT id,idempotency_hash FROM requests WHERE session_id=?1 AND idempotency_key=?2",params![input.session_id,input.idempotency_key],|row| Ok((row.get(0)?,row.get(1)?))).optional().map_err(internal)?;
        if let Some((id, hash)) = prior {
            return if hash == idem {
                load_record(&tx, &id)
            } else {
                Err(StoreError::Conflict)
            };
        }
        let suspended: bool = tx
            .query_row(
                "SELECT suspended FROM dispatch_control WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(internal)?;
        if suspended {
            return Err(StoreError::DispatchSuspended);
        }
        let (session_open, agent_open, connection_open, total_open): (i64, i64, i64, i64) = tx
            .query_row(
                "SELECT \
                 (SELECT count(*) FROM requests WHERE session_id=?1 AND state IN ('awaiting_approval','queued','executing')), \
                 (SELECT count(*) FROM requests r JOIN sessions s ON s.id=r.session_id WHERE s.agent_id=?2 AND r.state IN ('awaiting_approval','queued','executing')), \
                 (SELECT count(*) FROM requests WHERE connection_id=?3 AND state IN ('awaiting_approval','queued','executing')), \
                 (SELECT count(*) FROM requests WHERE state IN ('awaiting_approval','queued','executing'))",
                params![input.session_id, actor.id, input.connection_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .map_err(internal)?;
        if session_open >= 16 || agent_open >= 32 || connection_open >= 64 || total_open >= 256 {
            return Err(StoreError::QueueBudgetExceeded);
        }
        let (revision,definition,definition_hash,kind): (i64,String,String,String) = tx.query_row("SELECT o.current_revision,r.definition_json,r.definition_hash,c.kind FROM operations o JOIN connections c ON c.id=o.connection_id JOIN operation_revisions r ON r.operation_id=o.id AND r.revision=?2 WHERE o.id=?1 AND o.connection_id=?3",params![input.operation_id,input.revision,input.connection_id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?.ok_or(StoreError::NotFound)?;
        if revision != input.revision {
            return Err(StoreError::Conflict);
        }
        let definition_value: Value = serde_json::from_str(&definition).map_err(internal)?;
        let template = OperationTemplate::parse(&kind, &definition_value)?;
        // Variable references are checked and evaluated with their values, but the stored
        // payload keeps the reference so neither the console nor the agent sees the value.
        let resolved =
            crate::variables::resolve(&tx, &self.vault, &input.connection_id, &input.parameters)?;
        if !template.accepts(&resolved) {
            return Err(StoreError::Invalid);
        }
        if input.deadline_epoch > now + template.max_runtime_seconds() {
            return Err(StoreError::Invalid);
        }
        let (policy_id, version, rules_json) = latest_policy(&tx, &input.connection_id)?;
        let policy: PolicySet = serde_json::from_str(&rules_json).map_err(internal)?;
        if !policy.valid() {
            return Err(StoreError::Unavailable);
        }
        let is_command = matches!(template, OperationTemplate::Command(_));
        let (mut evaluated, pattern_id) = if batching {
            let waiting = policy::Evaluation {
                decision: Decision::AwaitingApproval,
                reason: "batch_new",
                valid_until_epoch: None,
            };
            (waiting, None)
        } else if is_command {
            command_decision(
                &tx,
                &input.connection_id,
                &actor.id,
                &kind,
                &input.parameters,
                source,
                call,
            )?
        } else {
            (
                policy::evaluate(&policy, &input.operation_id, input.revision, &resolved, now),
                None,
            )
        };
        let single_use = !is_command
            && evaluated.decision == Decision::Authorized
            && policy.rules.iter().any(|rule| {
                rule.operation_id == input.operation_id
                    && rule.revision == Some(input.revision)
                    && rule.class == policy::PolicyClass::Once
            });
        let mut consume_once = false;
        if single_use {
            let used: i64 = tx
                .query_row("SELECT count(*) FROM policy_once_uses WHERE policy_id=?1 AND policy_version=?2 AND operation_id=?3 AND revision=?4", params![policy_id,version,input.operation_id,input.revision], |row| row.get(0))
                .map_err(internal)?;
            if used == 0 {
                consume_once = true;
            } else {
                evaluated.decision = Decision::AwaitingApproval;
                evaluated.reason = "single_use_consumed";
            }
        }
        let id = Uuid::new_v4().to_string();
        let correlation_id = Uuid::new_v4().to_string();
        let payload = serde_json::to_vec(&input.parameters).map_err(internal)?;
        let payload_hash = digest(&payload);
        let encrypted = self
            .vault
            .encrypt(&id, &payload)
            .map_err(|_| StoreError::Unavailable)?;
        let shown_call = call
            .map(Prepared::shown)
            .or_else(|| batch.cloned())
            .map(|shown| {
                let shown = serde_json::to_vec(&shown).map_err(internal)?;
                self.vault
                    .encrypt(&call_id(&id), &shown)
                    .map_err(|_| StoreError::Unavailable)
            })
            .transpose()?;
        let connection_fingerprint = connection_fingerprint(&tx, &input.connection_id)?;
        let fingerprint = digest(
            format!(
                "{connection_fingerprint}:{definition_hash}:{payload_hash}:{policy_id}:{version}"
            )
            .as_bytes(),
        );
        let recent_duplicate: i64 = tx
            .query_row(
                "SELECT count(*) FROM requests r JOIN decisions d ON d.request_id=r.id WHERE r.session_id=?1 AND d.fingerprint=?2 AND r.created_at>=datetime('now','-60 seconds')",
                params![input.session_id, fingerprint],
                |row| row.get(0),
            )
            .map_err(internal)?;
        if recent_duplicate >= 3 {
            return Err(StoreError::RepeatedOperation);
        }
        let valid_until = evaluated
            .valid_until_epoch
            .unwrap_or(input.deadline_epoch)
            .min(input.deadline_epoch);
        let state = match evaluated.decision {
            Decision::Authorized => "queued",
            Decision::AwaitingApproval => "awaiting_approval",
            Decision::Denied => "denied",
        };
        tx.execute("INSERT INTO requests(id,correlation_id,session_id,connection_id,operation_id,revision,idempotency_key,payload_hash,protected_payload,purpose,state,deadline_epoch,idempotency_hash,agent_risk,agent_risk_reason,source,pattern_id,call_name,protected_call) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)",params![id,correlation_id,input.session_id,input.connection_id,input.operation_id,input.revision,input.idempotency_key,payload_hash,encrypted,input.purpose,state,input.deadline_epoch,idem,risk.map(|r| &r.level),risk.map(|r| &r.reason),source,pattern_id,call.map(|call| &call.name),shown_call]).map_err(internal)?;
        if let Some(call) = call.filter(|_| evaluated.reason == "call_allowed") {
            crate::calls::count_use(&tx, &input.connection_id, &call.name)?;
        }
        if consume_once {
            tx.execute("INSERT INTO policy_once_uses(policy_id,policy_version,operation_id,revision,request_id) VALUES (?1,?2,?3,?4,?5)",params![policy_id,version,input.operation_id,input.revision,id]).map_err(internal)?;
        }
        tx.execute("INSERT INTO decisions(id,request_id,policy_id,policy_version,actor_id,decision,fingerprint,valid_until_epoch) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",params![Uuid::new_v4().to_string(),id,policy_id,version,actor.id,evaluated.decision.as_str(),fingerprint,valid_until]).map_err(internal)?;
        if evaluated.decision == Decision::Authorized {
            tx.execute(
                "UPDATE decisions SET consumed_at=CURRENT_TIMESTAMP WHERE request_id=?1",
                [&id],
            )
            .map_err(internal)?;
        }
        audit(
            &tx,
            &input.connection_id,
            &actor.id,
            "request_evaluated",
            AuditMeta {
                version: Some(version),
                decision: Some(evaluated.decision.as_str()),
                duration_ms: started.elapsed().as_millis() as i64,
                outcome: evaluated.reason,
                correlation_id: &correlation_id,
                details: pattern_id
                    .as_ref()
                    .map(|id| serde_json::json!({ "pattern_id": id }))
                    .as_ref(),
            },
        )?;
        if evaluated.decision == Decision::Authorized {
            queue(
                &tx,
                &id,
                &input.connection_id,
                &actor.id,
                version,
                &correlation_id,
            )?;
        }
        let commit_started = Instant::now();
        tx.commit().map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteCommit,
            commit_started.elapsed(),
        );
        Ok(RequestRecord {
            id,
            correlation_id,
            connection_id: input.connection_id,
            state: state.into(),
            decision: evaluated.decision.as_str().into(),
            reason: evaluated.reason.into(),
            policy_version: version,
            ..RequestRecord::default()
        })
    }

    pub fn request(&self, actor: &Principal, id: &str) -> Result<RequestRecord, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let owner: Option<(String,String)> = db.query_row("SELECT s.agent_id,r.connection_id FROM requests r JOIN sessions s ON s.id=r.session_id WHERE r.id=?1",[id],|row|Ok((row.get(0)?,row.get(1)?))).optional().map_err(internal)?;
        let Some((agent_id, connection_id)) = owner else {
            return Err(StoreError::NotFound);
        };
        if actor.id == agent_id {
            require_scope(&db, actor, &connection_id, Role::Execute)?;
        } else {
            require_scope(&db, actor, &connection_id, Role::Approve)?;
        }
        load_record(&db, id)
    }

    pub fn decide_request(
        &self,
        actor: &Principal,
        id: &str,
        approve: bool,
    ) -> Result<RequestRecord, StoreError> {
        self.decide_request_with(actor, id, approve, false, "")
    }

    /// Decides one request; with `remember`, the exact command is allowed (or blocked) for
    /// good on its connection, and later requests with it skip the approval step. `comment`
    /// reaches the agent with the decision.
    pub fn decide_request_with(
        &self,
        actor: &Principal,
        id: &str,
        approve: bool,
        remember: bool,
        comment: &str,
    ) -> Result<RequestRecord, StoreError> {
        if actor.kind != IdentityKind::Operator
            || (!actor.has(Role::Approve) && !actor.has(Role::Administer))
        {
            return Err(StoreError::Forbidden);
        }
        let comment = comment.trim();
        if comment.chars().count() > MAX_COMMENT {
            return Err(StoreError::Invalid);
        }
        self.decide(actor, id, approve, remember, None, comment)
    }

    /// The agent approves its own request after asking the user, when the operator turned
    /// on agent approval. `statement` is the agent's declaration, kept in the audit trail.
    pub fn approve_as_agent(
        &self,
        actor: &Principal,
        id: &str,
        statement: &Value,
    ) -> Result<RequestRecord, StoreError> {
        if actor.kind != IdentityKind::Agent || !actor.has(Role::Execute) {
            return Err(StoreError::Forbidden);
        }
        self.decide(actor, id, true, false, Some(statement), "")
    }

    fn decide(
        &self,
        actor: &Principal,
        id: &str,
        approve: bool,
        remember: bool,
        agent_statement: Option<&Value>,
        comment: &str,
    ) -> Result<RequestRecord, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let write_wait = Instant::now();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteWriteWait,
            write_wait.elapsed(),
        );
        let record = load_record(&tx, id)?;
        if record.state != "awaiting_approval" {
            return Err(StoreError::Conflict);
        }
        if agent_statement.is_some() {
            // Only the agent that asked, and only for its own request.
            let owner: String = tx
                .query_row(
                    "SELECT s.agent_id FROM requests r JOIN sessions s ON s.id=r.session_id WHERE r.id=?1",
                    [id],
                    |row| row.get(0),
                )
                .map_err(internal)?;
            if owner != actor.id {
                return Err(StoreError::Forbidden);
            }
            require_scope(&tx, actor, &record.connection_id, Role::Execute)?;
        } else {
            require_scope(&tx, actor, &record.connection_id, Role::Approve)?;
        }
        // A batch is decided by the operator, and only for these exact messages.
        if (remember || agent_statement.is_some()) && is_batch_request(&tx, id)? {
            return Err(StoreError::Forbidden);
        }
        if !snapshot_valid(&tx, &self.vault, id)? {
            return Err(StoreError::Conflict);
        }
        if remember {
            let (operation_id, source, call_name): (String, Option<String>, Option<String>) = tx
                .query_row(
                    "SELECT operation_id,source,call_name FROM requests WHERE id=?1",
                    [id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(internal)?;
            if operation_id != command_operation_id(&record.connection_id) {
                return Err(StoreError::Invalid);
            }
            let payload: Vec<u8> = tx
                .query_row(
                    "SELECT protected_payload FROM requests WHERE id=?1",
                    [id],
                    |row| row.get(0),
                )
                .map_err(internal)?;
            let clear = self
                .vault
                .decrypt(id, &payload)
                .map_err(|_| StoreError::Unavailable)?;
            let command: Value = serde_json::from_slice(&clear).map_err(internal)?;
            if approve && source.as_deref() == Some(STRUCTURE) {
                // "Always" on a structure lookup means every lookup here, not this one table.
                tx.execute(
                    "UPDATE connections SET structure_allowed=1 WHERE id=?1",
                    [&record.connection_id],
                )
                .map_err(internal)?;
                audit(
                    &tx,
                    &record.connection_id,
                    &actor.id,
                    "structure_allowed",
                    AuditMeta::new("allowed"),
                )?;
            } else if let Some(name) = call_name {
                // "Always" on a call means the call, with any parameters and for any agent.
                let mode = if approve { Mode::Allow } else { Mode::Block };
                crate::calls::set_mode(
                    &tx,
                    &actor.id,
                    &record.connection_id,
                    &name,
                    mode,
                    &Default::default(),
                )?;
            } else {
                save_command_rule(
                    &tx,
                    actor,
                    &record.connection_id,
                    &command,
                    if approve { "allow" } else { "deny" },
                    "",
                )?;
            }
        }
        let decision = if approve { "authorized" } else { "denied" };
        let comment = Some(comment).filter(|text| !text.is_empty());
        let state = if approve { "queued" } else { "denied" };
        let changed = tx.execute("UPDATE decisions SET decision=?1,actor_id=?2,comment=?4,consumed_at=CURRENT_TIMESTAMP WHERE request_id=?3 AND consumed_at IS NULL",params![decision,actor.id,id,comment]).map_err(internal)?;
        if changed != 1 {
            return Err(StoreError::Conflict);
        }
        tx.execute(
            "UPDATE requests SET state=?1 WHERE id=?2 AND state='awaiting_approval'",
            params![state, id],
        )
        .map_err(internal)?;
        audit(
            &tx,
            &record.connection_id,
            &actor.id,
            if agent_statement.is_some() {
                "agent_approved"
            } else {
                "operator_decided"
            },
            AuditMeta {
                version: Some(record.policy_version),
                decision: Some(decision),
                outcome: decision,
                correlation_id: &record.correlation_id,
                details: agent_statement,
                ..AuditMeta::new(decision)
            },
        )?;
        if approve {
            queue(
                &tx,
                id,
                &record.connection_id,
                &actor.id,
                record.policy_version,
                &record.correlation_id,
            )?;
        }
        let commit_started = Instant::now();
        tx.commit().map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteCommit,
            commit_started.elapsed(),
        );
        Ok(RequestRecord {
            state: state.into(),
            decision: decision.into(),
            reason: if agent_statement.is_some() {
                "agent_approval".into()
            } else {
                "operator_decision".into()
            },
            comment: comment.map(str::to_owned),
            ..record
        })
    }

    /// Runs a command the agent wrote itself. It waits for the operator unless the exact
    /// command was allowed for good; it shows in the history and can be cancelled either way.
    pub fn submit_command(
        &self,
        actor: &Principal,
        input: CommandInput,
    ) -> Result<RequestRecord, StoreError> {
        // The command's shape is checked after variables resolve, in submit_request.
        self.ensure_command_operation(actor, &input.connection_id)?;
        // A call becomes the command it stands for; from here on, that is what is approved and run.
        let call = self
            .prepare_call(actor, &input.connection_id, &input.command)?
            .transpose()
            .map_err(|_| StoreError::Invalid)?;
        let command = match &call {
            Some(call) => call.command.clone(),
            None => heimdall_connectors::command::canonical(&input.command),
        };
        let session_id = match input.session_id {
            Some(id) => id,
            None => self.create_session(actor)?,
        };
        self.submit(
            actor,
            SubmitInput {
                session_id,
                connection_id: input.connection_id.clone(),
                operation_id: command_operation_id(&input.connection_id),
                revision: 1,
                parameters: command,
                purpose: input.purpose,
                idempotency_key: input
                    .idempotency_key
                    .unwrap_or_else(|| Uuid::new_v4().to_string()),
                deadline_epoch: input.deadline_epoch.unwrap_or_else(default_deadline),
            },
            Some(&input.risk),
            call.as_ref().map(|_| CALL),
            call.as_ref(),
            None,
        )
    }

    /// Looks up tables or columns with SQL Heimdall writes itself (`structure.rs`). It asks for
    /// approval like any command unless the connection allows structure lookups.
    pub fn submit_structure(
        &self,
        actor: &Principal,
        lookup: &crate::structure::Lookup,
    ) -> Result<RequestRecord, StoreError> {
        self.ensure_command_operation(actor, &lookup.connection_id)?;
        let kind = self.connection(actor, &lookup.connection_id)?.kind;
        let command = lookup.command(kind).ok_or(StoreError::Invalid)?;
        let session_id = self.create_session(actor)?;
        self.submit(
            actor,
            SubmitInput {
                session_id,
                connection_id: lookup.connection_id.clone(),
                operation_id: command_operation_id(&lookup.connection_id),
                revision: 1,
                parameters: heimdall_connectors::command::canonical(&command),
                purpose: lookup.purpose(),
                idempotency_key: Uuid::new_v4().to_string(),
                deadline_epoch: epoch() + COMMAND_MAX_SECONDS - 60,
            },
            Some(&AgentRisk {
                level: "low".into(),
                reason: "Fixed lookup written by Heimdall: reads only names and types from the catalogue, no table data.".into(),
            }),
            Some(STRUCTURE),
            None,
            None,
        )
    }

    /// Creates the connection's command operation the first time it is used.
    pub(crate) fn ensure_command_operation(
        &self,
        actor: &Principal,
        connection_id: &str,
    ) -> Result<(), StoreError> {
        if actor.kind != IdentityKind::Agent || !actor.has(Role::Execute) {
            return Err(StoreError::Forbidden);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        require_scope(&tx, actor, connection_id, Role::Execute)?;
        let live: i64 = tx
            .query_row(
                "SELECT count(*) FROM connections WHERE id=?1 AND revoked_at IS NULL",
                [connection_id],
                |row| row.get(0),
            )
            .map_err(internal)?;
        if live == 0 {
            return Err(StoreError::NotFound);
        }
        let id = command_operation_id(connection_id);
        let definition = serde_json::to_string(&command_definition()).map_err(internal)?;
        let created = tx
            .execute(
                "INSERT OR IGNORE INTO operations(id,connection_id,name) VALUES (?1,?2,'Comando livre')",
                params![id, connection_id],
            )
            .map_err(internal)?;
        if created == 1 {
            tx.execute("INSERT INTO operation_revisions(operation_id,revision,definition_json,definition_hash,author_id) VALUES (?1,1,?2,?3,?4)", params![id, definition, digest(definition.as_bytes()), actor.id]).map_err(internal)?;
        }
        tx.commit().map_err(internal)
    }

    pub fn command_rules(
        &self,
        actor: &Principal,
        connection_id: &str,
    ) -> Result<Vec<CommandRule>, StoreError> {
        if actor.kind != IdentityKind::Operator {
            return Err(StoreError::Forbidden);
        }
        let db = self.db.connect().map_err(internal)?;
        require_scope(&db, actor, connection_id, Role::Approve)?;
        let mut statement = db
            .prepare("SELECT id,connection_id,command_json,decision,note,created_at FROM command_rules WHERE connection_id=?1 ORDER BY created_at DESC,id")
            .map_err(internal)?;
        let rows = statement
            .query_map([connection_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })
            .map_err(internal)?;
        rows.map(|row| {
            let (id, connection_id, command, decision, note, created_at) = row.map_err(internal)?;
            Ok(CommandRule {
                id,
                connection_id,
                command: serde_json::from_str(&command).map_err(internal)?,
                decision,
                note,
                created_at,
            })
        })
        .collect()
    }

    pub fn add_command_rule(
        &self,
        actor: &Principal,
        connection_id: &str,
        command: &Value,
        decision: &str,
        note: &str,
    ) -> Result<(), StoreError> {
        if actor.kind != IdentityKind::Operator || !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        require_scope(&tx, actor, connection_id, Role::Administer)?;
        let kind: String = tx
            .query_row(
                "SELECT kind FROM connections WHERE id=?1 AND revoked_at IS NULL",
                [connection_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?
            .ok_or(StoreError::NotFound)?;
        let command = heimdall_connectors::command::canonical(command);
        if !heimdall_connectors::command::valid(&kind, &command) {
            return Err(StoreError::Invalid);
        }
        save_command_rule(&tx, actor, connection_id, &command, decision, note)?;
        tx.commit().map_err(internal)
    }

    pub fn delete_command_rule(&self, actor: &Principal, id: &str) -> Result<(), StoreError> {
        if actor.kind != IdentityKind::Operator || !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let connection_id: String = tx
            .query_row(
                "SELECT connection_id FROM command_rules WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?
            .ok_or(StoreError::NotFound)?;
        require_scope(&tx, actor, &connection_id, Role::Administer)?;
        tx.execute("DELETE FROM command_rules WHERE id=?1", [id])
            .map_err(internal)?;
        audit(
            &tx,
            &connection_id,
            &actor.id,
            "command_rule_deleted",
            AuditMeta::new("deleted"),
        )?;
        tx.commit().map_err(internal)
    }

    pub fn dispatch_valid(&self, id: &str) -> Result<bool, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        snapshot_valid(&db, &self.vault, id)
    }
}

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn require_connection(db: &rusqlite::Connection, id: &str) -> Result<(), StoreError> {
    let count: i64 = db
        .query_row(
            "SELECT count(*) FROM connections WHERE id=?1 AND revoked_at IS NULL",
            [id],
            |row| row.get(0),
        )
        .map_err(internal)?;
    if count == 0 {
        Err(StoreError::NotFound)
    } else {
        Ok(())
    }
}
pub(crate) fn require_scope(
    db: &rusqlite::Connection,
    actor: &Principal,
    id: &str,
    role: Role,
) -> Result<(), StoreError> {
    require_connection(db, id)?;
    if actor.has(Role::Administer) {
        let active:i64=db.query_row("SELECT count(*) FROM identities i JOIN identity_roles r ON r.identity_id=i.id WHERE i.id=?1 AND i.revoked_at IS NULL AND r.role='administer'",[&actor.id],|row|row.get(0)).map_err(internal)?;
        if active > 0 {
            return Ok(());
        }
    }
    if !actor.has(role) {
        return Err(StoreError::NotFound);
    }
    let count:i64=db.query_row("SELECT count(*) FROM identities i JOIN identity_roles r ON r.identity_id=i.id JOIN connections c ON c.id=?3 WHERE i.id=?1 AND i.revoked_at IS NULL AND r.role=?2 AND ((c.restricted=0 AND c.test_target=0) OR EXISTS(SELECT 1 FROM connection_grants g WHERE g.identity_id=i.id AND g.role=r.role AND g.connection_id=c.id))",params![actor.id,match role{Role::Execute=>"execute",Role::Approve=>"approve",Role::Administer=>"administer"},id],|row|row.get(0)).map_err(internal)?;
    if count > 0 {
        Ok(())
    } else {
        Err(StoreError::NotFound)
    }
}
/// Longest text the operator may send with a decision.
pub const MAX_COMMENT: usize = 500;
/// The vault binds each blob to a name; a request has two.
pub(crate) fn call_id(request_id: &str) -> String {
    format!("{request_id}:call")
}
/// `requests.source` of the lookups Heimdall writes itself.
const STRUCTURE: &str = "structure";

/// In order: what the API's list of calls blocks, a saved rule for this exact command, a call the
/// operator allowed, the connection's permission for structure lookups, a pattern the operator
/// approved for this agent. Any other command waits for the operator. The second value is the pattern that let it through.
fn command_decision(
    db: &rusqlite::Connection,
    connection_id: &str,
    agent_id: &str,
    kind: &str,
    command: &Value,
    source: Option<&str>,
    call: Option<&Prepared>,
) -> Result<(policy::Evaluation, Option<String>), StoreError> {
    let decided = |decision, reason| policy::Evaluation {
        decision,
        reason,
        valid_until_epoch: None,
    };
    let listed = crate::calls::decision(db, connection_id, kind, command, call)?;
    if let Some((false, reason)) = listed {
        return Ok((decided(Decision::Denied, reason), None));
    }
    let hash = command_hash(command)?;
    let rule: Option<String> = db
        .query_row(
            "SELECT decision FROM command_rules WHERE connection_id=?1 AND command_hash=?2",
            params![connection_id, hash],
            |row| row.get(0),
        )
        .optional()
        .map_err(internal)?;
    match rule.as_deref() {
        Some("allow") => return Ok((decided(Decision::Authorized, "command_allowed"), None)),
        Some(_) => return Ok((decided(Decision::Denied, "command_blocked"), None)),
        None => {}
    }
    if let Some((true, reason)) = listed {
        return Ok((decided(Decision::Authorized, reason), None));
    }
    if source == Some(STRUCTURE) {
        let allowed: bool = db
            .query_row(
                "SELECT structure_allowed FROM connections WHERE id=?1",
                [connection_id],
                |row| row.get(0),
            )
            .map_err(internal)?;
        if allowed {
            return Ok((decided(Decision::Authorized, "structure_allowed"), None));
        }
    }
    Ok(
        match crate::patterns::use_matching(db, connection_id, agent_id, kind, command)? {
            Some(id) => (decided(Decision::Authorized, "pattern_allowed"), Some(id)),
            None => (decided(Decision::AwaitingApproval, "command_new"), None),
        },
    )
}

pub(crate) fn is_batch_request(db: &rusqlite::Connection, id: &str) -> Result<bool, StoreError> {
    db.query_row(
        "SELECT source IS ?2 FROM requests WHERE id=?1",
        params![id, BATCH],
        |row| row.get(0),
    )
    .map_err(internal)
}

/// Whether the list of calls or a saved rule refuses this command.
pub(crate) fn is_blocked(
    db: &rusqlite::Connection,
    connection_id: &str,
    kind: &str,
    command: &Value,
    call: Option<&Prepared>,
) -> Result<bool, StoreError> {
    let listed = crate::calls::decision(db, connection_id, kind, command, call)?;
    if matches!(listed, Some((false, _))) {
        return Ok(true);
    }
    db.query_row(
        "SELECT count(*)>0 FROM command_rules WHERE connection_id=?1 AND command_hash=?2 AND decision='deny'",
        params![connection_id, command_hash(command)?],
        |row| row.get(0),
    )
    .map_err(internal)
}

pub(crate) fn default_deadline() -> i64 {
    epoch() + COMMAND_MAX_SECONDS - 60
}

fn command_hash(command: &Value) -> Result<String, StoreError> {
    let canonical = heimdall_connectors::command::canonical(command);
    Ok(digest(&serde_json::to_vec(&canonical).map_err(internal)?))
}

fn save_command_rule(
    tx: &rusqlite::Connection,
    actor: &Principal,
    connection_id: &str,
    command: &Value,
    decision: &str,
    note: &str,
) -> Result<(), StoreError> {
    if !matches!(decision, "allow" | "deny") || note.len() > 200 {
        return Err(StoreError::Invalid);
    }
    let canonical = heimdall_connectors::command::canonical(command);
    let json = serde_json::to_string(&canonical).map_err(internal)?;
    if json.len() > 16_384 {
        return Err(StoreError::TooLarge);
    }
    tx.execute(
        "INSERT INTO command_rules(id,connection_id,command_hash,command_json,decision,note,created_by) VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(connection_id,command_hash) DO UPDATE SET decision=excluded.decision,note=CASE WHEN excluded.note='' THEN command_rules.note ELSE excluded.note END",
        params![Uuid::new_v4().to_string(), connection_id, command_hash(command)?, json, decision, note, actor.id],
    )
    .map_err(internal)?;
    audit(
        tx,
        connection_id,
        &actor.id,
        "command_rule_saved",
        AuditMeta::new(if decision == "allow" { "allow" } else { "deny" }),
    )
}

fn latest_policy(
    db: &rusqlite::Connection,
    connection_id: &str,
) -> Result<(String, i64, String), StoreError> {
    db.query_row(
        "SELECT id,version,rules_json FROM policies WHERE id=?1 ORDER BY version DESC LIMIT 1",
        [format!("default:{connection_id}")],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .optional()
    .map_err(internal)?
    .ok_or(StoreError::Unavailable)
}
fn connection_fingerprint(db: &rusqlite::Connection, id: &str) -> Result<String, StoreError> {
    let (endpoint, secret): (String, String) = db
        .query_row(
            "SELECT endpoint,secret_ref_id FROM connections WHERE id=?1 AND revoked_at IS NULL",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(internal)?
        .ok_or(StoreError::NotFound)?;
    Ok(digest(format!("{endpoint}:{secret}").as_bytes()))
}
fn load_record(db: &rusqlite::Connection, id: &str) -> Result<RequestRecord, StoreError> {
    db.query_row("SELECT r.id,r.correlation_id,r.connection_id,r.state,d.decision,COALESCE((SELECT outcome FROM audit_events a WHERE a.correlation_id=r.correlation_id AND a.kind IN ('request_evaluated','operator_decided','agent_approved') ORDER BY a.rowid DESC LIMIT 1),''),d.policy_version,d.comment,COALESCE(a.failure,CASE j.final_reason WHEN 'authorization_changed' THEN 'It never ran: while it waited in the queue its deadline passed, or the connection, policy or your access changed. Send it again.' WHEN 'unsupported_endpoint' THEN 'It never ran: the connection''s address or file is no longer allowed. Tell the user to check the connection.' END),strftime('%Y-%m-%dT%H:%M:%SZ',a.dispatched_at),a.duration_ms,(SELECT json_extract(summary_json,'$.batch') FROM result_metadata WHERE id=r.id),r.source IS 'batch' FROM requests r JOIN decisions d ON d.request_id=r.id LEFT JOIN jobs j ON j.request_id=r.id LEFT JOIN attempts a ON a.id=j.attempt_id WHERE r.id=?1",[id],|row|Ok(RequestRecord{id:row.get(0)?,correlation_id:row.get(1)?,connection_id:row.get(2)?,state:row.get(3)?,decision:row.get(4)?,reason:row.get(5)?,policy_version:row.get(6)?,comment:row.get(7)?,failure:row.get(8)?,executed_at:row.get(9)?,duration_ms:row.get(10)?,batch:row.get::<_,Option<String>>(11)?.and_then(|text|serde_json::from_str(&text).ok()),is_batch:row.get(12)?})).optional().map_err(internal)?.ok_or(StoreError::NotFound)
}
pub(crate) struct AuditMeta<'a> {
    pub(crate) version: Option<i64>,
    pub(crate) decision: Option<&'a str>,
    pub(crate) duration_ms: i64,
    pub(crate) outcome: &'a str,
    pub(crate) correlation_id: &'a str,
    pub(crate) details: Option<&'a Value>,
}
impl<'a> AuditMeta<'a> {
    pub(crate) fn new(outcome: &'a str) -> Self {
        Self {
            version: None,
            decision: None,
            duration_ms: 0,
            outcome,
            correlation_id: "",
            details: None,
        }
    }
}

pub(crate) fn audit(
    db: &rusqlite::Connection,
    connection_id: &str,
    actor_id: &str,
    kind: &str,
    meta: AuditMeta<'_>,
) -> Result<(), StoreError> {
    let correlation_id = if meta.correlation_id.is_empty() {
        Uuid::new_v4().to_string()
    } else {
        meta.correlation_id.to_owned()
    };
    let details = meta
        .details
        .map_or_else(|| "{}".to_owned(), Value::to_string);
    db.execute("INSERT INTO audit_events(id,correlation_id,actor_id,kind,details_json,connection_id,policy_version,decision,duration_ms,volume_bytes,outcome) VALUES (?1,?2,?3,?4,?10,?5,?6,?7,?8,0,?9)",params![Uuid::new_v4().to_string(),correlation_id,actor_id,kind,connection_id,meta.version,meta.decision,meta.duration_ms,meta.outcome,details]).map_err(internal)?;
    Ok(())
}
fn queue(
    tx: &Transaction<'_>,
    id: &str,
    connection_id: &str,
    actor_id: &str,
    version: i64,
    correlation_id: &str,
) -> Result<(), StoreError> {
    tx.execute("INSERT INTO jobs(id,request_id,state,available_at) VALUES (?1,?2,'ready',CURRENT_TIMESTAMP)",params![Uuid::new_v4().to_string(),id]).map_err(internal)?;
    audit(
        tx,
        connection_id,
        actor_id,
        "job_queued",
        AuditMeta {
            version: Some(version),
            decision: Some("authorized"),
            correlation_id,
            ..AuditMeta::new("queued")
        },
    )
}
pub(crate) fn snapshot_valid(
    db: &rusqlite::Connection,
    vault: &crate::vault::Vault,
    id: &str,
) -> Result<bool, StoreError> {
    type SnapshotRow = (
        String,
        String,
        String,
        i64,
        String,
        String,
        String,
        i64,
        Vec<u8>,
        i64,
        i64,
        String,
        String,
        i64,
    );
    let row:Option<SnapshotRow> = db.query_row("SELECT r.connection_id,r.operation_id,r.session_id,r.revision,r.payload_hash,d.policy_id,d.fingerprint,d.policy_version,r.protected_payload,o.current_revision,r.deadline_epoch,rev.definition_hash,r.state,d.valid_until_epoch FROM requests r JOIN decisions d ON d.request_id=r.id JOIN operations o ON o.id=r.operation_id JOIN operation_revisions rev ON rev.operation_id=r.operation_id AND rev.revision=r.revision WHERE r.id=?1",[id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?,row.get(7)?,row.get(8)?,row.get(9)?,row.get(10)?,row.get(11)?,row.get(12)?,row.get(13)?))).optional().map_err(internal)?;
    let Some((
        connection_id,
        operation_id,
        session_id,
        revision,
        payload_hash,
        policy_id,
        fingerprint,
        policy_version,
        encrypted,
        current_revision,
        deadline,
        definition_hash,
        state,
        valid_until,
    )) = row
    else {
        return Ok(false);
    };
    if !matches!(state.as_str(), "queued" | "awaiting_approval" | "executing")
        || revision != current_revision
        || deadline <= epoch()
        || valid_until <= epoch()
    {
        return Ok(false);
    }
    let (decision_actor,decision,consumed_at,agent_id):(String,String,Option<String>,String)=db.query_row("SELECT d.actor_id,d.decision,d.consumed_at,s.agent_id FROM decisions d JOIN requests r ON r.id=d.request_id JOIN sessions s ON s.id=r.session_id WHERE r.id=?1",[id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).map_err(internal)?;
    if matches!(state.as_str(), "queued" | "executing")
        && (decision != "authorized" || consumed_at.is_none())
    {
        return Ok(false);
    }
    if state == "awaiting_approval" && (decision != "awaiting_approval" || consumed_at.is_some()) {
        return Ok(false);
    }
    if matches!(state.as_str(), "queued" | "executing") && decision_actor != agent_id {
        let approver_active:i64=db.query_row("SELECT count(*) FROM identities i JOIN identity_roles r ON r.identity_id=i.id WHERE i.id=?1 AND i.kind='operator' AND i.revoked_at IS NULL AND ((r.role='administer') OR (r.role='approve' AND (EXISTS(SELECT 1 FROM connections c WHERE c.id=?2 AND c.restricted=0 AND c.test_target=0) OR EXISTS(SELECT 1 FROM connection_grants g WHERE g.identity_id=i.id AND g.connection_id=?2 AND g.role='approve'))))",params![decision_actor,connection_id],|row|row.get(0)).map_err(internal)?;
        if approver_active == 0 {
            return Ok(false);
        }
    }
    let scope:i64=db.query_row("SELECT count(*) FROM sessions s JOIN identities i ON i.id=s.agent_id JOIN identity_roles ir ON ir.identity_id=i.id AND ir.role='execute' JOIN connections c ON c.id=?2 WHERE s.id=?1 AND ((c.restricted=0 AND c.test_target=0) OR EXISTS(SELECT 1 FROM connection_grants g WHERE g.identity_id=i.id AND g.role='execute' AND g.connection_id=c.id)) AND s.revoked_at IS NULL AND s.expires_at>CURRENT_TIMESTAMP AND i.revoked_at IS NULL AND c.revoked_at IS NULL",params![session_id,connection_id],|row|row.get(0)).map_err(internal)?;
    if scope == 0 {
        return Ok(false);
    }
    let (_, latest, _) = latest_policy(db, &connection_id)?;
    if latest != policy_version {
        return Ok(false);
    }
    let clear = vault
        .decrypt(id, &encrypted)
        .map_err(|_| StoreError::Unavailable)?;
    if digest(&clear) != payload_hash {
        return Ok(false);
    }
    let current = connection_fingerprint(db, &connection_id)?;
    let expected = digest(
        format!("{current}:{definition_hash}:{payload_hash}:{policy_id}:{policy_version}")
            .as_bytes(),
    );
    let _ = operation_id;
    Ok(expected == fingerprint)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        db::Database,
        policy::{PolicyClass, PolicyRule},
        store::PgEndpoint,
        vault::Vault,
    };
    use std::{
        sync::{Arc, Barrier},
        thread,
    };

    struct Fixture {
        _root: tempfile::TempDir,
        store: Arc<Store>,
        admin: Principal,
        agent: Principal,
        approver: Principal,
        connection_id: String,
        operation_id: String,
        session_id: String,
    }
    fn template() -> ReadTemplate {
        ReadTemplate {
            table: "orders".into(),
            columns: vec!["id".into(), "status".into()],
            aliases: BTreeMap::new(),
            parameters: vec![ParameterSpec {
                name: "customer_id".into(),
                column: "customer_id".into(),
                kind: ParameterKind::Integer,
                min: Some(1),
                max: Some(1000),
                max_length: None,
            }],
            limit: 100,
            max_runtime_seconds: 86_400,
            transform_version: TRANSFORM_VERSION,
            transform: Transform::Rows,
        }
    }
    fn retry_busy<T>(mut action: impl FnMut() -> Result<T, StoreError>) -> T {
        for _ in 0..20 {
            match action() {
                Ok(value) => return value,
                Err(StoreError::StorageBusy) => {
                    std::thread::sleep(std::time::Duration::from_millis(10))
                }
                Err(error) => panic!("unexpected storage error: {error:?}"),
            }
        }
        panic!("storage did not recover after bounded retries")
    }

    fn fixture() -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::initialize(root.path().join("data")).unwrap());
        let vault = Arc::new(Vault::from_key([31; 32]));
        vault.verify_or_initialize(&db).unwrap();
        let store = Arc::new(Store::new(db, vault));
        let admin_token = store.bootstrap_admin().unwrap();
        let admin = store.authenticate(&admin_token.value).unwrap().unwrap();
        let agent_id = store
            .create_identity(IdentityKind::Agent, "Agent".into(), vec![Role::Execute])
            .unwrap()
            .id;
        let agent_token = store.issue_token(&agent_id).unwrap();
        let agent = store.authenticate(&agent_token.value).unwrap().unwrap();
        let approver_id = store
            .create_identity(
                IdentityKind::Operator,
                "Approver".into(),
                vec![Role::Approve],
            )
            .unwrap()
            .id;
        let approver_token = store.issue_token(&approver_id).unwrap();
        let approver = store.authenticate(&approver_token.value).unwrap().unwrap();
        let connection = store
            .create_connection(
                &admin,
                "Test".into(),
                PgEndpoint {
                    host: "127.0.0.1".into(),
                    port: 5432,
                    database: "test".into(),
                    username: "test".into(),
                    ssl_mode: None,
                },
                "secret".into(),
            )
            .unwrap();
        store
            .grant(&admin, &connection.id, &agent.id, Role::Execute)
            .unwrap();
        store
            .grant(&admin, &connection.id, &approver.id, Role::Approve)
            .unwrap();
        let operation = store
            .create_operation(&admin, &connection.id, "Read orders", template())
            .unwrap();
        let session_id = store.create_session(&agent).unwrap();
        Fixture {
            _root: root,
            store,
            admin,
            agent,
            approver,
            connection_id: connection.id,
            operation_id: operation.id,
            session_id,
        }
    }
    fn input(f: &Fixture, key: &str) -> SubmitInput {
        SubmitInput {
            session_id: f.session_id.clone(),
            connection_id: f.connection_id.clone(),
            operation_id: f.operation_id.clone(),
            revision: 1,
            parameters: serde_json::json!({"customer_id":7}),
            purpose: "support".into(),
            idempotency_key: key.into(),
            deadline_epoch: epoch() + 3600,
        }
    }
    fn set_class(f: &Fixture, class: PolicyClass) {
        let db = f.store.db.connect().unwrap();
        let revision: i64 = db
            .query_row(
                "SELECT current_revision FROM operations WHERE id=?1",
                [&f.operation_id],
                |row| row.get(0),
            )
            .unwrap();
        f.store
            .set_policy(
                &f.admin,
                &f.connection_id,
                PolicySet {
                    rules: vec![PolicyRule {
                        operation_id: f.operation_id.clone(),
                        revision: Some(revision),
                        class,
                        conditions: vec![],
                        valid_until_epoch: None,
                    }],
                    result: Default::default(),
                },
            )
            .unwrap();
    }
    #[test]
    fn command_keeps_the_agents_risk_and_rejects_an_unknown_level() {
        let f = fixture();
        let command = |level: &str| CommandInput {
            session_id: None,
            connection_id: f.connection_id.clone(),
            command: serde_json::json!({"statement": "SELECT 1"}),
            purpose: "Check the connection answers".into(),
            risk: AgentRisk {
                level: level.into(),
                reason: "Constant read, no table touched".into(),
            },
            idempotency_key: None,
            deadline_epoch: None,
        };
        assert!(matches!(
            f.store.submit_command(&f.agent, command("tiny")),
            Err(StoreError::Invalid)
        ));
        let record = f.store.submit_command(&f.agent, command("low")).unwrap();
        let listed = f
            .store
            .console_requests(&f.approver, crate::console::RequestFilter::default())
            .unwrap();
        let listed = serde_json::to_value(listed).unwrap();
        let shown = listed
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["id"] == record.id.as_str())
            .unwrap();
        assert_eq!(shown["agent_risk"], "low");
        assert_eq!(
            shown["agent_risk_reason"],
            "Constant read, no table touched"
        );
    }

    #[test]
    fn agent_approves_only_its_own_request_and_the_declaration_is_kept() {
        let f = fixture();
        let record = f
            .store
            .submit_command(
                &f.agent,
                CommandInput {
                    session_id: None,
                    connection_id: f.connection_id.clone(),
                    command: serde_json::json!({"statement": "DELETE FROM carts WHERE id = 9"}),
                    purpose: "Remove the abandoned cart the user asked about".into(),
                    risk: AgentRisk {
                        level: "moderate".into(),
                        reason: "One row by primary key".into(),
                    },
                    idempotency_key: None,
                    deadline_epoch: None,
                },
            )
            .unwrap();
        assert_eq!(record.state, "awaiting_approval");
        let statement = serde_json::json!({"user_approved": true, "user_reply": "yes, delete it"});
        assert!(matches!(
            f.store
                .approve_as_agent(&f.approver, &record.id, &statement),
            Err(StoreError::Forbidden)
        ));
        let approved = f
            .store
            .approve_as_agent(&f.agent, &record.id, &statement)
            .unwrap();
        assert_eq!(approved.state, "queued");
        assert_eq!(approved.reason, "agent_approval");
        assert!(matches!(
            f.store.approve_as_agent(&f.agent, &record.id, &statement),
            Err(StoreError::Conflict)
        ));
        let db = f.store.db.connect().unwrap();
        let kept: String = db
            .query_row(
                "SELECT a.details_json FROM audit_events a JOIN requests r ON r.correlation_id=a.correlation_id WHERE r.id=?1 AND a.kind='agent_approved'",
                [&record.id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(serde_json::from_str::<Value>(&kept).unwrap(), statement);
    }

    #[test]
    fn a_batch_cannot_go_in_as_an_ordinary_command() {
        use serde_json::json;
        let f = fixture();
        let queue = f
            .store
            .create_api_connection(
                &f.admin,
                "Shop".into(),
                "http",
                json!({"scheme": "https", "host": "api.shop.test", "port": 443, "base_path": "/v1",
                    "auth": {"type": "none"}}),
                String::new(),
                false,
            )
            .unwrap();
        let batch = heimdall_connectors::batch::payload(
            1,
            vec![json!({"method": "DELETE", "path": "/orders/1"})],
        );
        let command = CommandInput {
            session_id: None,
            connection_id: queue.id.clone(),
            command: batch.clone(),
            purpose: "Skip the rules".into(),
            risk: AgentRisk {
                level: "low".into(),
                reason: "Nothing".into(),
            },
            idempotency_key: None,
            deadline_epoch: None,
        };
        assert!(matches!(
            f.store.submit_command(&f.agent, command),
            Err(StoreError::Invalid)
        ));
        // The path of `heimdall_submit_request`, straight at the command operation.
        f.store
            .ensure_command_operation(&f.agent, &queue.id)
            .unwrap();
        let request = || SubmitInput {
            session_id: f.store.create_session(&f.agent).unwrap(),
            connection_id: queue.id.clone(),
            operation_id: command_operation_id(&queue.id),
            revision: 1,
            parameters: batch.clone(),
            purpose: "Skip the rules".into(),
            idempotency_key: Uuid::new_v4().to_string(),
            deadline_epoch: epoch() + 600,
        };
        assert!(matches!(
            f.store.submit_request(&f.agent, request()),
            Err(StoreError::Invalid)
        ));
        // A real one waits; only the operator decides it, and only this once.
        let shown = json!({"count": 1, "first": 1});
        let record = f
            .store
            .submit(&f.agent, request(), None, Some(BATCH), None, Some(&shown))
            .unwrap();
        assert_eq!(record.state, "awaiting_approval");
        assert!(matches!(
            f.store
                .approve_as_agent(&f.agent, &record.id, &json!({"user_approved": true})),
            Err(StoreError::Forbidden)
        ));
        assert!(matches!(
            f.store
                .decide_request_with(&f.approver, &record.id, true, true, ""),
            Err(StoreError::Forbidden)
        ));
        let approved = f
            .store
            .decide_request(&f.approver, &record.id, true)
            .unwrap();
        assert_eq!(approved.state, "queued");
    }

    #[test]
    fn each_call_of_an_api_follows_its_own_permission() {
        use crate::calls::{CallChanges, Mode, ModeChange};
        use serde_json::json;
        let f = fixture();
        let api = f
            .store
            .create_api_connection(
                &f.admin,
                "Shop".into(),
                "http",
                json!({"scheme": "https", "host": "api.shop.test", "port": 443, "base_path": "/v1",
                    "auth": {"type": "api_key", "name": "X-Key", "in": "header"}}),
                "super-secret".into(),
                false,
            )
            .unwrap();
        let get = |path: &str| {
            json!({"name": "getOrder", "title": "Reads one order", "params": [{"name": "id", "in": "path", "required": true}],
                "template": {"method": "GET", "path": path}})
        };
        let delete = json!({"name": "deleteOrder", "params": [{"name": "id", "in": "path", "required": true}],
            "template": {"method": "DELETE", "path": "/orders/{id}"}});
        let save = |calls: Value| {
            let calls = serde_json::from_value(calls).unwrap();
            let changes = CallChanges {
                calls,
                remove: vec![],
                source: None,
                schema: None,
            };
            f.store.change_calls(&f.admin, &api.id, changes).unwrap()
        };
        let mode = |name: &str, mode: Mode, limits: Value| {
            let limits = serde_json::from_value(limits).unwrap();
            let change = ModeChange {
                names: vec![name.into()],
                mode,
                limits,
            };
            f.store.call_modes(&f.admin, &api.id, &change).unwrap();
        };
        let send = |command: Value| {
            f.store.submit_command(
                &f.agent,
                CommandInput {
                    session_id: None,
                    connection_id: api.id.clone(),
                    command,
                    purpose: "Check one order".into(),
                    risk: AgentRisk {
                        level: "low".into(),
                        reason: "One read".into(),
                    },
                    idempotency_key: None,
                    deadline_epoch: None,
                },
            )
        };
        let call = |name: &str, id: i64| send(json!({"call": name, "params": {"id": id}})).unwrap();
        let shown = |id: &str| {
            serde_json::to_value(f.store.console_request_detail(&f.approver, id).unwrap()).unwrap()
        };
        save(json!([get("/orders/{id}"), delete]));

        // New calls ask, and the operator sees both the call and what is really sent.
        let first = call("getOrder", 1);
        assert_eq!(first.state, "awaiting_approval");
        let detail = shown(&first.id);
        assert_eq!(
            detail["parameters"],
            json!({"method": "GET", "path": "/orders/1"})
        );
        assert_eq!(
            detail["call"],
            json!({"name": "getOrder", "title": "Reads one order", "params": {"id": 1}})
        );
        assert!(matches!(
            send(json!({"call": "getOrder"})),
            Err(StoreError::Invalid)
        ));
        assert!(matches!(
            send(json!({"call": "nothing", "params": {}})),
            Err(StoreError::Invalid)
        ));

        // "Always allow" on it allows the call, with any parameters.
        f.store
            .decide_request_with(&f.approver, &first.id, true, true, "")
            .unwrap();
        let second = call("getOrder", 2);
        assert_eq!(
            (second.state.as_str(), second.reason.as_str()),
            ("queued", "call_allowed")
        );
        // The same request written by hand still asks: the permission is the call's.
        assert_eq!(
            send(json!({"method": "GET", "path": "/orders/3"}))
                .unwrap()
                .state,
            "awaiting_approval"
        );

        // Inside the limits it runs; outside, it asks.
        mode(
            "getOrder",
            Mode::Allow,
            json!({"id": {"type": "integer", "max": 10}}),
        );
        assert_eq!(call("getOrder", 10).state, "queued");
        assert_eq!(call("getOrder", 11).state, "awaiting_approval");

        // Blocked, by name or written by hand.
        mode("deleteOrder", Mode::Block, json!({}));
        assert_eq!(call("deleteOrder", 1).reason, "call_blocked");
        assert_eq!(
            send(json!({"method": "delete", "path": "/orders/1"}))
                .unwrap()
                .state,
            "denied"
        );

        // New documentation: the changed call asks again, the blocked one stays blocked.
        let mut changed = delete.clone();
        changed["template"]["path"] = json!("/v2/orders/{id}");
        let list = save(json!([get("/v2/orders/{id}"), changed]));
        assert_eq!(
            (list.calls[0].mode, list.calls[1].mode),
            (Mode::Ask, Mode::Block)
        );
        assert!(list.calls[0].limits.is_empty());

        // Only the list.
        let only = crate::variables::ConnectionSettings {
            calls_only: Some(true),
            ..Default::default()
        };
        f.store
            .connection_settings(&f.admin, &api.id, only)
            .unwrap();
        assert_eq!(
            send(json!({"method": "GET", "path": "/x"})).unwrap().reason,
            "calls_only"
        );
        assert_eq!(call("getOrder", 5).state, "awaiting_approval");
        // An approver cannot change permissions in the list itself, and an agent cannot at all.
        for actor in [&f.agent, &f.approver] {
            let change = ModeChange {
                names: vec!["getOrder".into()],
                mode: Mode::Allow,
                limits: Default::default(),
            };
            assert!(f.store.call_modes(actor, &api.id, &change).is_err());
        }
    }

    #[test]
    fn repeated_requests_and_session_budget_leave_polling_available() {
        let f = fixture();
        let mut first_id = String::new();
        for index in 0..3 {
            let key = format!("repeat-{index}");
            let record = f.store.submit_request(&f.agent, input(&f, &key)).unwrap();
            assert_eq!(record.state, "awaiting_approval");
            if index == 0 {
                first_id = record.id;
            }
        }
        assert!(matches!(
            f.store.submit_request(&f.agent, input(&f, "repeat-four")),
            Err(StoreError::RepeatedOperation)
        ));
        assert_eq!(f.store.request(&f.agent, &first_id).unwrap().id, first_id);
        for index in 1..=13 {
            let mut request = input(&f, &format!("different-{index}"));
            request.parameters = serde_json::json!({"customer_id":index+20});
            f.store.submit_request(&f.agent, request).unwrap();
        }
        let mut beyond = input(&f, "beyond-budget");
        beyond.parameters = serde_json::json!({"customer_id":99});
        assert!(matches!(
            f.store.submit_request(&f.agent, beyond),
            Err(StoreError::QueueBudgetExceeded)
        ));
        let suspension = f.store.set_dispatch_suspended(&f.admin, true).unwrap();
        assert!(suspension.suspended);
        let mut after_suspend = input(&f, "after-suspend");
        after_suspend.parameters = serde_json::json!({"customer_id":100});
        assert!(matches!(
            f.store.submit_request(&f.agent, after_suspend),
            Err(StoreError::DispatchSuspended)
        ));
    }
    #[test]
    fn blocked_sqlite_writer_fails_fast_without_a_decision_or_dispatch() {
        let f = fixture();
        let lock = f.store.db.connect().unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        let started = Instant::now();
        let blocked = f.store.submit_request(&f.agent, input(&f, "blocked"));
        assert!(matches!(blocked, Err(StoreError::StorageBusy)));
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        lock.execute_batch("ROLLBACK").unwrap();
        assert!(f.store.reserve_job("worker").unwrap().is_none());
        let db = f.store.db.connect().unwrap();
        let count: i64 = db
            .query_row("SELECT count(*) FROM requests", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0);
        assert!(
            crate::metrics::report(f.store.db.path()).samples
                [crate::metrics::Metric::SqliteBusy as usize]
                .count
                > 0
        );
    }
    #[test]
    fn concurrent_decisions_cancellations_and_heartbeats_report_storage_latency() {
        let f = fixture();
        let mut requests = Vec::new();
        for index in 1..=8 {
            let mut request = input(&f, &format!("load-{index}"));
            request.parameters = serde_json::json!({"customer_id":index});
            requests.push(f.store.submit_request(&f.agent, request).unwrap());
        }
        for request in requests.iter().take(4) {
            f.store
                .decide_request(&f.approver, &request.id, true)
                .unwrap();
        }
        let active = f.store.reserve_job("load-worker").unwrap().unwrap();
        let queued: Vec<String> = requests
            .iter()
            .take(4)
            .filter(|request| request.id != active.request_id)
            .take(2)
            .map(|request| request.id.clone())
            .collect();
        let anchor = f.store.db.connect().unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let decisions = {
            let store = f.store.clone();
            let actor = f.approver.clone();
            let ids: Vec<_> = requests
                .iter()
                .skip(4)
                .map(|request| request.id.clone())
                .collect();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                for id in ids {
                    retry_busy(|| store.decide_request(&actor, &id, true));
                }
            })
        };
        let cancellations = {
            let store = f.store.clone();
            let actor = f.agent.clone();
            let active_id = active.request_id.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                retry_busy(|| store.cancel_request(&actor, &active_id));
                for id in queued {
                    retry_busy(|| store.cancel_request(&actor, &id));
                }
            })
        };
        let heartbeats = {
            let store = f.store.clone();
            let active_id = active.request_id.clone();
            let attempt = active.attempt_id;
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..20 {
                    assert!(retry_busy(|| store.renew_lease(&active_id, attempt)));
                }
            })
        };
        barrier.wait();
        decisions.join().unwrap();
        cancellations.join().unwrap();
        heartbeats.join().unwrap();
        let report = crate::metrics::report(f.store.db.path());
        let wait = &report.samples[crate::metrics::Metric::SqliteWriteWait as usize];
        let commit = &report.samples[crate::metrics::Metric::SqliteCommit as usize];
        assert!(wait.count >= 20 && commit.count >= 20);
        assert!(report.wal_bytes > 0);
        eprintln!(
            "storage load: write_wait_p95_ms={} commit_p95_ms={} wal_bytes={} busy_count={}",
            wait.p95_ms,
            commit.p95_ms,
            report.wal_bytes,
            report.samples[crate::metrics::Metric::SqliteBusy as usize].count
        );
        drop(anchor);
    }
    #[test]
    fn idempotency_and_single_concurrent_approval() {
        let f = fixture();
        let request = input(&f, "same");
        let first = f.store.submit_request(&f.agent, request.clone()).unwrap();
        assert_eq!(first.state, "awaiting_approval");
        assert_eq!(
            f.store
                .submit_request(&f.agent, request.clone())
                .unwrap()
                .id,
            first.id
        );
        let mut changed = request;
        changed.parameters = serde_json::json!({"customer_id":8});
        assert!(matches!(
            f.store.submit_request(&f.agent, changed),
            Err(StoreError::Conflict)
        ));
        let barrier = Arc::new(Barrier::new(3));
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let store = f.store.clone();
                let actor = f.approver.clone();
                let id = first.id.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    store.decide_request(&actor, &id, true)
                })
            })
            .collect();
        barrier.wait();
        let results: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(StoreError::Conflict)))
                .count(),
            1
        );
        let db = f.store.db.connect().unwrap();
        let jobs: i64 = db
            .query_row(
                "SELECT count(*) FROM jobs WHERE request_id=?1",
                [&first.id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(jobs, 1);
        assert!(f.store.dispatch_valid(&first.id).unwrap());
        f.store.revoke_identity(&f.approver.id).unwrap();
        assert!(!f.store.dispatch_valid(&first.id).unwrap());
        assert!(db
            .execute(
                "UPDATE audit_events SET kind='tampered' WHERE correlation_id=?1",
                [&first.correlation_id]
            )
            .is_err());
    }
    #[test]
    fn single_use_policy_authorizes_only_one_request_and_revocation_stops_queue() {
        let f = fixture();
        set_class(&f, PolicyClass::Once);
        let first = f
            .store
            .submit_request(&f.agent, input(&f, "once-first"))
            .unwrap();
        assert_eq!(first.state, "queued");
        let second = f
            .store
            .submit_request(&f.agent, input(&f, "once-second"))
            .unwrap();
        assert_eq!(second.state, "awaiting_approval");
        assert_eq!(second.reason, "single_use_consumed");
        assert!(f.store.dispatch_valid(&first.id).unwrap());
        set_class(&f, PolicyClass::Blocked);
        assert!(!f.store.dispatch_valid(&first.id).unwrap());
    }
    #[test]
    fn revision_destination_policy_and_payload_changes_invalidate() {
        let f = fixture();
        set_class(&f, PolicyClass::Preapproved);
        let first = f
            .store
            .submit_request(&f.agent, input(&f, "rotation"))
            .unwrap();
        assert_eq!(first.state, "queued");
        assert!(f.store.dispatch_valid(&first.id).unwrap());
        f.store
            .rotate_connection(&f.admin, &f.connection_id, "new-secret".into())
            .unwrap();
        assert!(!f.store.dispatch_valid(&first.id).unwrap());

        let second = f
            .store
            .submit_request(&f.agent, input(&f, "revision"))
            .unwrap();
        assert!(f.store.dispatch_valid(&second.id).unwrap());
        f.store
            .revise_operation(&f.admin, &f.operation_id, template())
            .unwrap();
        assert!(!f.store.dispatch_valid(&second.id).unwrap());

        let mut untrusted_input = input(&f, "untrusted-revision");
        untrusted_input.revision = 2;
        let untrusted = f.store.submit_request(&f.agent, untrusted_input).unwrap();
        assert_eq!(untrusted.state, "awaiting_approval");
        set_class(&f, PolicyClass::Preapproved);
        assert!(matches!(
            f.store.decide_request(&f.approver, &untrusted.id, true),
            Err(StoreError::Conflict)
        ));

        let mut third_input = input(&f, "policy");
        third_input.revision = 2;
        let third = f.store.submit_request(&f.agent, third_input).unwrap();
        assert!(f.store.dispatch_valid(&third.id).unwrap());
        set_class(&f, PolicyClass::Preapproved);
        assert!(!f.store.dispatch_valid(&third.id).unwrap());

        let mut fourth_input = input(&f, "payload");
        fourth_input.revision = 2;
        let fourth = f.store.submit_request(&f.agent, fourth_input).unwrap();
        let db = f.store.db.connect().unwrap();
        assert!(db
            .execute(
                "UPDATE requests SET protected_payload=x'00' WHERE id=?1",
                [&fourth.id]
            )
            .is_err());
        db.execute_batch("DROP TRIGGER requests_immutable").unwrap();
        let changed = f
            .store
            .vault
            .encrypt(&fourth.id, br#"{"customer_id":8}"#)
            .unwrap();
        db.execute(
            "UPDATE requests SET protected_payload=?1 WHERE id=?2",
            params![changed, fourth.id],
        )
        .unwrap();
        assert!(!f.store.dispatch_valid(&fourth.id).unwrap());
    }
    #[test]
    fn audit_failure_rolls_back_authorization_and_queue() {
        let f = fixture();
        set_class(&f, PolicyClass::Preapproved);
        let db = f.store.db.connect().unwrap();
        db.execute_batch("CREATE TRIGGER reject_decision_audit BEFORE INSERT ON audit_events WHEN NEW.kind='request_evaluated' BEGIN SELECT RAISE(ABORT,'simulated audit failure'); END;").unwrap();
        let result = f
            .store
            .submit_request(&f.agent, input(&f, "blocked-by-audit"));
        assert!(matches!(result, Err(StoreError::Internal)));
        let requests: i64 = db
            .query_row("SELECT count(*) FROM requests", [], |row| row.get(0))
            .unwrap();
        let jobs: i64 = db
            .query_row("SELECT count(*) FROM jobs", [], |row| row.get(0))
            .unwrap();
        assert_eq!((requests, jobs), (0, 0));
    }
    #[test]
    fn template_rejects_unsafe_names_and_wrong_values() {
        let mut value = template();
        assert!(value.valid());
        assert!(value.accepts(&serde_json::json!({"customer_id":7})));
        assert!(!value.accepts(&serde_json::json!({"customer_id":"7"})));
        assert!(!value.accepts(&serde_json::json!({"customer_id":1001})));
        value.transform_version = TRANSFORM_VERSION + 1;
        assert!(!value.valid());
        value.transform_version = TRANSFORM_VERSION;
        value.table = "orders; DROP TABLE orders".into();
        assert!(!value.valid());
        value.table = "orders".into();
        value.max_runtime_seconds = 0;
        assert!(!value.valid());
    }

    #[test]
    fn operation_creation_survives_concurrent_writers() {
        // Reads precede the write in create_operation; a deferred transaction fails
        // immediately with SQLITE_BUSY_SNAPSHOT when another writer commits in between,
        // which surfaces as Internal. StorageBusy is a lock wait over the busy timeout
        // (seen on the slower Windows runner) and is the retryable outcome callers get.
        let f = fixture();
        let barrier = Arc::new(Barrier::new(5));
        let writer = {
            let (store, barrier) = (f.store.clone(), barrier.clone());
            thread::spawn(move || {
                barrier.wait();
                for i in 0..40 {
                    retry_busy(|| {
                        store.create_identity(
                            IdentityKind::Agent,
                            format!("noise-{i}"),
                            vec![Role::Execute],
                        )
                    });
                }
            })
        };
        let creators: Vec<_> = (0..4)
            .map(|n| {
                let (store, admin, id, barrier) = (
                    f.store.clone(),
                    f.admin.clone(),
                    f.connection_id.clone(),
                    barrier.clone(),
                );
                thread::spawn(move || {
                    barrier.wait();
                    for i in 0..10 {
                        retry_busy(|| {
                            store.create_operation(&admin, &id, &format!("op-{n}-{i}"), template())
                        });
                    }
                })
            })
            .collect();
        writer.join().unwrap();
        for creator in creators {
            creator.join().unwrap();
        }
    }
}

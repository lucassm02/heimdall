use crate::{
    db::Database,
    vault::{Vault, KEY_VERSION},
};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use sentry_connectors::cassandra::CassandraEndpoint;
use sentry_connectors::dynamodb::DynamoEndpoint;
use sentry_connectors::elasticsearch::ElasticsearchEndpoint;
use sentry_connectors::graphql::GraphQlEndpoint;
use sentry_connectors::grpc::GrpcEndpoint;
use sentry_connectors::http::HttpEndpoint;
use sentry_connectors::kafka::KafkaEndpoint;
use sentry_connectors::key_value::KeyValueEndpoint;
use sentry_connectors::mongo::MongoEndpoint;
use sentry_connectors::mysql::MySqlEndpoint;
use sentry_connectors::oracle::OracleEndpoint;
use sentry_connectors::rabbitmq::RabbitEndpoint;
use sentry_connectors::s3::S3Endpoint;
use sentry_connectors::sftp::SftpEndpoint;
use sentry_connectors::soap::SoapEndpoint;
use sentry_connectors::sql_server::SqlServerEndpoint;
use sentry_connectors::sqlite::{validate_path as validate_sqlite_path, SqliteEndpoint};
use sentry_connectors::sqs::SqsEndpoint;
use sentry_domain::{IdentityKind, Role};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreError {
    Invalid,
    Forbidden,
    NotFound,
    Conflict,
    RepeatedOperation,
    QueueBudgetExceeded,
    DispatchSuspended,
    StorageBusy,
    Unavailable,
    TooLarge,
    Internal,
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("storage operation failed")
    }
}

impl std::error::Error for StoreError {}

#[derive(Clone)]
pub struct Store {
    pub(crate) db: Arc<Database>,
    pub(crate) vault: Arc<Vault>,
}

#[derive(Clone)]
pub struct Principal {
    pub id: String,
    pub kind: IdentityKind,
    pub roles: Vec<Role>,
}

impl Principal {
    pub fn has(&self, role: Role) -> bool {
        self.roles.contains(&role)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PgEndpoint {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
}

impl PgEndpoint {
    pub fn valid(&self) -> bool {
        fn field(value: &str) -> bool {
            !value.is_empty()
                && value.len() <= 255
                && value.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_' | b':')
                })
        }
        field(&self.host) && field(&self.database) && field(&self.username) && self.port != 0
    }

    pub fn is_loopback(&self) -> bool {
        matches!(self.host.as_str(), "localhost" | "127.0.0.1" | "::1")
    }
}

#[derive(Clone, Serialize)]
pub struct ConnectionRecord {
    pub id: String,
    pub name: String,
    pub kind: &'static str,
    pub endpoint: serde_json::Value,
    pub revoked: bool,
    pub test_target: bool,
    pub restricted: bool,
    pub tags: Vec<String>,
}

type ConnectionRow = (String, String, String, Option<String>, bool, bool, String);

#[derive(Serialize)]
pub struct IdentityRecord {
    pub id: String,
    pub kind: IdentityKind,
    pub display_name: String,
    pub roles: Vec<Role>,
}

pub struct IssuedToken {
    pub id: String,
    pub identity_id: String,
    pub value: String,
}

impl Store {
    pub fn new(db: Arc<Database>, vault: Arc<Vault>) -> Self {
        Self { db, vault }
    }

    pub fn bootstrap_admin(&self) -> Result<IssuedToken, StoreError> {
        let mut connection = self.db.connect().map_err(internal)?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let count: i64 = tx.query_row("SELECT count(*) FROM identity_roles ir JOIN identities i ON i.id = ir.identity_id WHERE ir.role = 'administer' AND i.revoked_at IS NULL", [], |row| row.get(0)).map_err(internal)?;
        if count != 0 {
            return Err(StoreError::Conflict);
        }
        let identity_id = Uuid::new_v4().to_string();
        tx.execute("INSERT INTO identities(id, kind, display_name) VALUES (?1, 'operator', 'Bootstrap administrator')", [&identity_id]).map_err(internal)?;
        tx.execute(
            "INSERT INTO identity_roles(identity_id, role) VALUES (?1, 'administer')",
            [&identity_id],
        )
        .map_err(internal)?;
        let token = insert_token(&tx, &identity_id)?;
        tx.commit().map_err(internal)?;
        Ok(token)
    }

    pub fn has_admin(&self) -> Result<bool, StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let count: i64 = connection.query_row("SELECT count(*) FROM identity_roles ir JOIN identities i ON i.id = ir.identity_id WHERE ir.role = 'administer' AND i.revoked_at IS NULL", [], |row| row.get(0)).map_err(internal)?;
        Ok(count > 0)
    }

    pub fn authenticate(&self, token: &str) -> Result<Option<Principal>, StoreError> {
        if token.len() != 64 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Ok(None);
        }
        let hash = Sha256::digest(token.as_bytes());
        let connection = self.db.connect().map_err(internal)?;
        let identity: Option<(String, String)> = connection.query_row(
            "SELECT i.id, i.kind FROM auth_tokens t JOIN identities i ON i.id = t.identity_id WHERE t.token_hash = ?1 AND t.revoked_at IS NULL AND t.expires_at > CURRENT_TIMESTAMP AND i.revoked_at IS NULL",
            [hash.as_slice()], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional().map_err(internal)?;
        let Some((id, kind)) = identity else {
            return Ok(None);
        };
        let kind = match kind.as_str() {
            "agent" => IdentityKind::Agent,
            "operator" => IdentityKind::Operator,
            _ => return Err(StoreError::Internal),
        };
        let mut stmt = connection
            .prepare("SELECT role FROM identity_roles WHERE identity_id = ?1")
            .map_err(internal)?;
        let roles = stmt
            .query_map([&id], |row| row.get::<_, String>(0))
            .map_err(internal)?
            .map(|value| parse_role(&value.map_err(internal)?))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(Principal { id, kind, roles }))
    }

    /// Active agent identities (one per MCP client), newest first.
    pub fn agents(&self, actor: &Principal) -> Result<Vec<IdentityRecord>, StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let connection = self.db.connect().map_err(internal)?;
        let mut stmt = connection
            .prepare("SELECT id, display_name FROM identities WHERE kind = 'agent' AND revoked_at IS NULL ORDER BY rowid DESC LIMIT 200")
            .map_err(internal)?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?;
        Ok(rows
            .into_iter()
            .map(|(id, display_name)| IdentityRecord {
                id,
                kind: IdentityKind::Agent,
                display_name,
                roles: vec![Role::Execute],
            })
            .collect())
    }

    pub fn create_identity(
        &self,
        kind: IdentityKind,
        display_name: String,
        roles: Vec<Role>,
    ) -> Result<IdentityRecord, StoreError> {
        if display_name.trim().is_empty()
            || display_name.len() > 100
            || roles.is_empty()
            || (kind == IdentityKind::Agent && roles.iter().any(|role| *role != Role::Execute))
        {
            return Err(StoreError::Invalid);
        }
        let id = Uuid::new_v4().to_string();
        let mut connection = self.db.connect().map_err(internal)?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        tx.execute(
            "INSERT INTO identities(id, kind, display_name) VALUES (?1, ?2, ?3)",
            params![id, kind_name(kind), display_name],
        )
        .map_err(internal)?;
        for role in &roles {
            tx.execute(
                "INSERT OR IGNORE INTO identity_roles(identity_id, role) VALUES (?1, ?2)",
                params![id, role_name(*role)],
            )
            .map_err(internal)?;
        }
        tx.commit().map_err(internal)?;
        Ok(IdentityRecord {
            id,
            kind,
            display_name,
            roles,
        })
    }

    pub fn issue_token(&self, identity_id: &str) -> Result<IssuedToken, StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let active: Option<String> = connection
            .query_row(
                "SELECT id FROM identities WHERE id = ?1 AND revoked_at IS NULL",
                [identity_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?;
        if active.is_none() {
            return Err(StoreError::NotFound);
        }
        insert_token(&connection, identity_id)
    }

    pub fn revoke_token(&self, token_id: &str) -> Result<(), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let changed = connection.execute("UPDATE auth_tokens SET revoked_at = CURRENT_TIMESTAMP WHERE id = ?1 AND revoked_at IS NULL", [token_id]).map_err(internal)?;
        if changed == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    pub fn revoke_identity(&self, identity_id: &str) -> Result<(), StoreError> {
        let mut connection = self.db.connect().map_err(internal)?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let is_admin: i64 = tx.query_row("SELECT count(*) FROM identity_roles WHERE identity_id = ?1 AND role = 'administer'", [identity_id], |row| row.get(0)).map_err(internal)?;
        if is_admin != 0 {
            let active_admins: i64 = tx.query_row("SELECT count(*) FROM identity_roles ir JOIN identities i ON i.id = ir.identity_id WHERE ir.role = 'administer' AND i.revoked_at IS NULL", [], |row| row.get(0)).map_err(internal)?;
            if active_admins <= 1 {
                return Err(StoreError::Conflict);
            }
        }
        let changed = tx.execute("UPDATE identities SET revoked_at = CURRENT_TIMESTAMP WHERE id = ?1 AND revoked_at IS NULL", [identity_id]).map_err(internal)?;
        if changed == 0 {
            return Err(StoreError::NotFound);
        }
        tx.execute("UPDATE auth_tokens SET revoked_at = CURRENT_TIMESTAMP WHERE identity_id = ?1 AND revoked_at IS NULL", [identity_id]).map_err(internal)?;
        tx.execute("UPDATE sessions SET revoked_at = CURRENT_TIMESTAMP WHERE agent_id = ?1 AND revoked_at IS NULL", [identity_id]).map_err(internal)?;
        tx.commit().map_err(internal)?;
        Ok(())
    }

    pub fn create_session(&self, agent: &Principal) -> Result<String, StoreError> {
        if agent.kind != IdentityKind::Agent || !agent.has(Role::Execute) {
            return Err(StoreError::Forbidden);
        }
        let id = Uuid::new_v4().to_string();
        let connection = self.db.connect().map_err(internal)?;
        connection.execute("INSERT INTO sessions(id, agent_id, expires_at) VALUES (?1, ?2, datetime('now', '+24 hours'))", params![id, agent.id]).map_err(internal)?;
        Ok(id)
    }

    pub fn revoke_session(&self, actor: &Principal, session_id: &str) -> Result<(), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let changed = if actor.has(Role::Administer) {
            connection.execute("UPDATE sessions SET revoked_at = CURRENT_TIMESTAMP WHERE id = ?1 AND revoked_at IS NULL", [session_id])
        } else {
            connection.execute("UPDATE sessions SET revoked_at = CURRENT_TIMESTAMP WHERE id = ?1 AND agent_id = ?2 AND revoked_at IS NULL", params![session_id, actor.id])
        }.map_err(internal)?;
        if changed == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    pub fn session_active(&self, actor: &Principal, session_id: &str) -> Result<bool, StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let active: Option<String> = connection.query_row("SELECT id FROM sessions WHERE id = ?1 AND agent_id = ?2 AND revoked_at IS NULL AND expires_at > CURRENT_TIMESTAMP", params![session_id, actor.id], |row| row.get(0)).optional().map_err(internal)?;
        Ok(active.is_some())
    }

    pub fn create_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: PgEndpoint,
        password: String,
    ) -> Result<ConnectionRecord, StoreError> {
        self.create_connection_with_mode(owner, name, endpoint, password, false)
    }

    pub fn create_test_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: PgEndpoint,
        password: String,
    ) -> Result<ConnectionRecord, StoreError> {
        self.create_connection_with_mode(owner, name, endpoint, password, true)
    }

    fn create_connection_with_mode(
        &self,
        owner: &Principal,
        name: String,
        endpoint: PgEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !owner.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        if name.trim().is_empty()
            || name.len() > 100
            || !endpoint.valid()
            || password.is_empty()
            || password.len() > 4096
        {
            return Err(StoreError::Invalid);
        }
        let password = Zeroizing::new(password);
        let id = Uuid::new_v4().to_string();
        let secret_id = Uuid::new_v4().to_string();
        let encrypted = self
            .vault
            .encrypt(&secret_id, password.as_bytes())
            .map_err(|_| StoreError::Unavailable)?;
        let endpoint_json = serde_json::to_string(&endpoint).map_err(internal)?;
        let mut connection = self.db.connect().map_err(internal)?;
        let tx = connection.transaction().map_err(internal)?;
        tx.execute(
            "INSERT INTO secret_refs(id, encrypted_value, key_version) VALUES (?1, ?2, ?3)",
            params![secret_id, encrypted, KEY_VERSION],
        )
        .map_err(internal)?;
        tx.execute("INSERT INTO connections(id, owner_identity_id, kind, endpoint, scope_json, secret_ref_id, name, test_target) VALUES (?1, ?2, 'postgres', ?3, '{}', ?4, ?5, ?6)", params![id, owner.id, endpoint_json, secret_id, name, test_target]).map_err(internal)?;
        tx.execute("INSERT INTO policies(id, version, connection_id, rules_json) VALUES (?1, 1, ?2, '{\"rules\":[]}')", params![format!("default:{id}"), id]).map_err(internal)?;
        record_connection_event(&tx, &owner.id, &id, "connection_created")?;
        tx.commit().map_err(internal)?;
        Ok(ConnectionRecord {
            id,
            name,
            kind: "postgres",
            endpoint: serde_json::to_value(endpoint).map_err(internal)?,
            revoked: false,
            test_target,
            restricted: false,
            tags: Vec::new(),
        })
    }

    pub fn create_http_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: HttpEndpoint,
        bearer: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            "http",
            serde_json::to_value(endpoint).map_err(internal)?,
            bearer,
            test_target,
        )
    }

    pub fn create_sql_server_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: SqlServerEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            "sql_server",
            serde_json::to_value(endpoint).map_err(internal)?,
            password,
            test_target,
        )
    }

    pub fn create_mysql_connection(
        &self,
        owner: &Principal,
        name: String,
        kind: &'static str,
        endpoint: MySqlEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !matches!(kind, "mysql" | "mariadb") || !endpoint.valid() {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            kind,
            serde_json::to_value(endpoint).map_err(internal)?,
            password,
            test_target,
        )
    }

    pub fn create_oracle_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: OracleEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            "oracle",
            serde_json::to_value(endpoint).map_err(internal)?,
            password,
            test_target,
        )
    }

    pub fn create_cassandra_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: CassandraEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() || (endpoint.username.is_some() && password.is_empty()) {
            return Err(StoreError::Invalid);
        }
        let secret = if endpoint.username.is_some() {
            password
        } else {
            "cassandra-local".into()
        };
        self.create_secret_connection(
            owner,
            name,
            "cassandra",
            serde_json::to_value(endpoint).map_err(internal)?,
            secret,
            test_target,
        )
    }

    pub fn create_dynamodb_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: DynamoEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() || password.is_empty() || password.len() > 4096 {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            "dynamodb",
            serde_json::to_value(endpoint).map_err(internal)?,
            password,
            test_target,
        )
    }

    pub fn create_graphql_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: GraphQlEndpoint,
        bearer: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() || (endpoint.bearer && (bearer.is_empty() || bearer.len() > 4096)) {
            return Err(StoreError::Invalid);
        }
        let secret = if endpoint.bearer {
            bearer
        } else {
            "graphql-local".into()
        };
        self.create_secret_connection(
            owner,
            name,
            "graphql",
            serde_json::to_value(endpoint).map_err(internal)?,
            secret,
            test_target,
        )
    }

    pub fn create_soap_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: SoapEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid()
            || (endpoint.username.is_some() && (password.is_empty() || password.len() > 4096))
        {
            return Err(StoreError::Invalid);
        }
        let secret = if endpoint.username.is_some() {
            password
        } else {
            "soap-local".into()
        };
        self.create_secret_connection(
            owner,
            name,
            "soap",
            serde_json::to_value(endpoint).map_err(internal)?,
            secret,
            test_target,
        )
    }

    pub fn create_grpc_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: GrpcEndpoint,
        bearer: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() || (endpoint.bearer && (bearer.is_empty() || bearer.len() > 4096)) {
            return Err(StoreError::Invalid);
        }
        let secret = if endpoint.bearer {
            bearer
        } else {
            "grpc-local".into()
        };
        self.create_secret_connection(
            owner,
            name,
            "grpc",
            serde_json::to_value(endpoint).map_err(internal)?,
            secret,
            test_target,
        )
    }

    pub fn create_s3_connection(
        &self,
        owner: &Principal,
        name: String,
        kind: &str,
        endpoint: S3Endpoint,
        secret: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        let kind = match kind {
            "s3" => "s3",
            "minio" => "minio",
            _ => return Err(StoreError::Invalid),
        };
        if !endpoint.valid() {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            kind,
            serde_json::to_value(endpoint).map_err(internal)?,
            secret,
            test_target,
        )
    }

    pub fn create_sftp_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: SftpEndpoint,
        private_key: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() || private_key.is_empty() || private_key.len() > 4096 {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            "sftp",
            serde_json::to_value(endpoint).map_err(internal)?,
            private_key,
            test_target,
        )
    }

    pub fn create_sqs_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: SqsEndpoint,
        secret: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            "sqs",
            serde_json::to_value(endpoint).map_err(internal)?,
            secret,
            test_target,
        )
    }

    pub fn create_rabbitmq_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: RabbitEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            "rabbitmq",
            serde_json::to_value(endpoint).map_err(internal)?,
            password,
            test_target,
        )
    }

    pub fn create_kafka_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: KafkaEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() || !password.is_empty() {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            "kafka",
            serde_json::to_value(endpoint).map_err(internal)?,
            "kafka-local-unauthenticated".into(),
            test_target,
        )
    }

    pub fn create_sqlite_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: SqliteEndpoint,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        let root =
            std::env::var("SENTRY_SQLITE_ALLOWED_ROOT").map_err(|_| StoreError::Unavailable)?;
        validate_sqlite_path(&endpoint, std::path::Path::new(&root), self.db.path())
            .map_err(|_| StoreError::Invalid)?;
        self.create_secret_connection(
            owner,
            name,
            "sqlite",
            serde_json::to_value(endpoint).map_err(internal)?,
            "sqlite-readonly".into(),
            test_target,
        )
    }

    pub fn create_mongo_connection(
        &self,
        owner: &Principal,
        name: String,
        endpoint: MongoEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() {
            return Err(StoreError::Invalid);
        }
        self.create_secret_connection(
            owner,
            name,
            "mongo",
            serde_json::to_value(endpoint).map_err(internal)?,
            password,
            test_target,
        )
    }

    pub fn create_key_value_connection(
        &self,
        owner: &Principal,
        name: String,
        kind: &'static str,
        endpoint: KeyValueEndpoint,
        secret: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !endpoint.valid() || !matches!(kind, "redis" | "memcached") {
            return Err(StoreError::Invalid);
        }
        let secret = if kind == "memcached" {
            "memcached-unauthenticated".into()
        } else {
            secret
        };
        self.create_secret_connection(
            owner,
            name,
            kind,
            serde_json::to_value(endpoint).map_err(internal)?,
            secret,
            test_target,
        )
    }

    pub fn create_search_connection(
        &self,
        owner: &Principal,
        name: String,
        kind: &str,
        endpoint: ElasticsearchEndpoint,
        password: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        let kind = match kind {
            "elasticsearch" => "elasticsearch",
            "opensearch" => "opensearch",
            _ => return Err(StoreError::Invalid),
        };
        if !endpoint.valid() || (endpoint.username.is_some() && password.is_empty()) {
            return Err(StoreError::Invalid);
        }
        let secret = if endpoint.username.is_some() {
            password
        } else {
            format!("{kind}-local")
        };
        self.create_secret_connection(
            owner,
            name,
            kind,
            serde_json::to_value(endpoint).map_err(internal)?,
            secret,
            test_target,
        )
    }

    fn create_secret_connection(
        &self,
        owner: &Principal,
        name: String,
        kind: &'static str,
        endpoint: serde_json::Value,
        secret: String,
        test_target: bool,
    ) -> Result<ConnectionRecord, StoreError> {
        if !owner.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        if name.trim().is_empty() || name.len() > 100 || secret.is_empty() || secret.len() > 4096 {
            return Err(StoreError::Invalid);
        }
        let secret = Zeroizing::new(secret);
        let id = Uuid::new_v4().to_string();
        let secret_id = Uuid::new_v4().to_string();
        let encrypted = self
            .vault
            .encrypt(&secret_id, secret.as_bytes())
            .map_err(|_| StoreError::Unavailable)?;
        let endpoint_json = serde_json::to_string(&endpoint).map_err(internal)?;
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db.transaction().map_err(internal)?;
        tx.execute(
            "INSERT INTO secret_refs(id,encrypted_value,key_version) VALUES (?1,?2,?3)",
            params![secret_id, encrypted, KEY_VERSION],
        )
        .map_err(internal)?;
        tx.execute("INSERT INTO connections(id,owner_identity_id,kind,endpoint,scope_json,secret_ref_id,name,test_target) VALUES (?1,?2,?3,?4,'{}',?5,?6,?7)",params![id,owner.id,kind,endpoint_json,secret_id,name,test_target]).map_err(internal)?;
        tx.execute("INSERT INTO policies(id,version,connection_id,rules_json) VALUES (?1,1,?2,'{\"rules\":[]}')",params![format!("default:{id}"),id]).map_err(internal)?;
        record_connection_event(&tx, &owner.id, &id, "connection_created")?;
        tx.commit().map_err(internal)?;
        Ok(ConnectionRecord {
            id,
            name,
            kind,
            endpoint,
            revoked: false,
            test_target,
            restricted: false,
            tags: Vec::new(),
        })
    }

    pub fn connection(&self, actor: &Principal, id: &str) -> Result<ConnectionRecord, StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<ConnectionRow> = connection
            .query_row(
                "SELECT name, kind, endpoint, revoked_at, test_target, restricted, tags_json FROM connections WHERE id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?)),
            )
            .optional()
            .map_err(internal)?;
        let Some((name, kind, endpoint, revoked_at, test_target, restricted, tags_json)) = row
        else {
            return Err(StoreError::NotFound);
        };
        if revoked_at.is_some()
            || !self.authorized(actor, id, Role::Execute)?
                && !self.authorized(actor, id, Role::Approve)?
        {
            return Err(StoreError::NotFound);
        }
        let endpoint = match kind.as_str() {
            "postgres" => {
                let parsed: PgEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "http" => {
                let parsed: HttpEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "sql_server" => {
                let parsed: SqlServerEndpoint =
                    serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "mysql" | "mariadb" => {
                let parsed: MySqlEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "oracle" => {
                let parsed: OracleEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "cassandra" => {
                let parsed: CassandraEndpoint =
                    serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "dynamodb" => {
                let parsed: DynamoEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "graphql" => {
                let parsed: GraphQlEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "soap" => {
                let parsed: SoapEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "grpc" => {
                let parsed: GrpcEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "s3" | "minio" => {
                let parsed: S3Endpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "sftp" => {
                let parsed: SftpEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "sqs" => {
                let parsed: SqsEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "rabbitmq" => {
                let parsed: RabbitEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "kafka" => {
                let parsed: KafkaEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "sqlite" => {
                let parsed: SqliteEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                let root = std::env::var("SENTRY_SQLITE_ALLOWED_ROOT")
                    .map_err(|_| StoreError::Unavailable)?;
                validate_sqlite_path(&parsed, std::path::Path::new(&root), self.db.path())
                    .map_err(|_| StoreError::Unavailable)?;
                serde_json::to_value(parsed).map_err(internal)?
            }
            "mongo" => {
                let parsed: MongoEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "redis" | "memcached" => {
                let parsed: KeyValueEndpoint = serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            "elasticsearch" | "opensearch" => {
                let parsed: ElasticsearchEndpoint =
                    serde_json::from_str(&endpoint).map_err(internal)?;
                if !parsed.valid() {
                    return Err(StoreError::Unavailable);
                }
                serde_json::to_value(parsed).map_err(internal)?
            }
            _ => return Err(StoreError::Unavailable),
        };
        Ok(ConnectionRecord {
            id: id.to_owned(),
            name,
            kind: match kind.as_str() {
                "postgres" => "postgres",
                "http" => "http",
                "sql_server" => "sql_server",
                "mysql" => "mysql",
                "mariadb" => "mariadb",
                "oracle" => "oracle",
                "cassandra" => "cassandra",
                "dynamodb" => "dynamodb",
                "graphql" => "graphql",
                "soap" => "soap",
                "grpc" => "grpc",
                "s3" => "s3",
                "minio" => "minio",
                "sftp" => "sftp",
                "sqs" => "sqs",
                "rabbitmq" => "rabbitmq",
                "kafka" => "kafka",
                "sqlite" => "sqlite",
                "mongo" => "mongo",
                "redis" => "redis",
                "memcached" => "memcached",
                "elasticsearch" => "elasticsearch",
                "opensearch" => "opensearch",
                _ => unreachable!(),
            },
            endpoint,
            revoked: false,
            test_target,
            restricted,
            tags: serde_json::from_str(&tags_json).map_err(internal)?,
        })
    }

    pub fn authorized(
        &self,
        actor: &Principal,
        connection_id: &str,
        role: Role,
    ) -> Result<bool, StoreError> {
        if actor.has(Role::Administer) {
            return Ok(true);
        }
        if !actor.has(role) {
            return Ok(false);
        }
        let connection = self.db.connect().map_err(internal)?;
        let count: i64 = connection.query_row("SELECT count(*) FROM connections c WHERE c.id = ?1 AND c.revoked_at IS NULL AND ((c.restricted = 0 AND c.test_target = 0) OR EXISTS(SELECT 1 FROM connection_grants g WHERE g.connection_id = c.id AND g.identity_id = ?2 AND g.role = ?3))", params![connection_id, actor.id, role_name(role)], |row| row.get(0)).map_err(internal)?;
        Ok(count > 0)
    }

    pub fn grant(
        &self,
        actor: &Principal,
        connection_id: &str,
        identity_id: &str,
        role: Role,
    ) -> Result<(), StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let mut connection = self.db.connect().map_err(internal)?;
        // Reads precede the write: a deferred transaction cannot upgrade after a concurrent
        // commit (SQLITE_BUSY_SNAPSHOT, no busy wait), so take the write lock up front.
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let exists: i64 = tx
            .query_row(
                "SELECT count(*) FROM connections WHERE id = ?1 AND revoked_at IS NULL",
                [connection_id],
                |row| row.get(0),
            )
            .map_err(internal)?;
        if exists == 0 {
            return Err(StoreError::NotFound);
        }
        if role == Role::Execute {
            let test_target: bool = tx
                .query_row(
                    "SELECT test_target FROM connections WHERE id=?1",
                    [connection_id],
                    |row| row.get(0),
                )
                .map_err(internal)?;
            if test_target {
                return Err(StoreError::Invalid);
            }
        }
        let has_role: i64 = tx.query_row("SELECT count(*) FROM identity_roles ir JOIN identities i ON i.id = ir.identity_id WHERE ir.identity_id = ?1 AND ir.role = ?2 AND i.revoked_at IS NULL", params![identity_id, role_name(role)], |row| row.get(0)).map_err(internal)?;
        if has_role == 0 {
            return Err(StoreError::Invalid);
        }
        let changed = tx.execute("INSERT OR IGNORE INTO connection_grants(connection_id, identity_id, role) VALUES (?1, ?2, ?3)", params![connection_id, identity_id, role_name(role)]).map_err(internal)?;
        if changed != 0 {
            record_connection_event(&tx, &actor.id, connection_id, "connection_granted")?;
        }
        tx.commit().map_err(internal)?;
        Ok(())
    }

    pub fn rotate_connection(
        &self,
        actor: &Principal,
        id: &str,
        password: String,
    ) -> Result<(), StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        if password.is_empty() || password.len() > 4096 {
            return Err(StoreError::Invalid);
        }
        let password = Zeroizing::new(password);
        let mut connection = self.db.connect().map_err(internal)?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let old_ref: Option<String> = tx
            .query_row(
                "SELECT secret_ref_id FROM connections WHERE id = ?1 AND revoked_at IS NULL",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?;
        let Some(old_ref) = old_ref else {
            return Err(StoreError::NotFound);
        };
        let new_ref = Uuid::new_v4().to_string();
        let encrypted = self
            .vault
            .encrypt(&new_ref, password.as_bytes())
            .map_err(|_| StoreError::Unavailable)?;
        tx.execute(
            "INSERT INTO secret_refs(id, encrypted_value, key_version) VALUES (?1, ?2, ?3)",
            params![new_ref, encrypted, KEY_VERSION],
        )
        .map_err(internal)?;
        tx.execute(
            "UPDATE connections SET secret_ref_id = ?1 WHERE id = ?2",
            params![new_ref, id],
        )
        .map_err(internal)?;
        tx.execute(
            "UPDATE secret_refs SET revoked_at = CURRENT_TIMESTAMP WHERE id = ?1",
            [old_ref],
        )
        .map_err(internal)?;
        record_connection_event(&tx, &actor.id, id, "connection_rotated")?;
        tx.commit().map_err(internal)?;
        Ok(())
    }

    pub fn revoke_connection(&self, actor: &Principal, id: &str) -> Result<(), StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let mut connection = self.db.connect().map_err(internal)?;
        // Reads precede the write: a deferred transaction cannot upgrade after a concurrent
        // commit (SQLITE_BUSY_SNAPSHOT, no busy wait), so take the write lock up front.
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let secret: Option<String> = tx
            .query_row(
                "SELECT secret_ref_id FROM connections WHERE id = ?1 AND revoked_at IS NULL",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?;
        let Some(secret) = secret else {
            return Err(StoreError::NotFound);
        };
        tx.execute(
            "UPDATE connections SET revoked_at = CURRENT_TIMESTAMP WHERE id = ?1",
            [id],
        )
        .map_err(internal)?;
        tx.execute(
            "UPDATE secret_refs SET revoked_at = CURRENT_TIMESTAMP WHERE id = ?1",
            [secret],
        )
        .map_err(internal)?;
        tx.execute("UPDATE secret_refs SET revoked_at = CURRENT_TIMESTAMP WHERE revoked_at IS NULL AND id IN (SELECT secret_ref_id FROM connection_variables WHERE connection_id = ?1)", [id]).map_err(internal)?;
        record_connection_event(&tx, &actor.id, id, "connection_revoked")?;
        tx.commit().map_err(internal)?;
        Ok(())
    }

    pub fn test_material(&self, id: &str) -> Result<(PgEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint, s.id, s.encrypted_value, s.key_version FROM connections c JOIN secret_refs s ON s.id = c.secret_ref_id WHERE c.id = ?1 AND c.kind='postgres' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: PgEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let password =
            String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(password)))
    }

    pub fn http_material(&self, id: &str) -> Result<(HttpEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='http' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: HttpEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let bearer = String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(bearer)))
    }

    pub fn sql_server_material(
        &self,
        id: &str,
    ) -> Result<(SqlServerEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='sql_server' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: SqlServerEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let password =
            String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(password)))
    }

    pub fn mysql_material(
        &self,
        id: &str,
    ) -> Result<(MySqlEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind IN ('mysql','mariadb') AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: MySqlEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let password =
            String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(password)))
    }

    pub fn oracle_material(
        &self,
        id: &str,
    ) -> Result<(OracleEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='oracle' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: OracleEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let password =
            String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(password)))
    }

    pub fn cassandra_material(
        &self,
        id: &str,
    ) -> Result<(CassandraEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='cassandra' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: CassandraEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let password =
            String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(password)))
    }

    pub fn dynamodb_material(
        &self,
        id: &str,
    ) -> Result<(DynamoEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='dynamodb' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: DynamoEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let password =
            String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(password)))
    }

    pub fn s3_material(&self, id: &str) -> Result<(S3Endpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind IN ('s3','minio') AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: S3Endpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let secret = String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(secret)))
    }

    pub fn sftp_material(&self, id: &str) -> Result<(SftpEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='sftp' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: SftpEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let secret = String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(secret)))
    }

    pub fn sqs_material(&self, id: &str) -> Result<(SqsEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='sqs' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: SqsEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let secret = String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(secret)))
    }

    pub fn rabbitmq_material(
        &self,
        id: &str,
    ) -> Result<(RabbitEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='rabbitmq' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: RabbitEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let password =
            String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(password)))
    }

    pub fn kafka_material(&self, id: &str) -> Result<KafkaEndpoint, StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let endpoint_json: Option<String> = connection.query_row("SELECT c.endpoint FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='kafka' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| row.get(0)).optional().map_err(internal)?;
        let endpoint: KafkaEndpoint =
            serde_json::from_str(&endpoint_json.ok_or(StoreError::NotFound)?).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        Ok(endpoint)
    }

    pub fn graphql_material(
        &self,
        id: &str,
    ) -> Result<(GraphQlEndpoint, Zeroizing<String>), StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Vec<u8>, i64)> = connection.query_row("SELECT c.endpoint,s.id,s.encrypted_value,s.key_version FROM connections c JOIN secret_refs s ON s.id=c.secret_ref_id WHERE c.id=?1 AND c.kind='graphql' AND c.revoked_at IS NULL AND s.revoked_at IS NULL", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(internal)?;
        let Some((endpoint_json, secret_id, encrypted, key_version)) = row else {
            return Err(StoreError::NotFound);
        };
        if key_version != KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let endpoint: GraphQlEndpoint = serde_json::from_str(&endpoint_json).map_err(internal)?;
        if !endpoint.valid() {
            return Err(StoreError::Unavailable);
        }
        let cleartext = self
            .vault
            .decrypt(&secret_id, &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        let bearer = String::from_utf8(cleartext.to_vec()).map_err(|_| StoreError::Unavailable)?;
        Ok((endpoint, Zeroizing::new(bearer)))
    }

    pub fn history(
        &self,
        actor: &Principal,
        connection_id: &str,
    ) -> Result<Vec<HistoryRecord>, StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        if actor.has(Role::Administer) {
            let allowed: i64 = connection.query_row("SELECT count(*) FROM connections c JOIN identities i ON i.id=?1 JOIN identity_roles r ON r.identity_id=i.id AND r.role='administer' WHERE c.id=?2 AND i.revoked_at IS NULL", params![actor.id, connection_id], |row| row.get(0)).map_err(internal)?;
            if allowed == 0 {
                return Err(StoreError::NotFound);
            }
        } else {
            self.connection(actor, connection_id)?;
        }
        let mut stmt = connection.prepare("SELECT a.id, a.kind, a.occurred_at, a.correlation_id, a.actor_id, a.policy_version, a.decision, a.duration_ms, a.volume_bytes, a.outcome, r.operation_id, r.revision FROM audit_events a LEFT JOIN requests r ON r.correlation_id = a.correlation_id WHERE a.connection_id = ?1 ORDER BY a.occurred_at DESC LIMIT 100").map_err(internal)?;
        let rows = stmt
            .query_map([connection_id], |row| {
                Ok(HistoryRecord {
                    id: row.get(0)?,
                    kind: row.get(1)?,
                    occurred_at: row.get(2)?,
                    correlation_id: row.get(3)?,
                    actor_id: row.get(4)?,
                    policy_version: row.get(5)?,
                    decision: row.get(6)?,
                    duration_ms: row.get(7)?,
                    volume_bytes: row.get(8)?,
                    outcome: row.get(9)?,
                    operation_id: row.get(10)?,
                    revision: row.get(11)?,
                })
            })
            .map_err(internal)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(internal)
    }

    pub fn result_metadata(
        &self,
        actor: &Principal,
        id: &str,
    ) -> Result<ResultMetadata, StoreError> {
        let connection = self.db.connect().map_err(internal)?;
        let row: Option<(String, String, Option<String>)> = connection
            .query_row(
                "SELECT connection_id, summary_json, request_id FROM result_metadata WHERE id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(internal)?;
        let Some((connection_id, summary_json, request_id)) = row else {
            return Err(StoreError::NotFound);
        };
        if let Some(request_id) = request_id {
            self.result_access(actor, &request_id)?;
        } else {
            self.connection(actor, &connection_id)?;
        }
        Ok(ResultMetadata {
            id: id.to_owned(),
            connection_id,
            summary: serde_json::from_str(&summary_json).map_err(internal)?,
        })
    }
}

#[derive(Serialize)]
pub struct HistoryRecord {
    pub id: String,
    pub kind: String,
    pub occurred_at: String,
    pub correlation_id: String,
    pub actor_id: Option<String>,
    pub policy_version: Option<i64>,
    pub decision: Option<String>,
    pub duration_ms: Option<i64>,
    pub volume_bytes: i64,
    pub outcome: Option<String>,
    pub operation_id: Option<String>,
    pub revision: Option<i64>,
}

#[derive(Serialize)]
pub struct ResultMetadata {
    pub id: String,
    pub connection_id: String,
    pub summary: serde_json::Value,
}

fn insert_token(
    connection: &rusqlite::Connection,
    identity_id: &str,
) -> Result<IssuedToken, StoreError> {
    insert_token_for(connection, identity_id, "+90 days")
}

/// Issue a token for `identity_id` that expires after `lifetime` (an SQLite modifier).
pub(crate) fn insert_token_for(
    connection: &rusqlite::Connection,
    identity_id: &str,
    lifetime: &str,
) -> Result<IssuedToken, StoreError> {
    let id = Uuid::new_v4().to_string();
    let value = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let hash = Sha256::digest(value.as_bytes());
    connection.execute("INSERT INTO auth_tokens(id, identity_id, token_hash, expires_at) VALUES (?1, ?2, ?3, datetime('now', ?4))", params![id, identity_id, hash.as_slice(), lifetime]).map_err(internal)?;
    Ok(IssuedToken {
        id,
        identity_id: identity_id.to_owned(),
        value,
    })
}

fn kind_name(kind: IdentityKind) -> &'static str {
    match kind {
        IdentityKind::Agent => "agent",
        IdentityKind::Operator => "operator",
    }
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::Execute => "execute",
        Role::Approve => "approve",
        Role::Administer => "administer",
    }
}

fn parse_role(value: &str) -> Result<Role, StoreError> {
    match value {
        "execute" => Ok(Role::Execute),
        "approve" => Ok(Role::Approve),
        "administer" => Ok(Role::Administer),
        _ => Err(StoreError::Internal),
    }
}

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}

fn record_connection_event(
    connection: &rusqlite::Connection,
    actor_id: &str,
    connection_id: &str,
    kind: &str,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO audit_events(id, correlation_id, actor_id, kind, details_json, connection_id) VALUES (?1, ?2, ?3, ?4, '{}', ?5)",
        params![Uuid::new_v4().to_string(), Uuid::new_v4().to_string(), actor_id, kind, connection_id],
    ).map_err(internal)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scopes_history_results_and_revocations() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::initialize(root.path().join("data")).unwrap());
        let vault = Arc::new(Vault::from_key([19; 32]));
        vault.verify_or_initialize(&db).unwrap();
        let store = Store::new(db.clone(), vault);
        let admin_token = store.bootstrap_admin().unwrap();
        let admin = store.authenticate(&admin_token.value).unwrap().unwrap();
        let agent_a = store
            .create_identity(IdentityKind::Agent, "Agent A".into(), vec![Role::Execute])
            .unwrap();
        let agent_b = store
            .create_identity(IdentityKind::Agent, "Agent B".into(), vec![Role::Execute])
            .unwrap();
        let token_a = store.issue_token(&agent_a.id).unwrap();
        let token_b = store.issue_token(&agent_b.id).unwrap();
        let a = store.authenticate(&token_a.value).unwrap().unwrap();
        let b = store.authenticate(&token_b.value).unwrap().unwrap();
        let secret = "sentry-synthetic-secret-01";
        let endpoint = PgEndpoint {
            host: "127.0.0.1".into(),
            port: 5432,
            database: "test".into(),
            username: "test".into(),
        };
        let connection = store
            .create_connection(&admin, "A's database".into(), endpoint, secret.into())
            .unwrap();
        store
            .grant(&admin, &connection.id, &agent_a.id, Role::Execute)
            .unwrap();
        // Open connections need only the role; grants isolate restricted ones.
        assert!(store.connection(&b, &connection.id).is_ok());
        store
            .connection_settings(&admin, &connection.id, None, Some(true))
            .unwrap();
        let result_id = Uuid::new_v4().to_string();
        {
            let sql = db.connect().unwrap();
            sql.execute("INSERT INTO result_metadata(id, connection_id, summary_json) VALUES (?1, ?2, '{}')", params![result_id, connection.id]).unwrap();
        }
        assert!(store.connection(&a, &connection.id).is_ok());
        assert_eq!(store.history(&a, &connection.id).unwrap().len(), 3);
        assert_eq!(store.result_metadata(&a, &result_id).unwrap().id, result_id);
        assert!(matches!(
            store.connection(&b, &connection.id),
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store.history(&b, &connection.id),
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store.result_metadata(&b, &result_id),
            Err(StoreError::NotFound)
        ));

        let session = store.create_session(&a).unwrap();
        assert!(store.session_active(&a, &session).unwrap());
        assert!(!store.session_active(&b, &session).unwrap());
        store.revoke_session(&a, &session).unwrap();
        assert!(!store.session_active(&a, &session).unwrap());
        store.revoke_token(&token_a.id).unwrap();
        assert!(store.authenticate(&token_a.value).unwrap().is_none());
        store.revoke_identity(&agent_b.id).unwrap();
        assert!(store.authenticate(&token_b.value).unwrap().is_none());
        assert!(matches!(
            store.revoke_identity(&admin.id),
            Err(StoreError::Conflict)
        ));

        let backup = root.path().join("backup.db");
        db.connect()
            .unwrap()
            .execute("VACUUM INTO ?1", [backup.to_str().unwrap()])
            .unwrap();
        for path in [db.path(), backup.as_path()] {
            let bytes = std::fs::read(path).unwrap();
            assert!(!bytes
                .windows(secret.len())
                .any(|window| window == secret.as_bytes()));
        }
        let (_, material) = store.test_material(&connection.id).unwrap();
        assert_eq!(material.as_str(), secret);
        store
            .rotate_connection(&admin, &connection.id, "rotated-secret".into())
            .unwrap();
        let (_, rotated) = store.test_material(&connection.id).unwrap();
        assert_eq!(rotated.as_str(), "rotated-secret");
        store.revoke_connection(&admin, &connection.id).unwrap();
        assert!(store
            .history(&admin, &connection.id)
            .unwrap()
            .iter()
            .any(|event| event.kind == "connection_revoked"));
        assert!(matches!(
            store.test_material(&connection.id),
            Err(StoreError::NotFound)
        ));
    }
}

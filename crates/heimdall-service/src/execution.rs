use crate::{
    operations::{require_scope, snapshot_valid, OperationTemplate, ReadTemplate},
    store::{PgEndpoint, Principal, Store, StoreError},
};
use heimdall_connectors::cassandra::{CassandraEndpoint, CassandraTemplate};
use heimdall_connectors::dynamodb::{DynamoEndpoint, DynamoTemplate};
use heimdall_connectors::elasticsearch::{ElasticsearchEndpoint, ElasticsearchTemplate};
use heimdall_connectors::graphql::{GraphQlEndpoint, GraphQlTemplate};
use heimdall_connectors::grpc::{GrpcEndpoint, GrpcTemplate};
use heimdall_connectors::http::{HttpEffect, HttpEndpoint, HttpTemplate};
use heimdall_connectors::kafka::{KafkaEndpoint, KafkaTemplate};
use heimdall_connectors::key_value::{KeyValueEndpoint, KeyValueTemplate, Protocol};
use heimdall_connectors::mongo::{MongoEndpoint, MongoTemplate};
use heimdall_connectors::mysql::{MySqlEndpoint, MySqlTemplate};
use heimdall_connectors::oracle::{OracleEndpoint, OracleTemplate};
use heimdall_connectors::rabbitmq::{RabbitEndpoint, RabbitTemplate};
use heimdall_connectors::s3::{S3Endpoint, S3Template};
use heimdall_connectors::sftp::{SftpEndpoint, SftpTemplate};
use heimdall_connectors::soap::{SoapEndpoint, SoapTemplate};
use heimdall_connectors::sql_server::{SqlServerEndpoint, SqlServerTemplate};
use heimdall_connectors::sqlite::{
    validate_path as validate_sqlite_path, SqliteEndpoint, SqliteTemplate,
};
use heimdall_connectors::sqs::{SqsEndpoint, SqsTemplate};
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::transform::{Transform, TRANSFORM_VERSION};
use heimdall_domain::{ReadOutcome, Role};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::time::{sleep, Duration};
use uuid::Uuid;
use zeroize::Zeroizing;

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}
fn epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
fn epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub struct ReservedJob {
    pub request_id: String,
    pub correlation_id: Uuid,
    pub attempt_id: Uuid,
    pub target: JobTarget,
    pub password: Zeroizing<String>,
    pub idempotency_key: String,
    pub result_policy: ResultPolicy,
    pub parameters: Value,
    pub deadline_epoch: i64,
}

pub enum JobTarget {
    Postgres {
        endpoint: PgEndpoint,
        template: ReadTemplate,
    },
    Http {
        endpoint: HttpEndpoint,
        template: HttpTemplate,
    },
    SqlServer {
        endpoint: SqlServerEndpoint,
        template: SqlServerTemplate,
    },
    MySql {
        endpoint: MySqlEndpoint,
        template: MySqlTemplate,
    },
    Oracle {
        endpoint: OracleEndpoint,
        template: OracleTemplate,
    },
    Cassandra {
        endpoint: CassandraEndpoint,
        template: CassandraTemplate,
    },
    DynamoDb {
        endpoint: DynamoEndpoint,
        template: DynamoTemplate,
    },
    GraphQl {
        endpoint: GraphQlEndpoint,
        template: GraphQlTemplate,
    },
    Soap {
        endpoint: SoapEndpoint,
        template: SoapTemplate,
    },
    Grpc {
        endpoint: GrpcEndpoint,
        template: GrpcTemplate,
    },
    S3 {
        endpoint: S3Endpoint,
        template: S3Template,
    },
    Sftp {
        endpoint: SftpEndpoint,
        template: SftpTemplate,
    },
    Sqs {
        endpoint: SqsEndpoint,
        template: SqsTemplate,
    },
    RabbitMq {
        endpoint: RabbitEndpoint,
        template: RabbitTemplate,
    },
    Kafka {
        endpoint: KafkaEndpoint,
        template: KafkaTemplate,
    },
    Sqlite {
        endpoint: SqliteEndpoint,
        template: SqliteTemplate,
        allowed_root: PathBuf,
        protected_db: PathBuf,
    },
    Mongo {
        endpoint: MongoEndpoint,
        template: MongoTemplate,
    },
    KeyValue {
        protocol: Protocol,
        endpoint: KeyValueEndpoint,
        template: KeyValueTemplate,
    },
    Elasticsearch {
        endpoint: ElasticsearchEndpoint,
        template: ElasticsearchTemplate,
    },
    /// A free-form command; the worker checks the endpoint for its kind.
    Command {
        kind: String,
        endpoint: Value,
        sqlite_root: Option<(PathBuf, PathBuf)>,
        /// gRPC: the message descriptors, in base64.
        schema: Option<String>,
    },
}

type JobMaterialRow = (
    String,
    String,
    String,
    Vec<u8>,
    i64,
    String,
    Vec<u8>,
    i64,
    String,
    String,
    String,
);

#[derive(Serialize)]
pub struct ResultData {
    pub id: String,
    pub rows: Vec<Value>,
    pub row_count: usize,
}

#[derive(Serialize)]
pub struct ResultBatch {
    pub sequence: i64,
    pub rows: Vec<Value>,
}

pub struct ResultStreamInfo {
    pub batch_count: i64,
    pub row_count: i64,
}

#[derive(Serialize)]
pub struct ProgressEvent {
    pub sequence: i64,
    pub id: String,
    pub kind: String,
    pub occurred_at: String,
    pub outcome: Option<String>,
}

fn audit(
    tx: &rusqlite::Connection,
    request_id: &str,
    kind: &str,
    outcome: &str,
) -> Result<(), StoreError> {
    tx.execute("INSERT INTO audit_events(id,correlation_id,kind,details_json,connection_id,outcome) SELECT ?1,correlation_id,?2,'{}',connection_id,?3 FROM requests WHERE id=?4",params![Uuid::new_v4().to_string(),kind,outcome,request_id]).map_err(internal)?;
    Ok(())
}

fn audit_execution(
    tx: &rusqlite::Connection,
    attempt: Uuid,
    kind: &str,
    outcome: &str,
    bytes: i64,
) -> Result<(), StoreError> {
    tx.execute("INSERT INTO audit_events(id,correlation_id,kind,details_json,connection_id,outcome,volume_bytes,duration_ms) SELECT ?1,r.correlation_id,?2,'{}',r.connection_id,?3,?4,CAST((julianday('now')-julianday(a.started_at))*86400000 AS INTEGER) FROM attempts a JOIN jobs j ON j.id=a.job_id JOIN requests r ON r.id=j.request_id WHERE a.id=?5",params![Uuid::new_v4().to_string(),kind,outcome,bytes,attempt.to_string()]).map_err(internal)?;
    Ok(())
}

impl Store {
    pub(crate) fn result_access(
        &self,
        actor: &Principal,
        id: &str,
    ) -> Result<crate::operations::RequestRecord, StoreError> {
        let request = self.request(actor, id)?;
        let db = self.db.connect().map_err(internal)?;
        let current: i64 = db.query_row("SELECT count(*) FROM decisions d JOIN policies p ON p.id=d.policy_id AND p.version=d.policy_version WHERE d.request_id=?1 AND d.policy_version=(SELECT max(version) FROM policies WHERE id=d.policy_id)",[id],|r|r.get(0)).map_err(internal)?;
        if current != 1 {
            return Err(StoreError::NotFound);
        }
        Ok(request)
    }
    /// Claim and validate inside one short SQLite transaction. No PostgreSQL I/O occurs here.
    pub fn reserve_job(&self, worker_id: &str) -> Result<Option<ReservedJob>, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let write_wait = Instant::now();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteWriteWait,
            write_wait.elapsed(),
        );
        let suspended: bool = tx
            .query_row(
                "SELECT suspended FROM dispatch_control WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(internal)?;
        if suspended {
            return Ok(None);
        }
        let candidate: Option<(String, String, String, i64)> = tx.query_row("SELECT j.id,j.request_id,r.connection_id,CAST((julianday('now')-julianday(r.created_at))*86400000 AS INTEGER) FROM jobs j JOIN requests r ON r.id=j.request_id JOIN sessions s ON s.id=r.session_id WHERE j.state='ready' AND j.available_at<=CURRENT_TIMESTAMP AND NOT EXISTS(SELECT 1 FROM connection_breakers b WHERE b.connection_id=r.connection_id AND (b.open_until_epoch>CAST(strftime('%s','now') AS INTEGER) OR b.probe_inflight=1)) AND (SELECT count(*) FROM jobs active JOIN requests other ON other.id=active.request_id WHERE active.state='leased' AND other.connection_id=r.connection_id)<1 AND (SELECT count(*) FROM jobs active JOIN requests other ON other.id=active.request_id WHERE active.state='leased' AND other.session_id=r.session_id)<1 AND (SELECT count(*) FROM jobs active JOIN requests other ON other.id=active.request_id JOIN sessions owner ON owner.id=other.session_id WHERE active.state='leased' AND owner.agent_id=s.agent_id)<2 ORDER BY j.available_at,j.id LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(internal)?;
        let Some((job_id, request_id, connection_id, queue_wait_ms)) = candidate else {
            return Ok(None);
        };
        if !snapshot_valid(&tx, &self.vault, &request_id)? {
            tx.execute("UPDATE jobs SET state='failed',final_reason='authorization_changed' WHERE id=?1 AND state='ready'",[&job_id]).map_err(internal)?;
            tx.execute(
                "UPDATE requests SET state='failed' WHERE id=?1 AND state='queued'",
                [&request_id],
            )
            .map_err(internal)?;
            audit(&tx, &request_id, "job_rejected", "authorization_changed")?;
            tx.commit().map_err(internal)?;
            return Ok(None);
        }
        let (correlation, endpoint_json, secret_id, encrypted_secret, key_version, definition, encrypted_payload, deadline, policy_json, kind, idempotency_key): JobMaterialRow = tx.query_row(
            "SELECT r.correlation_id,c.endpoint,s.id,s.encrypted_value,s.key_version,rev.definition_json,r.protected_payload,r.deadline_epoch,p.rules_json,c.kind,r.idempotency_key FROM requests r JOIN connections c ON c.id=r.connection_id JOIN secret_refs s ON s.id=c.secret_ref_id AND s.revoked_at IS NULL JOIN operation_revisions rev ON rev.operation_id=r.operation_id AND rev.revision=r.revision JOIN decisions d ON d.request_id=r.id JOIN policies p ON p.id=d.policy_id AND p.version=d.policy_version WHERE r.id=?1",[&request_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?,r.get(9)?,r.get(10)?))).map_err(internal)?;
        if key_version != crate::vault::KEY_VERSION {
            return Err(StoreError::Unavailable);
        }
        let definition_value: Value = serde_json::from_str(&definition).map_err(internal)?;
        let template = OperationTemplate::parse(&kind, &definition_value)?;
        let target = match template {
            OperationTemplate::Postgres(template) => JobTarget::Postgres {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Http(template) => JobTarget::Http {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::SqlServer(template) => JobTarget::SqlServer {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::MySql(template) => JobTarget::MySql {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Oracle(template) => JobTarget::Oracle {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Cassandra(template) => JobTarget::Cassandra {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::DynamoDb(template) => JobTarget::DynamoDb {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::GraphQl(template) => JobTarget::GraphQl {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Soap(template) => JobTarget::Soap {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Grpc(template) => JobTarget::Grpc {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::S3(template) | OperationTemplate::Minio(template) => JobTarget::S3 {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Sftp(template) => JobTarget::Sftp {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Sqs(template) => JobTarget::Sqs {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::RabbitMq(template) => JobTarget::RabbitMq {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Kafka(template) => JobTarget::Kafka {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Sqlite(template) => JobTarget::Sqlite {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
                allowed_root: std::env::var("HEIMDALL_SQLITE_ALLOWED_ROOT")
                    .map(PathBuf::from)
                    .map_err(|_| StoreError::Unavailable)?,
                protected_db: self.db.path().to_path_buf(),
            },
            OperationTemplate::Mongo(template) => JobTarget::Mongo {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Redis(template) | OperationTemplate::Memcached(template) => {
                JobTarget::KeyValue {
                    protocol: if kind == "redis" {
                        Protocol::Redis
                    } else {
                        Protocol::Memcached
                    },
                    endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                    template,
                }
            }
            OperationTemplate::Elasticsearch(template)
            | OperationTemplate::OpenSearch(template) => JobTarget::Elasticsearch {
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
                template,
            },
            OperationTemplate::Command(kind) => JobTarget::Command {
                schema: if kind == "grpc" {
                    tx.query_row(
                        "SELECT c.message_schema FROM connections c JOIN requests r ON r.connection_id=c.id WHERE r.id=?1",
                        [&request_id],
                        |row| row.get(0),
                    )
                    .map_err(internal)?
                } else {
                    None
                },
                sqlite_root: std::env::var("HEIMDALL_SQLITE_ALLOWED_ROOT")
                    .ok()
                    .filter(|_| kind == "sqlite")
                    .map(|root| (PathBuf::from(root), self.db.path().to_path_buf())),
                kind,
                endpoint: serde_json::from_str(&endpoint_json).map_err(internal)?,
            },
        };
        let allowed_target = match &target {
            JobTarget::Postgres { endpoint, .. } => endpoint.valid(),
            JobTarget::Http { endpoint, .. } => endpoint.valid(),
            JobTarget::SqlServer { endpoint, .. } => endpoint.valid(),
            JobTarget::MySql { endpoint, .. } => endpoint.valid(),
            JobTarget::Oracle { endpoint, .. } => endpoint.valid(),
            JobTarget::Cassandra { endpoint, .. } => endpoint.valid(),
            JobTarget::DynamoDb { endpoint, .. } => endpoint.valid(),
            JobTarget::GraphQl { endpoint, .. } => endpoint.valid(),
            JobTarget::Soap { endpoint, .. } => endpoint.valid(),
            JobTarget::Grpc { endpoint, .. } => endpoint.valid(),
            JobTarget::S3 { endpoint, .. } => endpoint.valid(),
            JobTarget::Sftp { endpoint, .. } => endpoint.valid(),
            JobTarget::Sqs { endpoint, .. } => endpoint.valid(),
            JobTarget::RabbitMq { endpoint, .. } => endpoint.valid(),
            JobTarget::Kafka { endpoint, .. } => endpoint.valid(),
            JobTarget::Sqlite {
                endpoint,
                allowed_root,
                protected_db,
                ..
            } => validate_sqlite_path(endpoint, allowed_root, protected_db).is_ok(),
            JobTarget::Mongo { endpoint, .. } => endpoint.valid(),
            JobTarget::KeyValue { endpoint, .. } => endpoint.valid(),
            JobTarget::Elasticsearch { endpoint, .. } => endpoint.valid(),
            JobTarget::Command { .. } => true,
        };
        if !allowed_target {
            tx.execute(
                "UPDATE jobs SET state='failed',final_reason='unsupported_endpoint' WHERE id=?1",
                [&job_id],
            )
            .map_err(internal)?;
            tx.execute(
                "UPDATE requests SET state='failed' WHERE id=?1",
                [&request_id],
            )
            .map_err(internal)?;
            audit(&tx, &request_id, "job_rejected", "unsupported_endpoint")?;
            tx.commit().map_err(internal)?;
            return Ok(None);
        }
        let password = self
            .vault
            .decrypt(&secret_id, &encrypted_secret)
            .map_err(|_| StoreError::Unavailable)?;
        let password = Zeroizing::new(
            String::from_utf8(password.to_vec()).map_err(|_| StoreError::Unavailable)?,
        );
        let parameters = self
            .vault
            .decrypt(&request_id, &encrypted_payload)
            .map_err(|_| StoreError::Unavailable)?;
        let parameters: Value = serde_json::from_slice(&parameters).map_err(internal)?;
        let parameters = crate::variables::resolve(&tx, &self.vault, &connection_id, &parameters)?;
        let policy: crate::policy::PolicySet =
            serde_json::from_str(&policy_json).map_err(internal)?;
        if !policy.valid() {
            return Err(StoreError::Unavailable);
        }
        let attempt_id = Uuid::new_v4();
        let until = epoch() + 30;
        let changed = tx.execute("UPDATE jobs SET state='leased',attempt_id=?1,lease_until=datetime('now','+30 seconds') WHERE id=?2 AND state='ready'",params![attempt_id.to_string(),job_id]).map_err(internal)?;
        if changed != 1 {
            return Err(StoreError::Conflict);
        }
        tx.execute(
            "INSERT INTO attempts(id,job_id,worker_id,lease_until_epoch) VALUES (?1,?2,?3,?4)",
            params![attempt_id.to_string(), job_id, worker_id, until],
        )
        .map_err(internal)?;
        tx.execute(
            "UPDATE requests SET state='executing' WHERE id=?1 AND state='queued'",
            [&request_id],
        )
        .map_err(internal)?;
        tx.execute("UPDATE connection_breakers SET probe_inflight=1 WHERE connection_id=?1 AND consecutive_failures>=3 AND open_until_epoch<=CAST(strftime('%s','now') AS INTEGER)",[&connection_id]).map_err(internal)?;
        audit(&tx, &request_id, "job_reserved", "reserved")?;
        let commit_started = Instant::now();
        tx.commit().map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteCommit,
            commit_started.elapsed(),
        );
        crate::metrics::observe(
            crate::metrics::Metric::QueueWait,
            Duration::from_millis(queue_wait_ms.max(0) as u64),
        );
        Ok(Some(ReservedJob {
            request_id,
            correlation_id: Uuid::parse_str(&correlation).map_err(internal)?,
            attempt_id,
            target,
            password,
            idempotency_key,
            result_policy: policy.result,
            parameters,
            deadline_epoch: deadline,
        }))
    }

    pub fn mark_dispatched(&self, id: &str, attempt: Uuid) -> Result<bool, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let write_wait = Instant::now();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteWriteWait,
            write_wait.elapsed(),
        );
        if !snapshot_valid(&tx, &self.vault, id)? {
            return Ok(false);
        }
        let changed = tx.execute("UPDATE attempts SET dispatched_at=CURRENT_TIMESTAMP,dispatched_ms=?3 WHERE id=?1 AND finished_at IS NULL AND dispatched_at IS NULL AND EXISTS(SELECT 1 FROM jobs WHERE attempt_id=?1 AND state='leased' AND request_id=?2 AND cancel_requested_at IS NULL) AND EXISTS(SELECT 1 FROM dispatch_control WHERE id=1 AND suspended=0)",params![attempt.to_string(),id,epoch_ms()]).map_err(internal)?;
        if changed == 1 {
            audit(&tx, id, "job_dispatched", "dispatched")?;
        }
        let commit_started = Instant::now();
        tx.commit().map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteCommit,
            commit_started.elapsed(),
        );
        Ok(changed == 1)
    }

    pub fn renew_lease(&self, id: &str, attempt: Uuid) -> Result<bool, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let write_wait = Instant::now();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteWriteWait,
            write_wait.elapsed(),
        );
        let changed = tx.execute("UPDATE jobs SET lease_until=datetime('now','+30 seconds') WHERE request_id=?1 AND attempt_id=?2 AND state='leased' AND lease_until>CURRENT_TIMESTAMP",params![id,attempt.to_string()]).map_err(internal)?;
        if changed == 1 {
            tx.execute(
                "UPDATE attempts SET lease_until_epoch=?1 WHERE id=?2",
                params![epoch() + 30, attempt.to_string()],
            )
            .map_err(internal)?;
        }
        let commit_started = Instant::now();
        tx.commit().map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteCommit,
            commit_started.elapsed(),
        );
        Ok(changed == 1)
    }

    pub fn cancellation_pending(&self, id: &str, attempt: Uuid) -> Result<bool, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let pending: i64 = db.query_row("SELECT count(*) FROM jobs WHERE request_id=?1 AND attempt_id=?2 AND state='leased' AND cancel_requested_at IS NOT NULL",params![id,attempt.to_string()],|r|r.get(0)).map_err(internal)?;
        Ok(pending > 0)
    }

    pub fn cancel_request(&self, actor: &Principal, id: &str) -> Result<(), StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let write_wait = Instant::now();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteWriteWait,
            write_wait.elapsed(),
        );
        let owner: Option<(String,String,String)> = tx.query_row("SELECT s.agent_id,r.connection_id,r.state FROM requests r JOIN sessions s ON s.id=r.session_id WHERE r.id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(internal)?;
        let Some((agent, connection, state)) = owner else {
            return Err(StoreError::NotFound);
        };
        require_scope(
            &tx,
            actor,
            &connection,
            if actor.id == agent {
                Role::Execute
            } else {
                Role::Approve
            },
        )?;
        if !matches!(state.as_str(), "queued" | "executing") {
            return Err(StoreError::Conflict);
        }
        let changed = tx.execute("UPDATE jobs SET cancel_requested_at=CURRENT_TIMESTAMP WHERE request_id=?1 AND state IN ('ready','leased') AND cancel_requested_at IS NULL",[id]).map_err(internal)?;
        if changed != 1 {
            return Err(StoreError::Conflict);
        }
        audit(&tx, id, "cancellation_requested", "requested")?;
        if state == "queued" {
            tx.execute("UPDATE jobs SET state='cancelled',final_reason='cancelled_before_dispatch' WHERE request_id=?1 AND state='ready'",[id]).map_err(internal)?;
            tx.execute(
                "UPDATE requests SET state='cancelled_confirmed' WHERE id=?1",
                [id],
            )
            .map_err(internal)?;
            audit(&tx, id, "cancelled_confirmed", "not_dispatched")?;
        }
        let commit_started = Instant::now();
        tx.commit().map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteCommit,
            commit_started.elapsed(),
        );
        Ok(())
    }

    /// Persist only inspected rows. Each transaction is short, so a slow SQLite writer
    /// naturally backs up the worker pipe and then the PostgreSQL row stream.
    pub fn append_safe_batch(
        &self,
        id: &str,
        attempt: Uuid,
        sequence: u32,
        rows: Vec<Value>,
    ) -> Result<bool, StoreError> {
        if rows.is_empty() || sequence == 0 {
            return Err(StoreError::Invalid);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let write_wait = Instant::now();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteWriteWait,
            write_wait.elapsed(),
        );
        let current: Option<(String,String,String)> = tx.query_row(
            "SELECT rev.definition_json,p.rules_json,c.kind FROM jobs j JOIN requests r ON r.id=j.request_id JOIN connections c ON c.id=r.connection_id JOIN operation_revisions rev ON rev.operation_id=r.operation_id AND rev.revision=r.revision JOIN decisions d ON d.request_id=r.id JOIN policies p ON p.id=d.policy_id AND p.version=d.policy_version WHERE j.request_id=?1 AND j.attempt_id=?2 AND j.state='leased' AND j.lease_until>CURRENT_TIMESTAMP",
            params![id,attempt.to_string()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))
        ).optional().map_err(internal)?;
        let Some((definition, policy_json, kind)) = current else {
            return Ok(false);
        };
        let value: Value = serde_json::from_str(&definition).map_err(internal)?;
        let template = OperationTemplate::parse(&kind, &value)?;
        let free = matches!(template, OperationTemplate::Command(_));
        let (columns, aliases, limit) = match template {
            // The operator approved this exact command; its rows are kept as they came.
            OperationTemplate::Command(_) => (
                Vec::new(),
                BTreeMap::new(),
                heimdall_connectors::command::MAX_ROWS,
            ),
            OperationTemplate::Postgres(template) => {
                (template.columns, template.aliases, template.limit as usize)
            }
            OperationTemplate::Http(template) => (template.response_fields, BTreeMap::new(), 1),
            OperationTemplate::SqlServer(template) => (
                template.column_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::MySql(template) => (
                template.column_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::Oracle(template) => (
                template.column_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::Cassandra(template) => (
                template.column_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::DynamoDb(template) => (
                template.column_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::GraphQl(template) => (
                template.field_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::Soap(template) => (
                template.field_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::Grpc(template) => (
                template.field_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::S3(template) | OperationTemplate::Minio(template) => {
                (template.field_names(), BTreeMap::new(), 1)
            }
            OperationTemplate::Sftp(template) => (template.field_names(), BTreeMap::new(), 1),
            OperationTemplate::Sqs(template) => (template.field_names(), BTreeMap::new(), 1),
            OperationTemplate::RabbitMq(template) => (template.field_names(), BTreeMap::new(), 1),
            OperationTemplate::Kafka(template) => (template.field_names(), BTreeMap::new(), 1),
            OperationTemplate::Sqlite(template) => (
                template.column_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::Mongo(template) => (
                template.column_names(),
                BTreeMap::new(),
                template.limit as usize,
            ),
            OperationTemplate::Redis(template) | OperationTemplate::Memcached(template) => (
                vec!["key".into(), "value".into()],
                BTreeMap::new(),
                template.max_keys as usize,
            ),
            OperationTemplate::Elasticsearch(template)
            | OperationTemplate::OpenSearch(template) => (
                template.field_names(),
                BTreeMap::new(),
                template.row_limit(),
            ),
        };
        let policy: crate::policy::PolicySet =
            serde_json::from_str(&policy_json).map_err(internal)?;
        let inspect_started = Instant::now();
        if !policy.valid()
            || (!free
                && rows
                    .iter()
                    .any(|row| !policy.result.validate_safe(row, &columns, &aliases)))
        {
            return Err(StoreError::Invalid);
        }
        crate::metrics::observe(
            crate::metrics::Metric::Inspection,
            inspect_started.elapsed(),
        );
        let serialization_started = Instant::now();
        let payload = serde_json::to_vec(&rows).map_err(internal)?;
        crate::metrics::observe(
            crate::metrics::Metric::Serialization,
            serialization_started.elapsed(),
        );
        if payload.len() > MAX_BATCH_BYTES || rows.len() > limit {
            return Err(StoreError::Invalid);
        }
        let (last, count, bytes): (i64,i64,i64) = tx.query_row(
            "SELECT safe_batches,safe_rows,safe_bytes FROM attempts WHERE id=?1 AND finished_at IS NULL",
            [attempt.to_string()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))
        ).map_err(internal)?;
        if sequence as i64 != last + 1
            || count + rows.len() as i64 > limit as i64
            || bytes + payload.len() as i64 > MAX_RESULT_BYTES as i64
        {
            return Err(StoreError::Invalid);
        }
        let encrypted = self
            .vault
            .encrypt(&format!("{id}:{attempt}:{sequence}"), &payload)
            .map_err(|_| StoreError::Unavailable)?;
        tx.execute("INSERT INTO result_batches(result_id,attempt_id,sequence,encrypted_rows,row_count,byte_count) VALUES (?1,?2,?3,?4,?5,?6)",
            params![id,attempt.to_string(),sequence,encrypted,rows.len() as i64,payload.len() as i64]).map_err(internal)?;
        tx.execute(
            "UPDATE attempts SET safe_batches=?1,safe_rows=?2,safe_bytes=?3 WHERE id=?4",
            params![
                sequence as i64,
                count + rows.len() as i64,
                bytes + payload.len() as i64,
                attempt.to_string()
            ],
        )
        .map_err(internal)?;
        let commit_started = Instant::now();
        tx.commit().map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteCommit,
            commit_started.elapsed(),
        );
        Ok(true)
    }

    pub fn finish_attempt(
        &self,
        id: &str,
        attempt: Uuid,
        outcome: ReadOutcome,
        reported_rows: u64,
    ) -> Result<bool, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let write_wait = Instant::now();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteWriteWait,
            write_wait.elapsed(),
        );
        let current: Option<(String,String,String)> = tx.query_row("SELECT j.id,r.connection_id,c.kind FROM jobs j JOIN requests r ON r.id=j.request_id JOIN connections c ON c.id=r.connection_id WHERE j.request_id=?1 AND j.attempt_id=?2 AND j.state='leased' AND j.lease_until>CURRENT_TIMESTAMP",params![id,attempt.to_string()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(internal)?;
        let Some((job_id, connection_id, connector_kind)) = current else {
            return Ok(false);
        };
        let (last_batch, safe_rows, safe_bytes): (i64, i64, i64) = tx
            .query_row(
                "SELECT safe_batches,safe_rows,safe_bytes FROM attempts WHERE id=?1",
                [attempt.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(internal)?;
        let outcome = if outcome == ReadOutcome::Completed && reported_rows != safe_rows as u64 {
            ReadOutcome::Failed
        } else {
            outcome
        };
        let (state, kind) = match outcome {
            ReadOutcome::Completed => ("completed", "completed"),
            ReadOutcome::CancelledConfirmed => ("cancelled_confirmed", "cancelled_confirmed"),
            ReadOutcome::CancelledLocal => ("failed", "cancelled_local"),
            ReadOutcome::OutcomeUnknown => ("outcome_unknown", "outcome_unknown"),
            ReadOutcome::ConfirmedWithoutResult => ("failed", "effect_confirmed_result_rejected"),
            ReadOutcome::Failed => ("failed", "failed"),
        };
        // The answers of a batch are kept however it ends: they say what already happened.
        let sent = crate::batch::outcome(&tx, &self.vault, id, true)?;
        let byte_count = if outcome == ReadOutcome::Completed {
            safe_bytes
        } else {
            0
        };
        if outcome == ReadOutcome::Completed {
            let definition: String = tx.query_row("SELECT rev.definition_json FROM requests r JOIN operation_revisions rev ON rev.operation_id=r.operation_id AND rev.revision=r.revision WHERE r.id=?1",[id],|r|r.get(0)).map_err(internal)?;
            let value: Value = serde_json::from_str(&definition).map_err(internal)?;
            let (coverage, partial, transform, transform_version) = match OperationTemplate::parse(
                &connector_kind,
                &value,
            )? {
                OperationTemplate::Postgres(template) => {
                    let (coverage, partial) = match &template.transform {
                        Transform::Rows if safe_rows < template.limit as i64 => ("complete", false),
                        Transform::Rows => ("limited", true),
                        Transform::Count { .. } => {
                            let first: Option<Vec<u8>> = tx.query_row("SELECT encrypted_rows FROM result_batches WHERE result_id=?1 AND attempt_id=?2 AND sequence=1",params![id,attempt.to_string()],|r|r.get(0)).optional().map_err(internal)?;
                            let visible = if let Some(blob) = first {
                                let clear = self
                                    .vault
                                    .decrypt(&format!("{id}:{attempt}:1"), &blob)
                                    .map_err(|_| StoreError::Unavailable)?;
                                let data: Vec<Value> =
                                    serde_json::from_slice(&clear).map_err(internal)?;
                                data.first()
                                    .and_then(|row| row.get("count"))
                                    .and_then(Value::as_i64)
                                    .is_some()
                            } else {
                                false
                            };
                            if visible {
                                ("complete", false)
                            } else {
                                ("small_group_suppressed", true)
                            }
                        }
                        Transform::GroupCount { .. } => ("thresholded_groups", true),
                    };
                    (
                        coverage,
                        partial,
                        template.transform.kind(),
                        TRANSFORM_VERSION,
                    )
                }
                OperationTemplate::Http(_) => ("complete", false, "http_response", 1),
                OperationTemplate::SqlServer(template) => (
                    if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::MySql(template) => (
                    if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::Oracle(template) => (
                    if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::Cassandra(template) => (
                    if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::DynamoDb(template) => (
                    if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::GraphQl(template) => (
                    if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::Soap(template) => (
                    if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::Grpc(template) => (
                    if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::S3(_) | OperationTemplate::Minio(_) => {
                    ("complete", false, "objects", 1)
                }
                OperationTemplate::Sftp(_) => ("complete", false, "files", 1),
                OperationTemplate::Sqs(_) => ("complete", false, "messages", 1),
                OperationTemplate::RabbitMq(_) => ("complete", false, "messages", 1),
                OperationTemplate::Kafka(_) => ("complete", false, "messages", 1),
                OperationTemplate::Command(_) => ("complete", false, "command", 1),
                OperationTemplate::Sqlite(template) => (
                    if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::Mongo(template) => (
                    if template.count_by.is_some() {
                        "bounded_scan"
                    } else if safe_rows < template.limit as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    template.count_by.is_some() || safe_rows >= template.limit as i64,
                    "rows",
                    1,
                ),
                OperationTemplate::Redis(_) | OperationTemplate::Memcached(_) => {
                    ("complete", false, "key_values", 1)
                }
                OperationTemplate::Elasticsearch(template)
                | OperationTemplate::OpenSearch(template) => (
                    if template.terms.is_some() {
                        "terms_buckets"
                    } else if safe_rows < template.size as i64 {
                        "complete"
                    } else {
                        "limited"
                    },
                    template.terms.is_some() || safe_rows >= template.size as i64,
                    "rows",
                    1,
                ),
            };
            tx.execute("INSERT INTO result_metadata(id,connection_id,request_id,summary_json) VALUES (?1,?2,?1,?3)",params![id,connection_id,serde_json::json!({"row_count":safe_rows,"byte_count":safe_bytes,"batch_count":last_batch,"complete":true,"transform_version":transform_version,"transform":transform,"coverage":coverage,"partial":partial,"units":"rows","batch":sent}).to_string()]).map_err(internal)?;
        } else if let Some(sent) = &sent {
            tx.execute("INSERT INTO result_metadata(id,connection_id,request_id,summary_json) VALUES (?1,?2,?1,?3)",params![id,connection_id,serde_json::json!({"row_count":safe_rows,"byte_count":safe_bytes,"batch_count":last_batch,"complete":false,"batch":sent}).to_string()]).map_err(internal)?;
        } else if last_batch > 0 {
            audit(
                &tx,
                id,
                "result_incomplete",
                &format!("last_safe_batch:{last_batch}"),
            )?;
            tx.execute(
                "DELETE FROM result_batches WHERE result_id=?1 AND attempt_id=?2",
                params![id, attempt.to_string()],
            )
            .map_err(internal)?;
            tx.execute("INSERT INTO result_metadata(id,connection_id,request_id,summary_json) VALUES (?1,?2,?1,?3)",params![id,connection_id,serde_json::json!({"row_count":safe_rows,"byte_count":safe_bytes,"batch_count":last_batch,"complete":false,"last_safe_batch":last_batch}).to_string()]).map_err(internal)?;
        }
        tx.execute(
            "UPDATE jobs SET state=?1,lease_until=NULL,final_reason=?2 WHERE id=?3",
            params![state, kind, job_id],
        )
        .map_err(internal)?;
        tx.execute(
            "UPDATE attempts SET finished_at=CURRENT_TIMESTAMP,outcome=?1,failure=?3,duration_ms=max(0,?4-dispatched_ms) WHERE id=?2",
            params![kind, attempt.to_string(), failure_of(outcome), epoch_ms()],
        )
        .map_err(internal)?;
        tx.execute(
            "UPDATE requests SET state=?1 WHERE id=?2",
            params![state, id],
        )
        .map_err(internal)?;
        crate::control::record_breaker_outcome(
            &tx,
            &connection_id,
            match outcome {
                ReadOutcome::Completed => Some(true),
                ReadOutcome::Failed | ReadOutcome::OutcomeUnknown => Some(false),
                _ => None,
            },
        )?;
        audit_execution(&tx, attempt, kind, kind, byte_count)?;
        let commit_started = Instant::now();
        tx.commit().map_err(crate::metrics::sqlite_error)?;
        crate::metrics::observe(
            crate::metrics::Metric::SqliteCommit,
            commit_started.elapsed(),
        );
        Ok(true)
    }

    /// Closes a run whose worker is gone. `failure` says why, in words for the agent.
    pub fn mark_unknown(&self, id: &str, attempt: Uuid, failure: &str) -> Result<bool, StoreError> {
        self.mark_unknown_if(id, attempt, false, failure)
    }

    fn mark_unknown_if(
        &self,
        id: &str,
        attempt: Uuid,
        expired_only: bool,
        failure: &str,
    ) -> Result<bool, StoreError> {
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let changed = tx.execute("UPDATE jobs SET state='outcome_unknown',final_reason='worker_lost',lease_until=NULL WHERE request_id=?1 AND attempt_id=?2 AND state='leased' AND (?3=0 OR lease_until<=CURRENT_TIMESTAMP)",params![id,attempt.to_string(),expired_only as i64]).map_err(internal)?;
        if changed == 1 {
            let (connection_id, dispatched, cancellation_requested): (String,bool,bool) = tx.query_row("SELECT r.connection_id,a.dispatched_at IS NOT NULL,j.cancel_requested_at IS NOT NULL FROM requests r JOIN jobs j ON j.request_id=r.id JOIN attempts a ON a.id=?2 WHERE r.id=?1",params![id,attempt.to_string()],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?))).map_err(internal)?;
            if !dispatched && cancellation_requested {
                tx.execute("UPDATE jobs SET state='cancelled',final_reason='cancelled_before_dispatch' WHERE request_id=?1 AND attempt_id=?2",params![id,attempt.to_string()]).map_err(internal)?;
                tx.execute(
                    "UPDATE requests SET state='cancelled_confirmed' WHERE id=?1",
                    [id],
                )
                .map_err(internal)?;
                tx.execute("UPDATE attempts SET finished_at=CURRENT_TIMESTAMP,outcome='cancelled_confirmed' WHERE id=?1",[attempt.to_string()]).map_err(internal)?;
                crate::control::record_breaker_outcome(&tx, &connection_id, None)?;
                audit(&tx, id, "cancelled_confirmed", "not_dispatched")?;
                tx.commit().map_err(internal)?;
                return Ok(true);
            }
            let (last_batch, safe_rows, safe_bytes): (i64, i64, i64) = tx
                .query_row(
                    "SELECT safe_batches,safe_rows,safe_bytes FROM attempts WHERE id=?1",
                    [attempt.to_string()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(internal)?;
            if let Some(sent) = crate::batch::outcome(&tx, &self.vault, id, dispatched)? {
                tx.execute("INSERT INTO result_metadata(id,connection_id,request_id,summary_json) VALUES (?1,?2,?1,?3)",params![id,connection_id,serde_json::json!({"row_count":safe_rows,"byte_count":safe_bytes,"batch_count":last_batch,"complete":false,"batch":sent}).to_string()]).map_err(internal)?;
            } else if last_batch > 0 {
                audit(
                    &tx,
                    id,
                    "result_incomplete",
                    &format!("last_safe_batch:{last_batch}"),
                )?;
                tx.execute(
                    "DELETE FROM result_batches WHERE result_id=?1 AND attempt_id=?2",
                    params![id, attempt.to_string()],
                )
                .map_err(internal)?;
                tx.execute("INSERT INTO result_metadata(id,connection_id,request_id,summary_json) SELECT r.id,r.connection_id,r.id,?2 FROM requests r WHERE r.id=?1",params![id,serde_json::json!({"row_count":safe_rows,"byte_count":safe_bytes,"batch_count":last_batch,"complete":false,"last_safe_batch":last_batch}).to_string()]).map_err(internal)?;
            }
            tx.execute(
                "UPDATE requests SET state='outcome_unknown' WHERE id=?1",
                [id],
            )
            .map_err(internal)?;
            tx.execute("UPDATE attempts SET finished_at=CURRENT_TIMESTAMP,outcome='outcome_unknown',failure=?2,duration_ms=max(0,?3-dispatched_ms) WHERE id=?1",params![attempt.to_string(),failure,epoch_ms()]).map_err(internal)?;
            crate::control::record_breaker_outcome(
                &tx,
                &connection_id,
                if dispatched { Some(false) } else { None },
            )?;
            audit(&tx, id, "outcome_unknown", "worker_lost")?;
        }
        tx.commit().map_err(internal)?;
        Ok(changed == 1)
    }

    pub fn reconcile_expired(&self) -> Result<usize, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let mut stmt = db.prepare("SELECT request_id,attempt_id FROM jobs WHERE state='leased' AND lease_until<=CURRENT_TIMESTAMP").map_err(internal)?;
        let expired: Vec<(String, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(internal)?
            .collect::<Result<_, _>>()
            .map_err(internal)?;
        let mut count = 0;
        for (id, attempt) in expired {
            if self.mark_unknown_if(
                &id,
                Uuid::parse_str(&attempt).map_err(internal)?,
                true,
                WORKER_LOST,
            )? {
                count += 1;
            }
        }
        Ok(count)
    }

    /// A restored snapshot has no surviving workers. Mark every old lease
    /// uncertain before an operator can resume the suspended dispatcher.
    pub fn reconcile_restored_queue(&self) -> Result<(usize, i64, i64), StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let suspended: bool = db
            .query_row(
                "SELECT suspended FROM dispatch_control WHERE id=1",
                [],
                |r| r.get(0),
            )
            .map_err(internal)?;
        if !suspended {
            return Err(StoreError::Conflict);
        }
        let mut statement = db
            .prepare("SELECT request_id,attempt_id FROM jobs WHERE state='leased'")
            .map_err(internal)?;
        let leases: Vec<(String, String)> = statement
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(internal)?
            .collect::<Result<_, _>>()
            .map_err(internal)?;
        drop(statement);
        drop(db);
        let mut unknown = 0;
        for (request_id, attempt_id) in leases {
            if self.mark_unknown(
                &request_id,
                Uuid::parse_str(&attempt_id).map_err(internal)?,
                WORKER_LOST,
            )? {
                unknown += 1;
            }
        }
        let db = self.db.connect().map_err(internal)?;
        let ready: i64 = db
            .query_row("SELECT count(*) FROM jobs WHERE state='ready'", [], |r| {
                r.get(0)
            })
            .map_err(internal)?;
        let pending_unknown: i64 = db
            .query_row(
                "SELECT count(*) FROM jobs WHERE state='outcome_unknown'",
                [],
                |r| r.get(0),
            )
            .map_err(internal)?;
        Ok((unknown, ready, pending_unknown))
    }

    /// An administrator explicitly resolves an unknown outcome before any new attempt.
    pub fn reconcile_request(
        &self,
        actor: &Principal,
        id: &str,
        retry: bool,
    ) -> Result<(), StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let connection: String = tx
            .query_row(
                "SELECT connection_id FROM requests WHERE id=?1 AND state='outcome_unknown'",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?
            .ok_or(StoreError::Conflict)?;
        require_scope(&tx, actor, &connection, Role::Administer)?;
        if retry {
            let (kind, definition): (String, String) = tx.query_row("SELECT c.kind,rev.definition_json FROM requests r JOIN connections c ON c.id=r.connection_id JOIN operation_revisions rev ON rev.operation_id=r.operation_id AND rev.revision=r.revision WHERE r.id=?1", [id], |row| Ok((row.get(0)?,row.get(1)?))).map_err(internal)?;
            let value: Value = serde_json::from_str(&definition).map_err(internal)?;
            let uncertain_effect = match OperationTemplate::parse(&kind, &value)? {
                OperationTemplate::Http(template) => template.effect == HttpEffect::ExternalWrite,
                OperationTemplate::Soap(_) => true,
                OperationTemplate::Grpc(_) => true,
                _ => false,
            };
            // A batch would go out again from its first message.
            if uncertain_effect || crate::operations::is_batch_request(&tx, id)? {
                return Err(StoreError::Conflict);
            }
            tx.execute("DELETE FROM result_metadata WHERE request_id=?1 AND json_extract(summary_json,'$.complete')=0",[id]).map_err(internal)?;
            tx.execute("UPDATE jobs SET state='ready',available_at=CURRENT_TIMESTAMP,attempt_id=NULL,lease_until=NULL,cancel_requested_at=NULL,final_reason=NULL WHERE request_id=?1 AND state='outcome_unknown'",[id]).map_err(internal)?;
            tx.execute("UPDATE requests SET state='queued' WHERE id=?1", [id])
                .map_err(internal)?;
            audit(&tx, id, "outcome_reconciled", "retry_authorized")?;
        } else {
            tx.execute("UPDATE jobs SET state='failed',final_reason='reconciled_closed' WHERE request_id=?1 AND state='outcome_unknown'",[id]).map_err(internal)?;
            tx.execute("UPDATE requests SET state='failed' WHERE id=?1", [id])
                .map_err(internal)?;
            audit(&tx, id, "outcome_reconciled", "closed")?;
        }
        tx.commit().map_err(internal)?;
        Ok(())
    }

    pub fn result_data(&self, actor: &Principal, id: &str) -> Result<ResultData, StoreError> {
        let request = self.result_access(actor, id)?;
        if request.state != "completed" {
            return Err(StoreError::NotFound);
        }
        let db = self.db.connect().map_err(internal)?;
        let (safe_rows,safe_bytes): (i64,i64) = db.query_row("SELECT a.safe_rows,a.safe_bytes FROM jobs j JOIN attempts a ON a.id=j.attempt_id WHERE j.request_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(internal)?;
        if safe_rows > 1000 || safe_bytes > 1_048_576 {
            return Err(StoreError::TooLarge);
        }
        let attempt_id: String = db
            .query_row(
                "SELECT attempt_id FROM jobs WHERE request_id=?1",
                [id],
                |r| r.get(0),
            )
            .map_err(internal)?;
        let mut statement = db.prepare("SELECT sequence,encrypted_rows FROM result_batches WHERE result_id=?1 AND attempt_id=?2 ORDER BY sequence").map_err(internal)?;
        let batches: Vec<(i64, Vec<u8>)> = statement
            .query_map(params![id, attempt_id], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(internal)?
            .collect::<Result<_, _>>()
            .map_err(internal)?;
        let mut rows: Vec<Value> = Vec::new();
        for (sequence, encrypted) in batches {
            let clear = self
                .vault
                .decrypt(&format!("{id}:{attempt_id}:{sequence}"), &encrypted)
                .map_err(|_| StoreError::Unavailable)?;
            let mut batch: Vec<Value> = serde_json::from_slice(&clear).map_err(internal)?;
            rows.append(&mut batch);
        }
        let encrypted: Option<Vec<u8>> = db
            .query_row(
                "SELECT encrypted_rows FROM result_payloads WHERE result_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?;
        if let Some(encrypted) = encrypted {
            let clear = self
                .vault
                .decrypt(id, &encrypted)
                .map_err(|_| StoreError::Unavailable)?;
            let mut legacy: Vec<Value> = serde_json::from_slice(&clear).map_err(internal)?;
            rows.append(&mut legacy);
        }
        Ok(ResultData {
            id: id.into(),
            row_count: rows.len(),
            rows,
        })
    }

    pub fn result_stream_info(
        &self,
        actor: &Principal,
        id: &str,
    ) -> Result<ResultStreamInfo, StoreError> {
        let request = self.result_access(actor, id)?;
        if request.state != "completed" {
            return Err(StoreError::NotFound);
        }
        let db = self.db.connect().map_err(internal)?;
        let mut info: ResultStreamInfo = db.query_row("SELECT a.safe_batches,a.safe_rows FROM jobs j JOIN attempts a ON a.id=j.attempt_id WHERE j.request_id=?1",[id],|r|Ok(ResultStreamInfo{batch_count:r.get(0)?,row_count:r.get(1)?})).map_err(internal)?;
        if info.batch_count == 0 {
            let legacy: Option<i64> = db
                .query_row(
                    "SELECT row_count FROM result_payloads WHERE result_id=?1",
                    [id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(internal)?;
            if let Some(count) = legacy.filter(|count| *count > 0) {
                info.batch_count = 1;
                info.row_count = count;
            }
        }
        Ok(info)
    }

    pub fn result_batch(
        &self,
        actor: &Principal,
        id: &str,
        sequence: i64,
    ) -> Result<ResultBatch, StoreError> {
        if sequence < 1 {
            return Err(StoreError::Invalid);
        }
        let info = self.result_stream_info(actor, id)?;
        if sequence > info.batch_count {
            return Err(StoreError::NotFound);
        }
        let db = self.db.connect().map_err(internal)?;
        let batch: Option<(String,Vec<u8>,i64)> = db.query_row(
            "SELECT b.attempt_id,b.encrypted_rows,b.row_count FROM result_batches b JOIN jobs j ON j.attempt_id=b.attempt_id WHERE b.result_id=?1 AND b.sequence=?2 AND j.request_id=?1 AND j.state='completed'",
            params![id,sequence], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))
        ).optional().map_err(internal)?;
        let (clear, expected_rows) = if let Some((attempt_id, encrypted, expected_rows)) = batch {
            (
                self.vault
                    .decrypt(&format!("{id}:{attempt_id}:{sequence}"), &encrypted)
                    .map_err(|_| StoreError::Unavailable)?,
                expected_rows,
            )
        } else if sequence == 1 {
            let legacy: Option<(Vec<u8>, i64)> = db
                .query_row(
                    "SELECT encrypted_rows,row_count FROM result_payloads WHERE result_id=?1",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(internal)?;
            let Some((encrypted, expected_rows)) = legacy else {
                return Err(StoreError::NotFound);
            };
            (
                self.vault
                    .decrypt(id, &encrypted)
                    .map_err(|_| StoreError::Unavailable)?,
                expected_rows,
            )
        } else {
            return Err(StoreError::NotFound);
        };
        let rows: Vec<Value> = serde_json::from_slice(&clear).map_err(internal)?;
        if rows.len() as i64 != expected_rows {
            return Err(StoreError::Unavailable);
        }
        Ok(ResultBatch { sequence, rows })
    }

    pub fn progress(&self, actor: &Principal, id: &str) -> Result<Vec<ProgressEvent>, StoreError> {
        self.request(actor, id)?;
        let db = self.db.connect().map_err(internal)?;
        let mut stmt = db.prepare("SELECT a.rowid,a.id,a.kind,a.occurred_at,a.outcome FROM audit_events a JOIN requests r ON r.correlation_id=a.correlation_id WHERE r.id=?1 ORDER BY a.rowid LIMIT 100").map_err(internal)?;
        let events = stmt
            .query_map([id], |r| {
                Ok(ProgressEvent {
                    sequence: r.get(0)?,
                    id: r.get(1)?,
                    kind: r.get(2)?,
                    occurred_at: r.get(3)?,
                    outcome: r.get(4)?,
                })
            })
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?;
        Ok(events)
    }

    pub fn next_progress(
        &self,
        actor: &Principal,
        id: &str,
        after: i64,
    ) -> Result<Option<ProgressEvent>, StoreError> {
        self.request(actor, id)?;
        let db = self.db.connect().map_err(internal)?;
        db.query_row("SELECT a.rowid,a.id,a.kind,a.occurred_at,a.outcome FROM audit_events a JOIN requests r ON r.correlation_id=a.correlation_id WHERE r.id=?1 AND a.rowid>?2 ORDER BY a.rowid LIMIT 1",params![id,after],|r|Ok(ProgressEvent{sequence:r.get(0)?,id:r.get(1)?,kind:r.get(2)?,occurred_at:r.get(3)?,outcome:r.get(4)?})).optional().map_err(internal)
    }
}

const WORKER_LOST: &str = "Heimdall lost the process running this command (the service restarted, or it stopped answering). The command may or may not have run on the target.";

/// Why a finished run has no result, for the agent.
fn failure_of(outcome: ReadOutcome) -> Option<&'static str> {
    Some(match outcome {
        ReadOutcome::Completed | ReadOutcome::CancelledConfirmed => return None,
        ReadOutcome::CancelledLocal => "The run was cancelled in Heimdall, but the target did not confirm it stopped; the command may have finished there.",
        ReadOutcome::OutcomeUnknown => "The connection to the target was lost while the command ran; it may or may not have run.",
        ReadOutcome::ConfirmedWithoutResult => "The target confirmed the command ran, but its answer broke the operation's result rules and was discarded.",
        ReadOutcome::Failed => "The target refused the operation, could not be reached, or answered something the operation does not allow.",
    })
}

/// The dispatcher's error as a reason for the agent. Only messages written in `worker.rs` pass;
/// anything else (a parser quoting its input) stays in the log.
fn lost_run(error: &std::io::Error) -> String {
    let error = error.to_string();
    let cause = match error.as_str() {
        "worker exceeded the durable deadline" => "it did not finish before its deadline, so Heimdall stopped it",
        "worker closed before outcome" | "worker output closed" => "the isolated process running it ended early, usually for passing its memory or CPU limit; ask for less data",
        "attempt is suspended or no longer active" => "runs were suspended, or the connection, policy or request changed before it started",
        "attempt batch rejected" | "attempt completion rejected" | "lease lost" => "the run lost its reservation, usually after the computer slept or the service stalled",
        _ => "of an internal error, recorded in the service log",
    };
    format!("Heimdall has no result for this command because {cause}. If it had already started, it may have run on the target.")
}

pub fn start_dispatchers(store: Arc<Store>, worker_bin: PathBuf) {
    for index in 0..2 {
        let store = store.clone();
        let binary = worker_bin.clone();
        tokio::spawn(async move {
            let worker_id = format!("{}:{index}", Uuid::new_v4());
            loop {
                let claim_store = store.clone();
                let claim_id = worker_id.clone();
                let claim = tokio::task::spawn_blocking(move || {
                    claim_store.reconcile_expired()?;
                    claim_store.reserve_job(&claim_id)
                })
                .await;
                match claim {
                    Ok(Ok(Some(job))) => {
                        let request_id = job.request_id.clone();
                        let attempt = job.attempt_id;
                        let result = crate::worker::run_read(&binary, store.clone(), job).await;
                        if let Err(error) = result {
                            tracing::warn!(request_id = %request_id, error = %error, "worker read did not finish");
                            let failed = store.clone();
                            let failure = lost_run(&error);
                            let _ = tokio::task::spawn_blocking(move || {
                                failed.mark_unknown(&request_id, attempt, &failure)
                            })
                            .await;
                        }
                    }
                    Ok(Ok(None)) => sleep(Duration::from_millis(200)).await,
                    _ => sleep(Duration::from_secs(1)).await,
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        db::Database,
        operations::SubmitInput,
        policy::{PolicyClass, PolicyRule, PolicySet},
        vault::Vault,
    };
    use heimdall_domain::{IdentityKind, Role};
    use std::sync::Barrier;

    #[test]
    fn only_one_worker_reserves_and_late_attempt_cannot_finish_retry() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("data");
        let db = Arc::new(Database::initialize(path.clone()).unwrap());
        let vault = Arc::new(Vault::from_key([47; 32]));
        vault.verify_or_initialize(&db).unwrap();
        let store = Arc::new(Store::new(db.clone(), vault));
        let admin_token = store.bootstrap_admin().unwrap();
        let admin = store.authenticate(&admin_token.value).unwrap().unwrap();
        let agent_id = store
            .create_identity(IdentityKind::Agent, "Agent".into(), vec![Role::Execute])
            .unwrap()
            .id;
        let agent_token = store.issue_token(&agent_id).unwrap();
        let agent = store.authenticate(&agent_token.value).unwrap().unwrap();
        let connection = store
            .create_connection(
                &admin,
                "Test".into(),
                PgEndpoint {
                    host: "127.0.0.1".into(),
                    port: 5432,
                    database: "test".into(),
                    username: "reader".into(),
                    ssl_mode: None,
                },
                "secret".into(),
            )
            .unwrap();
        store
            .grant(&admin, &connection.id, &agent.id, Role::Execute)
            .unwrap();
        let operation = store
            .create_operation(
                &admin,
                &connection.id,
                "Read",
                ReadTemplate {
                    table: "orders".into(),
                    columns: vec!["id".into()],
                    aliases: Default::default(),
                    parameters: vec![],
                    limit: 10,
                    max_runtime_seconds: 86_400,
                    transform_version: TRANSFORM_VERSION,
                    transform: Default::default(),
                },
            )
            .unwrap();
        store
            .set_policy(
                &admin,
                &connection.id,
                PolicySet {
                    rules: vec![PolicyRule {
                        operation_id: operation.id.clone(),
                        revision: Some(1),
                        class: PolicyClass::Preapproved,
                        conditions: vec![],
                        valid_until_epoch: None,
                    }],
                    result: Default::default(),
                },
            )
            .unwrap();
        let session = store.create_session(&agent).unwrap();
        let request = store
            .submit_request(
                &agent,
                SubmitInput {
                    session_id: session.clone(),
                    connection_id: connection.id.clone(),
                    operation_id: operation.id.clone(),
                    revision: 1,
                    parameters: serde_json::json!({}),
                    purpose: "test".into(),
                    idempotency_key: "one".into(),
                    deadline_epoch: epoch() + 3600,
                },
            )
            .unwrap();
        let barrier = Arc::new(Barrier::new(3));
        let handles: Vec<_> = (0..2)
            .map(|i| {
                let store = store.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    store.reserve_job(&format!("worker-{i}")).unwrap()
                })
            })
            .collect();
        barrier.wait();
        let claims: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert_eq!(claims.iter().filter(|c| c.is_some()).count(), 1);
        let first = claims.into_iter().flatten().next().unwrap();
        let snapshot = root.path().join("leased-snapshot.db");
        db.online_backup(&snapshot).unwrap();
        let restored_db =
            Arc::new(Database::restore_backup(&snapshot, &root.path().join("restored")).unwrap());
        let restored_vault = Arc::new(Vault::from_key([47; 32]));
        restored_vault.verify_or_initialize(&restored_db).unwrap();
        let restored_store = Store::new(restored_db, restored_vault);
        let (old_leases, ready, uncertain) = restored_store.reconcile_restored_queue().unwrap();
        assert_eq!((old_leases, ready, uncertain), (1, 0, 1));
        assert!(!restored_store
            .mark_unknown(&request.id, first.attempt_id, WORKER_LOST)
            .unwrap());
        assert!(!restored_store
            .finish_attempt(&request.id, first.attempt_id, ReadOutcome::Completed, 1)
            .unwrap());
        assert!(store
            .mark_unknown(&request.id, first.attempt_id, WORKER_LOST)
            .unwrap());
        assert!(store.reserve_job("worker-3").unwrap().is_none());
        store.reconcile_request(&admin, &request.id, true).unwrap();
        let second = store.reserve_job("worker-3").unwrap().unwrap();
        assert_ne!(first.attempt_id, second.attempt_id);
        assert!(!store
            .finish_attempt(&request.id, first.attempt_id, ReadOutcome::Completed, 1)
            .unwrap());
        assert!(store
            .append_safe_batch(
                &request.id,
                second.attempt_id,
                1,
                vec![serde_json::json!({"id":1})]
            )
            .unwrap());
        assert!(store
            .finish_attempt(&request.id, second.attempt_id, ReadOutcome::Completed, 1)
            .unwrap());
        assert_eq!(store.result_data(&agent, &request.id).unwrap().row_count, 1);
        let late = store
            .submit_request(
                &agent,
                SubmitInput {
                    session_id: session.clone(),
                    connection_id: connection.id.clone(),
                    operation_id: operation.id.clone(),
                    revision: 1,
                    parameters: serde_json::json!({}),
                    purpose: "test".into(),
                    idempotency_key: "late-failure".into(),
                    deadline_epoch: epoch() + 3600,
                },
            )
            .unwrap();
        let late_attempt = store.reserve_job("late-worker").unwrap().unwrap();
        assert!(store
            .append_safe_batch(
                &late.id,
                late_attempt.attempt_id,
                1,
                vec![serde_json::json!({"id": 1})]
            )
            .unwrap());
        assert!(store
            .append_safe_batch(
                &late.id,
                late_attempt.attempt_id,
                3,
                vec![serde_json::json!({"id": 2})]
            )
            .is_err());
        assert!(store
            .finish_attempt(&late.id, late_attempt.attempt_id, ReadOutcome::Failed, 0)
            .unwrap());
        assert!(matches!(
            store.result_data(&agent, &late.id),
            Err(StoreError::NotFound)
        ));
        assert!(store
            .progress(&agent, &late.id)
            .unwrap()
            .iter()
            .any(|event| event.kind == "result_incomplete"
                && event.outcome.as_deref() == Some("last_safe_batch:1")));
        let pending = store
            .submit_request(
                &agent,
                SubmitInput {
                    session_id: session,
                    connection_id: connection.id,
                    operation_id: operation.id,
                    revision: 1,
                    parameters: serde_json::json!({}),
                    purpose: "test".into(),
                    idempotency_key: "pending-on-restart".into(),
                    deadline_epoch: epoch() + 3600,
                },
            )
            .unwrap();
        drop(store);
        let restarted = Arc::new(Database::initialize(path).unwrap());
        restarted.check_ready().unwrap();
        let state: String = restarted
            .connect()
            .unwrap()
            .query_row(
                "SELECT state FROM requests WHERE id=?1",
                [request.id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(state, "completed");
        let new_vault = Arc::new(Vault::from_key([47; 32]));
        new_vault.verify_or_initialize(&restarted).unwrap();
        let after_restart = Store::new(restarted, new_vault);
        assert_eq!(
            after_restart
                .reserve_job("after-restart")
                .unwrap()
                .unwrap()
                .request_id,
            pending.id
        );
    }
}

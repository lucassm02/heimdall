//! Operator-scoped read models for the web and desktop console.
use crate::{
    api::{principal, run, ApiError},
    operations::{command_operation_id, OperationTemplate, RequestRecord},
    policy::PolicySet,
    risk::{self, RiskReport},
    store::{ConnectionRecord, Principal, Store, StoreError},
    AppState,
};
use axum::{
    extract::{rejection::QueryRejection, Path, Query, State},
    http::{header::CACHE_CONTROL, HeaderMap},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use heimdall_domain::{IdentityKind, Role};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/console/me", get(me))
        .route("/v1/console/connections", get(connections))
        .route("/v1/console/connections/{id}/operations", get(operations))
        .route("/v1/console/connections/{id}/policy", get(policy))
        .route("/v1/console/operations/{id}/revisions", get(revisions))
        .route("/v1/console/operations/{id}/simulations", get(simulations))
        .route(
            "/v1/console/connections/{id}/commands",
            get(command_rules).post(add_command_rule),
        )
        .route(
            "/v1/console/commands/{id}",
            axum::routing::delete(delete_command_rule),
        )
        .route("/v1/console/patterns", get(patterns))
        .route(
            "/v1/console/patterns/{id}",
            axum::routing::delete(revoke_pattern),
        )
        .route("/v1/console/patterns/{id}/approve", post(approve_pattern))
        .route("/v1/console/patterns/{id}/deny", post(deny_pattern))
        .route("/v1/console/requests", get(requests))
        .route("/v1/console/requests/{id}", get(request_detail))
        .route("/v1/console/requests/{id}/batch", get(batch_items))
        .route("/v1/console/auth", get(auth_state))
        .route("/v1/console/login", post(login))
        .route("/v1/console/logout", post(logout))
        .route("/v1/console/password", post(change_password))
        .route("/v1/console/protection", post(set_protection))
        .route("/v1/console/wipe", post(wipe))
}

#[derive(Serialize)]
pub struct OperatorProfile {
    id: String,
    kind: IdentityKind,
    roles: Vec<Role>,
}

#[derive(Serialize)]
pub struct OperationView {
    id: String,
    connection_id: String,
    name: String,
    current_revision: i64,
    template: serde_json::Value,
}

#[derive(Serialize)]
pub struct PolicyView {
    version: i64,
    policy: PolicySet,
}

#[derive(Serialize)]
pub struct RevisionView {
    operation_id: String,
    connection_id: String,
    destination: serde_json::Value,
    revision: i64,
    author_id: Option<String>,
    created_at: String,
    template: serde_json::Value,
    risk: RiskReport,
    changed_fields: Vec<&'static str>,
}

#[derive(Debug, Default, Deserialize)]
pub struct RequestFilter {
    state: Option<String>,
    connection_id: Option<String>,
    agent_id: Option<String>,
    session_id: Option<String>,
    limit: Option<usize>,
}

#[derive(Clone, Serialize)]
pub struct RequestView {
    id: String,
    correlation_id: String,
    connection_id: String,
    connection_name: String,
    session_id: String,
    agent_id: String,
    agent_name: String,
    operation_id: String,
    operation_name: String,
    revision: i64,
    purpose: String,
    state: String,
    decision: String,
    policy_version: i64,
    created_at: String,
    deadline_epoch: i64,
    /// Parameter values as the agent sent them; variable references stay `{"$var": NAME}`.
    parameters: serde_json::Value,
    /// True for a free-form command the agent wrote itself.
    command: bool,
    /// The agent's own risk reading of its command (`low`, `moderate`, `high`) and why.
    agent_risk: Option<String>,
    agent_risk_reason: Option<String>,
    /// `structure` when Heimdall wrote the command itself, to look up tables and columns; `call`
    /// when it came from the API's list of calls.
    source: Option<String>,
    /// The call: `{name, title, params}`.
    call: Option<serde_json::Value>,
    /// The batch, without its commands: what it sends, what Heimdall checked, how many were
    /// `answered` and, at the end, the `outcome`. `parameters` is null then.
    batch: Option<serde_json::Value>,
}

/// The two uses of `protected_call`: the call and the batch.
fn split_shown(
    source: Option<&str>,
    shown: Option<serde_json::Value>,
    answered: i64,
    outcome: Option<String>,
) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
    if source != Some(crate::batch::BATCH) {
        return (shown, None);
    }
    let batch = shown.map(|mut batch| {
        batch["answered"] = answered.into();
        batch["outcome"] = outcome
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default();
        batch
    });
    (None, batch)
}

/// The call behind a request, or nothing when it had none or cannot be read any more.
fn shown_call(
    vault: &crate::vault::Vault,
    id: &str,
    encrypted: Option<Vec<u8>>,
) -> Option<serde_json::Value> {
    let clear = vault
        .decrypt(&crate::operations::call_id(id), &encrypted?)
        .ok()?;
    serde_json::from_slice(&clear).ok()
}

type DetailRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    i64,
    i64,
    Vec<u8>,
);

/// Decrypted request parameters for the operator. Purged payloads show as null.
fn shown_parameters(vault: &crate::vault::Vault, id: &str, payload: &[u8]) -> serde_json::Value {
    vault
        .decrypt(id, payload)
        .ok()
        .and_then(|clear| serde_json::from_slice(&clear).ok())
        .unwrap_or(serde_json::Value::Null)
}

#[derive(Serialize)]
pub struct RequestDetail {
    #[serde(flatten)]
    request: RequestView,
    endpoint: serde_json::Value,
    protected_parameters: Vec<String>,
    rule_class: String,
    risk_hint: &'static str,
    risk: RiskReport,
    decision_valid_until_epoch: i64,
    /// The agent's declaration when it approved its own request with the user's consent.
    agent_approval: Option<serde_json::Value>,
    /// What the operator told the agent, why a run has no result, and how long it took.
    comment: Option<String>,
    failure: Option<String>,
    duration_ms: Option<i64>,
    /// The approved pattern that let it run without asking.
    pattern_id: Option<String>,
}

fn operator(actor: &Principal) -> Result<(), StoreError> {
    if actor.kind == IdentityKind::Operator
        && (actor.has(Role::Approve) || actor.has(Role::Administer))
    {
        Ok(())
    } else {
        Err(StoreError::Forbidden)
    }
}

fn review_template(
    kind: &str,
    definition: &serde_json::Value,
) -> Result<(Vec<String>, RiskReport), StoreError> {
    match OperationTemplate::parse(kind, definition).map_err(|_| StoreError::Internal)? {
        OperationTemplate::Command(_) => Ok((vec![], risk::analyze_command())),
        OperationTemplate::Postgres(template) => Ok((
            template
                .parameters
                .iter()
                .map(|item| item.name.clone())
                .collect(),
            risk::analyze(kind, &template),
        )),
        OperationTemplate::Http(template) => Ok((
            template
                .parameters
                .iter()
                .map(|item| item.name.clone())
                .collect(),
            risk::analyze_http(&template),
        )),
        OperationTemplate::SqlServer(template) => Ok((
            template
                .parameters
                .iter()
                .map(|item| item.name.clone())
                .collect(),
            risk::analyze_sql_server(&template),
        )),
        OperationTemplate::MySql(template) => Ok((
            template
                .parameters
                .iter()
                .map(|item| item.name.clone())
                .collect(),
            risk::analyze_mysql(&template),
        )),
        OperationTemplate::Oracle(template) => Ok((
            template
                .parameters
                .iter()
                .map(|item| item.name.clone())
                .collect(),
            risk::analyze_oracle(&template),
        )),
        OperationTemplate::Cassandra(template) => Ok((
            vec![template.partition_parameter.clone()],
            risk::analyze_cassandra(&template),
        )),
        OperationTemplate::DynamoDb(template) => Ok((
            vec![template.partition_parameter.clone()],
            risk::analyze_dynamodb(&template),
        )),
        OperationTemplate::Sqlite(template) => Ok((
            template
                .parameters
                .iter()
                .map(|item| item.name.clone())
                .collect(),
            risk::analyze_sqlite(&template),
        )),
        OperationTemplate::Mongo(template) => Ok((
            template
                .parameters
                .iter()
                .map(|item| item.name.clone())
                .collect(),
            risk::analyze_mongo(&template),
        )),
        OperationTemplate::Redis(template) => Ok((
            vec!["keys".into()],
            risk::analyze_key_value(&template, heimdall_connectors::key_value::Protocol::Redis),
        )),
        OperationTemplate::Memcached(template) => Ok((
            vec!["keys".into()],
            risk::analyze_key_value(
                &template,
                heimdall_connectors::key_value::Protocol::Memcached,
            ),
        )),
        OperationTemplate::Elasticsearch(template) | OperationTemplate::OpenSearch(template) => {
            Ok((
                template
                    .parameters
                    .iter()
                    .map(|item| item.name.clone())
                    .collect(),
                risk::analyze_elasticsearch(&template),
            ))
        }
        OperationTemplate::GraphQl(template) => Ok((
            template
                .arguments
                .iter()
                .map(|item| item.name.clone())
                .collect(),
            risk::analyze_graphql(&template),
        )),
        OperationTemplate::Soap(template) => Ok((
            template
                .parameters
                .iter()
                .map(|item| item.name.clone())
                .collect(),
            risk::analyze_soap(&template),
        )),
        OperationTemplate::Grpc(template) => {
            Ok((vec!["customer_id".into()], risk::analyze_grpc(&template)))
        }
        OperationTemplate::S3(template) | OperationTemplate::Minio(template) => {
            Ok((vec![], risk::analyze_s3(&template)))
        }
        OperationTemplate::Sftp(template) => Ok((vec![], risk::analyze_sftp(&template))),
        OperationTemplate::Sqs(template) => Ok((
            match template.action {
                heimdall_connectors::sqs::SqsAction::Publish => vec!["body".into()],
                heimdall_connectors::sqs::SqsAction::Consume => vec![],
                heimdall_connectors::sqs::SqsAction::Acknowledge => vec!["receipt_handle".into()],
            },
            risk::analyze_sqs(&template),
        )),
        OperationTemplate::RabbitMq(template) => Ok((
            if template.action == heimdall_connectors::rabbitmq::RabbitAction::Publish {
                vec!["body".into()]
            } else {
                vec![]
            },
            risk::analyze_rabbitmq(&template),
        )),
        OperationTemplate::Kafka(template) => Ok((
            if template.action == heimdall_connectors::kafka::KafkaAction::Publish {
                vec!["body".into()]
            } else {
                vec![]
            },
            risk::analyze_kafka(&template),
        )),
    }
}

impl Store {
    pub fn console_connections(
        &self,
        actor: &Principal,
    ) -> Result<Vec<ConnectionRecord>, StoreError> {
        operator(actor)?;
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let mut stmt = db.prepare("SELECT c.id FROM connections c WHERE c.revoked_at IS NULL AND (?1=1 OR (c.restricted=0 AND c.test_target=0) OR EXISTS(SELECT 1 FROM connection_grants g WHERE g.connection_id=c.id AND g.identity_id=?2 AND g.role='approve')) ORDER BY c.name,c.id LIMIT 100").map_err(|_| StoreError::Internal)?;
        let ids = stmt
            .query_map(params![actor.has(Role::Administer), actor.id], |row| {
                row.get::<_, String>(0)
            })
            .map_err(|_| StoreError::Internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| StoreError::Internal)?;
        ids.iter().map(|id| self.connection(actor, id)).collect()
    }

    pub fn console_operations(
        &self,
        actor: &Principal,
        connection_id: &str,
    ) -> Result<Vec<OperationView>, StoreError> {
        operator(actor)?;
        self.operations_of(actor, connection_id)
    }

    /// Current operations of a connection the actor may use or approve (agents included).
    pub fn operations_of(
        &self,
        actor: &Principal,
        connection_id: &str,
    ) -> Result<Vec<OperationView>, StoreError> {
        self.connection(actor, connection_id)?;
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let mut stmt = db.prepare("SELECT o.id,o.name,o.current_revision,r.definition_json FROM operations o JOIN operation_revisions r ON r.operation_id=o.id AND r.revision=o.current_revision WHERE o.connection_id=?1 AND r.definition_json<>'{\"command\":true}' ORDER BY o.name,o.id LIMIT 100").map_err(|_| StoreError::Internal)?;
        let rows = stmt
            .query_map([connection_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .map_err(|_| StoreError::Internal)?;
        rows.map(|row| {
            let (id, name, current_revision, definition) = row.map_err(|_| StoreError::Internal)?;
            Ok(OperationView {
                id,
                connection_id: connection_id.into(),
                name,
                current_revision,
                template: serde_json::from_str(&definition).map_err(|_| StoreError::Internal)?,
            })
        })
        .collect()
    }

    pub fn console_policy(
        &self,
        actor: &Principal,
        connection_id: &str,
    ) -> Result<PolicyView, StoreError> {
        operator(actor)?;
        self.connection(actor, connection_id)?;
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let (version,json): (i64,String)=db.query_row("SELECT version,rules_json FROM policies WHERE connection_id=?1 ORDER BY version DESC LIMIT 1",[connection_id],|row|Ok((row.get(0)?,row.get(1)?))).optional().map_err(|_|StoreError::Internal)?.ok_or(StoreError::NotFound)?;
        Ok(PolicyView {
            version,
            policy: serde_json::from_str(&json).map_err(|_| StoreError::Internal)?,
        })
    }

    pub fn console_revisions(
        &self,
        actor: &Principal,
        operation_id: &str,
    ) -> Result<Vec<RevisionView>, StoreError> {
        operator(actor)?;
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let (connection_id, kind, endpoint_json): (String, String, String) = db
            .query_row(
                "SELECT c.id,c.kind,c.endpoint FROM operations o JOIN connections c ON c.id=o.connection_id WHERE o.id=?1 AND c.revoked_at IS NULL",
                [operation_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|_| StoreError::Internal)?
            .ok_or(StoreError::NotFound)?;
        self.connection(actor, &connection_id)?;
        let destination: serde_json::Value =
            serde_json::from_str(&endpoint_json).map_err(|_| StoreError::Internal)?;
        let mut stmt = db
            .prepare("SELECT revision,author_id,created_at,definition_json FROM operation_revisions WHERE operation_id=?1 ORDER BY revision")
            .map_err(|_| StoreError::Internal)?;
        let rows = stmt
            .query_map([operation_id], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .map_err(|_| StoreError::Internal)?;
        let mut previous: Option<serde_json::Value> = None;
        let mut revisions = Vec::new();
        for row in rows {
            let (revision, author_id, created_at, definition) =
                row.map_err(|_| StoreError::Internal)?;
            let current: serde_json::Value =
                serde_json::from_str(&definition).map_err(|_| StoreError::Internal)?;
            let changed_fields = [
                "table",
                "columns",
                "aliases",
                "parameters",
                "limit",
                "max_runtime_seconds",
                "transform_version",
                "transform",
                "method",
                "path",
                "headers",
                "response_fields",
                "max_request_bytes",
                "max_response_bytes",
                "timeout_ms",
                "effect",
                "send_idempotency_key",
            ]
            .into_iter()
            .filter(|field| {
                previous
                    .as_ref()
                    .is_some_and(|old| old.get(field) != current.get(field))
            })
            .collect();
            revisions.push(RevisionView {
                operation_id: operation_id.into(),
                connection_id: connection_id.clone(),
                destination: destination.clone(),
                revision,
                author_id,
                created_at,
                risk: review_template(&kind, &current)?.1,
                template: current.clone(),
                changed_fields,
            });
            previous = Some(current);
        }
        Ok(revisions)
    }

    pub fn console_simulations(
        &self,
        actor: &Principal,
        operation_id: &str,
    ) -> Result<Vec<serde_json::Value>, StoreError> {
        operator(actor)?;
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let connection_id: String = db
            .query_row(
                "SELECT connection_id FROM operations WHERE id=?1",
                [operation_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| StoreError::Internal)?
            .ok_or(StoreError::NotFound)?;
        self.connection(actor, &connection_id)?;
        let mut stmt = db
            .prepare("SELECT verdict_json FROM simulation_runs WHERE operation_id=?1 ORDER BY created_at DESC,id DESC LIMIT 50")
            .map_err(|_| StoreError::Internal)?;
        let rows = stmt
            .query_map([operation_id], |row| row.get::<_, String>(0))
            .map_err(|_| StoreError::Internal)?;
        rows.map(|row| {
            serde_json::from_str(&row.map_err(|_| StoreError::Internal)?)
                .map_err(|_| StoreError::Internal)
        })
        .collect()
    }

    pub fn console_requests(
        &self,
        actor: &Principal,
        filter: RequestFilter,
    ) -> Result<Vec<RequestView>, StoreError> {
        operator(actor)?;
        let limit = filter.limit.unwrap_or(100);
        if !(1..=100).contains(&limit) || filter.state.as_ref().is_some_and(|v| v.len() > 64) {
            return Err(StoreError::Invalid);
        }
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let mut stmt=db.prepare("SELECT r.id,r.correlation_id,r.connection_id,c.name,r.session_id,s.agent_id,i.display_name,r.operation_id,o.name,r.revision,r.purpose,r.state,d.decision,d.policy_version,r.created_at,r.deadline_epoch,CASE WHEN r.source='batch' THEN x'' ELSE r.protected_payload END,r.agent_risk,r.agent_risk_reason,r.source,r.protected_call,COALESCE((SELECT a.safe_rows FROM jobs j JOIN attempts a ON a.id=j.attempt_id WHERE j.request_id=r.id),0),(SELECT json_extract(summary_json,'$.batch') FROM result_metadata WHERE id=r.id) FROM requests r JOIN sessions s ON s.id=r.session_id JOIN identities i ON i.id=s.agent_id JOIN operations o ON o.id=r.operation_id JOIN connections c ON c.id=r.connection_id JOIN decisions d ON d.request_id=r.id WHERE c.revoked_at IS NULL AND (?1=1 OR (c.restricted=0 AND c.test_target=0) OR EXISTS(SELECT 1 FROM connection_grants g WHERE g.connection_id=r.connection_id AND g.identity_id=?2 AND g.role='approve')) AND (?3 IS NULL OR r.state=?3) AND (?4 IS NULL OR r.connection_id=?4) AND (?5 IS NULL OR s.agent_id=?5) AND (?6 IS NULL OR r.session_id=?6) ORDER BY r.created_at DESC,r.rowid DESC LIMIT ?7").map_err(|_|StoreError::Internal)?;
        let rows = stmt
            .query_map(
                params![
                    actor.has(Role::Administer),
                    actor.id,
                    filter.state,
                    filter.connection_id,
                    filter.agent_id,
                    filter.session_id,
                    limit as i64
                ],
                |row| {
                    let source: Option<String> = row.get(19)?;
                    let shown = shown_call(&self.vault, &row.get::<_, String>(0)?, row.get(20)?);
                    let (call, batch) =
                        split_shown(source.as_deref(), shown, row.get(21)?, row.get(22)?);
                    Ok(RequestView {
                        id: row.get(0)?,
                        correlation_id: row.get(1)?,
                        connection_id: row.get(2)?,
                        connection_name: row.get(3)?,
                        session_id: row.get(4)?,
                        agent_id: row.get(5)?,
                        agent_name: row.get(6)?,
                        operation_id: row.get(7)?,
                        operation_name: row.get(8)?,
                        revision: row.get(9)?,
                        purpose: row.get(10)?,
                        state: row.get(11)?,
                        decision: row.get(12)?,
                        policy_version: row.get(13)?,
                        created_at: row.get(14)?,
                        deadline_epoch: row.get(15)?,
                        parameters: shown_parameters(
                            &self.vault,
                            &row.get::<_, String>(0)?,
                            &row.get::<_, Vec<u8>>(16)?,
                        ),
                        command: row.get::<_, String>(7)?
                            == command_operation_id(&row.get::<_, String>(2)?),
                        agent_risk: row.get(17)?,
                        agent_risk_reason: row.get(18)?,
                        source,
                        call,
                        batch,
                    })
                },
            )
            .map_err(|_| StoreError::Internal)?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|_| StoreError::Internal)
    }

    pub fn console_request_detail(
        &self,
        actor: &Principal,
        id: &str,
    ) -> Result<RequestDetail, StoreError> {
        operator(actor)?;
        let record: RequestRecord = self.request(actor, id)?;
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let row: DetailRow=db.query_row("SELECT r.correlation_id,r.connection_id,c.name,r.session_id,s.agent_id,i.display_name,r.operation_id,o.name,r.purpose,r.revision,r.deadline_epoch,r.protected_payload FROM requests r JOIN connections c ON c.id=r.connection_id JOIN sessions s ON s.id=r.session_id JOIN identities i ON i.id=s.agent_id JOIN operations o ON o.id=r.operation_id WHERE r.id=?1",[id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?,row.get(7)?,row.get(8)?,row.get(9)?,row.get(10)?,row.get(11)?))).map_err(|_|StoreError::Internal)?;
        let (
            correlation_id,
            connection_id,
            connection_name,
            session_id,
            agent_id,
            agent_name,
            operation_id,
            operation_name,
            purpose,
            revision,
            deadline_epoch,
            payload,
        ) = row;
        let (state,created_at,decision,policy_version,valid_until,definition,endpoint_json,policy_json,kind):(String,String,String,i64,i64,String,String,String,String)=db.query_row("SELECT r.state,r.created_at,d.decision,d.policy_version,d.valid_until_epoch,rev.definition_json,c.endpoint,p.rules_json,c.kind FROM requests r JOIN decisions d ON d.request_id=r.id JOIN operation_revisions rev ON rev.operation_id=r.operation_id AND rev.revision=r.revision JOIN connections c ON c.id=r.connection_id JOIN policies p ON p.id=d.policy_id AND p.version=d.policy_version WHERE r.id=?1",[id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?,row.get(7)?,row.get(8)?))).map_err(|_|StoreError::Internal)?;
        let (agent_risk, agent_risk_reason, source, pattern_id, call) = db
            .query_row(
                "SELECT agent_risk,agent_risk_reason,source,pattern_id,protected_call FROM requests WHERE id=?1",
                [id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .map_err(|_| StoreError::Internal)?;
        let source: Option<String> = source;
        let answered: i64 = db
            .query_row(
                "SELECT a.safe_rows FROM jobs j JOIN attempts a ON a.id=j.attempt_id WHERE j.request_id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| StoreError::Internal)?
            .unwrap_or(0);
        let (call, batch) = split_shown(
            source.as_deref(),
            shown_call(&self.vault, id, call),
            answered,
            record.batch.as_ref().map(ToString::to_string),
        );
        let agent_approval: Option<String> = db
            .query_row(
                "SELECT a.details_json FROM audit_events a JOIN requests r ON r.correlation_id=a.correlation_id WHERE r.id=?1 AND a.kind='agent_approved' ORDER BY a.rowid DESC LIMIT 1",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| StoreError::Internal)?;
        let template: serde_json::Value =
            serde_json::from_str(&definition).map_err(|_| StoreError::Internal)?;
        let (protected_parameters, risk) = review_template(&kind, &template)?;
        let policy: PolicySet =
            serde_json::from_str(&policy_json).map_err(|_| StoreError::Internal)?;
        let matching: Vec<_> = policy
            .rules
            .iter()
            .filter(|rule| {
                rule.operation_id == operation_id
                    && rule.revision.is_none_or(|value| value == revision)
            })
            .collect();
        let rule_class = if matching.len() == 1 {
            serde_json::to_value(matching[0].class)
                .map_err(|_| StoreError::Internal)?
                .as_str()
                .unwrap_or("unknown")
                .to_owned()
        } else if matching.is_empty() {
            "unknown".into()
        } else {
            "ambiguous".into()
        };
        let risk_hint = if state == "awaiting_approval" {
            "review_required"
        } else if decision == "denied" {
            "blocked"
        } else {
            "authorized"
        };
        let command = operation_id == command_operation_id(&connection_id);
        Ok(RequestDetail {
            request: RequestView {
                id: id.into(),
                correlation_id,
                connection_id,
                connection_name,
                session_id,
                agent_id,
                agent_name,
                operation_id,
                operation_name,
                revision,
                purpose,
                state,
                decision,
                policy_version,
                created_at,
                deadline_epoch,
                parameters: if batch.is_some() {
                    serde_json::Value::Null
                } else {
                    shown_parameters(&self.vault, id, &payload)
                },
                command,
                agent_risk,
                agent_risk_reason,
                source,
                call,
                batch,
            },
            endpoint: serde_json::from_str(&endpoint_json).map_err(|_| StoreError::Internal)?,
            protected_parameters,
            rule_class,
            risk_hint,
            risk,
            decision_valid_until_epoch: valid_until,
            agent_approval: agent_approval.and_then(|json| serde_json::from_str(&json).ok()),
            comment: record.comment,
            failure: record.failure,
            duration_ms: record.duration_ms,
            pattern_id,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchQuery {
    #[serde(default)]
    offset: usize,
    #[serde(default)]
    search: String,
    #[serde(default)]
    problems: bool,
}

async fn batch_items(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<BatchQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let page = run(state.store, move |store| {
        operator(&actor)?;
        store.batch_items(&actor, &id, query.offset, &query.search, query.problems)
    })
    .await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(page)))
}

async fn me(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    operator(&actor).map_err(ApiError::from)?;
    Ok((
        [(CACHE_CONTROL, "no-store")],
        Json(OperatorProfile {
            id: actor.id,
            kind: actor.kind,
            roles: actor.roles,
        }),
    ))
}

async fn connections(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let records = run(state.store, move |store| store.console_connections(&actor)).await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(records)))
}

async fn operations(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let records = run(state.store, move |store| {
        store.console_operations(&actor, &id)
    })
    .await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(records)))
}

async fn policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let record = run(state.store, move |store| store.console_policy(&actor, &id)).await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(record)))
}

async fn command_rules(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let rules = run(state.store, move |store| store.command_rules(&actor, &id)).await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(rules)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewCommandRule {
    command: serde_json::Value,
    decision: String,
    #[serde(default)]
    note: String,
}

async fn add_command_rule(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<NewCommandRule>, axum::extract::rejection::JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let Json(rule) = body.map_err(|_| ApiError::invalid())?;
    run(state.store, move |store| {
        store.add_command_rule(&actor, &id, &rule.command, &rule.decision, rule.note.trim())
    })
    .await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

async fn delete_command_rule(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    run(state.store, move |store| {
        store.delete_command_rule(&actor, &id)
    })
    .await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

async fn patterns(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let found = run(state.store, move |store| store.console_patterns(&actor)).await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(found)))
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct PatternAnswer {
    /// How long the approval lasts; absent, until someone removes it.
    #[serde(default)]
    hours: Option<u32>,
    #[serde(default)]
    comment: String,
}

async fn decide_pattern(
    state: AppState,
    headers: HeaderMap,
    id: String,
    approve: bool,
    answer: Option<Json<PatternAnswer>>,
) -> Result<Json<crate::patterns::PatternView>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let Json(answer) = answer.unwrap_or_default();
    let decided = run(state.store, move |store| {
        store.decide_pattern(&actor, &id, approve, answer.hours, &answer.comment)
    })
    .await?;
    Ok(Json(decided))
}

async fn approve_pattern(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    answer: Option<Json<PatternAnswer>>,
) -> Result<impl IntoResponse, ApiError> {
    decide_pattern(state, headers, id, true, answer).await
}

async fn deny_pattern(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    answer: Option<Json<PatternAnswer>>,
) -> Result<impl IntoResponse, ApiError> {
    decide_pattern(state, headers, id, false, answer).await
}

async fn revoke_pattern(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    run(state.store, move |store| store.revoke_pattern(&actor, &id)).await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

async fn revisions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let records = run(state.store, move |store| {
        store.console_revisions(&actor, &id)
    })
    .await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(records)))
}

async fn simulations(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let records = run(state.store, move |store| {
        store.console_simulations(&actor, &id)
    })
    .await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(records)))
}

async fn requests(
    State(state): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<RequestFilter>, QueryRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Query(filter) = query.map_err(|_| ApiError::from(StoreError::Invalid))?;
    let actor = principal(&state, &headers).await?;
    let records = run(state.store, move |store| {
        store.console_requests(&actor, filter)
    })
    .await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(records)))
}

async fn request_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let record = run(state.store, move |store| {
        store.console_request_detail(&actor, &id)
    })
    .await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(record)))
}

async fn auth_state(State(state): State<AppState>) -> Result<impl IntoResponse, ApiError> {
    let sign_in = run(state.store, |store| store.sign_in_state()).await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(sign_in)))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LoginRequest {
    password: String,
}

#[derive(Serialize)]
struct LoginResponse {
    token: String,
}

async fn login(
    State(state): State<AppState>,
    Json(body): Json<LoginRequest>,
) -> Result<impl IntoResponse, ApiError> {
    match run(state.store, move |store| store.login(body.password)).await {
        Ok(issued) => Ok((
            [(CACHE_CONTROL, "no-store")],
            Json(LoginResponse {
                token: issued.value,
            }),
        )),
        // A wrong password (403) or locked sign-in (429) answers after a second; the
        // lockout and the optional wipe live in Store::login.
        Err(error) => {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            Err(error)
        }
    }
}

async fn logout(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<axum::http::StatusCode, ApiError> {
    principal(&state, &headers).await?;
    let token = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default()
        .to_owned();
    run(state.store, move |store| store.logout(&token)).await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PasswordChange {
    current_password: Option<String>,
    new_password: String,
    #[serde(default)]
    hint: Option<String>,
}

async fn change_password(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<PasswordChange>,
) -> Result<axum::http::StatusCode, ApiError> {
    let actor = principal(&state, &headers).await?;
    run(state.store, move |store| {
        store.set_password(&actor, body.current_password, body.new_password, body.hint)
    })
    .await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Protection {
    password: String,
    wipe_after: Option<i64>,
}

async fn set_protection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Protection>,
) -> Result<axum::http::StatusCode, ApiError> {
    let actor = principal(&state, &headers).await?;
    run(state.store, move |store| {
        store.set_wipe_after(&actor, body.password, body.wipe_after)
    })
    .await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WipeRequest {
    password: String,
}

async fn wipe(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<WipeRequest>,
) -> Result<axum::http::StatusCode, ApiError> {
    let actor = principal(&state, &headers).await?;
    run(state.store, move |store| {
        store.wipe_with_password(&actor, body.password)
    })
    .await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

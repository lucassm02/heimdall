//! Segregated, bounded execution of an operation revision against a test target.
use crate::{
    operations::require_scope,
    operations::OperationTemplate,
    policy::PolicySet,
    risk::{self, RiskReport},
    store::{PgEndpoint, Principal, Store, StoreError},
};
use heimdall_connectors::http::{HttpEffect, HttpEndpoint, HttpTemplate};
use heimdall_domain::{inspector::ResultPolicy, ReadOutcome, Role};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(Deserialize)]
pub struct SimulateInput {
    pub test_connection_id: String,
    pub parameters: Value,
}

pub struct SimulationMaterial {
    pub operation_id: String,
    pub revision: i64,
    pub source_connection_id: String,
    pub test_connection_id: String,
    pub policy_version: i64,
    pub target: SimulationTarget,
    pub password: Zeroizing<String>,
    pub template: Value,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub sampled_limit: u32,
    pub risk: RiskReport,
}

pub enum SimulationTarget {
    Postgres(PgEndpoint),
    Http(HttpEndpoint),
}

#[derive(Serialize)]
pub struct SimulationVerdict {
    pub id: String,
    pub operation_id: String,
    pub revision: i64,
    pub test_connection_id: String,
    pub policy_version: i64,
    pub outcome: ReadOutcome,
    pub inspected_rows: u64,
    pub sampled_limit: u32,
    pub predicted_effect: &'static str,
    pub risk: RiskReport,
    pub unknowns: Vec<&'static str>,
}

impl Store {
    pub fn prepare_simulation(
        &self,
        actor: &Principal,
        operation_id: &str,
        revision: i64,
        input: SimulateInput,
    ) -> Result<SimulationMaterial, StoreError> {
        if !(actor.has(Role::Administer) || actor.has(Role::Approve)) || revision < 1 {
            return Err(StoreError::Forbidden);
        }
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let source: Option<(String, String, String, i64, String)> = db
            .query_row("SELECT c.id,c.endpoint,r.definition_json,o.current_revision,c.kind FROM operations o JOIN connections c ON c.id=o.connection_id JOIN operation_revisions r ON r.operation_id=o.id AND r.revision=?2 WHERE o.id=?1 AND c.revoked_at IS NULL", params![operation_id,revision], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)))
            .optional()
            .map_err(|_| StoreError::Internal)?;
        let Some((source_connection_id, source_endpoint_json, definition, current, kind)) = source
        else {
            return Err(StoreError::NotFound);
        };
        if current != revision {
            return Err(StoreError::Conflict);
        }
        self.connection(actor, &source_connection_id)?;
        let test: Option<(String, bool, String)> = db
            .query_row(
                "SELECT endpoint,test_target,kind FROM connections WHERE id=?1 AND revoked_at IS NULL",
                [&input.test_connection_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|_| StoreError::Internal)?;
        let Some((test_endpoint_json, true, test_kind)) = test else {
            return Err(StoreError::Invalid);
        };
        if test_kind != kind {
            return Err(StoreError::Invalid);
        }
        self.connection(actor, &input.test_connection_id)?;
        if source_connection_id == input.test_connection_id {
            return Err(StoreError::Invalid);
        }
        let value: Value = serde_json::from_str(&definition).map_err(|_| StoreError::Internal)?;
        let template = OperationTemplate::parse(&kind, &value)?;
        if !template.accepts(&input.parameters) {
            return Err(StoreError::Invalid);
        }
        let (target, template, risk, sampled_limit) = match template {
            OperationTemplate::Postgres(mut template) => {
                let source: PgEndpoint = serde_json::from_str(&source_endpoint_json)
                    .map_err(|_| StoreError::Internal)?;
                let endpoint: PgEndpoint =
                    serde_json::from_str(&test_endpoint_json).map_err(|_| StoreError::Internal)?;
                if source.host == endpoint.host
                    && source.port == endpoint.port
                    && source.database == endpoint.database
                {
                    return Err(StoreError::Invalid);
                }
                let risk = risk::analyze("postgres", &template);
                let sampled_limit = template.limit.min(1000);
                template.limit = sampled_limit;
                (
                    SimulationTarget::Postgres(endpoint),
                    serde_json::to_value(template).map_err(|_| StoreError::Internal)?,
                    risk,
                    sampled_limit,
                )
            }
            OperationTemplate::Http(template) => {
                let source: HttpEndpoint = serde_json::from_str(&source_endpoint_json)
                    .map_err(|_| StoreError::Internal)?;
                let endpoint: HttpEndpoint =
                    serde_json::from_str(&test_endpoint_json).map_err(|_| StoreError::Internal)?;
                if source.scheme == endpoint.scheme
                    && source.host == endpoint.host
                    && source.port == endpoint.port
                {
                    return Err(StoreError::Invalid);
                }
                let risk = risk::analyze_http(&template);
                (
                    SimulationTarget::Http(endpoint),
                    serde_json::to_value(template).map_err(|_| StoreError::Internal)?,
                    risk,
                    1,
                )
            }
            OperationTemplate::SqlServer(_) => return Err(StoreError::Invalid),
            OperationTemplate::MySql(_) => return Err(StoreError::Invalid),
            OperationTemplate::Oracle(_) => return Err(StoreError::Invalid),
            OperationTemplate::Cassandra(_) => return Err(StoreError::Invalid),
            OperationTemplate::GraphQl(_) => return Err(StoreError::Invalid),
            OperationTemplate::Soap(_) => return Err(StoreError::Invalid),
            OperationTemplate::Grpc(_) => return Err(StoreError::Invalid),
            OperationTemplate::S3(_) | OperationTemplate::Minio(_) => {
                return Err(StoreError::Invalid)
            }
            OperationTemplate::Sftp(_) => return Err(StoreError::Invalid),
            OperationTemplate::Sqs(_) => return Err(StoreError::Invalid),
            OperationTemplate::RabbitMq(_) => return Err(StoreError::Invalid),
            OperationTemplate::Kafka(_) => return Err(StoreError::Invalid),
            OperationTemplate::Command(_) => return Err(StoreError::Invalid),
            OperationTemplate::DynamoDb(_) => return Err(StoreError::Invalid),
            OperationTemplate::Sqlite(_) => return Err(StoreError::Invalid),
            OperationTemplate::Mongo(_) => return Err(StoreError::Invalid),
            OperationTemplate::Redis(_) | OperationTemplate::Memcached(_) => {
                return Err(StoreError::Invalid)
            }
            OperationTemplate::Elasticsearch(_) | OperationTemplate::OpenSearch(_) => {
                return Err(StoreError::Invalid)
            }
        };
        let (policy_version, policy_json): (i64, String) = db
            .query_row("SELECT version,rules_json FROM policies WHERE connection_id=?1 ORDER BY version DESC LIMIT 1", [&source_connection_id], |row| Ok((row.get(0)?,row.get(1)?)))
            .map_err(|_| StoreError::Internal)?;
        let policy: PolicySet =
            serde_json::from_str(&policy_json).map_err(|_| StoreError::Internal)?;
        if !policy.valid() {
            return Err(StoreError::Unavailable);
        }
        let password = match &target {
            SimulationTarget::Postgres(_) => self.test_material(&input.test_connection_id)?.1,
            SimulationTarget::Http(_) => self.http_material(&input.test_connection_id)?.1,
        };
        Ok(SimulationMaterial {
            operation_id: operation_id.into(),
            revision,
            source_connection_id,
            test_connection_id: input.test_connection_id,
            policy_version,
            target,
            password,
            template,
            parameters: input.parameters,
            result_policy: policy.result,
            sampled_limit,
            risk,
        })
    }

    pub fn record_simulation(
        &self,
        actor: &Principal,
        material: &SimulationMaterial,
        outcome: ReadOutcome,
        inspected_rows: u64,
    ) -> Result<SimulationVerdict, StoreError> {
        let mut db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| StoreError::Internal)?;
        require_scope(&tx, actor, &material.source_connection_id, Role::Approve)?;
        require_scope(&tx, actor, &material.test_connection_id, Role::Approve)?;
        let test_target: bool = tx
            .query_row(
                "SELECT test_target FROM connections WHERE id=?1",
                [&material.test_connection_id],
                |row| row.get(0),
            )
            .map_err(|_| StoreError::Internal)?;
        if !test_target {
            return Err(StoreError::Conflict);
        }
        let latest: (i64, i64) = tx.query_row("SELECT o.current_revision,(SELECT max(version) FROM policies WHERE connection_id=o.connection_id) FROM operations o WHERE o.id=?1", [&material.operation_id], |row| Ok((row.get(0)?,row.get(1)?))).map_err(|_| StoreError::Internal)?;
        if latest != (material.revision, material.policy_version) {
            return Err(StoreError::Conflict);
        }
        let id = Uuid::new_v4().to_string();
        let external_write = matches!(&material.target, SimulationTarget::Http(_))
            && serde_json::from_value::<HttpTemplate>(material.template.clone())
                .is_ok_and(|template| template.effect == HttpEffect::ExternalWrite);
        let verdict = SimulationVerdict {
            id: id.clone(),
            operation_id: material.operation_id.clone(),
            revision: material.revision,
            test_connection_id: material.test_connection_id.clone(),
            policy_version: material.policy_version,
            outcome,
            inspected_rows,
            sampled_limit: material.sampled_limit,
            predicted_effect: if external_write {
                "external_write_on_test_target"
            } else {
                "read_only_on_test_target"
            },
            risk: material.risk.clone(),
            unknowns: if external_write {
                vec!["production_external_state", "remote_commit_after_timeout"]
            } else {
                vec![
                    "production_row_distribution",
                    "production_planner_cost",
                    "future_external_state",
                ]
            },
        };
        tx.execute("INSERT INTO simulation_runs(id,operation_id,revision,test_connection_id,actor_id,verdict_json) VALUES (?1,?2,?3,?4,?5,?6)", params![id,material.operation_id,material.revision,material.test_connection_id,actor.id,serde_json::to_string(&verdict).map_err(|_| StoreError::Internal)?]).map_err(|_| StoreError::Internal)?;
        tx.execute("INSERT INTO audit_events(id,correlation_id,actor_id,kind,connection_id,details_json,outcome) VALUES (?1,?2,?3,'operation_simulated',?4,?5,?6)",params![Uuid::new_v4().to_string(),id,actor.id,material.source_connection_id,serde_json::json!({"operation_id":material.operation_id,"revision":material.revision,"test_connection_id":material.test_connection_id}).to_string(),format!("{outcome:?}")]).map_err(|_| StoreError::Internal)?;
        tx.commit().map_err(|_| StoreError::Internal)?;
        Ok(verdict)
    }
}

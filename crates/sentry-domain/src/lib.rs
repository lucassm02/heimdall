//! Contracts shared by the HTTP gateway, future MCP adapter, and workers.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub const CONTRACT_VERSION: u16 = 2;

pub mod inspector;
pub mod transform;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdentityKind {
    Agent,
    Operator,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Execute,
    Approve,
    Administer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidRequest,
    Unauthorized,
    Forbidden,
    Conflict,
    RepeatedOperation,
    QueueBudgetExceeded,
    DispatchSuspended,
    StorageBusy,
    Unavailable,
    Internal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub contract_version: u16,
    pub code: ErrorCode,
    pub message: String,
    pub correlation_id: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationRequest {
    pub correlation_id: Uuid,
    pub session_id: Uuid,
    pub connection_id: Uuid,
    pub operation_id: Uuid,
    pub revision: u64,
    pub parameters: Value,
    pub purpose: String,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Received,
    Evaluating,
    AwaitingApproval,
    Denied,
    Authorized,
    Queued,
    Executing,
    CancellationRequested,
    Completed,
    Failed,
    CancelledConfirmed,
    OutcomeUnknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEvent {
    pub contract_version: u16,
    pub event_id: Uuid,
    pub correlation_id: Uuid,
    pub actor_id: Option<Uuid>,
    pub kind: EventKind,
    pub occurred_at: String,
    pub details: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerCommand {
    Ping {
        contract_version: u16,
        correlation_id: Uuid,
    },
    Execute {
        contract_version: u16,
        request: OperationRequest,
    },
    TestConnection {
        contract_version: u16,
        correlation_id: Uuid,
        host: String,
        port: u16,
        database: String,
        username: String,
        password: String,
    },
    TestSqlServer {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    TestMySql {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    TestOracle {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    TestCassandra {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    TestDynamoDb {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    TestS3 {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    TestSftp {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    TestSqs {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    TestRabbitMq {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    TestKafka {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
    },
    TestGraphQl {
        contract_version: u16,
        correlation_id: Uuid,
        endpoint: Value,
        password: String,
    },
    ExecuteRead {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        host: String,
        port: u16,
        database: String,
        username: String,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteHttp {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        bearer: String,
        template: Value,
        parameters: Value,
        idempotency_key: String,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteSqlServer {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteMySql {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteOracle {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteCassandra {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteDynamoDb {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteS3 {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteSftp {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteSqs {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        idempotency_key: String,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteRabbitMq {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteKafka {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        template: Value,
        parameters: Value,
        idempotency_key: String,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteGraphQl {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteSoap {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteGrpc {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteSqlite {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        allowed_root: String,
        protected_db: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteMongo {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteKeyValue {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        protocol: String,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    ExecuteElasticsearch {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    SimulateRead {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        host: String,
        port: u16,
        database: String,
        username: String,
        password: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    SimulateHttp {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        endpoint: Value,
        bearer: String,
        template: Value,
        parameters: Value,
        result_policy: inspector::ResultPolicy,
        deadline_epoch: i64,
    },
    Cancel {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerEvent {
    Pong {
        contract_version: u16,
        correlation_id: Uuid,
    },
    Rejected {
        contract_version: u16,
        correlation_id: Uuid,
        code: ErrorCode,
    },
    ConnectionTested {
        contract_version: u16,
        correlation_id: Uuid,
        ok: bool,
    },
    ReadStarted {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
    },
    ReadBatch {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        sequence: u32,
        rows: Vec<Value>,
    },
    ReadFinished {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        outcome: ReadOutcome,
        row_count: u64,
    },
    SimulationFinished {
        contract_version: u16,
        correlation_id: Uuid,
        attempt_id: Uuid,
        outcome: ReadOutcome,
        row_count: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadOutcome {
    Completed,
    CancelledConfirmed,
    CancelledLocal,
    OutcomeUnknown,
    ConfirmedWithoutResult,
    Failed,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_wire_contract_round_trips() {
        let command = WorkerCommand::Ping {
            contract_version: CONTRACT_VERSION,
            correlation_id: Uuid::new_v4(),
        };
        let wire = serde_json::to_string(&command).unwrap();
        assert!(matches!(
            serde_json::from_str::<WorkerCommand>(&wire).unwrap(),
            WorkerCommand::Ping { .. }
        ));
    }
}

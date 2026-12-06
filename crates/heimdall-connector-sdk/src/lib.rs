//! Versioned contract for connector implementations outside the Heimdall supervisor.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    future::Future,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;
use zeroize::Zeroizing;

pub const CONTRACT_VERSION: u16 = 1;
pub const MAX_BATCH_BYTES: usize = 64 * 1024;
pub const MAX_RESULT_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    Read,
    ExternalWrite,
    Consume,
    Acknowledge,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cancellation {
    Confirmed,
    LocalOnly,
    Unavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Consistency {
    Strong,
    Eventual,
    ServiceDefined,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Pagination {
    None,
    Cursor,
    Offset,
    Stream,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationCapability {
    pub name: String,
    pub effect: Effect,
    pub cancellation: Cancellation,
    pub pagination: Pagination,
    pub consistency: Consistency,
    pub max_rows: u32,
    pub max_bytes: u32,
    pub max_duration_ms: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectorManifest {
    pub contract_version: u16,
    pub kind: String,
    pub service: String,
    pub authentication: Vec<String>,
    pub operations: Vec<OperationCapability>,
}

impl ConnectorManifest {
    pub fn validate(&self) -> Result<(), ConnectorFailure> {
        if self.contract_version != CONTRACT_VERSION
            || !identifier(&self.kind)
            || self.service.is_empty()
            || self.service.len() > 80
            || self.authentication.len() > 8
            || self.authentication.iter().any(|mode| !identifier(mode))
            || self.operations.is_empty()
            || self.operations.len() > 32
        {
            return Err(ConnectorFailure::Invalid);
        }
        let mut seen = std::collections::HashSet::new();
        for operation in &self.operations {
            if !identifier(&operation.name)
                || !seen.insert(&operation.name)
                || operation.max_rows == 0
                || operation.max_rows > 10_000
                || operation.max_bytes == 0
                || operation.max_bytes as usize > MAX_RESULT_BYTES
                || operation.max_duration_ms == 0
                || operation.max_duration_ms > 300_000
            {
                return Err(ConnectorFailure::Invalid);
            }
        }
        Ok(())
    }

    pub fn operation(&self, name: &str) -> Option<&OperationCapability> {
        self.operations
            .iter()
            .find(|operation| operation.name == name)
    }
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 32
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

pub struct ExecutionRequest {
    pub correlation_id: Uuid,
    pub attempt_id: Uuid,
    pub operation: String,
    pub endpoint: Value,
    pub credential: Zeroizing<String>,
    pub parameters: Value,
    pub deadline_epoch: i64,
    pub max_rows: u32,
    pub max_bytes: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Completed,
    CancelledConfirmed,
    CancelledLocal,
    Failed,
    OutcomeUnknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorFailure {
    Invalid,
    LimitExceeded,
    DeadlineExceeded,
    CancelledLocal,
    Unavailable,
    Failed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExecutionSummary {
    pub outcome: Outcome,
    pub rows: u32,
    pub bytes: u32,
}

pub struct BatchSink {
    sender: mpsc::Sender<Vec<Value>>,
    cancel: watch::Receiver<bool>,
    deadline_epoch: i64,
    max_rows: u32,
    max_bytes: u32,
    rows: u32,
    bytes: u32,
}

impl BatchSink {
    pub fn new(
        sender: mpsc::Sender<Vec<Value>>,
        cancel: watch::Receiver<bool>,
        request: &ExecutionRequest,
    ) -> Result<Self, ConnectorFailure> {
        if request.max_rows == 0
            || request.max_rows > 10_000
            || request.max_bytes == 0
            || request.max_bytes as usize > MAX_RESULT_BYTES
            || request.deadline_epoch <= epoch()
        {
            return Err(ConnectorFailure::Invalid);
        }
        Ok(Self {
            sender,
            cancel,
            deadline_epoch: request.deadline_epoch,
            max_rows: request.max_rows,
            max_bytes: request.max_bytes,
            rows: 0,
            bytes: 0,
        })
    }

    pub async fn send(&mut self, rows: Vec<Value>) -> Result<(), ConnectorFailure> {
        if *self.cancel.borrow() {
            return Err(ConnectorFailure::CancelledLocal);
        }
        if epoch() >= self.deadline_epoch {
            return Err(ConnectorFailure::DeadlineExceeded);
        }
        if rows.is_empty() || rows.iter().any(|row| !row.is_object()) {
            return Err(ConnectorFailure::Invalid);
        }
        let bytes = serde_json::to_vec(&rows)
            .map_err(|_| ConnectorFailure::Invalid)?
            .len();
        let row_count = u32::try_from(rows.len()).map_err(|_| ConnectorFailure::LimitExceeded)?;
        if bytes > MAX_BATCH_BYTES
            || self.rows.saturating_add(row_count) > self.max_rows
            || u64::from(self.bytes) + bytes as u64 > u64::from(self.max_bytes)
        {
            return Err(ConnectorFailure::LimitExceeded);
        }
        tokio::select! {
            result = self.sender.send(rows) => result.map_err(|_|ConnectorFailure::Unavailable)?,
            _ = wait_for_cancel(&mut self.cancel) => return Err(ConnectorFailure::CancelledLocal),
            _ = tokio::time::sleep(Duration::from_secs(self.deadline_epoch.saturating_sub(epoch()) as u64)) => return Err(ConnectorFailure::DeadlineExceeded),
        }
        self.rows += row_count;
        self.bytes += bytes as u32;
        Ok(())
    }

    pub fn summary(&self, outcome: Outcome) -> ExecutionSummary {
        ExecutionSummary {
            outcome,
            rows: self.rows,
            bytes: self.bytes,
        }
    }
}

async fn wait_for_cancel(cancel: &mut watch::Receiver<bool>) {
    loop {
        if cancel.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
        if *cancel.borrow() {
            return;
        }
    }
}

pub trait Connector: Send + Sync {
    fn manifest(&self) -> ConnectorManifest;
    fn execute(
        &self,
        request: ExecutionRequest,
        cancel: watch::Receiver<bool>,
        sink: BatchSink,
    ) -> impl Future<Output = Result<ExecutionSummary, ConnectorFailure>> + Send;
}

#[derive(Debug, Eq, PartialEq)]
pub enum ConformanceError {
    InvalidManifest,
    UndeclaredOperation,
    InvalidRequest,
    Timeout,
    Connector(ConnectorFailure),
    SummaryMismatch,
}

pub struct ConformanceReport {
    pub summary: ExecutionSummary,
    pub batches: usize,
    pub rows: Vec<Value>,
}

pub async fn run_conformance<C: Connector>(
    connector: &C,
    request: ExecutionRequest,
    cancel: watch::Receiver<bool>,
) -> Result<ConformanceReport, ConformanceError> {
    let manifest = connector.manifest();
    manifest
        .validate()
        .map_err(|_| ConformanceError::InvalidManifest)?;
    let capability = manifest
        .operation(&request.operation)
        .ok_or(ConformanceError::UndeclaredOperation)?;
    if request.max_rows > capability.max_rows
        || request.max_bytes > capability.max_bytes
        || request.deadline_epoch <= epoch()
        || request.deadline_epoch > epoch() + i64::from(capability.max_duration_ms.div_ceil(1000))
    {
        return Err(ConformanceError::InvalidRequest);
    }
    let remaining = request.deadline_epoch.saturating_sub(epoch()) as u64;
    let (sender, mut receiver) = mpsc::channel(2);
    let sink = BatchSink::new(sender, cancel.clone(), &request)
        .map_err(|_| ConformanceError::InvalidRequest)?;
    let execution = connector.execute(request, cancel, sink);
    let collection = async move {
        let mut count = 0usize;
        let mut rows = 0u32;
        let mut bytes = 0u32;
        let mut values = Vec::new();
        while let Some(batch) = receiver.recv().await {
            rows = rows.saturating_add(batch.len() as u32);
            bytes = bytes.saturating_add(
                serde_json::to_vec(&batch)
                    .map(|wire| wire.len() as u32)
                    .unwrap_or(u32::MAX),
            );
            values.extend(batch);
            count += 1;
        }
        (count, rows, bytes, values)
    };
    let (result, (batches, rows, bytes, values)) =
        tokio::time::timeout(Duration::from_secs(remaining + 1), async {
            tokio::join!(execution, collection)
        })
        .await
        .map_err(|_| ConformanceError::Timeout)?;
    let summary = result.map_err(ConformanceError::Connector)?;
    if summary.rows != rows
        || summary.bytes != bytes
        || (summary.outcome == Outcome::Completed && rows > capability.max_rows)
    {
        return Err(ConformanceError::SummaryMismatch);
    }
    Ok(ConformanceReport {
        summary,
        batches,
        rows: values,
    })
}

fn epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn manifest() -> ConnectorManifest {
        ConnectorManifest {
            contract_version: CONTRACT_VERSION,
            kind: "fixture".into(),
            service: "Test service".into(),
            authentication: vec!["none".into()],
            operations: vec![OperationCapability {
                name: "read".into(),
                effect: Effect::Read,
                cancellation: Cancellation::LocalOnly,
                pagination: Pagination::None,
                consistency: Consistency::Strong,
                max_rows: 1,
                max_bytes: 1024,
                max_duration_ms: 5000,
            }],
        }
    }

    fn request() -> ExecutionRequest {
        ExecutionRequest {
            correlation_id: Uuid::new_v4(),
            attempt_id: Uuid::new_v4(),
            operation: "read".into(),
            endpoint: json!({"host":"127.0.0.1"}),
            credential: Zeroizing::new(String::new()),
            parameters: json!({}),
            deadline_epoch: epoch() + 4,
            max_rows: 1,
            max_bytes: 1024,
        }
    }

    struct MisreportingConnector;
    impl Connector for MisreportingConnector {
        fn manifest(&self) -> ConnectorManifest {
            manifest()
        }
        async fn execute(
            &self,
            _request: ExecutionRequest,
            _cancel: watch::Receiver<bool>,
            mut sink: BatchSink,
        ) -> Result<ExecutionSummary, ConnectorFailure> {
            sink.send(vec![json!({"value":1})]).await?;
            let mut summary = sink.summary(Outcome::Completed);
            summary.rows += 1;
            Ok(summary)
        }
    }

    #[test]
    fn manifest_rejects_unknown_fields_duplicates_and_excessive_limits() {
        assert!(manifest().validate().is_ok());
        let mut duplicate = manifest();
        duplicate.operations.push(duplicate.operations[0].clone());
        assert_eq!(duplicate.validate(), Err(ConnectorFailure::Invalid));
        let mut excessive = manifest();
        excessive.operations[0].max_bytes = MAX_RESULT_BYTES as u32 + 1;
        assert_eq!(excessive.validate(), Err(ConnectorFailure::Invalid));
        let mut old = manifest();
        old.contract_version = 0;
        assert_eq!(old.validate(), Err(ConnectorFailure::Invalid));
        let mut wire = serde_json::to_value(manifest()).unwrap();
        wire["undeclared"] = json!(true);
        assert!(serde_json::from_value::<ConnectorManifest>(wire).is_err());
    }

    #[tokio::test]
    async fn conformance_kit_rejects_a_connector_that_misreports_output() {
        let (_sender, cancel) = watch::channel(false);
        assert!(matches!(
            run_conformance(&MisreportingConnector, request(), cancel).await,
            Err(ConformanceError::SummaryMismatch)
        ));
    }
}

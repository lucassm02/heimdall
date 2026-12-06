//! External SDK example. This crate is not imported by the supervisor or worker.
use heimdall_connector_sdk::{
    BatchSink, Cancellation, Connector, ConnectorFailure, ConnectorManifest, Consistency, Effect,
    ExecutionRequest, ExecutionSummary, OperationCapability, Outcome, Pagination, CONTRACT_VERSION,
};
use serde_json::json;
use tokio::sync::watch;

pub struct EchoConnector;

impl Connector for EchoConnector {
    fn manifest(&self) -> ConnectorManifest {
        ConnectorManifest {
            contract_version: CONTRACT_VERSION,
            kind: "local_echo".into(),
            service: "SDK conformance example".into(),
            authentication: vec!["none".into()],
            operations: vec![OperationCapability {
                name: "echo".into(),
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

    async fn execute(
        &self,
        request: ExecutionRequest,
        _cancel: watch::Receiver<bool>,
        mut sink: BatchSink,
    ) -> Result<ExecutionSummary, ConnectorFailure> {
        if request.operation != "echo"
            || request.endpoint != json!({"kind":"local_echo"})
            || !request.credential.is_empty()
        {
            return Err(ConnectorFailure::Invalid);
        }
        let parameters = request
            .parameters
            .as_object()
            .ok_or(ConnectorFailure::Invalid)?;
        if parameters.len() != 1 {
            return Err(ConnectorFailure::Invalid);
        }
        let message = parameters
            .get("message")
            .and_then(|value| value.as_str())
            .ok_or(ConnectorFailure::Invalid)?;
        if message.len() > 128 {
            return Err(ConnectorFailure::LimitExceeded);
        }
        sink.send(vec![json!({"message":message})]).await?;
        Ok(sink.summary(Outcome::Completed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_connector_sdk::{run_conformance, ConformanceError};
    use serde_json::{json, Value};
    use std::time::{SystemTime, UNIX_EPOCH};
    use uuid::Uuid;
    use zeroize::Zeroizing;

    fn request(message: Value) -> ExecutionRequest {
        ExecutionRequest {
            correlation_id: Uuid::new_v4(),
            attempt_id: Uuid::new_v4(),
            operation: "echo".into(),
            endpoint: json!({"kind":"local_echo"}),
            credential: Zeroizing::new(String::new()),
            parameters: json!({"message":message}),
            deadline_epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 4,
            max_rows: 1,
            max_bytes: 1024,
        }
    }

    #[tokio::test]
    async fn external_example_passes_the_versioned_conformance_kit() {
        let (_, cancel) = watch::channel(false);
        let report = run_conformance(&EchoConnector, request(json!("safe")), cancel)
            .await
            .unwrap();
        assert_eq!(report.summary.outcome, Outcome::Completed);
        assert_eq!(report.batches, 1);
        assert_eq!(report.rows, vec![json!({"message":"safe"})]);

        let (_, cancel) = watch::channel(false);
        let mut unknown = request(json!("safe"));
        unknown.operation = "write".into();
        assert!(matches!(
            run_conformance(&EchoConnector, unknown, cancel).await,
            Err(ConformanceError::UndeclaredOperation)
        ));

        let (_, cancel) = watch::channel(false);
        let mut oversized = request(json!("safe"));
        oversized.max_rows = 2;
        assert!(matches!(
            run_conformance(&EchoConnector, oversized, cancel).await,
            Err(ConformanceError::InvalidRequest)
        ));

        let (_, cancel) = watch::channel(false);
        assert!(matches!(
            run_conformance(&EchoConnector, request(json!("x".repeat(129))), cancel).await,
            Err(ConformanceError::Connector(ConnectorFailure::LimitExceeded))
        ));

        let (cancel_tx, cancel) = watch::channel(false);
        cancel_tx.send(true).unwrap();
        assert!(matches!(
            run_conformance(&EchoConnector, request(json!("safe")), cancel).await,
            Err(ConformanceError::Connector(
                ConnectorFailure::CancelledLocal
            ))
        ));
    }
}

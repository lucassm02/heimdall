//! Versioned unary gRPC read contract for a bounded order-list schema.
use crate::api::auth::{ApiAuth, FixedHeaders};
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::ReadOutcome;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use tokio::{
    sync::{mpsc, watch},
    time::{timeout_at, Duration, Instant},
};
use tonic::{codegen::http::uri::PathAndQuery, transport::Endpoint, Code, Request};
use tonic_prost::ProstCodec;
use zeroize::Zeroizing;

const SERVICE: &str = "heimdall.orders.v1.OrderService";
const METHOD: &str = "ListOrders";
const MAX_MESSAGE_BYTES: usize = 1_048_576;

#[derive(Clone, PartialEq, prost::Message)]
pub struct ListRequest {
    #[prost(int32, tag = "1")]
    pub customer_id: i32,
    #[prost(uint32, tag = "2")]
    pub limit: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Order {
    #[prost(string, tag = "1")]
    pub status: String,
    #[prost(bool, tag = "2")]
    pub paid: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ListReply {
    #[prost(message, repeated, tag = "1")]
    pub orders: Vec<Order>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrpcEndpoint {
    pub host: String,
    pub port: u16,
    /// Before 1.1: whether the secret goes as a bearer token.
    #[serde(default)]
    pub bearer: bool,
    /// TLS mode (`require` or `verify`); absent means plain-text HTTP/2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<String>,
    /// How calls are signed; absent on connections from before 1.1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<ApiAuth>,
    /// Sent with every call. Not secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: FixedHeaders,
}

impl GrpcEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && crate::valid_tls(&self.tls)
            && self.signing().valid_for_web()
            // gRPC has neither a query string nor a body AWS could sign.
            && !matches!(
                self.signing(),
                ApiAuth::Aws { .. }
                    | ApiAuth::ApiKey {
                        place: crate::api::auth::KeyPlace::Query,
                        ..
                    }
            )
            && crate::api::auth::valid_headers(&self.headers)
    }

    pub fn signing(&self) -> ApiAuth {
        self.auth.clone().unwrap_or(if self.bearer {
            ApiAuth::Bearer
        } else {
            ApiAuth::None
        })
    }

    pub(crate) fn uri(&self) -> Option<String> {
        if !self.valid() {
            return None;
        }
        let host = crate::bracket(&self.host);
        let scheme = if self.tls.is_some() { "https" } else { "http" };
        Some(format!("{scheme}://{host}:{}", self.port))
    }

    /// Plain HTTP/2 through tonic, or TLS through Heimdall's rustls settings with ALPN h2.
    pub(crate) async fn channel(
        &self,
        endpoint: Endpoint,
    ) -> Result<tonic::transport::Channel, tonic::transport::Error> {
        let Some(mode) = self.tls.clone() else {
            return endpoint.connect().await;
        };
        let (host, port) = (self.host.clone(), self.port);
        let connector = tower::service_fn(move |_| {
            let (host, mode) = (host.clone(), mode.clone());
            async move {
                crate::open(&host, port, Some(&mode), &[b"h2"])
                    .await
                    .map(hyper_util::rt::TokioIo::new)
            }
        });
        endpoint.connect_with_connector(connector).await
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrpcEffect {
    Read,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrpcTemplate {
    pub service: String,
    pub method: String,
    pub effect: GrpcEffect,
    pub fields: Vec<String>,
    pub limit: u32,
    pub timeout_ms: u64,
}

impl GrpcTemplate {
    pub fn valid(&self) -> bool {
        self.service == SERVICE
            && self.method == METHOD
            && !self.fields.is_empty()
            && self.fields.len() <= 2
            && self
                .fields
                .iter()
                .all(|field| matches!(field.as_str(), "status" | "paid"))
            && self.fields.iter().collect::<BTreeSet<_>>().len() == self.fields.len()
            && (1..=1000).contains(&self.limit)
            && (100..=10_000).contains(&self.timeout_ms)
    }

    pub fn accepts(&self, input: &Value) -> bool {
        input.as_object().is_some_and(|map| {
            map.len() == 1
                && map
                    .get("customer_id")
                    .and_then(Value::as_i64)
                    .is_some_and(|id| i32::try_from(id).is_ok())
        })
    }

    pub fn field_names(&self) -> Vec<String> {
        self.fields.clone()
    }
}

pub struct GrpcJob {
    pub endpoint: GrpcEndpoint,
    pub bearer: Zeroizing<String>,
    pub template: GrpcTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn execute(
    job: GrpcJob,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.endpoint.valid()
        || !job.template.valid()
        || !job.template.accepts(&job.parameters)
        || !job.result_policy.valid()
    {
        return Err(ReadOutcome::Failed);
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if job.deadline_epoch <= now {
        return Err(ReadOutcome::Failed);
    }
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let cutoff = Instant::now()
        + Duration::from_millis(job.template.timeout_ms)
            .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let uri = job.endpoint.uri().ok_or(ReadOutcome::Failed)?;
    let endpoint = Endpoint::from_shared(uri)
        .map_err(|_| ReadOutcome::Failed)?
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_millis(job.template.timeout_ms));
    let channel = tokio::select! {
        result = timeout_at(cutoff, job.endpoint.channel(endpoint)) => result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?,
        _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
    };
    let mut client = tonic::client::Grpc::new(channel).max_decoding_message_size(MAX_MESSAGE_BYTES);
    tokio::select! {
        result = timeout_at(cutoff, client.ready()) => result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?,
        _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
    }
    let mut request = Request::new(ListRequest {
        customer_id: job.parameters["customer_id"]
            .as_i64()
            .ok_or(ReadOutcome::Failed)? as i32,
        limit: job.template.limit,
    });
    request.set_timeout(Duration::from_millis(job.template.timeout_ms));
    let signature = crate::api::auth::sign_template(
        &job.endpoint.signing(),
        &job.endpoint.headers,
        &job.bearer,
    )
    .await
    .ok_or(ReadOutcome::Failed)?;
    for (name, value) in &signature {
        let name: tonic::metadata::AsciiMetadataKey =
            name.parse().map_err(|_| ReadOutcome::Failed)?;
        let value = value.parse().map_err(|_| ReadOutcome::Failed)?;
        request.metadata_mut().insert(name, value);
    }
    let path = PathAndQuery::from_static("/heimdall.orders.v1.OrderService/ListOrders");
    let response = tokio::select! {
        result = timeout_at(cutoff, client.unary(request, path, ProstCodec::<ListRequest, ListReply>::default())) => {
            match result {
                Ok(Ok(value)) => value,
                Ok(Err(status)) if matches!(status.code(), Code::DeadlineExceeded | Code::Unavailable | Code::Cancelled | Code::Unknown) => return Err(ReadOutcome::OutcomeUnknown),
                Ok(Err(_)) => return Err(ReadOutcome::Failed),
                Err(_) => return Err(ReadOutcome::OutcomeUnknown),
            }
        },
        _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
    };
    let orders = response.into_inner().orders;
    if orders.len() > job.template.limit as usize {
        return Err(ReadOutcome::Failed);
    }
    let mut rows = Vec::with_capacity(orders.len());
    for order in orders {
        if order.status.len() > MAX_CELL_BYTES {
            return Err(ReadOutcome::Failed);
        }
        let mut row = Map::new();
        for field in &job.template.fields {
            match field.as_str() {
                "status" => {
                    row.insert(field.clone(), Value::String(order.status.clone()));
                }
                "paid" => {
                    row.insert(field.clone(), Value::Bool(order.paid));
                }
                _ => return Err(ReadOutcome::Failed),
            }
        }
        let safe = job
            .result_policy
            .inspect(
                &Value::Object(row),
                &job.template.fields,
                &Default::default(),
            )
            .map_err(|_| ReadOutcome::Failed)?;
        rows.push(safe);
    }
    let count = rows.len();
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    for row in rows {
        let size = serde_json::to_vec(&row)
            .map_err(|_| ReadOutcome::Failed)?
            .len();
        if size + 2 > MAX_BATCH_BYTES || total_bytes + size + 1 > MAX_RESULT_BYTES {
            return Err(ReadOutcome::Failed);
        }
        if batch_bytes + size + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
            timeout_at(cutoff, batches.send(std::mem::take(&mut batch)))
                .await
                .map_err(|_| ReadOutcome::Failed)?
                .map_err(|_| ReadOutcome::Failed)?;
            batch_bytes = 2;
        }
        batch_bytes += size + 1;
        total_bytes += size + 1;
        batch.push(row);
    }
    if !batch.is_empty() {
        timeout_at(cutoff, batches.send(batch))
            .await
            .map_err(|_| ReadOutcome::Failed)?
            .map_err(|_| ReadOutcome::Failed)?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_domain::inspector::{FieldAction, FieldRule};
    use serde_json::json;

    fn template() -> GrpcTemplate {
        GrpcTemplate {
            service: SERVICE.into(),
            method: METHOD.into(),
            effect: GrpcEffect::Read,
            fields: vec!["status".into(), "paid".into()],
            limit: 10,
            timeout_ms: 5000,
        }
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_GRPC_PORT and the gRPC fixture"]
    async fn real_grpc_reads_masks_and_classifies_timeouts() {
        let port: u16 = std::env::var("HEIMDALL_TEST_GRPC_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = GrpcEndpoint {
            tls: None,
            host: "127.0.0.1".into(),
            port,
            bearer: true,
            auth: None,
            headers: None,
        };
        let deadline = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 10
        };
        let make_job = |token: &str, customer_id: i64, policy: ResultPolicy| GrpcJob {
            endpoint: endpoint.clone(),
            bearer: Zeroizing::new(token.into()),
            template: template(),
            parameters: json!({"customer_id":customer_id}),
            result_policy: policy,
            deadline_epoch: deadline(),
        };
        let (_cancel_tx, cancel) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        assert_eq!(
            execute(
                make_job("heimdall-grpc-token", 7, ResultPolicy::default()),
                cancel,
                batch_tx
            )
            .await,
            Ok(2)
        );
        assert_eq!(
            batch_rx.recv().await.unwrap(),
            vec![
                json!({"status":"paid","paid":true}),
                json!({"status":"pending","paid":false})
            ]
        );
        let policy = ResultPolicy {
            fields: vec![
                FieldRule {
                    path: vec!["status".into()],
                    action: FieldAction::Mask,
                },
                FieldRule {
                    path: vec!["paid".into()],
                    action: FieldAction::Allow,
                },
            ],
        };
        let (_cancel_tx, cancel) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        assert_eq!(
            execute(make_job("heimdall-grpc-token", 7, policy), cancel, batch_tx).await,
            Ok(2)
        );
        assert_eq!(batch_rx.recv().await.unwrap()[0]["status"], "***");
        for (token, customer_id) in [
            ("wrong", 7),
            ("heimdall-grpc-token", 88),
            ("heimdall-grpc-token", 9),
        ] {
            let (_cancel_tx, cancel) = watch::channel(false);
            let (batch_tx, mut batch_rx) = mpsc::channel(2);
            assert_eq!(
                execute(
                    make_job(token, customer_id, ResultPolicy::default()),
                    cancel,
                    batch_tx
                )
                .await,
                Err(ReadOutcome::Failed)
            );
            assert!(batch_rx.try_recv().is_err());
        }
        let (_cancel_tx, cancel) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        let mut uncertain = make_job("heimdall-grpc-token", 77, ResultPolicy::default());
        uncertain.template.timeout_ms = 200;
        assert_eq!(
            execute(uncertain, cancel, batch_tx).await,
            Err(ReadOutcome::OutcomeUnknown)
        );
        assert!(batch_rx.try_recv().is_err());
        let (_cancel_tx, cancel) = watch::channel(true);
        let (batch_tx, _) = mpsc::channel(1);
        assert_eq!(
            execute(
                make_job("heimdall-grpc-token", 7, ResultPolicy::default()),
                cancel,
                batch_tx
            )
            .await,
            Err(ReadOutcome::CancelledLocal)
        );
    }
    #[test]
    fn only_versioned_unary_schema_and_bounded_projection_are_accepted() {
        let template = GrpcTemplate {
            service: SERVICE.into(),
            method: METHOD.into(),
            effect: GrpcEffect::Read,
            fields: vec!["status".into(), "paid".into()],
            limit: 10,
            timeout_ms: 1000,
        };
        assert!(template.valid());
        assert!(template.accepts(&json!({"customer_id":7})));
        let mut unsafe_template = template;
        unsafe_template.service = "other.Service".into();
        assert!(!unsafe_template.valid());
    }
}

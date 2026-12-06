//! Fixed-queue SQS operations with explicit publish, consume and acknowledge scopes.
use aws_sdk_sqs::{
    config::{retry::RetryConfig, BehaviorVersion, Credentials, Region},
    Client,
};
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES};
use heimdall_domain::ReadOutcome;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{
    sync::{mpsc, watch},
    time::{timeout, timeout_at, Duration, Instant},
};
use zeroize::Zeroizing;

const MAX_MESSAGE_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqsEndpoint {
    pub host: String,
    pub port: u16,
    pub region: String,
    pub access_key_id: String,
    /// HTTPS instead of HTTP; absent means HTTP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub https: Option<bool>,
}

impl SqsEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && !self.region.is_empty()
            && self.region.len() <= 32
            && self
                .region
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
            && !self.access_key_id.is_empty()
            && self.access_key_id.len() <= 128
            && self
                .access_key_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric())
    }

    fn client(&self, secret: &str) -> Option<Client> {
        if !self.valid() || secret.is_empty() || secret.len() > 4096 {
            return None;
        }
        let host = crate::bracket(&self.host);
        let config = aws_sdk_sqs::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(self.region.clone()))
            .endpoint_url(format!(
                "{}://{host}:{}",
                crate::scheme(self.https),
                self.port
            ))
            .credentials_provider(Credentials::new(
                self.access_key_id.clone(),
                secret.to_owned(),
                None,
                None,
                "heimdall_vault",
            ))
            .retry_config(RetryConfig::disabled())
            .build();
        Some(Client::from_conf(config))
    }

    fn local_queue_url(&self, raw: &str, queue_name: &str) -> Option<String> {
        let Ok(url) = reqwest::Url::parse(raw) else {
            return None;
        };
        let segments = url.path_segments()?.collect::<Vec<_>>();
        if url.scheme() != crate::scheme(self.https)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || segments.len() != 2
            || segments[0].len() != 12
            || !segments[0].bytes().all(|c| c.is_ascii_digit())
            || segments[1] != queue_name
        {
            return None;
        }
        let host = crate::bracket(&self.host);
        Some(format!(
            "{}://{host}:{}{}",
            crate::scheme(self.https),
            self.port,
            url.path()
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SqsAction {
    Publish,
    Consume,
    Acknowledge,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqsTemplate {
    pub queue_name: String,
    pub action: SqsAction,
    pub max_message_bytes: u32,
    pub timeout_ms: u64,
    pub visibility_timeout_seconds: Option<i32>,
    pub message_group_id: Option<String>,
}

impl SqsTemplate {
    pub fn valid(&self) -> bool {
        let fifo = self.queue_name.ends_with(".fifo");
        !self.queue_name.is_empty()
            && self.queue_name.len() <= 80
            && self
                .queue_name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
            && !self.queue_name.starts_with('.')
            && (1..=MAX_MESSAGE_BYTES as u32).contains(&self.max_message_bytes)
            && (100..=30_000).contains(&self.timeout_ms)
            && match self.action {
                SqsAction::Consume => {
                    self.visibility_timeout_seconds
                        .is_some_and(|v| (30..=43_200).contains(&v))
                        && self.message_group_id.is_none()
                }
                SqsAction::Publish => {
                    self.visibility_timeout_seconds.is_none()
                        && match &self.message_group_id {
                            Some(group) => {
                                fifo && !group.is_empty()
                                    && group.len() <= 128
                                    && group.bytes().all(|c| c.is_ascii_graphic())
                            }
                            None => !fifo,
                        }
                }
                SqsAction::Acknowledge => {
                    self.visibility_timeout_seconds.is_none() && self.message_group_id.is_none()
                }
            }
    }

    pub fn accepts(&self, parameters: &Value) -> bool {
        let Some(input) = parameters.as_object() else {
            return false;
        };
        match self.action {
            SqsAction::Publish => {
                input.len() == 1
                    && input.get("body").and_then(Value::as_str).is_some_and(|v| {
                        !v.is_empty()
                            && v.len() <= self.max_message_bytes as usize
                            && v.len() <= MAX_CELL_BYTES
                    })
            }
            SqsAction::Consume => input.is_empty(),
            SqsAction::Acknowledge => {
                input.len() == 1
                    && input
                        .get("receipt_handle")
                        .and_then(Value::as_str)
                        .is_some_and(|v| !v.is_empty() && v.len() <= 4096)
            }
        }
    }

    pub fn field_names(&self) -> Vec<String> {
        match self.action {
            SqsAction::Publish => vec!["message_id".into()],
            SqsAction::Consume => vec!["message_id".into(), "body".into(), "receipt_handle".into()],
            SqsAction::Acknowledge => vec!["acknowledged".into()],
        }
    }
}

pub struct SqsJob {
    pub endpoint: SqsEndpoint,
    pub secret: Zeroizing<String>,
    pub template: SqsTemplate,
    pub parameters: Value,
    pub idempotency_key: String,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn test_connection(endpoint: SqsEndpoint, secret: Zeroizing<String>) -> bool {
    let Some(client) = endpoint.client(&secret) else {
        return false;
    };
    timeout(
        Duration::from_secs(5),
        client.list_queues().max_results(1).send(),
    )
    .await
    .is_ok_and(|result| result.is_ok())
}

pub async fn execute(
    job: SqsJob,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.template.valid() || !job.template.accepts(&job.parameters) || !job.result_policy.valid()
    {
        return Err(ReadOutcome::Failed);
    }
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let client = job
        .endpoint
        .client(&job.secret)
        .ok_or(ReadOutcome::Failed)?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if now >= job.deadline_epoch {
        return Err(ReadOutcome::Failed);
    }
    let cutoff = Instant::now()
        + Duration::from_millis(job.template.timeout_ms)
            .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let url = tokio::select! {
        result = timeout_at(cutoff, client.get_queue_url().queue_name(&job.template.queue_name).send()) => result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?.queue_url().ok_or(ReadOutcome::Failed)?.to_owned(),
        _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
    };
    let url = job
        .endpoint
        .local_queue_url(&url, &job.template.queue_name)
        .ok_or(ReadOutcome::Failed)?;
    let row = match job.template.action {
        SqsAction::Publish => {
            let body = job.parameters["body"].as_str().ok_or(ReadOutcome::Failed)?;
            let mut request = client.send_message().queue_url(&url).message_body(body);
            if let Some(group) = &job.template.message_group_id {
                request = request
                    .message_group_id(group)
                    .message_deduplication_id(&job.idempotency_key);
            }
            let result = tokio::select! {
                result = timeout_at(cutoff, request.send()) => result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?,
                _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
            };
            Some(json!({"message_id": result.message_id().ok_or(ReadOutcome::OutcomeUnknown)?}))
        }
        SqsAction::Consume => {
            let result = tokio::select! {
                result = timeout_at(cutoff, client.receive_message().queue_url(&url).max_number_of_messages(1).wait_time_seconds(0).visibility_timeout(job.template.visibility_timeout_seconds.ok_or(ReadOutcome::Failed)?).send()) => result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?,
                _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
            };
            let mut messages = result.messages().iter();
            let row = messages.next().map(|message| {
                let body = message.body().ok_or(ReadOutcome::OutcomeUnknown)?;
                if body.len() > job.template.max_message_bytes as usize || body.len() > MAX_CELL_BYTES {
                    return Err(ReadOutcome::OutcomeUnknown);
                }
                let handle = message.receipt_handle().ok_or(ReadOutcome::OutcomeUnknown)?;
                if handle.len() > MAX_CELL_BYTES {
                    return Err(ReadOutcome::OutcomeUnknown);
                }
                Ok(json!({"message_id": message.message_id().ok_or(ReadOutcome::OutcomeUnknown)?, "body": body, "receipt_handle": handle}))
            }).transpose()?;
            if messages.next().is_some() {
                return Err(ReadOutcome::OutcomeUnknown);
            }
            row
        }
        SqsAction::Acknowledge => {
            let handle = job.parameters["receipt_handle"]
                .as_str()
                .ok_or(ReadOutcome::Failed)?;
            tokio::select! {
                result = timeout_at(cutoff, client.delete_message().queue_url(&url).receipt_handle(handle).send()) => { result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?; },
                _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
            }
            Some(json!({"acknowledged": true}))
        }
    };
    let Some(row) = row else { return Ok(0) };
    let safe = job
        .result_policy
        .inspect(&row, &job.template.field_names(), &Default::default())
        .map_err(|_| ReadOutcome::OutcomeUnknown)?;
    if serde_json::to_vec(&safe)
        .map_err(|_| ReadOutcome::OutcomeUnknown)?
        .len()
        + 2
        > MAX_BATCH_BYTES
    {
        return Err(ReadOutcome::OutcomeUnknown);
    }
    timeout_at(cutoff, batches.send(vec![safe]))
        .await
        .map_err(|_| ReadOutcome::OutcomeUnknown)?
        .map_err(|_| ReadOutcome::OutcomeUnknown)?;
    Ok(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_domain::inspector::{FieldAction, FieldRule};

    #[test]
    fn scopes_and_parameters_are_distinct() {
        let template = SqsTemplate {
            queue_name: "orders.fifo".into(),
            action: SqsAction::Publish,
            max_message_bytes: 1024,
            timeout_ms: 1000,
            visibility_timeout_seconds: None,
            message_group_id: Some("orders".into()),
        };
        assert!(template.valid());
        assert!(template.accepts(&json!({"body":"hello"})));
        assert!(!template.accepts(&json!({"receipt_handle":"secret"})));
        let receive = SqsTemplate {
            action: SqsAction::Consume,
            visibility_timeout_seconds: Some(30),
            message_group_id: None,
            ..template.clone()
        };
        assert!(receive.valid());
        assert!(receive.accepts(&json!({})));
        assert!(!receive.accepts(&json!({"body":"hello"})));
        let ack = SqsTemplate {
            action: SqsAction::Acknowledge,
            visibility_timeout_seconds: None,
            ..receive
        };
        assert!(ack.valid());
        assert!(ack.accepts(&json!({"receipt_handle":"opaque"})));
        assert!(!ack.accepts(&json!({"body":"hello"})));
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_SQS_PORT and ElasticMQ with heimdall-fixture queue"]
    async fn real_sqs_publishes_consumes_and_acknowledges_separately() {
        let port = std::env::var("HEIMDALL_TEST_SQS_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = SqsEndpoint {
            https: None,
            host: "127.0.0.1".into(),
            port,
            region: "us-east-1".into(),
            access_key_id: "test".into(),
        };
        let secret = Zeroizing::new("test".to_owned());
        assert!(test_connection(endpoint.clone(), secret.clone()).await);
        let template = |action, visibility_timeout_seconds| SqsTemplate {
            queue_name: "heimdall-fixture".into(),
            action,
            max_message_bytes: 1024,
            timeout_ms: 5000,
            visibility_timeout_seconds,
            message_group_id: None,
        };
        let deadline = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 15
        };
        let run = |template: SqsTemplate, parameters: Value, result_policy: ResultPolicy| {
            let endpoint = endpoint.clone();
            let secret = secret.clone();
            async move {
                let (_cancel_tx, cancel_rx) = watch::channel(false);
                let (batch_tx, mut batch_rx) = mpsc::channel(1);
                let result = execute(
                    SqsJob {
                        endpoint,
                        secret,
                        template,
                        parameters,
                        idempotency_key: "fixture-publish-1".into(),
                        result_policy,
                        deadline_epoch: deadline(),
                    },
                    cancel_rx,
                    batch_tx,
                )
                .await;
                (result, batch_rx.recv().await)
            }
        };
        let (result, row) = run(
            template(SqsAction::Publish, None),
            json!({"body":"private fixture"}),
            ResultPolicy::default(),
        )
        .await;
        assert_eq!(result, Ok(1));
        assert!(row.unwrap()[0]["message_id"].is_string());
        let policy = ResultPolicy {
            fields: vec![
                FieldRule {
                    path: vec!["message_id".into()],
                    action: FieldAction::Allow,
                },
                FieldRule {
                    path: vec!["body".into()],
                    action: FieldAction::Mask,
                },
                FieldRule {
                    path: vec!["receipt_handle".into()],
                    action: FieldAction::Allow,
                },
            ],
        };
        let (result, row) = run(template(SqsAction::Consume, Some(30)), json!({}), policy).await;
        assert_eq!(result, Ok(1));
        let row = row.unwrap().remove(0);
        assert_ne!(row["body"], "private fixture");
        let handle = row["receipt_handle"].as_str().unwrap();
        let (result, row) = run(
            template(SqsAction::Acknowledge, None),
            json!({"receipt_handle":handle}),
            ResultPolicy::default(),
        )
        .await;
        assert_eq!(result, Ok(1));
        assert_eq!(row.unwrap()[0]["acknowledged"], true);
        let (result, row) = run(
            template(SqsAction::Consume, Some(30)),
            json!({}),
            ResultPolicy::default(),
        )
        .await;
        assert_eq!(result, Ok(0));
        assert!(row.is_none());
    }
}

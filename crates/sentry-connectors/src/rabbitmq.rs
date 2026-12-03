//! Bounded AMQP operations on one declared queue and the default exchange.
use lapin::{
    options::{
        BasicAckOptions, BasicGetOptions, BasicNackOptions, BasicPublishOptions,
        ConfirmSelectOptions, QueueDeclareOptions,
    },
    publisher_confirm::Confirmation,
    types::FieldTable,
    BasicProperties, Connection, ConnectionProperties,
};
use sentry_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES};
use sentry_domain::ReadOutcome;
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
pub struct RabbitEndpoint {
    pub host: String,
    pub port: u16,
    pub username: String,
}

impl RabbitEndpoint {
    pub fn valid(&self) -> bool {
        matches!(self.host.as_str(), "127.0.0.1" | "::1" | "localhost")
            && self.port != 0
            && !self.username.is_empty()
            && self.username.len() <= 64
            && self
                .username
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_')
    }

    fn url(&self, password: &str) -> Option<String> {
        if !self.valid() || password.is_empty() || password.len() > 4096 {
            return None;
        }
        let host = if self.host == "::1" {
            "[::1]"
        } else {
            &self.host
        };
        let mut url = reqwest::Url::parse(&format!("amqp://{host}:{}/%2f", self.port)).ok()?;
        url.set_username(&self.username).ok()?;
        url.set_password(Some(password)).ok()?;
        Some(url.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RabbitAction {
    Publish,
    Consume,
    ConsumeConfirm,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RabbitTemplate {
    pub queue: String,
    pub action: RabbitAction,
    pub max_message_bytes: u32,
    pub timeout_ms: u64,
}

impl RabbitTemplate {
    pub fn valid(&self) -> bool {
        !self.queue.is_empty()
            && self.queue.len() <= 128
            && self
                .queue
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
            && (1..=MAX_MESSAGE_BYTES as u32).contains(&self.max_message_bytes)
            && (100..=30_000).contains(&self.timeout_ms)
    }

    pub fn accepts(&self, parameters: &Value) -> bool {
        let Some(input) = parameters.as_object() else {
            return false;
        };
        match self.action {
            RabbitAction::Publish => {
                input.len() == 1
                    && input
                        .get("body")
                        .and_then(Value::as_str)
                        .is_some_and(|body| {
                            !body.is_empty()
                                && body.len() <= self.max_message_bytes as usize
                                && body.len() <= MAX_CELL_BYTES
                        })
            }
            RabbitAction::Consume | RabbitAction::ConsumeConfirm => input.is_empty(),
        }
    }

    pub fn field_names(&self) -> Vec<String> {
        match self.action {
            RabbitAction::Publish => vec!["confirmed".into()],
            RabbitAction::Consume | RabbitAction::ConsumeConfirm => {
                vec!["body".into(), "redelivered".into(), "acknowledged".into()]
            }
        }
    }
}

pub struct RabbitJob {
    pub endpoint: RabbitEndpoint,
    pub password: Zeroizing<String>,
    pub template: RabbitTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn test_connection(endpoint: RabbitEndpoint, password: Zeroizing<String>) -> bool {
    let Some(url) = endpoint.url(&password) else {
        return false;
    };
    timeout(
        Duration::from_secs(5),
        Connection::connect(&url, ConnectionProperties::default()),
    )
    .await
    .is_ok_and(|result| result.is_ok())
}

pub async fn execute(
    job: RabbitJob,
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
    let url = job.endpoint.url(&job.password).ok_or(ReadOutcome::Failed)?;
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
    let connection = tokio::select! {
        result = timeout_at(cutoff, Connection::connect(&url, ConnectionProperties::default())) => result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?,
        _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
    };
    let channel = timeout_at(cutoff, connection.create_channel())
        .await
        .map_err(|_| ReadOutcome::Failed)?
        .map_err(|_| ReadOutcome::Failed)?;
    timeout_at(
        cutoff,
        channel.queue_declare(
            &job.template.queue,
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            FieldTable::default(),
        ),
    )
    .await
    .map_err(|_| ReadOutcome::Failed)?
    .map_err(|_| ReadOutcome::Failed)?;
    let row = match job.template.action {
        RabbitAction::Publish => {
            let body = job.parameters["body"].as_str().ok_or(ReadOutcome::Failed)?;
            timeout_at(
                cutoff,
                channel.confirm_select(ConfirmSelectOptions::default()),
            )
            .await
            .map_err(|_| ReadOutcome::Failed)?
            .map_err(|_| ReadOutcome::Failed)?;
            let confirm = tokio::select! {
                result = timeout_at(cutoff, channel.basic_publish("", &job.template.queue, BasicPublishOptions { mandatory: true, ..Default::default() }, body.as_bytes(), BasicProperties::default().with_delivery_mode(2))) => result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?,
                _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
            };
            let confirmation = tokio::select! {
                result = timeout_at(cutoff, confirm) => result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?,
                _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
            };
            if !matches!(confirmation, Confirmation::Ack(None)) {
                return Err(ReadOutcome::OutcomeUnknown);
            }
            Some(json!({"confirmed": true}))
        }
        RabbitAction::Consume | RabbitAction::ConsumeConfirm => {
            let message = tokio::select! {
                result = timeout_at(cutoff, channel.basic_get(&job.template.queue, BasicGetOptions { no_ack: false })) => result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?,
                _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
            };
            let Some(message) = message else { return Ok(0) };
            if message.data.len() > job.template.max_message_bytes as usize
                || message.data.len() > MAX_CELL_BYTES
            {
                let _ = message
                    .nack(BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    })
                    .await;
                return Err(ReadOutcome::OutcomeUnknown);
            }
            let body =
                std::str::from_utf8(&message.data).map_err(|_| ReadOutcome::OutcomeUnknown)?;
            let acknowledged = job.template.action == RabbitAction::ConsumeConfirm;
            let row = json!({"body": body, "redelivered": message.redelivered, "acknowledged": acknowledged});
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
            tokio::select! {
                result = timeout_at(cutoff, async {
                    if acknowledged {
                        message.ack(BasicAckOptions::default()).await
                    } else {
                        message.nack(BasicNackOptions { requeue: true, ..Default::default() }).await
                    }
                }) => result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?,
                _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
            }
            Some(safe)
        }
    };
    let Some(row) = row else { return Ok(0) };
    let safe = if job.template.action == RabbitAction::Publish {
        job.result_policy
            .inspect(&row, &job.template.field_names(), &Default::default())
            .map_err(|_| ReadOutcome::OutcomeUnknown)?
    } else {
        row
    };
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
    use sentry_domain::inspector::{FieldAction, FieldRule};

    #[test]
    fn distinct_actions_require_fixed_queue_and_typed_parameters() {
        let template = RabbitTemplate {
            queue: "sentry_fixture".into(),
            action: RabbitAction::Publish,
            max_message_bytes: 1024,
            timeout_ms: 1000,
        };
        assert!(template.valid());
        assert!(template.accepts(&json!({"body":"hello"})));
        assert!(!template.accepts(&json!({})));
        let consume = RabbitTemplate {
            action: RabbitAction::Consume,
            ..template.clone()
        };
        assert!(consume.accepts(&json!({})));
        assert!(!consume.accepts(&json!({"body":"hello"})));
        let confirm = RabbitTemplate {
            action: RabbitAction::ConsumeConfirm,
            ..template
        };
        assert!(confirm.accepts(&json!({})));
    }

    #[tokio::test]
    #[ignore = "requires SENTRY_TEST_RABBIT_PORT and a local RabbitMQ sentry_fixture queue"]
    async fn real_rabbitmq_separates_publish_consume_and_confirmation() {
        let port = std::env::var("SENTRY_TEST_RABBIT_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = RabbitEndpoint {
            host: "127.0.0.1".into(),
            port,
            username: "sentry".into(),
        };
        let password = Zeroizing::new("sentrypass".to_owned());
        assert!(test_connection(endpoint.clone(), password.clone()).await);
        assert!(!test_connection(endpoint.clone(), Zeroizing::new("wrong".into())).await);
        let template = |action| RabbitTemplate {
            queue: "sentry_fixture".into(),
            action,
            max_message_bytes: 1024,
            timeout_ms: 5000,
        };
        let run = |template: RabbitTemplate, parameters: Value, result_policy: ResultPolicy| {
            let endpoint = endpoint.clone();
            let password = password.clone();
            async move {
                let (_cancel_tx, cancel_rx) = watch::channel(false);
                let (batch_tx, mut batch_rx) = mpsc::channel(1);
                let deadline_epoch = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64
                    + 15;
                let outcome = execute(
                    RabbitJob {
                        endpoint,
                        password,
                        template,
                        parameters,
                        result_policy,
                        deadline_epoch,
                    },
                    cancel_rx,
                    batch_tx,
                )
                .await;
                (outcome, batch_rx.recv().await)
            }
        };
        let (result, row) = run(
            template(RabbitAction::Publish),
            json!({"body":"private fixture"}),
            ResultPolicy::default(),
        )
        .await;
        assert_eq!(result, Ok(1));
        assert_eq!(row.unwrap()[0]["confirmed"], true);
        let policy = ResultPolicy {
            fields: vec![
                FieldRule {
                    path: vec!["body".into()],
                    action: FieldAction::Mask,
                },
                FieldRule {
                    path: vec!["redelivered".into()],
                    action: FieldAction::Allow,
                },
                FieldRule {
                    path: vec!["acknowledged".into()],
                    action: FieldAction::Allow,
                },
            ],
        };
        let (result, row) = run(template(RabbitAction::Consume), json!({}), policy).await;
        assert_eq!(result, Ok(1));
        let row = row.unwrap().remove(0);
        assert_ne!(row["body"], "private fixture");
        assert_eq!(row["acknowledged"], false);
        let (result, row) = run(
            template(RabbitAction::ConsumeConfirm),
            json!({}),
            ResultPolicy::default(),
        )
        .await;
        assert_eq!(result, Ok(1));
        let row = row.unwrap().remove(0);
        assert_eq!(row["body"], "private fixture");
        assert_eq!(row["acknowledged"], true);
        let (result, row) = run(
            template(RabbitAction::Consume),
            json!({}),
            ResultPolicy::default(),
        )
        .await;
        assert_eq!(result, Ok(0));
        assert!(row.is_none());
    }
}

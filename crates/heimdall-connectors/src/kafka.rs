//! Bounded, single-partition Kafka operations with explicit offset commits.
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES};
use heimdall_domain::ReadOutcome;
use rdkafka::{
    config::ClientConfig,
    consumer::{BaseConsumer, CommitMode, Consumer, StreamConsumer},
    message::Message,
    producer::{FutureProducer, FutureRecord},
    topic_partition_list::{Offset, TopicPartitionList},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::{
    sync::{mpsc, watch},
    time::{timeout_at, Duration, Instant},
};

const MAX_MESSAGE_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaEndpoint {
    pub host: String,
    pub port: u16,
    /// TLS mode (`require` or `verify`); absent means plain text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<String>,
    /// SASL mechanism (`PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`), with `username` and
    /// the connection's password; absent means no authentication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sasl_mechanism: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
}

pub const SASL_MECHANISMS: [&str; 3] = ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"];

impl KafkaEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && crate::valid_tls(&self.tls)
            && match (&self.sasl_mechanism, &self.username) {
                (None, None) => true,
                (Some(mechanism), Some(user)) => {
                    SASL_MECHANISMS.contains(&mechanism.as_str())
                        && !user.is_empty()
                        && user.len() <= 256
                        && !user.chars().any(char::is_control)
                }
                _ => false,
            }
    }

    /// Whether the connection signs in, and so needs a password in the vault.
    pub fn authenticated(&self) -> bool {
        self.sasl_mechanism.is_some()
    }

    /// librdkafka settings for the broker address, TLS and SASL.
    pub(crate) fn client(&self, password: &str) -> Option<ClientConfig> {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", self.bootstrap()?);
        let protocol = match (self.tls.is_some(), self.authenticated()) {
            (false, false) => "plaintext",
            (true, false) => "ssl",
            (false, true) => "sasl_plaintext",
            (true, true) => "sasl_ssl",
        };
        config.set("security.protocol", protocol);
        match self.tls.as_deref() {
            Some("verify") => {
                // The vendored OpenSSL knows no system store; probe finds it on Linux.
                // Windows reads its own Root store by default.
                #[cfg(not(windows))]
                config.set("ssl.ca.location", "probe");
                config.set("ssl.endpoint.identification.algorithm", "https");
            }
            Some(_) => {
                config
                    .set("enable.ssl.certificate.verification", "false")
                    .set("ssl.endpoint.identification.algorithm", "none");
            }
            None => {}
        }
        if let (Some(mechanism), Some(user)) = (&self.sasl_mechanism, &self.username) {
            if password.is_empty() || password.len() > 4096 {
                return None;
            }
            config
                .set("sasl.mechanism", mechanism)
                .set("sasl.username", user)
                .set("sasl.password", password);
        }
        Some(config)
    }

    fn bootstrap(&self) -> Option<String> {
        if !self.valid() {
            return None;
        }
        let host = crate::bracket(&self.host);
        Some(format!("{host}:{}", self.port))
    }

    fn metadata_safe(&self, metadata: &rdkafka::metadata::Metadata) -> bool {
        !metadata.brokers().is_empty()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KafkaAction {
    Publish,
    Consume,
    ConsumeConfirm,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaTemplate {
    pub topic: String,
    pub action: KafkaAction,
    pub group_id: Option<String>,
    pub max_message_bytes: u32,
    pub timeout_ms: u64,
}

impl KafkaTemplate {
    pub fn valid(&self) -> bool {
        !self.topic.is_empty()
            && self.topic.len() <= 128
            && self
                .topic
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
            && match self.action {
                KafkaAction::Publish => self.group_id.is_none(),
                KafkaAction::Consume | KafkaAction::ConsumeConfirm => {
                    self.group_id.as_ref().is_some_and(|group| {
                        !group.is_empty()
                            && group.len() <= 128
                            && group
                                .bytes()
                                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                    })
                }
            }
            && (1..=MAX_MESSAGE_BYTES as u32).contains(&self.max_message_bytes)
            && (1_000..=30_000).contains(&self.timeout_ms)
    }

    pub fn accepts(&self, parameters: &Value) -> bool {
        let Some(input) = parameters.as_object() else {
            return false;
        };
        match self.action {
            KafkaAction::Publish => {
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
            KafkaAction::Consume | KafkaAction::ConsumeConfirm => input.is_empty(),
        }
    }

    pub fn field_names(&self) -> Vec<String> {
        match self.action {
            KafkaAction::Publish => vec!["partition".into(), "offset".into()],
            KafkaAction::Consume | KafkaAction::ConsumeConfirm => vec![
                "body".into(),
                "partition".into(),
                "offset".into(),
                "committed".into(),
            ],
        }
    }
}

pub struct KafkaJob {
    pub endpoint: KafkaEndpoint,
    /// The SASL password; empty when the connection does not sign in.
    pub password: zeroize::Zeroizing<String>,
    pub template: KafkaTemplate,
    pub parameters: Value,
    pub idempotency_key: String,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

fn metadata(
    endpoint: &KafkaEndpoint,
    password: &str,
    topic: Option<&str>,
) -> Option<rdkafka::metadata::Metadata> {
    let mut config = endpoint.client(password)?;
    config
        .set("group.id", "heimdall_metadata_probe")
        .set("allow.auto.create.topics", "false")
        .set("socket.timeout.ms", "3000");
    let consumer: BaseConsumer = config.create().ok()?;
    let metadata = consumer
        .fetch_metadata(topic, Duration::from_secs(3))
        .ok()?;
    if !endpoint.metadata_safe(&metadata) {
        return None;
    }
    if let Some(topic) = topic {
        let topic = metadata.topics().iter().find(|item| item.name() == topic)?;
        if topic.error().is_some()
            || topic.partitions().len() != 1
            || topic.partitions()[0].id() != 0
        {
            return None;
        }
    }
    Some(metadata)
}

pub async fn test_connection(
    endpoint: KafkaEndpoint,
    password: zeroize::Zeroizing<String>,
) -> bool {
    if !endpoint.valid() {
        return false;
    }
    tokio::task::spawn_blocking(move || metadata(&endpoint, &password, None).is_some())
        .await
        .unwrap_or(false)
}

pub async fn execute(
    job: KafkaJob,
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
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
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
    let endpoint = job.endpoint.clone();
    let password = job.password.clone();
    let topic = job.template.topic.clone();
    let ready = tokio::select! {
        result = timeout_at(cutoff, tokio::task::spawn_blocking(move || metadata(&endpoint, &password, Some(&topic)).is_some())) => result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?,
        _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
    };
    if !ready {
        return Err(ReadOutcome::Failed);
    }
    let row = match job.template.action {
        KafkaAction::Publish => {
            let body = job.parameters["body"].as_str().ok_or(ReadOutcome::Failed)?;
            let mut config = job
                .endpoint
                .client(&job.password)
                .ok_or(ReadOutcome::Failed)?;
            config
                .set("acks", "all")
                .set("enable.idempotence", "true")
                .set("allow.auto.create.topics", "false")
                .set("message.timeout.ms", job.template.timeout_ms.to_string());
            let producer: FutureProducer = config.create().map_err(|_| ReadOutcome::Failed)?;
            let record = FutureRecord::to(&job.template.topic)
                .payload(body)
                .key(&job.idempotency_key);
            let result = tokio::select! {
                result = timeout_at(cutoff, producer.send(record, Duration::from_millis(100))) => result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?,
                _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
            };
            Some(json!({"partition": result.partition, "offset": result.offset}))
        }
        KafkaAction::Consume | KafkaAction::ConsumeConfirm => {
            let group = job
                .template
                .group_id
                .as_deref()
                .ok_or(ReadOutcome::Failed)?;
            let mut config = job
                .endpoint
                .client(&job.password)
                .ok_or(ReadOutcome::Failed)?;
            config
                .set("group.id", group)
                .set("enable.auto.commit", "false")
                .set("enable.auto.offset.store", "false")
                .set("auto.offset.reset", "earliest")
                .set("allow.auto.create.topics", "false")
                .set("max.partition.fetch.bytes", "65536")
                .set("queued.max.messages.kbytes", "64")
                .set("socket.timeout.ms", "3000");
            let consumer: Arc<StreamConsumer> =
                Arc::new(config.create().map_err(|_| ReadOutcome::Failed)?);
            consumer
                .subscribe(&[&job.template.topic])
                .map_err(|_| ReadOutcome::Failed)?;
            let message = tokio::select! {
                result = timeout_at(cutoff, consumer.recv()) => match result {
                    Ok(Ok(message)) => message,
                    Ok(Err(_)) => return Err(ReadOutcome::OutcomeUnknown),
                    Err(_) => return Ok(0),
                },
                _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
            };
            let payload = message.payload().ok_or(ReadOutcome::OutcomeUnknown)?;
            if payload.len() > job.template.max_message_bytes as usize
                || payload.len() > MAX_CELL_BYTES
            {
                return Err(ReadOutcome::OutcomeUnknown);
            }
            let body = std::str::from_utf8(payload).map_err(|_| ReadOutcome::OutcomeUnknown)?;
            let partition = message.partition();
            let offset = message.offset();
            if partition != 0 || offset < 0 {
                return Err(ReadOutcome::OutcomeUnknown);
            }
            let committed = job.template.action == KafkaAction::ConsumeConfirm;
            let row = json!({"body": body, "partition": partition, "offset": offset, "committed": committed});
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
            drop(message);
            if committed {
                let mut offsets = TopicPartitionList::new();
                offsets
                    .add_partition_offset(
                        &job.template.topic,
                        partition,
                        Offset::Offset(offset + 1),
                    )
                    .map_err(|_| ReadOutcome::OutcomeUnknown)?;
                tokio::select! {
                    result = timeout_at(cutoff, tokio::task::spawn_blocking(move || consumer.commit(&offsets, CommitMode::Sync))) => result.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?.map_err(|_| ReadOutcome::OutcomeUnknown)?,
                    _ = cancel.changed() => return Err(ReadOutcome::OutcomeUnknown),
                }
            }
            Some(safe)
        }
    };
    let Some(row) = row else { return Ok(0) };
    let safe = if job.template.action == KafkaAction::Publish {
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
    use heimdall_domain::inspector::{FieldAction, FieldRule};

    #[test]
    fn one_topic_and_explicit_group_are_required() {
        let template = KafkaTemplate {
            topic: "heimdall_fixture".into(),
            action: KafkaAction::Publish,
            group_id: None,
            max_message_bytes: 1024,
            timeout_ms: 5000,
        };
        assert!(template.valid());
        assert!(template.accepts(&json!({"body":"hello"})));
        assert!(!template.accepts(&json!({})));
        let consume = KafkaTemplate {
            action: KafkaAction::Consume,
            group_id: Some("heimdall_test".into()),
            ..template.clone()
        };
        assert!(consume.valid());
        assert!(consume.accepts(&json!({})));
        assert!(!consume.accepts(&json!({"body":"hello"})));
        assert!(!KafkaTemplate {
            group_id: None,
            ..consume
        }
        .valid());
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_KAFKA_PORT and a one-partition heimdall_fixture topic"]
    async fn real_kafka_publishes_consumes_and_commits_one_offset() {
        let port = std::env::var("HEIMDALL_TEST_KAFKA_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = KafkaEndpoint {
            tls: None,
            sasl_mechanism: None,
            username: None,
            host: "127.0.0.1".into(),
            port,
        };
        assert!(test_connection(endpoint.clone(), Default::default()).await);
        let template = |action, group_id| KafkaTemplate {
            topic: "heimdall_fixture".into(),
            action,
            group_id,
            max_message_bytes: 1024,
            timeout_ms: 15_000,
        };
        let run = |template: KafkaTemplate, parameters: Value, result_policy: ResultPolicy| {
            let endpoint = endpoint.clone();
            async move {
                let (_cancel_tx, cancel_rx) = watch::channel(false);
                let (batch_tx, mut batch_rx) = mpsc::channel(1);
                let deadline_epoch = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64
                    + 25;
                let outcome = execute(
                    KafkaJob {
                        password: Default::default(),
                        endpoint,
                        template,
                        parameters,
                        idempotency_key: "kafka-fixture-publish".into(),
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
            template(KafkaAction::Publish, None),
            json!({"body":"private fixture"}),
            ResultPolicy::default(),
        )
        .await;
        assert_eq!(result, Ok(1));
        let published = row.unwrap().remove(0);
        assert_eq!(published["partition"], 0);
        let policy = ResultPolicy {
            fields: vec![
                FieldRule {
                    path: vec!["body".into()],
                    action: FieldAction::Mask,
                },
                FieldRule {
                    path: vec!["partition".into()],
                    action: FieldAction::Allow,
                },
                FieldRule {
                    path: vec!["offset".into()],
                    action: FieldAction::Allow,
                },
                FieldRule {
                    path: vec!["committed".into()],
                    action: FieldAction::Allow,
                },
            ],
        };
        let group = Some("heimdall_fixture_group".into());
        let (result, row) = run(
            template(KafkaAction::Consume, group.clone()),
            json!({}),
            policy,
        )
        .await;
        assert_eq!(result, Ok(1));
        let consumed = row.unwrap().remove(0);
        assert_ne!(consumed["body"], "private fixture");
        assert_eq!(consumed["committed"], false);
        assert_eq!(consumed["offset"], published["offset"]);
        let (result, row) = run(
            template(KafkaAction::ConsumeConfirm, group),
            json!({}),
            ResultPolicy::default(),
        )
        .await;
        assert_eq!(result, Ok(1));
        let confirmed = row.unwrap().remove(0);
        assert_eq!(confirmed["body"], "private fixture");
        assert_eq!(confirmed["committed"], true);
        assert_eq!(confirmed["offset"], published["offset"]);

        let (cancel_tx, cancel_rx) = watch::channel(true);
        let (batch_tx, _batch_rx) = mpsc::channel(1);
        let cancelled = execute(
            KafkaJob {
                password: Default::default(),
                endpoint: endpoint.clone(),
                template: template(KafkaAction::Consume, Some("heimdall_cancel_group".into())),
                parameters: json!({}),
                idempotency_key: "cancelled".into(),
                result_policy: ResultPolicy::default(),
                deadline_epoch: i64::MAX,
            },
            cancel_rx,
            batch_tx,
        )
        .await;
        assert_eq!(cancelled, Err(ReadOutcome::CancelledLocal));
        drop(cancel_tx);

        let small = KafkaTemplate {
            max_message_bytes: 4,
            group_id: Some("heimdall_small_group".into()),
            action: KafkaAction::Consume,
            ..template(KafkaAction::Publish, None)
        };
        let (result, row) = run(small, json!({}), ResultPolicy::default()).await;
        assert_eq!(result, Err(ReadOutcome::OutcomeUnknown));
        assert!(row.is_none());
    }
}

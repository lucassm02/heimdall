//! Bounded, fixed-key S3-compatible object reads for loopback S3 and MinIO.
use aws_sdk_s3::{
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

const MAX_OBJECT_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Endpoint {
    pub host: String,
    pub port: u16,
    pub region: String,
    pub access_key_id: String,
    /// HTTPS instead of HTTP; absent means HTTP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub https: Option<bool>,
}

impl S3Endpoint {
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
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(self.region.clone()))
            .endpoint_url(format!(
                "{}://{host}:{}",
                crate::scheme(self.https),
                self.port
            ))
            .force_path_style(true)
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Template {
    pub bucket: String,
    pub key: String,
    pub max_object_bytes: u32,
    pub timeout_ms: u64,
}

impl S3Template {
    pub fn valid(&self) -> bool {
        self.bucket.len() >= 3
            && self.bucket.len() <= 63
            && self
                .bucket
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-' || c == b'.')
            && self.bucket.as_bytes()[0].is_ascii_alphanumeric()
            && self.bucket.as_bytes()[self.bucket.len() - 1].is_ascii_alphanumeric()
            && !self.bucket.contains("..")
            && !self.key.is_empty()
            && self.key.len() <= 1024
            && !self.key.starts_with('/')
            && !self.key.ends_with('/')
            && !self
                .key
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
            && !self
                .key
                .bytes()
                .any(|c| c < 0x20 || c == 0x7f || c == b'\\')
            && (1..=MAX_OBJECT_BYTES as u32).contains(&self.max_object_bytes)
            && (100..=30_000).contains(&self.timeout_ms)
    }

    pub fn accepts(&self, parameters: &Value) -> bool {
        parameters
            .as_object()
            .is_some_and(serde_json::Map::is_empty)
    }

    pub fn field_names(&self) -> Vec<String> {
        vec!["content".into(), "key".into(), "size_bytes".into()]
    }
}

pub struct S3Job {
    pub endpoint: S3Endpoint,
    pub secret: Zeroizing<String>,
    pub template: S3Template,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn test_connection(endpoint: S3Endpoint, secret: Zeroizing<String>) -> bool {
    let Some(client) = endpoint.client(&secret) else {
        return false;
    };
    timeout(Duration::from_secs(5), client.list_buckets().send())
        .await
        .is_ok_and(|result| result.is_ok())
}

pub async fn execute(
    job: S3Job,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.template.valid() || !job.template.accepts(&job.parameters) || !job.result_policy.valid()
    {
        return Err(ReadOutcome::Failed);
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
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let cutoff = Instant::now()
        + Duration::from_millis(job.template.timeout_ms)
            .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let limit = job.template.max_object_bytes as usize;
    let output = tokio::select! {
        result = timeout_at(cutoff, client.get_object().bucket(&job.template.bucket).key(&job.template.key).range(format!("bytes=0-{limit}")).send()) => {
            result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?
        }
        _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
    };
    let mut body = output.body;
    let mut bytes = Vec::new();
    loop {
        let chunk = tokio::select! {
            result = timeout_at(cutoff, body.try_next()) => result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?,
            _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
        };
        let Some(chunk) = chunk else { break };
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(ReadOutcome::Failed);
        }
        bytes.extend_from_slice(&chunk);
    }
    let content = std::str::from_utf8(&bytes).map_err(|_| ReadOutcome::Failed)?;
    if content.len() > MAX_CELL_BYTES {
        return Err(ReadOutcome::Failed);
    }
    let row = json!({
        "content": content,
        "key": job.template.key,
        "size_bytes": bytes.len(),
    });
    let safe = job
        .result_policy
        .inspect(&row, &job.template.field_names(), &Default::default())
        .map_err(|_| ReadOutcome::Failed)?;
    if serde_json::to_vec(&safe)
        .map_err(|_| ReadOutcome::Failed)?
        .len()
        + 2
        > MAX_BATCH_BYTES
    {
        return Err(ReadOutcome::Failed);
    }
    timeout_at(cutoff, batches.send(vec![safe]))
        .await
        .map_err(|_| ReadOutcome::Failed)?
        .map_err(|_| ReadOutcome::Failed)?;
    Ok(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_s3::primitives::ByteStream;
    use heimdall_domain::inspector::{FieldAction, FieldRule};

    fn endpoint(port: u16) -> S3Endpoint {
        S3Endpoint {
            https: None,
            host: "127.0.0.1".into(),
            port,
            region: "us-east-1".into(),
            access_key_id: "minioadmin".into(),
        }
    }

    fn template(key: &str, max_object_bytes: u32) -> S3Template {
        S3Template {
            bucket: "heimdall-fixture".into(),
            key: key.into(),
            max_object_bytes,
            timeout_ms: 5000,
        }
    }

    fn deadline() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + 15
    }

    #[test]
    fn fixed_key_and_object_limit_are_required() {
        let mut template = S3Template {
            bucket: "heimdall-fixture".into(),
            key: "reports/one.txt".into(),
            max_object_bytes: 1024,
            timeout_ms: 1000,
        };
        assert!(template.valid());
        assert!(template.accepts(&json!({})));
        assert!(!template.accepts(&json!({"key":"other.txt"})));
        template.key = "reports/../secret".into();
        assert!(!template.valid());
        template.key = "reports/one.txt".into();
        template.max_object_bytes = MAX_OBJECT_BYTES as u32 + 1;
        assert!(!template.valid());
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_MINIO_PORT and a local MinIO service"]
    async fn real_minio_inspects_a_fixed_object_and_enforces_size() {
        let port = std::env::var("HEIMDALL_TEST_MINIO_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = endpoint(port);
        let secret = Zeroizing::new("minioadmin".to_owned());
        assert!(test_connection(endpoint.clone(), secret.clone()).await);
        assert!(!test_connection(endpoint.clone(), Zeroizing::new("wrong-secret".into())).await);
        let client = endpoint.client(&secret).unwrap();
        let _ = client
            .create_bucket()
            .bucket("heimdall-fixture")
            .send()
            .await;
        client
            .put_object()
            .bucket("heimdall-fixture")
            .key("reports/one.txt")
            .body(ByteStream::from_static(b"private fixture"))
            .send()
            .await
            .unwrap();
        let policy = ResultPolicy {
            fields: vec![
                FieldRule {
                    path: vec!["content".into()],
                    action: FieldAction::Mask,
                },
                FieldRule {
                    path: vec!["key".into()],
                    action: FieldAction::Allow,
                },
                FieldRule {
                    path: vec!["size_bytes".into()],
                    action: FieldAction::Allow,
                },
            ],
        };
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(1);
        assert_eq!(
            execute(
                S3Job {
                    endpoint: endpoint.clone(),
                    secret: secret.clone(),
                    template: template("reports/one.txt", 64),
                    parameters: json!({}),
                    result_policy: policy,
                    deadline_epoch: deadline(),
                },
                cancel_rx,
                batch_tx,
            )
            .await,
            Ok(1)
        );
        let row = batch_rx.recv().await.unwrap().remove(0);
        assert_ne!(row["content"], "private fixture");
        assert_eq!(row["size_bytes"], 15);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, _batch_rx) = mpsc::channel(1);
        assert_eq!(
            execute(
                S3Job {
                    endpoint: endpoint.clone(),
                    secret: secret.clone(),
                    template: template("reports/one.txt", 4),
                    parameters: json!({}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch: deadline(),
                },
                cancel_rx,
                batch_tx,
            )
            .await,
            Err(ReadOutcome::Failed)
        );
        let (cancel_tx, cancel_rx) = watch::channel(true);
        let (batch_tx, _batch_rx) = mpsc::channel(1);
        let _ = cancel_tx;
        assert_eq!(
            execute(
                S3Job {
                    endpoint,
                    secret,
                    template: template("reports/one.txt", 64),
                    parameters: json!({}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch: deadline(),
                },
                cancel_rx,
                batch_tx,
            )
            .await,
            Err(ReadOutcome::CancelledLocal)
        );
    }
}

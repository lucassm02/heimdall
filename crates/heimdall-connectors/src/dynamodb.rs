//! Bounded, strongly consistent DynamoDB table queries by partition key.
use aws_sdk_dynamodb::{
    config::{retry::RetryConfig, BehaviorVersion, Credentials, Region},
    types::AttributeValue,
    Client,
};
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::ReadOutcome;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeSet, HashMap};
use tokio::{
    sync::{mpsc, watch},
    time::{timeout, timeout_at, Duration, Instant},
};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DynamoEndpoint {
    pub host: String,
    pub port: u16,
    pub region: String,
    pub access_key_id: String,
    /// HTTPS instead of HTTP; absent means HTTP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub https: Option<bool>,
}

impl DynamoEndpoint {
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
        let config = aws_sdk_dynamodb::Config::builder()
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DynamoColumn {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DynamoTemplate {
    pub table: String,
    pub columns: Vec<DynamoColumn>,
    pub partition_key: String,
    pub partition_parameter: String,
    pub partition_kind: String,
    pub limit: u32,
    pub page_size: u32,
    pub timeout_ms: u64,
}

impl DynamoTemplate {
    pub fn valid(&self) -> bool {
        identifier(&self.table)
            && !self.columns.is_empty()
            && self.columns.len() <= 20
            && self.columns.iter().all(|c| {
                identifier(&c.name) && matches!(c.kind.as_str(), "integer" | "text" | "boolean")
            })
            && self
                .columns
                .iter()
                .map(|c| &c.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.columns.len()
            && identifier(&self.partition_key)
            && identifier(&self.partition_parameter)
            && matches!(self.partition_kind.as_str(), "integer" | "text")
            && (1..=10_000).contains(&self.limit)
            && (1..=256).contains(&self.page_size)
            && self.page_size <= self.limit
            && (100..=30_000).contains(&self.timeout_ms)
    }

    pub fn accepts(&self, input: &Value) -> bool {
        let Some(input) = input.as_object() else {
            return false;
        };
        if input.len() != 1 {
            return false;
        }
        let Some(value) = input.get(&self.partition_parameter) else {
            return false;
        };
        match self.partition_kind.as_str() {
            "integer" => value.as_i64().is_some(),
            "text" => value.as_str().is_some_and(|v| v.len() <= 4096),
            _ => false,
        }
    }

    pub fn column_names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value.as_bytes()[0].is_ascii_alphabetic()
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

pub async fn test_connection(endpoint: DynamoEndpoint, secret: Zeroizing<String>) -> bool {
    let Some(client) = endpoint.client(&secret) else {
        return false;
    };
    timeout(Duration::from_secs(5), client.list_tables().limit(1).send())
        .await
        .is_ok_and(|result| result.is_ok())
}

fn safe_row(
    item: HashMap<String, AttributeValue>,
    template: &DynamoTemplate,
    policy: &ResultPolicy,
) -> Result<Value, ReadOutcome> {
    if item
        .keys()
        .any(|name| !template.columns.iter().any(|column| &column.name == name))
    {
        return Err(ReadOutcome::Failed);
    }
    let mut object = Map::new();
    for column in &template.columns {
        let value = match (column.kind.as_str(), item.get(&column.name)) {
            (_, None | Some(AttributeValue::Null(true))) => Value::Null,
            ("integer", Some(AttributeValue::N(v))) => {
                Value::from(v.parse::<i64>().map_err(|_| ReadOutcome::Failed)?)
            }
            ("text", Some(AttributeValue::S(v))) if v.len() <= MAX_CELL_BYTES => {
                Value::from(v.clone())
            }
            ("boolean", Some(AttributeValue::Bool(v))) => Value::Bool(*v),
            _ => return Err(ReadOutcome::Failed),
        };
        object.insert(column.name.clone(), value);
    }
    policy
        .inspect(
            &Value::Object(object),
            &template.column_names(),
            &Default::default(),
        )
        .map_err(|_| ReadOutcome::Failed)
}

pub struct DynamoJob {
    pub endpoint: DynamoEndpoint,
    pub secret: Zeroizing<String>,
    pub template: DynamoTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn execute(
    job: DynamoJob,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.template.valid() || !job.template.accepts(&job.parameters) || !job.result_policy.valid()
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
    let cutoff = Instant::now()
        + Duration::from_millis(job.template.timeout_ms)
            .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let client = job
        .endpoint
        .client(&job.secret)
        .ok_or(ReadOutcome::Failed)?;
    let key = match job.template.partition_kind.as_str() {
        "integer" => AttributeValue::N(
            job.parameters[&job.template.partition_parameter]
                .as_i64()
                .ok_or(ReadOutcome::Failed)?
                .to_string(),
        ),
        "text" => AttributeValue::S(
            job.parameters[&job.template.partition_parameter]
                .as_str()
                .ok_or(ReadOutcome::Failed)?
                .to_owned(),
        ),
        _ => return Err(ReadOutcome::Failed),
    };
    let projection = (0..job.template.columns.len())
        .map(|i| format!("#c{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let mut cursor: Option<HashMap<String, AttributeValue>> = None;
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    let mut count = 0usize;
    let mut pages = 0usize;
    let mut cancel_open = true;
    loop {
        if *cancel.borrow() {
            return Err(ReadOutcome::CancelledLocal);
        }
        if Instant::now() >= cutoff {
            return Err(ReadOutcome::Failed);
        }
        let requested = (job.template.limit as usize - count).min(job.template.page_size as usize);
        if requested == 0 {
            break;
        }
        let mut query = client
            .query()
            .table_name(&job.template.table)
            .key_condition_expression("#pk = :pk")
            .expression_attribute_names("#pk", &job.template.partition_key)
            .expression_attribute_values(":pk", key.clone())
            .projection_expression(&projection)
            .consistent_read(true)
            .limit(requested as i32)
            .set_exclusive_start_key(cursor.take());
        for (i, column) in job.template.columns.iter().enumerate() {
            query = query.expression_attribute_names(format!("#c{i}"), &column.name);
        }
        let response = tokio::select! {
            changed = cancel.changed(), if cancel_open => {
                if changed.is_err() { cancel_open = false; continue; }
                if *cancel.borrow() { return Err(ReadOutcome::CancelledLocal); }
                continue;
            }
            result = timeout_at(cutoff, query.send()) => result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?,
        };
        pages += 1;
        if pages > 10_000 || response.items().len() > requested {
            return Err(ReadOutcome::Failed);
        }
        for item in response.items().iter().cloned() {
            let safe = safe_row(item, &job.template, &job.result_policy)?;
            let bytes = serde_json::to_vec(&safe)
                .map_err(|_| ReadOutcome::Failed)?
                .len();
            if bytes + 2 > MAX_BATCH_BYTES || total_bytes + bytes + 1 > MAX_RESULT_BYTES {
                return Err(ReadOutcome::Failed);
            }
            if batch_bytes + bytes + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
                timeout_at(cutoff, batches.send(std::mem::take(&mut batch)))
                    .await
                    .map_err(|_| ReadOutcome::Failed)?
                    .map_err(|_| ReadOutcome::Failed)?;
                batch_bytes = 2;
            }
            batch.push(safe);
            batch_bytes += bytes + 1;
            total_bytes += bytes + 1;
            count += 1;
        }
        cursor = response
            .last_evaluated_key()
            .filter(|key| !key.is_empty())
            .cloned();
        if cursor.is_none() {
            break;
        }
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

    fn endpoint() -> DynamoEndpoint {
        DynamoEndpoint {
            https: None,
            host: "127.0.0.1".into(),
            port: 18000,
            region: "us-east-1".into(),
            access_key_id: "local".into(),
        }
    }
    fn template() -> DynamoTemplate {
        DynamoTemplate {
            table: "orders".into(),
            columns: vec![
                DynamoColumn {
                    name: "customer_id".into(),
                    kind: "integer".into(),
                },
                DynamoColumn {
                    name: "id".into(),
                    kind: "integer".into(),
                },
                DynamoColumn {
                    name: "status".into(),
                    kind: "text".into(),
                },
                DynamoColumn {
                    name: "paid".into(),
                    kind: "boolean".into(),
                },
            ],
            partition_key: "customer_id".into(),
            partition_parameter: "customer_id".into(),
            partition_kind: "integer".into(),
            limit: 10,
            page_size: 1,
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
    fn rejects_scans_and_unsafe_names() {
        assert!(template().valid());
        assert!(template().accepts(&serde_json::json!({"customer_id":7})));
        assert!(!template().accepts(&serde_json::json!({})));
        let mut unsafe_template = template();
        unsafe_template.table = "orders;DROP".into();
        assert!(!unsafe_template.valid());
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_DYNAMODB_PORT and the DynamoDB Local fixture"]
    async fn real_dynamodb_queries_pages_masks_and_rejects_large_cells() {
        let mut endpoint = endpoint();
        endpoint.port = std::env::var("HEIMDALL_TEST_DYNAMODB_PORT")
            .unwrap()
            .parse()
            .unwrap();
        assert!(test_connection(endpoint.clone(), Zeroizing::new("local".into())).await);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        assert_eq!(
            execute(
                DynamoJob {
                    endpoint: endpoint.clone(),
                    secret: Zeroizing::new("local".into()),
                    template: template(),
                    parameters: serde_json::json!({"customer_id":7}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch: deadline()
                },
                cancel_rx,
                batch_tx
            )
            .await,
            Ok(3)
        );
        drop(cancel_tx);
        let rows = batch_rx.recv().await.unwrap();
        assert_eq!(
            rows[0],
            serde_json::json!({"customer_id":7,"id":1,"status":"paid","paid":true})
        );
        assert_eq!(rows[2]["id"], 4);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        let policy = ResultPolicy {
            fields: vec![
                FieldRule {
                    path: vec!["customer_id".into()],
                    action: FieldAction::Allow,
                },
                FieldRule {
                    path: vec!["id".into()],
                    action: FieldAction::Allow,
                },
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
        assert_eq!(
            execute(
                DynamoJob {
                    endpoint: endpoint.clone(),
                    secret: Zeroizing::new("local".into()),
                    template: template(),
                    parameters: serde_json::json!({"customer_id":7}),
                    result_policy: policy,
                    deadline_epoch: deadline()
                },
                cancel_rx,
                batch_tx
            )
            .await,
            Ok(3)
        );
        drop(cancel_tx);
        assert_eq!(batch_rx.recv().await.unwrap()[0]["status"], "***");
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, _) = mpsc::channel(1);
        assert_eq!(
            execute(
                DynamoJob {
                    endpoint: endpoint.clone(),
                    secret: Zeroizing::new("local".into()),
                    template: template(),
                    parameters: serde_json::json!({"customer_id":9}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch: deadline()
                },
                cancel_rx,
                batch_tx
            )
            .await,
            Err(ReadOutcome::Failed)
        );
        drop(cancel_tx);
        let (cancel_tx, cancel_rx) = watch::channel(true);
        let (batch_tx, _) = mpsc::channel(1);
        assert_eq!(
            execute(
                DynamoJob {
                    endpoint,
                    secret: Zeroizing::new("local".into()),
                    template: template(),
                    parameters: serde_json::json!({"customer_id":7}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch: deadline()
                },
                cancel_rx,
                batch_tx
            )
            .await,
            Err(ReadOutcome::CancelledLocal)
        );
        drop(cancel_tx);
    }
}

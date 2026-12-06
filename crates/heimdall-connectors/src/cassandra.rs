//! Bounded Cassandra reads by one partition key, with driver paging.
use futures_util::StreamExt;
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::ReadOutcome;
use scylla::{
    client::session_builder::SessionBuilder,
    statement::Consistency,
    value::{CqlValue, Row},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use tokio::{
    sync::{mpsc, watch},
    time::{timeout, timeout_at, Duration, Instant},
};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CassandraEndpoint {
    pub host: String,
    pub port: u16,
    pub keyspace: String,
    pub username: Option<String>,
    /// TLS mode (`require` or `verify`); absent means plain text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<String>,
    /// The local datacenter, whose nodes are tried first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub datacenter: Option<String>,
}

impl CassandraEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && identifier(&self.keyspace)
            && self.username.as_ref().is_none_or(|name| identifier(name))
            && crate::valid_tls(&self.tls)
            && self.datacenter.as_deref().is_none_or(|dc| {
                !dc.is_empty() && dc.len() <= 128 && !dc.chars().any(char::is_control)
            })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CassandraColumn {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CassandraTemplate {
    pub table: String,
    pub columns: Vec<CassandraColumn>,
    pub partition_key: String,
    pub partition_parameter: String,
    pub partition_kind: String,
    pub limit: u32,
    pub page_size: u32,
    pub timeout_ms: u64,
}

impl CassandraTemplate {
    pub fn valid(&self) -> bool {
        identifier(&self.table)
            && !self.columns.is_empty()
            && self.columns.len() <= 20
            && self
                .columns
                .iter()
                .all(|column| identifier(&column.name) && scalar_kind(&column.kind))
            && self
                .columns
                .iter()
                .map(|column| &column.name)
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
            "text" => value.as_str().is_some_and(|s| s.len() <= 4096),
            _ => false,
        }
    }

    pub fn column_names(&self) -> Vec<String> {
        self.columns
            .iter()
            .map(|column| column.name.clone())
            .collect()
    }
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 48
        && value.as_bytes()[0].is_ascii_lowercase()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn scalar_kind(value: &str) -> bool {
    matches!(value, "integer" | "text" | "boolean")
}

fn plan(endpoint: &CassandraEndpoint, template: &CassandraTemplate) -> Option<String> {
    if !endpoint.valid() || !template.valid() {
        return None;
    }
    let columns = template.column_names().join(",");
    Some(format!(
        "SELECT {columns} FROM {}.{} WHERE {} = ? LIMIT {}",
        endpoint.keyspace, template.table, template.partition_key, template.limit
    ))
}

pub(crate) async fn connect(
    endpoint: &CassandraEndpoint,
    password: &str,
) -> Result<scylla::client::session::Session, ReadOutcome> {
    if !endpoint.valid()
        || (endpoint.username.is_some() && (password.is_empty() || password.len() > 4096))
    {
        return Err(ReadOutcome::Failed);
    }
    let mut builder =
        SessionBuilder::new().known_node(format!("{}:{}", endpoint.host, endpoint.port));
    if let Some(username) = &endpoint.username {
        builder = builder.user(username, password);
    }
    if let Some(mode) = &endpoint.tls {
        let config = std::sync::Arc::new(crate::tls_config(mode == "verify"));
        builder = builder.tls_context(Some(config));
    }
    if let Some(datacenter) = &endpoint.datacenter {
        builder = builder.prefer_datacenter(datacenter.clone());
    }
    timeout(Duration::from_secs(5), builder.build())
        .await
        .map_err(|_| ReadOutcome::Failed)?
        .map_err(|_| ReadOutcome::Failed)
}

pub async fn test_connection(endpoint: CassandraEndpoint, password: Zeroizing<String>) -> bool {
    let Ok(session) = connect(&endpoint, &password).await else {
        return false;
    };
    session
        .query_unpaged(
            "SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = ?",
            (endpoint.keyspace,),
        )
        .await
        .ok()
        .and_then(|result| result.into_rows_result().ok())
        .and_then(|rows| rows.first_row::<(String,)>().ok())
        .is_some()
}

fn safe_row(
    row: Row,
    template: &CassandraTemplate,
    policy: &ResultPolicy,
) -> Result<Value, ReadOutcome> {
    if row.columns.len() != template.columns.len() {
        return Err(ReadOutcome::Failed);
    }
    let mut object = Map::new();
    for (column, value) in template.columns.iter().zip(row.columns) {
        let value = match (column.kind.as_str(), value) {
            (_, None) => Value::Null,
            ("integer", Some(CqlValue::Int(v))) => Value::from(v),
            ("integer", Some(CqlValue::BigInt(v))) => Value::from(v),
            ("integer", Some(CqlValue::SmallInt(v))) => Value::from(v),
            ("integer", Some(CqlValue::TinyInt(v))) => Value::from(v),
            ("boolean", Some(CqlValue::Boolean(v))) => Value::Bool(v),
            ("text", Some(CqlValue::Text(v) | CqlValue::Ascii(v))) if v.len() <= MAX_CELL_BYTES => {
                Value::from(v)
            }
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

pub struct CassandraJob {
    pub endpoint: CassandraEndpoint,
    pub password: Zeroizing<String>,
    pub template: CassandraTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn execute(
    job: CassandraJob,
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
    let cutoff = Instant::now()
        + Duration::from_millis(job.template.timeout_ms)
            .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let session = connect(&job.endpoint, &job.password).await?;
    let sql = plan(&job.endpoint, &job.template).ok_or(ReadOutcome::Failed)?;
    let mut prepared = timeout_at(cutoff, session.prepare(sql))
        .await
        .map_err(|_| ReadOutcome::Failed)?
        .map_err(|_| ReadOutcome::Failed)?;
    prepared.set_page_size(job.template.page_size as i32);
    prepared.set_consistency(Consistency::Quorum);
    let pager = match job.template.partition_kind.as_str() {
        "integer" => {
            let value = job.parameters[&job.template.partition_parameter]
                .as_i64()
                .ok_or(ReadOutcome::Failed)?;
            timeout_at(cutoff, session.execute_iter(prepared, (value,)))
                .await
                .map_err(|_| ReadOutcome::Failed)?
        }
        "text" => {
            let value = job.parameters[&job.template.partition_parameter]
                .as_str()
                .ok_or(ReadOutcome::Failed)?;
            timeout_at(cutoff, session.execute_iter(prepared, (value,)))
                .await
                .map_err(|_| ReadOutcome::Failed)?
        }
        _ => return Err(ReadOutcome::Failed),
    }
    .map_err(|_| ReadOutcome::Failed)?;
    let mut stream = pager
        .rows_stream::<Row>()
        .map_err(|_| ReadOutcome::Failed)?;
    let specs = stream.column_specs();
    if specs.as_slice().len() != job.template.columns.len()
        || !specs
            .as_slice()
            .iter()
            .zip(&job.template.columns)
            .all(|(actual, expected)| actual.name() == expected.name)
    {
        return Err(ReadOutcome::Failed);
    }
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    let mut count = 0usize;
    let mut cancel_open = true;
    loop {
        tokio::select! {
            changed = cancel.changed(), if cancel_open => {
                if changed.is_err() { cancel_open = false; }
                else if *cancel.borrow() { return Err(ReadOutcome::CancelledLocal); }
            }
            _ = tokio::time::sleep_until(cutoff) => return Err(ReadOutcome::Failed),
            item = stream.next() => match item {
                Some(Ok(row)) => {
                    let safe = safe_row(row, &job.template, &job.result_policy)?;
                    let bytes = serde_json::to_vec(&safe).map_err(|_| ReadOutcome::Failed)?.len();
                    if bytes + 2 > MAX_BATCH_BYTES || total_bytes + bytes + 1 > MAX_RESULT_BYTES || count >= job.template.limit as usize {
                        return Err(ReadOutcome::Failed);
                    }
                    if batch_bytes + bytes + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
                        timeout_at(cutoff, batches.send(std::mem::take(&mut batch))).await.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?;
                        batch_bytes = 2;
                    }
                    batch_bytes += bytes + 1;
                    total_bytes += bytes + 1;
                    count += 1;
                    batch.push(safe);
                }
                Some(Err(_)) => return Err(ReadOutcome::Failed),
                None => {
                    if !batch.is_empty() { timeout_at(cutoff, batches.send(batch)).await.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)?; }
                    return Ok(count);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_domain::inspector::{FieldAction, FieldRule};

    fn endpoint() -> CassandraEndpoint {
        CassandraEndpoint {
            tls: None,
            datacenter: None,
            host: "127.0.0.1".into(),
            port: 9042,
            keyspace: "heimdall_test".into(),
            username: None,
        }
    }

    fn template() -> CassandraTemplate {
        CassandraTemplate {
            table: "orders".into(),
            columns: vec![
                CassandraColumn {
                    name: "customer_id".into(),
                    kind: "integer".into(),
                },
                CassandraColumn {
                    name: "id".into(),
                    kind: "integer".into(),
                },
                CassandraColumn {
                    name: "status".into(),
                    kind: "text".into(),
                },
                CassandraColumn {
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
    fn query_shape_is_partition_bounded() {
        assert_eq!(plan(&endpoint(), &template()).as_deref(), Some("SELECT customer_id,id,status,paid FROM heimdall_test.orders WHERE customer_id = ? LIMIT 10"));
        assert!(template().accepts(&serde_json::json!({"customer_id":7})));
        let mut unsafe_template = template();
        unsafe_template.table = "orders;DROP TABLE users".into();
        assert!(plan(&endpoint(), &unsafe_template).is_none());
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_CASSANDRA_PORT and the Cassandra fixture"]
    async fn real_cassandra_reads_pages_masks_and_rejects_large_cells() {
        let mut endpoint = endpoint();
        endpoint.port = std::env::var("HEIMDALL_TEST_CASSANDRA_PORT")
            .unwrap()
            .parse()
            .unwrap();
        assert!(test_connection(endpoint.clone(), Zeroizing::new("cassandra-local".into())).await);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        let count = execute(
            CassandraJob {
                endpoint: endpoint.clone(),
                password: Zeroizing::new("cassandra-local".into()),
                template: template(),
                parameters: serde_json::json!({"customer_id":7}),
                result_policy: ResultPolicy::default(),
                deadline_epoch: deadline(),
            },
            cancel_rx,
            batch_tx,
        )
        .await
        .unwrap();
        drop(cancel_tx);
        assert_eq!(count, 3);
        let rows = batch_rx.recv().await.unwrap();
        assert_eq!(rows.len(), 3);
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
                CassandraJob {
                    endpoint: endpoint.clone(),
                    password: Zeroizing::new("cassandra-local".into()),
                    template: template(),
                    parameters: serde_json::json!({"customer_id":7}),
                    result_policy: policy,
                    deadline_epoch: deadline()
                },
                cancel_rx,
                batch_tx
            )
            .await
            .unwrap(),
            3
        );
        drop(cancel_tx);
        assert_eq!(batch_rx.recv().await.unwrap()[0]["status"], "***");

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, _) = mpsc::channel(1);
        assert_eq!(
            execute(
                CassandraJob {
                    endpoint: endpoint.clone(),
                    password: Zeroizing::new("cassandra-local".into()),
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
                CassandraJob {
                    endpoint,
                    password: Zeroizing::new("cassandra-local".into()),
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

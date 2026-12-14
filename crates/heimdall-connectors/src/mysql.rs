//! Bounded MySQL and MariaDB reads in one read-only InnoDB snapshot.
use futures_util::StreamExt;
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::ReadOutcome;
use mysql_async::{prelude::Queryable, Conn, OptsBuilder, Params, Row, Value as MyValue};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use std::future::pending;
use tokio::{
    sync::{mpsc, watch},
    time::{timeout, Duration, Instant},
};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MySqlEndpoint {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    /// `disabled` (absent), `required` (encrypted, certificate not checked) or
    /// `verify_identity` (certificate chain and host name checked).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssl_mode: Option<String>,
}

impl MySqlEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && (self.database.is_empty() || identifier(&self.database))
            && !self.username.is_empty()
            && self.username.len() <= 128
            && self
                .ssl_mode
                .as_deref()
                .is_none_or(|mode| matches!(mode, "disabled" | "required" | "verify_identity"))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MySqlColumn {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MySqlFilter {
    pub name: String,
    pub column: String,
    pub kind: String,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MySqlTemplate {
    pub table: String,
    pub columns: Vec<MySqlColumn>,
    pub parameters: Vec<MySqlFilter>,
    pub limit: u32,
    pub offset: u32,
    pub timeout_ms: u64,
}

impl MySqlTemplate {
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
            && self.parameters.len() <= 16
            && self.parameters.iter().all(|filter| {
                identifier(&filter.name)
                    && identifier(&filter.column)
                    && scalar_kind(&filter.kind)
                    && filter.max_length.is_none_or(|n| (1..=4096).contains(&n))
            })
            && self
                .parameters
                .iter()
                .map(|filter| &filter.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.parameters.len()
            && (1..=10_000).contains(&self.limit)
            && self.offset <= 1_000_000
            && (100..=30_000).contains(&self.timeout_ms)
    }

    pub fn accepts(&self, input: &Value) -> bool {
        let Some(input) = input.as_object() else {
            return false;
        };
        input.len() == self.parameters.len()
            && self.parameters.iter().all(|filter| {
                let Some(value) = input.get(&filter.name) else {
                    return false;
                };
                match filter.kind.as_str() {
                    "integer" => value.as_i64().is_some(),
                    "boolean" => value.is_boolean(),
                    "text" => value
                        .as_str()
                        .is_some_and(|s| s.len() <= filter.max_length.unwrap_or(4096)),
                    _ => false,
                }
            })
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
        && value.len() <= 63
        && value.as_bytes()[0].is_ascii_alphabetic()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn scalar_kind(value: &str) -> bool {
    matches!(value, "integer" | "text" | "boolean")
}

fn plan(template: &MySqlTemplate) -> Option<String> {
    if !template.valid() {
        return None;
    }
    let mut projected = Vec::new();
    for (index, column) in template.columns.iter().enumerate() {
        let name = &column.name;
        if column.kind == "text" {
            projected.push(format!("CASE WHEN OCTET_LENGTH(`{name}`) <= {MAX_CELL_BYTES} THEN `{name}` ELSE NULL END AS `{name}`"));
            projected.push(format!(
                "CASE WHEN OCTET_LENGTH(`{name}`) > {MAX_CELL_BYTES} THEN 1 ELSE 0 END AS `_heimdall_oversize_{index}`"
            ));
        } else {
            projected.push(format!("`{name}`"));
        }
    }
    let mut sql = format!("SELECT {} FROM `{}`", projected.join(","), template.table);
    for (index, filter) in template.parameters.iter().enumerate() {
        sql.push_str(if index == 0 { " WHERE " } else { " AND " });
        sql.push_str(&format!("`{}`=?", filter.column));
    }
    sql.push_str(&format!(
        " ORDER BY `{}` LIMIT {} OFFSET {}",
        template.columns[0].name, template.limit, template.offset
    ));
    Some(sql)
}

pub struct MySqlJob {
    pub endpoint: MySqlEndpoint,
    pub password: Zeroizing<String>,
    pub template: MySqlTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn connect(endpoint: &MySqlEndpoint, password: &str) -> Result<Conn, ReadOutcome> {
    connect_detailed(endpoint, password)
        .await
        .map_err(|_| ReadOutcome::Failed)
}

pub(crate) async fn connect_detailed(
    endpoint: &MySqlEndpoint,
    password: &str,
) -> Result<Conn, String> {
    if !endpoint.valid() {
        return Err("Campos da conexão inválidos.".into());
    }
    if password.is_empty() || password.len() > 4096 {
        return Err("Informe a senha.".into());
    }
    let ssl = match endpoint.ssl_mode.as_deref() {
        Some("required") => Some(
            mysql_async::SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ),
        Some("verify_identity") => Some(mysql_async::SslOpts::default()),
        _ => None,
    };
    if ssl.is_some() {
        // mysql_async takes the process-wide rustls provider, and the tree builds
        // both ring and aws-lc, so one must be chosen. Err means one is already set.
        let _ = rustls::crypto::ring::default_provider().install_default();
    }
    let opts = OptsBuilder::default()
        .ip_or_hostname(endpoint.host.clone())
        .tcp_port(endpoint.port)
        .user(Some(endpoint.username.clone()))
        .pass(Some(password.to_owned()))
        .db_name((!endpoint.database.is_empty()).then(|| endpoint.database.clone()))
        .ssl_opts(ssl);
    timeout(Duration::from_secs(5), Conn::new(opts))
        .await
        .map_err(|_| {
            format!(
                "Tempo esgotado ao conectar em {}:{}.",
                endpoint.host, endpoint.port
            )
        })?
        .map_err(|error| error.to_string())
}

/// Connects and runs `SELECT 1`, returning the server's or the network's own error text.
pub async fn test_connection(endpoint: &MySqlEndpoint, password: &str) -> Result<(), String> {
    let mut connection = connect_detailed(endpoint, password).await?;
    match connection.query_first::<u8, _>("SELECT 1").await {
        Ok(Some(1)) => Ok(()),
        Ok(_) => Err("O servidor não devolveu 1 para SELECT 1.".into()),
        Err(error) => Err(error.to_string()),
    }
}

async fn wait_for_cancel(mut cancel: watch::Receiver<bool>) {
    loop {
        match cancel.changed().await {
            Ok(()) if *cancel.borrow() => return,
            Ok(()) => {}
            Err(_) => pending::<()>().await,
        }
    }
}

fn parameters(template: &MySqlTemplate, input: &Value) -> Result<Params, ReadOutcome> {
    let mut values = Vec::new();
    for filter in &template.parameters {
        let value = &input[&filter.name];
        values.push(match filter.kind.as_str() {
            "integer" => MyValue::Int(value.as_i64().ok_or(ReadOutcome::Failed)?),
            "boolean" => MyValue::Int(i64::from(value.as_bool().ok_or(ReadOutcome::Failed)?)),
            "text" => MyValue::Bytes(
                value
                    .as_str()
                    .ok_or(ReadOutcome::Failed)?
                    .as_bytes()
                    .to_vec(),
            ),
            _ => return Err(ReadOutcome::Failed),
        });
    }
    Ok(Params::Positional(values))
}

fn scalar(value: &MyValue, kind: &str) -> Result<Value, ReadOutcome> {
    match (kind, value) {
        (_, MyValue::NULL) => Ok(Value::Null),
        ("integer", MyValue::Int(value)) => Ok(Value::from(*value)),
        ("integer", MyValue::UInt(value)) => i64::try_from(*value)
            .map(Value::from)
            .map_err(|_| ReadOutcome::Failed),
        ("boolean", MyValue::Int(value)) if *value == 0 || *value == 1 => {
            Ok(Value::Bool(*value == 1))
        }
        ("boolean", MyValue::UInt(value)) if *value == 0 || *value == 1 => {
            Ok(Value::Bool(*value == 1))
        }
        ("text", MyValue::Bytes(bytes)) if bytes.len() <= MAX_CELL_BYTES => {
            String::from_utf8(bytes.clone())
                .map(Value::from)
                .map_err(|_| ReadOutcome::Failed)
        }
        _ => Err(ReadOutcome::Failed),
    }
}

fn safe_row(
    row: &Row,
    template: &MySqlTemplate,
    policy: &ResultPolicy,
) -> Result<Value, ReadOutcome> {
    let expected = template.columns.len()
        + template
            .columns
            .iter()
            .filter(|column| column.kind == "text")
            .count();
    if row.len() != expected {
        return Err(ReadOutcome::Failed);
    }
    let mut object = Map::new();
    let mut wire_index = 0;
    for (index, column) in template.columns.iter().enumerate() {
        if row.columns_ref()[wire_index].name_str() != column.name {
            return Err(ReadOutcome::Failed);
        }
        let value = row.as_ref(wire_index).ok_or(ReadOutcome::Failed)?;
        object.insert(column.name.clone(), scalar(value, &column.kind)?);
        wire_index += 1;
        if column.kind == "text" {
            if row.columns_ref()[wire_index].name_str() != format!("_heimdall_oversize_{index}")
                || !matches!(
                    row.as_ref(wire_index),
                    Some(MyValue::Int(0) | MyValue::UInt(0))
                )
            {
                return Err(ReadOutcome::Failed);
            }
            wire_index += 1;
        }
    }
    policy
        .inspect(
            &Value::Object(object),
            &template.column_names(),
            &Default::default(),
        )
        .map_err(|_| ReadOutcome::Failed)
}

pub async fn execute(
    job: MySqlJob,
    cancel: watch::Receiver<bool>,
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
    let mut connection = connect(&job.endpoint, &job.password).await?;
    connection
        .query_drop("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    connection
        .query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let cancelled = wait_for_cancel(cancel);
    tokio::pin!(cancelled);
    let query = connection.exec_iter(
        plan(&job.template).ok_or(ReadOutcome::Failed)?,
        parameters(&job.template, &job.parameters)?,
    );
    let mut result = tokio::select! {
        result = query => result.map_err(|_| ReadOutcome::Failed)?,
        _ = &mut cancelled => return Err(ReadOutcome::CancelledLocal),
        _ = tokio::time::sleep_until(cutoff) => return Err(ReadOutcome::Failed),
    };
    let mut stream = result
        .stream::<Row>()
        .await
        .map_err(|_| ReadOutcome::Failed)?
        .ok_or(ReadOutcome::Failed)?;
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    let mut total_rows = 0usize;
    loop {
        tokio::select! {
            _ = &mut cancelled => return Err(ReadOutcome::CancelledLocal),
            _ = tokio::time::sleep_until(cutoff) => return Err(ReadOutcome::Failed),
            item = stream.next() => match item {
                Some(Ok(row)) => {
                    let safe = safe_row(&row, &job.template, &job.result_policy)?;
                    let row_bytes = serde_json::to_vec(&safe).map_err(|_| ReadOutcome::Failed)?.len();
                    if row_bytes + 2 > MAX_BATCH_BYTES
                        || total_bytes + row_bytes + 1 > MAX_RESULT_BYTES
                        || total_rows >= job.template.limit as usize
                    {
                        return Err(ReadOutcome::Failed);
                    }
                    if batch_bytes + row_bytes + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
                        batches.send(std::mem::take(&mut batch)).await.map_err(|_| ReadOutcome::Failed)?;
                        batch_bytes = 2;
                    }
                    batch_bytes += row_bytes + 1;
                    total_bytes += row_bytes + 1;
                    total_rows += 1;
                    batch.push(safe);
                }
                Some(Err(_)) => return Err(ReadOutcome::Failed),
                None => {
                    if !batch.is_empty() { batches.send(batch).await.map_err(|_| ReadOutcome::Failed)?; }
                    return Ok(total_rows);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_domain::inspector::{FieldAction, FieldRule};

    #[tokio::test]
    async fn cancellation_wait_ignores_sender_close() {
        let (sender, receiver) = watch::channel(false);
        drop(sender);
        assert!(
            timeout(Duration::from_millis(10), wait_for_cancel(receiver))
                .await
                .is_err()
        );

        let (sender, receiver) = watch::channel(false);
        let waiting = tokio::spawn(wait_for_cancel(receiver));
        sender.send(true).unwrap();
        timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap();
    }

    fn template() -> MySqlTemplate {
        MySqlTemplate {
            table: "orders".into(),
            columns: vec![MySqlColumn {
                name: "id".into(),
                kind: "integer".into(),
            }],
            parameters: vec![MySqlFilter {
                name: "customer_id".into(),
                column: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            limit: 10,
            offset: 0,
            timeout_ms: 1000,
        }
    }

    #[test]
    fn plan_is_bounded_and_parameterized() {
        let mut value = template();
        assert_eq!(
            plan(&value).as_deref(),
            Some("SELECT `id` FROM `orders` WHERE `customer_id`=? ORDER BY `id` LIMIT 10 OFFSET 0")
        );
        assert!(value.accepts(&serde_json::json!({"customer_id":7})));
        value.table = "orders;DROP TABLE x".into();
        assert!(plan(&value).is_none());
    }

    async fn real_read(port: u16) {
        let endpoint = MySqlEndpoint {
            ssl_mode: None,
            host: "127.0.0.1".into(),
            port,
            database: "heimdall_test".into(),
            username: "heimdall_reader".into(),
        };
        assert!(connect(&endpoint, "wrong").await.is_err());
        let mut value = template();
        value.columns = vec![
            MySqlColumn {
                name: "id".into(),
                kind: "integer".into(),
            },
            MySqlColumn {
                name: "status".into(),
                kind: "text".into(),
            },
            MySqlColumn {
                name: "paid".into(),
                kind: "boolean".into(),
            },
        ];
        let deadline_epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + 10;
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        let count = execute(
            MySqlJob {
                endpoint: endpoint.clone(),
                password: Zeroizing::new("HeimdallReader2026!".into()),
                template: value.clone(),
                parameters: serde_json::json!({"customer_id":7}),
                result_policy: ResultPolicy::default(),
                deadline_epoch,
            },
            cancel_rx,
            batch_tx,
        )
        .await
        .unwrap();
        drop(cancel_tx);
        assert_eq!(count, 2);
        let rows = batch_rx.recv().await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0],
            serde_json::json!({"id":1,"status":"paid","paid":true})
        );
        value.offset = 1;
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let count = execute(
            MySqlJob {
                endpoint: endpoint.clone(),
                password: Zeroizing::new("HeimdallReader2026!".into()),
                template: value,
                parameters: serde_json::json!({"customer_id":7}),
                result_policy: ResultPolicy::default(),
                deadline_epoch,
            },
            cancel_rx,
            batch_tx,
        )
        .await
        .unwrap();
        assert_eq!(count, 1);
        assert_eq!(batch_rx.recv().await.unwrap()[0]["id"], 2);
        let mut masked = template();
        masked.columns = vec![
            MySqlColumn {
                name: "id".into(),
                kind: "integer".into(),
            },
            MySqlColumn {
                name: "status".into(),
                kind: "text".into(),
            },
        ];
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        assert_eq!(
            execute(
                MySqlJob {
                    endpoint: endpoint.clone(),
                    password: Zeroizing::new("HeimdallReader2026!".into()),
                    template: masked,
                    parameters: serde_json::json!({"customer_id":7}),
                    result_policy: ResultPolicy {
                        fields: vec![
                            FieldRule {
                                path: vec!["id".into()],
                                action: FieldAction::Allow
                            },
                            FieldRule {
                                path: vec!["status".into()],
                                action: FieldAction::Mask
                            },
                        ]
                    },
                    deadline_epoch,
                },
                cancel_rx,
                batch_tx
            )
            .await
            .unwrap(),
            2
        );
        assert_eq!(batch_rx.recv().await.unwrap()[0]["status"], "***");
        let mut missing = template();
        missing.table = "missing_orders".into();
        let (batch_tx, _) = mpsc::channel(1);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        assert_eq!(
            execute(
                MySqlJob {
                    endpoint: endpoint.clone(),
                    password: Zeroizing::new("HeimdallReader2026!".into()),
                    template: missing,
                    parameters: serde_json::json!({"customer_id":7}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch,
                },
                cancel_rx,
                batch_tx
            )
            .await
            .err(),
            Some(ReadOutcome::Failed)
        );
        let (batch_tx, _) = mpsc::channel(1);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        cancel_tx.send(true).unwrap();
        assert_eq!(
            execute(
                MySqlJob {
                    endpoint: endpoint.clone(),
                    password: Zeroizing::new("HeimdallReader2026!".into()),
                    template: template(),
                    parameters: serde_json::json!({"customer_id":7}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch,
                },
                cancel_rx,
                batch_tx
            )
            .await
            .err(),
            Some(ReadOutcome::CancelledLocal)
        );
        let slow = MySqlTemplate {
            table: "slow_orders".into(),
            columns: vec![MySqlColumn {
                name: "id".into(),
                kind: "integer".into(),
            }],
            parameters: vec![],
            limit: 1,
            offset: 0,
            timeout_ms: 5000,
        };
        let (batch_tx, _) = mpsc::channel(1);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let slow_job = MySqlJob {
            endpoint: endpoint.clone(),
            password: Zeroizing::new("HeimdallReader2026!".into()),
            template: slow,
            parameters: serde_json::json!({}),
            result_policy: ResultPolicy::default(),
            deadline_epoch,
        };
        let slow_read = tokio::spawn(execute(slow_job, cancel_rx, batch_tx));
        tokio::time::sleep(Duration::from_millis(200)).await;
        cancel_tx.send(true).unwrap();
        assert_eq!(
            timeout(Duration::from_secs(2), slow_read)
                .await
                .unwrap()
                .unwrap()
                .err(),
            Some(ReadOutcome::CancelledLocal)
        );
        let wide = MySqlTemplate {
            table: "wide_orders".into(),
            columns: vec![MySqlColumn {
                name: "payload".into(),
                kind: "text".into(),
            }],
            parameters: vec![],
            limit: 1,
            offset: 0,
            timeout_ms: 5000,
        };
        let (batch_tx, _) = mpsc::channel(1);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        assert_eq!(
            execute(
                MySqlJob {
                    endpoint,
                    password: Zeroizing::new("HeimdallReader2026!".into()),
                    template: wide,
                    parameters: serde_json::json!({}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch,
                },
                cancel_rx,
                batch_tx
            )
            .await
            .err(),
            Some(ReadOutcome::Failed)
        );
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_MYSQL_PORT and a real MySQL service"]
    async fn real_mysql_enforces_projection_pagination_and_limits() {
        real_read(
            std::env::var("HEIMDALL_TEST_MYSQL_PORT")
                .unwrap()
                .parse()
                .unwrap(),
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_MARIADB_PORT and a real MariaDB service"]
    async fn real_mariadb_enforces_projection_pagination_and_limits() {
        real_read(
            std::env::var("HEIMDALL_TEST_MARIADB_PORT")
                .unwrap()
                .parse()
                .unwrap(),
        )
        .await;
    }
}

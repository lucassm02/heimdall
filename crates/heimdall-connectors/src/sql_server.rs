//! Bounded, parameterized SQL Server reads over one TDS connection.
use futures_util::StreamExt;
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::ReadOutcome;
use mssql::{AuthMethod, Client, Config, EncryptionLevel, Query};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    time::{timeout, Duration, Instant},
};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlServerEndpoint {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    /// `required` (default), `strict`, `on`, `off` (login only) or `not_supported`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encryption: Option<String>,
    /// Accept the server certificate without validation. Unset trusts it only on loopback,
    /// which is how connections made before this option behaved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust_server_certificate: Option<bool>,
    /// ApplicationIntent=ReadOnly, for read replicas in an availability group.
    #[serde(default)]
    pub read_only: bool,
}

impl SqlServerEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.encryption.as_deref().is_none_or(|level| {
                matches!(
                    level,
                    "required" | "strict" | "on" | "off" | "not_supported"
                )
            })
            && self.port != 0
            && (self.database.is_empty() || identifier(&self.database))
            && !self.username.is_empty()
            && self.username.len() <= 128
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlServerColumn {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlServerFilter {
    pub name: String,
    pub column: String,
    pub kind: String,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlServerTemplate {
    pub table: String,
    pub columns: Vec<SqlServerColumn>,
    pub parameters: Vec<SqlServerFilter>,
    pub limit: u32,
    pub timeout_ms: u64,
}

impl SqlServerTemplate {
    pub fn valid(&self) -> bool {
        identifier(&self.table)
            && !self.columns.is_empty()
            && self.columns.len() <= 20
            && self
                .columns
                .iter()
                .all(|item| identifier(&item.name) && scalar_kind(&item.kind))
            && self
                .columns
                .iter()
                .map(|item| &item.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.columns.len()
            && self.parameters.len() <= 16
            && self.parameters.iter().all(|item| {
                identifier(&item.name)
                    && identifier(&item.column)
                    && scalar_kind(&item.kind)
                    && item.max_length.is_none_or(|n| (1..=4096).contains(&n))
            })
            && self
                .parameters
                .iter()
                .map(|item| &item.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.parameters.len()
            && (1..=10_000).contains(&self.limit)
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
        self.columns.iter().map(|item| item.name.clone()).collect()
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

fn plan(template: &SqlServerTemplate) -> Option<String> {
    if !template.valid() {
        return None;
    }
    let mut projected = Vec::new();
    for (index, item) in template.columns.iter().enumerate() {
        if item.kind == "text" {
            projected.push(format!("CASE WHEN DATALENGTH([{}]) <= {MAX_CELL_BYTES} THEN [{}] ELSE CAST(NULL AS NVARCHAR(1)) END AS [{}]", item.name, item.name, item.name));
            projected.push(format!("CAST(CASE WHEN DATALENGTH([{}]) > {MAX_CELL_BYTES} THEN 1 ELSE 0 END AS BIT) AS [_heimdall_oversize_{index}]", item.name));
        } else {
            projected.push(format!("[{}]", item.name));
        }
    }
    let projection = projected.join(",");
    let mut sql = format!(
        "SELECT TOP ({}) {projection} FROM [dbo].[{}]",
        template.limit, template.table
    );
    for (index, filter) in template.parameters.iter().enumerate() {
        sql.push_str(if index == 0 { " WHERE " } else { " AND " });
        sql.push_str(&format!("[{}]=@P{}", filter.column, index + 1));
    }
    Some(sql)
}

pub struct SqlServerJob {
    pub endpoint: SqlServerEndpoint,
    pub password: Zeroizing<String>,
    pub template: SqlServerTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

type SqlClient = Client<Compat<TcpStream>>;

pub(crate) async fn cancel_and_confirm(client: &mut SqlClient) -> ReadOutcome {
    // The driver sends Attention while flushing an abandoned response before
    // the next command; a successful probe confirms the server is quiescent.
    let reusable = timeout(Duration::from_secs(5), async {
        client.simple_query("SELECT 1").await?.into_row().await
    })
    .await
    .is_ok_and(|result| result.is_ok_and(|row| row.is_some()));
    if reusable {
        ReadOutcome::CancelledConfirmed
    } else {
        ReadOutcome::Failed
    }
}

pub async fn connect(
    endpoint: &SqlServerEndpoint,
    password: &str,
) -> Result<SqlClient, ReadOutcome> {
    connect_detailed(endpoint, password)
        .await
        .map_err(|_| ReadOutcome::Failed)
}

/// Connects and runs `SELECT 1`, returning the server's or the network's own error text.
pub async fn test_connection(endpoint: &SqlServerEndpoint, password: &str) -> Result<(), String> {
    let mut client = connect_detailed(endpoint, password).await?;
    let row = client
        .simple_query("SELECT 1")
        .await
        .map_err(|error| error.to_string())?
        .into_row()
        .await
        .map_err(|error| error.to_string())?;
    row.map(|_| ())
        .ok_or_else(|| "O servidor não devolveu linhas para SELECT 1.".into())
}

pub(crate) async fn connect_detailed(
    endpoint: &SqlServerEndpoint,
    password: &str,
) -> Result<SqlClient, String> {
    if !endpoint.valid() {
        return Err("Campos da conexão inválidos.".into());
    }
    if password.is_empty() || password.len() > 4096 {
        return Err("Informe a senha.".into());
    }
    let mut config = Config::new();
    config.host(&endpoint.host);
    config.port(endpoint.port);
    // Empty: the login's default database; commands then name the one they want.
    if !endpoint.database.is_empty() {
        config.database(&endpoint.database);
    }
    config.authentication(AuthMethod::sql_server(&endpoint.username, password));
    config.encryption(match endpoint.encryption.as_deref() {
        Some("strict") => EncryptionLevel::Strict,
        Some("on") => EncryptionLevel::On,
        Some("off") => EncryptionLevel::Off,
        Some("not_supported") => EncryptionLevel::NotSupported,
        _ => EncryptionLevel::Required,
    });
    config.readonly(endpoint.read_only);
    if endpoint.trust_server_certificate.unwrap_or(matches!(
        endpoint.host.as_str(),
        "127.0.0.1" | "::1" | "localhost"
    )) {
        config.trust_cert();
    }
    let address = format!("{}:{}", endpoint.host, endpoint.port);
    let tcp = timeout(
        Duration::from_secs(5),
        TcpStream::connect((endpoint.host.as_str(), endpoint.port)),
    )
    .await
    .map_err(|_| format!("Tempo esgotado ao abrir {address}."))?
    .map_err(|error| format!("Não foi possível abrir {address}: {error}"))?;
    tcp.set_nodelay(true).map_err(|error| error.to_string())?;
    timeout(
        Duration::from_secs(10),
        Client::connect(config, tcp.compat_write()),
    )
    .await
    .map_err(|_| "Tempo esgotado no login (TLS ou autenticação).".to_string())?
    .map_err(|error| error.to_string())
}

pub async fn execute(
    job: SqlServerJob,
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
    let mut client = connect(&job.endpoint, &job.password).await?;
    let mut query = Query::new(plan(&job.template).ok_or(ReadOutcome::Failed)?);
    for filter in &job.template.parameters {
        let value = &job.parameters[&filter.name];
        match filter.kind.as_str() {
            "integer" => query.bind(value.as_i64().ok_or(ReadOutcome::Failed)?),
            "boolean" => query.bind(value.as_bool().ok_or(ReadOutcome::Failed)?),
            "text" => query.bind(value.as_str().ok_or(ReadOutcome::Failed)?.to_owned()),
            _ => return Err(ReadOutcome::Failed),
        }
    }
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let started = tokio::select! {
        result = query.query(&mut client) => Some(result),
        changed = cancel.changed() => { let _ = changed; None },
        _ = tokio::time::sleep_until(cutoff) => None,
    };
    if started.is_none() {
        drop(started);
        let confirmed = cancel_and_confirm(&mut client).await;
        return Err(if *cancel.borrow() {
            confirmed
        } else {
            ReadOutcome::Failed
        });
    }
    let mut stream = started
        .unwrap()
        .map_err(|_| ReadOutcome::Failed)?
        .into_row_stream();
    let names = job.template.column_names();
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    let mut total_rows = 0usize;
    let mut cancel_requested = false;
    loop {
        tokio::select! {
            changed = cancel.changed(), if !cancel_requested => { if changed.is_ok() && *cancel.borrow() { cancel_requested = true; break; } },
            _ = tokio::time::sleep_until(cutoff) => { break; },
            item = stream.next() => match item {
                Some(Ok(row)) => {
                    let text_count = job.template.columns.iter().filter(|column| column.kind == "text").count();
                    if row.len() != names.len() + text_count { return Err(ReadOutcome::Failed) }
                    let mut object = Map::new();
                    let mut wire_index = 0usize;
                    for (index, column) in job.template.columns.iter().enumerate() {
                        if row.columns()[wire_index].name() != column.name { return Err(ReadOutcome::Failed) }
                        let value = match column.kind.as_str() {
                            "integer" => serde_json::to_value(row.try_get::<i64,_>(wire_index).or_else(|_| row.try_get::<i32,_>(wire_index).map(|v| v.map(i64::from))).map_err(|_| ReadOutcome::Failed)?).map_err(|_| ReadOutcome::Failed)?,
                            "boolean" => serde_json::to_value(row.try_get::<bool,_>(wire_index).map_err(|_| ReadOutcome::Failed)?).map_err(|_| ReadOutcome::Failed)?,
                            "text" => serde_json::to_value(row.try_get::<&str,_>(wire_index).map_err(|_| ReadOutcome::Failed)?).map_err(|_| ReadOutcome::Failed)?,
                            _ => return Err(ReadOutcome::Failed),
                        };
                        object.insert(column.name.clone(), value);
                        wire_index += 1;
                        if column.kind == "text" {
                            if row.columns()[wire_index].name() != format!("_heimdall_oversize_{index}") || row.try_get::<bool,_>(wire_index).map_err(|_| ReadOutcome::Failed)? != Some(false) { return Err(ReadOutcome::Failed) }
                            wire_index += 1;
                        }
                    }
                    let safe = job.result_policy.inspect(&Value::Object(object), &names, &Default::default()).map_err(|_| ReadOutcome::Failed)?;
                    let row_bytes = serde_json::to_vec(&safe).map_err(|_| ReadOutcome::Failed)?.len();
                    if row_bytes + 2 > MAX_BATCH_BYTES || row_bytes > MAX_CELL_BYTES * names.len() || total_bytes + row_bytes + 1 > MAX_RESULT_BYTES || total_rows >= job.template.limit as usize { return Err(ReadOutcome::Failed) }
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
    drop(stream);
    if cancel_requested {
        Err(cancel_and_confirm(&mut client).await)
    } else {
        let _ = cancel_and_confirm(&mut client).await;
        Err(ReadOutcome::Failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_bounded_identifier_based_parameterized_reads_are_planned() {
        let mut template = SqlServerTemplate {
            table: "orders".into(),
            columns: vec![SqlServerColumn {
                name: "id".into(),
                kind: "integer".into(),
            }],
            parameters: vec![SqlServerFilter {
                name: "customer_id".into(),
                column: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            limit: 10,
            timeout_ms: 1000,
        };
        assert_eq!(
            plan(&template).as_deref(),
            Some("SELECT TOP (10) [id] FROM [dbo].[orders] WHERE [customer_id]=@P1")
        );
        assert!(template.accepts(&serde_json::json!({"customer_id":7})));
        template.table = "orders;DROP TABLE x".into();
        assert!(plan(&template).is_none());
    }

    #[tokio::test]
    #[ignore = "requires a real SQL Server and HEIMDALL_TEST_MSSQL_PORT"]
    async fn real_sql_server_returns_inspected_typed_rows_and_acknowledges_cancel() {
        let port: u16 = std::env::var("HEIMDALL_TEST_MSSQL_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = SqlServerEndpoint {
            host: "127.0.0.1".into(),
            port,
            database: "heimdall_test".into(),
            username: "heimdall_reader".into(),
            encryption: None,
            trust_server_certificate: None,
            read_only: false,
        };
        let template = SqlServerTemplate {
            table: "orders".into(),
            columns: vec![
                SqlServerColumn {
                    name: "id".into(),
                    kind: "integer".into(),
                },
                SqlServerColumn {
                    name: "status".into(),
                    kind: "text".into(),
                },
                SqlServerColumn {
                    name: "paid".into(),
                    kind: "boolean".into(),
                },
            ],
            parameters: vec![SqlServerFilter {
                name: "customer_id".into(),
                column: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            limit: 10,
            timeout_ms: 5000,
        };
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        let count = execute(
            SqlServerJob {
                endpoint: endpoint.clone(),
                password: Zeroizing::new("HeimdallReader!2026".into()),
                template,
                parameters: serde_json::json!({"customer_id":7}),
                result_policy: ResultPolicy::default(),
                deadline_epoch: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64
                    + 10,
            },
            cancel_rx,
            batch_tx,
        )
        .await
        .unwrap();
        drop(cancel_tx);
        assert_eq!(count, 2);
        assert_eq!(batch_rx.recv().await.unwrap().len(), 2);
        let wide = SqlServerTemplate {
            table: "wide_orders".into(),
            columns: vec![SqlServerColumn {
                name: "status".into(),
                kind: "text".into(),
            }],
            parameters: vec![],
            limit: 1,
            timeout_ms: 5000,
        };
        let (_sender, cancel) = watch::channel(false);
        let (batch_tx, _batch_rx) = mpsc::channel(1);
        assert_eq!(
            execute(
                SqlServerJob {
                    endpoint: endpoint.clone(),
                    password: Zeroizing::new("HeimdallReader!2026".into()),
                    template: wide,
                    parameters: serde_json::json!({}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs() as i64
                        + 10
                },
                cancel,
                batch_tx
            )
            .await,
            Err(ReadOutcome::Failed)
        );
        assert!(connect(&endpoint, "revoked-password").await.is_err());
        assert!(connect(
            &SqlServerEndpoint {
                port: 1,
                ..endpoint.clone()
            },
            "HeimdallReader!2026"
        )
        .await
        .is_err());
        let mut client = connect(&endpoint, "HeimdallReader!2026").await.unwrap();
        let wait = tokio::time::timeout(
            Duration::from_millis(750),
            client.query("WAITFOR DELAY '00:00:05'; SELECT 1", &[]),
        )
        .await;
        assert!(wait.is_err());
        drop(wait);
        assert!(
            tokio::time::timeout(Duration::from_secs(2), client.simple_query("SELECT 1"))
                .await
                .unwrap()
                .unwrap()
                .into_row()
                .await
                .unwrap()
                .is_some()
        );
        let mut administrator = connect(
            &SqlServerEndpoint {
                username: "sa".into(),
                ..endpoint.clone()
            },
            "HeimdallTest!2026",
        )
        .await
        .unwrap();
        administrator
            .simple_query("BEGIN TRAN; UPDATE dbo.orders SET status='locked' WHERE id=1")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        let open: i32 = administrator
            .simple_query("SELECT @@TRANCOUNT")
            .await
            .unwrap()
            .into_row()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap();
        assert_eq!(open, 1);
        let blocked_template = SqlServerTemplate {
            table: "orders".into(),
            columns: vec![
                SqlServerColumn {
                    name: "id".into(),
                    kind: "integer".into(),
                },
                SqlServerColumn {
                    name: "status".into(),
                    kind: "text".into(),
                },
            ],
            parameters: vec![SqlServerFilter {
                name: "id".into(),
                column: "id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            limit: 1,
            timeout_ms: 5000,
        };
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, _batch_rx) = mpsc::channel(1);
        let blocked = tokio::spawn(execute(
            SqlServerJob {
                endpoint,
                password: Zeroizing::new("HeimdallReader!2026".into()),
                template: blocked_template,
                parameters: serde_json::json!({"id":1}),
                result_policy: ResultPolicy::default(),
                deadline_epoch: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64
                    + 10,
            },
            cancel_rx,
            batch_tx,
        ));
        tokio::time::sleep(Duration::from_millis(300)).await;
        if cancel_tx.send(true).is_err() {
            panic!("blocked query finished early: {:?}", blocked.await);
        }
        assert_eq!(
            timeout(Duration::from_secs(3), blocked)
                .await
                .unwrap()
                .unwrap(),
            Err(ReadOutcome::CancelledConfirmed)
        );
        administrator
            .simple_query("ROLLBACK TRAN")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
    }
}

//! Bounded Oracle reads with positional binds and a read-only transaction.
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::ReadOutcome;
use oracledb::{Config, Row, ToDbValue};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleEndpoint {
    pub host: String,
    pub port: u16,
    pub service: String,
    pub schema: String,
    pub username: String,
}

impl OracleEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && identifier(&self.service)
            && identifier(&self.schema)
            && identifier(&self.username)
    }

    fn connect_string(&self) -> String {
        let host = crate::bracket(&self.host);
        format!("{host}:{}/{}", self.port, self.service)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleColumn {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleFilter {
    pub name: String,
    pub column: String,
    pub kind: String,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleTemplate {
    pub table: String,
    pub columns: Vec<OracleColumn>,
    pub parameters: Vec<OracleFilter>,
    pub limit: u32,
    pub offset: u32,
    pub timeout_ms: u64,
}

impl OracleTemplate {
    pub fn valid(&self) -> bool {
        identifier(&self.table)
            && !self.columns.is_empty()
            && self.columns.len() <= 20
            && self
                .columns
                .iter()
                .all(|column| identifier(&column.name) && scalar_kind(&column.kind))
            && unique(self.columns.iter().map(|column| column.name.as_str()))
            && self.parameters.len() <= 16
            && self.parameters.iter().all(|filter| {
                identifier(&filter.name)
                    && identifier(&filter.column)
                    && scalar_kind(&filter.kind)
                    && filter.max_length.is_none_or(|n| (1..=4096).contains(&n))
            })
            && unique(self.parameters.iter().map(|filter| filter.name.as_str()))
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

fn unique<'a>(values: impl Iterator<Item = &'a str>) -> bool {
    let values: Vec<_> = values.map(str::to_ascii_uppercase).collect();
    values.iter().collect::<BTreeSet<_>>().len() == values.len()
}

fn scalar_kind(value: &str) -> bool {
    matches!(value, "integer" | "text" | "boolean")
}

fn plan(endpoint: &OracleEndpoint, template: &OracleTemplate) -> Option<String> {
    if !endpoint.valid() || !template.valid() {
        return None;
    }
    let mut projected = Vec::new();
    for (index, column) in template.columns.iter().enumerate() {
        let name = column.name.to_ascii_uppercase();
        if column.kind == "text" {
            projected.push(format!("CASE WHEN LENGTHB(\"{name}\") <= {MAX_CELL_BYTES} THEN \"{name}\" ELSE NULL END AS \"{name}\""));
            projected.push(format!("CASE WHEN LENGTHB(\"{name}\") > {MAX_CELL_BYTES} THEN 1 ELSE 0 END AS \"_HEIMDALL_OVERSIZE_{index}\""));
        } else {
            projected.push(format!("\"{name}\""));
        }
    }
    let table = template.table.to_ascii_uppercase();
    let schema = endpoint.schema.to_ascii_uppercase();
    let mut sql = format!(
        "SELECT {} FROM \"{schema}\".\"{table}\"",
        projected.join(",")
    );
    for (index, filter) in template.parameters.iter().enumerate() {
        sql.push_str(if index == 0 { " WHERE " } else { " AND " });
        let column = filter.column.to_ascii_uppercase();
        sql.push_str(&format!("\"{column}\"=:{}", index + 1));
    }
    let key = template.columns[0].name.to_ascii_uppercase();
    sql.push_str(&format!(
        " ORDER BY \"{key}\" OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
        template.offset, template.limit
    ));
    Some(sql)
}

pub struct OracleJob {
    pub endpoint: OracleEndpoint,
    pub password: Zeroizing<String>,
    pub template: OracleTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

fn connect(endpoint: &OracleEndpoint, password: &str) -> Result<oracledb::Connection, ReadOutcome> {
    connect_detailed(endpoint, password).map_err(|_| ReadOutcome::Failed)
}

pub(crate) fn connect_detailed(
    endpoint: &OracleEndpoint,
    password: &str,
) -> Result<oracledb::Connection, String> {
    if !endpoint.valid() {
        return Err("Campos da conexão inválidos.".into());
    }
    if password.is_empty() || password.len() > 4096 {
        return Err("Informe a senha.".into());
    }
    let config = Config::default()
        .set_credentials(&endpoint.username, password)
        .set_transport_connect_timeout(Some(Duration::from_secs(5)))
        .set_connect_string(&endpoint.connect_string())
        .map_err(|error| error.to_string())?;
    oracledb::connect(config).map_err(|error| error.to_string())
}

/// Connects and runs `SELECT 1 FROM DUAL`, returning the server's or the network's own error text.
pub async fn test_connection(
    endpoint: OracleEndpoint,
    password: Zeroizing<String>,
) -> Result<(), String> {
    tokio::task::spawn_blocking(move || {
        let connection = connect_detailed(&endpoint, &password)?;
        let row = connection
            .query_row("SELECT 1 FROM DUAL", &[])
            .map_err(|error| error.to_string())?;
        match row.get::<i64>(0) {
            Ok(1) => Ok(()),
            _ => Err("O servidor não devolveu 1 para SELECT 1 FROM DUAL.".into()),
        }
    })
    .await
    .unwrap_or_else(|_| Err("O teste parou inesperadamente.".into()))
}

fn binds(template: &OracleTemplate, input: &Value) -> Result<Vec<Box<dyn ToDbValue>>, ReadOutcome> {
    template
        .parameters
        .iter()
        .map(|filter| {
            let value = &input[&filter.name];
            match filter.kind.as_str() {
                "integer" => {
                    Ok(Box::new(value.as_i64().ok_or(ReadOutcome::Failed)?) as Box<dyn ToDbValue>)
                }
                "boolean" => Ok(
                    Box::new(i64::from(value.as_bool().ok_or(ReadOutcome::Failed)?))
                        as Box<dyn ToDbValue>,
                ),
                "text" => Ok(
                    Box::new(value.as_str().ok_or(ReadOutcome::Failed)?.to_owned())
                        as Box<dyn ToDbValue>,
                ),
                _ => Err(ReadOutcome::Failed),
            }
        })
        .collect()
}

fn safe_row(
    row: &Row,
    template: &OracleTemplate,
    policy: &ResultPolicy,
) -> Result<Value, ReadOutcome> {
    let expected = template.columns.len()
        + template
            .columns
            .iter()
            .filter(|column| column.kind == "text")
            .count();
    if row.columns().len() != expected {
        return Err(ReadOutcome::Failed);
    }
    let mut object = Map::new();
    let mut wire_index = 0;
    for (index, column) in template.columns.iter().enumerate() {
        if row.columns()[wire_index].name() != column.name.to_ascii_uppercase() {
            return Err(ReadOutcome::Failed);
        }
        let value = match column.kind.as_str() {
            "integer" => row
                .get::<Option<i64>>(wire_index)
                .map_err(|_| ReadOutcome::Failed)?
                .map_or(Value::Null, Value::from),
            "boolean" => match row
                .get::<Option<i64>>(wire_index)
                .map_err(|_| ReadOutcome::Failed)?
            {
                None => Value::Null,
                Some(0) => Value::Bool(false),
                Some(1) => Value::Bool(true),
                _ => return Err(ReadOutcome::Failed),
            },
            "text" => match row
                .get::<Option<String>>(wire_index)
                .map_err(|_| ReadOutcome::Failed)?
            {
                None => Value::Null,
                Some(value) if value.len() <= MAX_CELL_BYTES => Value::from(value),
                _ => return Err(ReadOutcome::Failed),
            },
            _ => return Err(ReadOutcome::Failed),
        };
        object.insert(column.name.clone(), value);
        wire_index += 1;
        if column.kind == "text" {
            if row.columns()[wire_index].name() != format!("_HEIMDALL_OVERSIZE_{index}")
                || row
                    .get::<i64>(wire_index)
                    .map_err(|_| ReadOutcome::Failed)?
                    != 0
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
    job: OracleJob,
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
    tokio::task::spawn_blocking(move || execute_blocking(job, cancel, batches))
        .await
        .unwrap_or(Err(ReadOutcome::Failed))
}

fn execute_blocking(
    job: OracleJob,
    cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if job.deadline_epoch <= now {
        return Err(ReadOutcome::Failed);
    }
    let timeout = Duration::from_millis(job.template.timeout_ms)
        .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let cutoff = std::time::Instant::now() + timeout;
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let connection = connect(&job.endpoint, &job.password)?;
    connection
        .set_call_timeout(Some(timeout))
        .map_err(|_| ReadOutcome::Failed)?;
    connection
        .execute("SET TRANSACTION READ ONLY", &[])
        .map_err(|_| ReadOutcome::Failed)?;
    let sql = plan(&job.endpoint, &job.template).ok_or(ReadOutcome::Failed)?;
    let values = binds(&job.template, &job.parameters)?;
    let refs: Vec<&dyn ToDbValue> = values.iter().map(|value| value.as_ref()).collect();
    let rows = connection
        .query(&sql, &refs)
        .map_err(|_| ReadOutcome::Failed)?;
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    let mut count = 0usize;
    for row in rows {
        if *cancel.borrow() {
            return Err(ReadOutcome::CancelledLocal);
        }
        if std::time::Instant::now() >= cutoff {
            return Err(ReadOutcome::Failed);
        }
        let safe = safe_row(
            &row.map_err(|_| ReadOutcome::Failed)?,
            &job.template,
            &job.result_policy,
        )?;
        let bytes = serde_json::to_vec(&safe)
            .map_err(|_| ReadOutcome::Failed)?
            .len();
        if bytes + 2 > MAX_BATCH_BYTES
            || total_bytes + bytes + 1 > MAX_RESULT_BYTES
            || count >= job.template.limit as usize
        {
            return Err(ReadOutcome::Failed);
        }
        if batch_bytes + bytes + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
            batches
                .blocking_send(std::mem::take(&mut batch))
                .map_err(|_| ReadOutcome::Failed)?;
            batch_bytes = 2;
        }
        batch_bytes += bytes + 1;
        total_bytes += bytes + 1;
        count += 1;
        batch.push(safe);
    }
    if !batch.is_empty() {
        batches
            .blocking_send(batch)
            .map_err(|_| ReadOutcome::Failed)?;
    }
    connection.rollback().map_err(|_| ReadOutcome::Failed)?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_domain::inspector::{FieldAction, FieldRule};

    #[test]
    fn planned_query_has_fixed_shape_and_binds() {
        let endpoint = OracleEndpoint {
            host: "127.0.0.1".into(),
            port: 1521,
            service: "FREEPDB1".into(),
            schema: "heimdall_reader".into(),
            username: "heimdall_select".into(),
        };
        let template = OracleTemplate {
            table: "orders".into(),
            columns: vec![OracleColumn {
                name: "id".into(),
                kind: "integer".into(),
            }],
            parameters: vec![OracleFilter {
                name: "customer".into(),
                column: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            limit: 10,
            offset: 5,
            timeout_ms: 1000,
        };
        assert_eq!(plan(&endpoint, &template).as_deref(), Some("SELECT \"ID\" FROM \"HEIMDALL_READER\".\"ORDERS\" WHERE \"CUSTOMER_ID\"=:1 ORDER BY \"ID\" OFFSET 5 ROWS FETCH NEXT 10 ROWS ONLY"));
        assert!(template.accepts(&serde_json::json!({"customer": 7})));
        let mut unsafe_template = template;
        unsafe_template.table = "orders;DROP TABLE users".into();
        assert!(plan(&endpoint, &unsafe_template).is_none());
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_ORACLE_PORT and the Oracle fixture"]
    async fn real_oracle_read_is_bounded_and_inspected() {
        let port: u16 = std::env::var("HEIMDALL_TEST_ORACLE_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let endpoint = OracleEndpoint {
            host: "127.0.0.1".into(),
            port,
            service: "FREEPDB1".into(),
            schema: "heimdall_reader".into(),
            username: "heimdall_select".into(),
        };
        assert!(
            test_connection(endpoint.clone(), Zeroizing::new("wrong".into()))
                .await
                .is_err()
        );
        assert!(test_connection(
            endpoint.clone(),
            Zeroizing::new("HeimdallOracleSelect2026".into())
        )
        .await
        .is_ok());
        let mut template = OracleTemplate {
            table: "orders".into(),
            columns: vec![
                OracleColumn {
                    name: "id".into(),
                    kind: "integer".into(),
                },
                OracleColumn {
                    name: "status".into(),
                    kind: "text".into(),
                },
                OracleColumn {
                    name: "paid".into(),
                    kind: "boolean".into(),
                },
            ],
            parameters: vec![OracleFilter {
                name: "customer_id".into(),
                column: "customer_id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            limit: 10,
            offset: 0,
            timeout_ms: 5000,
        };
        let deadline_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + 15;
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        let count = execute(
            OracleJob {
                endpoint: endpoint.clone(),
                password: Zeroizing::new("HeimdallOracleSelect2026".into()),
                template: template.clone(),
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
        assert_eq!(
            rows[0],
            serde_json::json!({"id":1,"status":"paid","paid":true})
        );
        assert_eq!(
            rows[1],
            serde_json::json!({"id":2,"status":"pending","paid":false})
        );

        template.offset = 1;
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        assert_eq!(
            execute(
                OracleJob {
                    endpoint: endpoint.clone(),
                    password: Zeroizing::new("HeimdallOracleSelect2026".into()),
                    template: template.clone(),
                    parameters: serde_json::json!({"customer_id":7}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch,
                },
                cancel_rx,
                batch_tx
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(batch_rx.recv().await.unwrap()[0]["id"], 2);

        template.offset = 0;
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        assert_eq!(
            execute(
                OracleJob {
                    endpoint: endpoint.clone(),
                    password: Zeroizing::new("HeimdallOracleSelect2026".into()),
                    template: template.clone(),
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
                            FieldRule {
                                path: vec!["paid".into()],
                                action: FieldAction::Allow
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

        template.table = "missing_orders".into();
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, _) = mpsc::channel(1);
        assert_eq!(
            execute(
                OracleJob {
                    endpoint: endpoint.clone(),
                    password: Zeroizing::new("HeimdallOracleSelect2026".into()),
                    template,
                    parameters: serde_json::json!({"customer_id":7}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch,
                },
                cancel_rx,
                batch_tx
            )
            .await,
            Err(ReadOutcome::Failed)
        );

        let (cancel_tx, cancel_rx) = watch::channel(true);
        let (batch_tx, _) = mpsc::channel(1);
        assert_eq!(
            execute(
                OracleJob {
                    endpoint,
                    password: Zeroizing::new("HeimdallOracleSelect2026".into()),
                    template: OracleTemplate {
                        table: "orders".into(),
                        columns: vec![OracleColumn {
                            name: "id".into(),
                            kind: "integer".into()
                        }],
                        parameters: vec![],
                        limit: 10,
                        offset: 0,
                        timeout_ms: 5000,
                    },
                    parameters: serde_json::json!({}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch,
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

use futures_util::StreamExt;
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES};
use heimdall_domain::transform::{default_transform_version, Transform, TRANSFORM_VERSION};
use heimdall_domain::ReadOutcome;
use serde::Deserialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use tokio::{
    sync::{mpsc, watch},
    time::{timeout, Duration},
};
use tokio_postgres::types::{ToSql, Type};
use zeroize::Zeroizing;

#[derive(Deserialize)]
struct Template {
    table: String,
    columns: Vec<String>,
    #[serde(default)]
    aliases: BTreeMap<String, String>,
    parameters: Vec<Filter>,
    limit: u32,
    #[serde(default = "default_transform_version")]
    transform_version: u16,
    #[serde(default)]
    transform: Transform,
}
#[derive(Deserialize)]
struct Filter {
    name: String,
    column: String,
    kind: String,
}

pub struct ReadJob {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: Zeroizing<String>,
    pub template: Value,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
    pub ssl_mode: Option<String>,
}

fn identifier(s: &str) -> bool {
    s.len() <= 63
        && s.as_bytes()
            .first()
            .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
        && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

fn plan(
    t: &Template,
    input: &Value,
) -> Result<(String, Vec<Box<dyn ToSql + Sync + Send>>), ReadOutcome> {
    if t.transform_version != TRANSFORM_VERSION
        || !identifier(&t.table)
        || t.columns.is_empty()
        || t.columns.len() > 20
        || t.columns.iter().any(|c| !identifier(c))
        || t.aliases
            .iter()
            .any(|(source, alias)| !t.columns.contains(source) || !identifier(alias))
        || t.columns
            .iter()
            .map(|source| t.aliases.get(source).unwrap_or(source))
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != t.columns.len()
        || t.columns
            .iter()
            .enumerate()
            .any(|(i, c)| t.columns[..i].contains(c))
        || !match &t.transform {
            Transform::Rows => (1..=10_000_000).contains(&t.limit),
            Transform::Count { min_count } => {
                t.columns == ["count"]
                    && t.aliases.is_empty()
                    && t.limit == 1
                    && (2..=1000).contains(min_count)
            }
            Transform::GroupCount { by, min_group_size } => {
                t.columns == [by.as_str(), "count"]
                    && t.aliases.is_empty()
                    && (1..=1000).contains(&t.limit)
                    && (2..=1000).contains(min_group_size)
                    && identifier(by)
            }
        }
        || t.parameters.len() > 16
        || input
            .as_object()
            .is_none_or(|m| m.len() != t.parameters.len())
    {
        return Err(ReadOutcome::Failed);
    }
    let projection = match &t.transform {
        Transform::Rows => t
            .columns
            .iter()
            .map(|c| match t.aliases.get(c) {
                Some(alias) => format!("\"{c}\" AS \"{alias}\""),
                None => format!("\"{c}\""),
            })
            .collect::<Vec<_>>()
            .join(","),
        Transform::Count { min_count } => format!(
            "CASE WHEN COUNT(*) >= {min_count} THEN COUNT(*)::bigint ELSE NULL END AS \"count\""
        ),
        Transform::GroupCount { by, .. } => format!("\"{by}\",COUNT(*)::bigint AS \"count\""),
    };
    let mut sql = format!("SELECT {projection} FROM \"{}\"", t.table);
    let mut values: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
    for (i, filter) in t.parameters.iter().enumerate() {
        if !identifier(&filter.name) || !identifier(&filter.column) {
            return Err(ReadOutcome::Failed);
        }
        let value = input.get(&filter.name).ok_or(ReadOutcome::Failed)?;
        values.push(match filter.kind.as_str() {
            "integer" => {
                Box::new(value.as_i64().ok_or(ReadOutcome::Failed)?) as Box<dyn ToSql + Sync + Send>
            }
            "text" => Box::new(value.as_str().ok_or(ReadOutcome::Failed)?.to_owned()),
            "boolean" => Box::new(value.as_bool().ok_or(ReadOutcome::Failed)?),
            _ => return Err(ReadOutcome::Failed),
        });
        sql.push_str(if i == 0 { " WHERE " } else { " AND " });
        sql.push_str(&format!("\"{}\" = ${}", filter.column, i + 1));
    }
    match &t.transform {
        Transform::Rows | Transform::Count { .. } => sql.push_str(&format!(" LIMIT {}", t.limit)),
        Transform::GroupCount { by, min_group_size } => sql.push_str(&format!(
            " GROUP BY \"{by}\" HAVING COUNT(*) >= {min_group_size} ORDER BY \"{by}\" LIMIT {}",
            t.limit
        )),
    }
    Ok((sql, values))
}

pub async fn execute(
    job: ReadJob,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !crate::valid_host(&job.host) {
        return Err(ReadOutcome::Failed);
    }
    let t: Template = serde_json::from_value(job.template).map_err(|_| ReadOutcome::Failed)?;
    let (sql, values) = plan(&t, &job.parameters)?;
    if !job.result_policy.valid() {
        return Err(ReadOutcome::Failed);
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if job.deadline_epoch <= now {
        return Err(ReadOutcome::Failed);
    }
    let cutoff =
        tokio::time::Instant::now() + Duration::from_secs((job.deadline_epoch - now).max(1) as u64);
    let mut config = tokio_postgres::Config::new();
    config
        .host(&job.host)
        .port(job.port)
        .dbname(&job.database)
        .user(&job.username)
        .password(job.password.as_str())
        .application_name("heimdall_worker")
        .connect_timeout(Duration::from_secs(5));
    let client = timeout(
        Duration::from_secs(8),
        crate::pg_connect(&mut config, job.ssl_mode.as_deref()),
    )
    .await
    .map_err(|_| ReadOutcome::Failed)?
    .map_err(|_| ReadOutcome::Failed)?;
    client
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    client
        .batch_execute("SET LOCAL search_path = public")
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    client
        .batch_execute(&format!(
            "SET LOCAL statement_timeout = {}",
            (job.deadline_epoch - now).clamp(1, 86_400) * 1000
        ))
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledConfirmed);
    }
    let token = client.cancel_token();
    // The driver materializes each cell before `try_get`. Check on the server in the
    // same repeatable-read snapshot, so oversized cells never cross the connection.
    let oversized = t
        .columns
        .iter()
        .map(|source| {
            let output = t.aliases.get(source).unwrap_or(source);
            format!("octet_length(_s.\"{output}\"::text) > {MAX_CELL_BYTES}")
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    let preflight_sql = format!("SELECT EXISTS(SELECT 1 FROM ({sql}) AS _s WHERE {oversized})");
    let preflight_refs: Vec<&(dyn ToSql + Sync)> = values
        .iter()
        .map(|v| v.as_ref() as &(dyn ToSql + Sync))
        .collect();
    let preflight = client.query_one(&preflight_sql, &preflight_refs);
    tokio::pin!(preflight);
    let preflight_row = tokio::select! {
        result = &mut preflight => result.map_err(|_| ReadOutcome::Failed)?,
        changed = cancel.changed() => {
            if changed.is_err() || !*cancel.borrow() { return Err(ReadOutcome::Failed); }
            crate::pg_cancel(&token, job.ssl_mode.as_deref()).await.map_err(|_| ReadOutcome::Failed)?;
            match timeout(Duration::from_secs(5), &mut preflight).await {
                Ok(Err(error)) if error.code() == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED) => {
                    client.batch_execute("ROLLBACK").await.map_err(|_| ReadOutcome::Failed)?;
                    client.simple_query("SELECT 1").await.map_err(|_| ReadOutcome::Failed)?;
                    return Err(ReadOutcome::CancelledConfirmed);
                }
                _ => return Err(ReadOutcome::Failed),
            }
        }
        _ = tokio::time::sleep_until(cutoff) => {
            let _ = crate::pg_cancel(&token, job.ssl_mode.as_deref()).await;
            return Err(ReadOutcome::Failed);
        }
    };
    if preflight_row.get::<_, bool>(0) {
        return Err(ReadOutcome::Failed);
    }
    let refs = values.iter().map(|v| v.as_ref() as &(dyn ToSql + Sync));
    let query = client.query_raw(&sql, refs);
    tokio::pin!(query);
    let mut cancel_sent = false;
    let stream = tokio::select! {
        result = &mut query => result.map_err(|_| ReadOutcome::Failed)?,
        changed = cancel.changed() => {
            if changed.is_err() || !*cancel.borrow() { return Err(ReadOutcome::Failed); }
            crate::pg_cancel(&token, job.ssl_mode.as_deref()).await.map_err(|_| ReadOutcome::Failed)?;
            cancel_sent = true;
            match timeout(Duration::from_secs(5), &mut query).await {
                Ok(Err(error)) if error.code() == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED) => {
                    client.batch_execute("ROLLBACK").await.map_err(|_| ReadOutcome::Failed)?;
                    client.simple_query("SELECT 1").await.map_err(|_| ReadOutcome::Failed)?;
                    return Err(ReadOutcome::CancelledConfirmed);
                }
                Ok(Ok(stream)) => stream,
                _ => return Err(ReadOutcome::Failed),
            }
        }
        _ = tokio::time::sleep_until(cutoff) => {
            let _ = crate::pg_cancel(&token, job.ssl_mode.as_deref()).await;
            let _ = timeout(Duration::from_secs(5), &mut query).await;
            return Err(ReadOutcome::Failed);
        }
    };
    tokio::pin!(stream);
    let mut rows = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    let mut total_rows = 0usize;
    loop {
        tokio::select! {
            _ = cancel.changed(), if !cancel_sent => {
                if *cancel.borrow() {
                    crate::pg_cancel(&token, job.ssl_mode.as_deref()).await.map_err(|_| ReadOutcome::Failed)?;
                    cancel_sent = true;
                }
            }
            item = stream.next() => match item {
                Some(Ok(row)) => {
                    let mut object = Map::new();
                    for (i, column) in row.columns().iter().enumerate() {
                        let value = match *column.type_() {
                            Type::INT2 => row.try_get::<_, Option<i16>>(i).ok().and_then(|v| serde_json::to_value(v).ok()),
                            Type::INT4 => row.try_get::<_, Option<i32>>(i).ok().and_then(|v| serde_json::to_value(v).ok()),
                            Type::INT8 => row.try_get::<_, Option<i64>>(i).ok().and_then(|v| serde_json::to_value(v).ok()),
                            Type::BOOL => row.try_get::<_, Option<bool>>(i).ok().and_then(|v| serde_json::to_value(v).ok()),
                            Type::TEXT | Type::VARCHAR | Type::BPCHAR => row.try_get::<_, Option<String>>(i).ok().and_then(|v| serde_json::to_value(v).ok()),
                            Type::JSON | Type::JSONB => row.try_get::<_, Option<Value>>(i).ok().and_then(|v| serde_json::to_value(v).ok()),
                            _ => None,
                        }.ok_or(ReadOutcome::Failed)?;
                        object.insert(column.name().to_owned(), value);
                    }
                    let value = Value::Object(object);
                    let safe = job.result_policy.inspect(&value, &t.columns, &t.aliases).map_err(|_| ReadOutcome::Failed)?;
                    let row_bytes = serde_json::to_vec(&safe).map_err(|_| ReadOutcome::Failed)?.len();
                    if row_bytes > MAX_CELL_BYTES * t.columns.len() || total_bytes + row_bytes + 1 > MAX_RESULT_BYTES || total_rows >= t.limit as usize { return Err(ReadOutcome::Failed); }
                    if !rows.is_empty() && batch_bytes + row_bytes + 1 > MAX_BATCH_BYTES {
                        tokio::select! {
                            sent = batches.send(std::mem::take(&mut rows)) => sent.map_err(|_| ReadOutcome::Failed)?,
                            changed = cancel.changed() => {
                                if changed.is_ok() && *cancel.borrow() { let _ = crate::pg_cancel(&token, job.ssl_mode.as_deref()).await; }
                                return Err(ReadOutcome::Failed);
                            }
                            _ = tokio::time::sleep_until(cutoff) => {
                                let _ = crate::pg_cancel(&token, job.ssl_mode.as_deref()).await;
                                return Err(ReadOutcome::Failed);
                            }
                        }
                        batch_bytes = 2;
                    }
                    if row_bytes + 2 > MAX_BATCH_BYTES { return Err(ReadOutcome::Failed); }
                    total_rows += 1;
                    total_bytes += row_bytes + 1;
                    batch_bytes += row_bytes + 1;
                    rows.push(safe);
                }
                Some(Err(error)) if cancel_sent && error.code() == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED) => {
                    client.batch_execute("ROLLBACK").await.map_err(|_| ReadOutcome::Failed)?;
                    client.simple_query("SELECT 1").await.map_err(|_| ReadOutcome::Failed)?;
                    return Err(ReadOutcome::CancelledConfirmed);
                }
                Some(Err(_)) => return Err(ReadOutcome::Failed),
                None => break,
            },
            _ = tokio::time::sleep_until(cutoff) => {
                let _ = crate::pg_cancel(&token, job.ssl_mode.as_deref()).await;
                return Err(ReadOutcome::Failed);
            }
        }
    }
    client
        .batch_execute("ROLLBACK")
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    if !rows.is_empty() {
        tokio::select! {
            sent = batches.send(rows) => sent.map_err(|_| ReadOutcome::Failed)?,
            changed = cancel.changed() => {
                let _ = changed;
                return Err(ReadOutcome::Failed);
            }
            _ = tokio::time::sleep_until(cutoff) => return Err(ReadOutcome::Failed),
        }
    }
    Ok(total_rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structured_plan_quotes_identifiers_and_binds_values() {
        let mut template = Template {
            table: "orders".into(),
            columns: vec!["id".into(), "status".into()],
            aliases: BTreeMap::new(),
            parameters: vec![Filter {
                name: "customer_id".into(),
                column: "customer_id".into(),
                kind: "integer".into(),
            }],
            limit: 10,
            transform_version: TRANSFORM_VERSION,
            transform: Transform::Rows,
        };
        let (sql, values) = plan(&template, &serde_json::json!({"customer_id":7})).unwrap();
        assert_eq!(
            sql,
            "SELECT \"id\",\"status\" FROM \"orders\" WHERE \"customer_id\" = $1 LIMIT 10"
        );
        assert_eq!(values.len(), 1);
        template.table = "orders; DROP TABLE orders".into();
        assert!(plan(&template, &serde_json::json!({"customer_id":7})).is_err());
    }

    #[test]
    fn aggregate_plans_are_bounded_and_thresholded() {
        let mut template = Template {
            table: "heimdall_status_totals".into(),
            columns: vec!["status".into(), "count".into()],
            aliases: BTreeMap::new(),
            parameters: vec![],
            limit: 10,
            transform_version: TRANSFORM_VERSION,
            transform: Transform::GroupCount {
                by: "status".into(),
                min_group_size: 2,
            },
        };
        let (sql, _) = plan(&template, &serde_json::json!({})).unwrap();
        assert_eq!(sql,"SELECT \"status\",COUNT(*)::bigint AS \"count\" FROM \"heimdall_status_totals\" GROUP BY \"status\" HAVING COUNT(*) >= 2 ORDER BY \"status\" LIMIT 10");
        template.columns = vec!["count".into()];
        template.limit = 1;
        template.transform = Transform::Count { min_count: 2 };
        let (sql, _) = plan(&template, &serde_json::json!({})).unwrap();
        assert_eq!(sql,"SELECT CASE WHEN COUNT(*) >= 2 THEN COUNT(*)::bigint ELSE NULL END AS \"count\" FROM \"heimdall_status_totals\" LIMIT 1");
        template.transform = Transform::Count { min_count: 1 };
        assert!(plan(&template, &serde_json::json!({})).is_err());
    }
}

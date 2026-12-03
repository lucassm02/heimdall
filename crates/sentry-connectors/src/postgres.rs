use futures_util::StreamExt;
use sentry_domain::ReadOutcome;
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::{
    sync::watch,
    time::{timeout, Duration},
};
use tokio_postgres::{
    types::{ToSql, Type},
    NoTls,
};
use zeroize::Zeroizing;

#[derive(Deserialize)]
struct Template {
    table: String,
    columns: Vec<String>,
    parameters: Vec<Filter>,
    limit: u32,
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
    pub deadline_epoch: i64,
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
    if !identifier(&t.table)
        || t.columns.is_empty()
        || t.columns.len() > 20
        || t.columns.iter().any(|c| !identifier(c))
        || t.columns
            .iter()
            .enumerate()
            .any(|(i, c)| t.columns[..i].contains(c))
        || !(1..=1000).contains(&t.limit)
        || t.parameters.len() > 16
        || input
            .as_object()
            .is_none_or(|m| m.len() != t.parameters.len())
    {
        return Err(ReadOutcome::Failed);
    }
    let mut sql = format!(
        "SELECT {} FROM \"{}\"",
        t.columns
            .iter()
            .map(|c| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join(","),
        t.table
    );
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
    sql.push_str(&format!(" LIMIT {}", t.limit));
    Ok((sql, values))
}

pub async fn execute(
    job: ReadJob,
    mut cancel: watch::Receiver<bool>,
) -> Result<Vec<Value>, ReadOutcome> {
    if !matches!(job.host.as_str(), "localhost" | "127.0.0.1" | "::1") {
        return Err(ReadOutcome::Failed);
    }
    let t: Template = serde_json::from_value(job.template).map_err(|_| ReadOutcome::Failed)?;
    let (sql, values) = plan(&t, &job.parameters)?;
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
        .application_name("sentry_worker")
        .connect_timeout(Duration::from_secs(5));
    let (client, connection) = timeout(Duration::from_secs(8), config.connect(NoTls))
        .await
        .map_err(|_| ReadOutcome::Failed)?
        .map_err(|_| ReadOutcome::Failed)?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .batch_execute("BEGIN READ ONLY")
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
    let refs = values.iter().map(|v| v.as_ref() as &(dyn ToSql + Sync));
    let query = client.query_raw(&sql, refs);
    tokio::pin!(query);
    let mut cancel_sent = false;
    let stream = tokio::select! {
        result = &mut query => result.map_err(|_| ReadOutcome::Failed)?,
        changed = cancel.changed() => {
            if changed.is_err() || !*cancel.borrow() { return Err(ReadOutcome::Failed); }
            token.cancel_query(NoTls).await.map_err(|_| ReadOutcome::Failed)?;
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
            let _ = token.cancel_query(NoTls).await;
            let _ = timeout(Duration::from_secs(5), &mut query).await;
            return Err(ReadOutcome::Failed);
        }
    };
    tokio::pin!(stream);
    let mut rows = Vec::new();
    let mut bytes = 2usize;
    loop {
        tokio::select! {
            _ = cancel.changed(), if !cancel_sent => {
                if *cancel.borrow() {
                    token.cancel_query(NoTls).await.map_err(|_| ReadOutcome::Failed)?;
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
                            _ => None,
                        }.ok_or(ReadOutcome::Failed)?;
                        object.insert(column.name().to_owned(), value);
                    }
                    let value = Value::Object(object);
                    bytes += serde_json::to_vec(&value).map_err(|_| ReadOutcome::Failed)?.len() + usize::from(!rows.is_empty());
                    if bytes > 1_048_576 || rows.len() >= t.limit as usize { return Err(ReadOutcome::Failed); }
                    rows.push(value);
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
                let _ = token.cancel_query(NoTls).await;
                return Err(ReadOutcome::Failed);
            }
        }
    }
    client
        .batch_execute("ROLLBACK")
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structured_plan_quotes_identifiers_and_binds_values() {
        let mut template = Template {
            table: "orders".into(),
            columns: vec!["id".into(), "status".into()],
            parameters: vec![Filter {
                name: "customer_id".into(),
                column: "customer_id".into(),
                kind: "integer".into(),
            }],
            limit: 10,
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
}

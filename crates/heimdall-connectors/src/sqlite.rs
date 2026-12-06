//! Read-only SQLite files outside Heimdall's private data directory.
use heimdall_domain::{
    inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES},
    ReadOutcome,
};
use rusqlite::{
    hooks::{AuthAction, Authorization},
    params_from_iter,
    types::ValueRef,
    Connection, OpenFlags,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, watch};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqliteEndpoint {
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqliteField {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqliteFilter {
    pub name: String,
    pub column: String,
    pub kind: String,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqliteTemplate {
    pub table: String,
    pub columns: Vec<SqliteField>,
    pub parameters: Vec<SqliteFilter>,
    pub limit: u32,
    pub timeout_ms: u64,
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.as_bytes()[0].is_ascii_alphabetic()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn kind(value: &str) -> bool {
    matches!(value, "integer" | "real" | "text" | "boolean")
}

impl SqliteTemplate {
    pub fn valid(&self) -> bool {
        identifier(&self.table)
            && !self.table.to_ascii_lowercase().starts_with("sqlite_")
            && !self.columns.is_empty()
            && self.columns.len() <= 20
            && self
                .columns
                .iter()
                .all(|field| identifier(&field.name) && kind(&field.kind))
            && self
                .columns
                .iter()
                .map(|field| &field.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.columns.len()
            && self.parameters.len() <= 16
            && self.parameters.iter().all(|filter| {
                identifier(&filter.name)
                    && identifier(&filter.column)
                    && kind(&filter.kind)
                    && filter
                        .max_length
                        .is_none_or(|length| (1..=4096).contains(&length))
            })
            && self
                .parameters
                .iter()
                .map(|filter| &filter.name)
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
                    "real" => value.as_f64().is_some_and(f64::is_finite),
                    "boolean" => value.is_boolean(),
                    "text" => value
                        .as_str()
                        .is_some_and(|text| text.len() <= filter.max_length.unwrap_or(4096)),
                    _ => false,
                }
            })
    }

    pub fn column_names(&self) -> Vec<String> {
        self.columns
            .iter()
            .map(|field| field.name.clone())
            .collect()
    }
}

pub fn validate_path(
    endpoint: &SqliteEndpoint,
    allowed_root: &Path,
    protected_db: &Path,
) -> Result<PathBuf, ReadOutcome> {
    let root = fs::canonicalize(allowed_root).map_err(|_| ReadOutcome::Failed)?;
    let protected = fs::canonicalize(protected_db).map_err(|_| ReadOutcome::Failed)?;
    let protected_dir = protected.parent().ok_or(ReadOutcome::Failed)?;
    let target = fs::canonicalize(&endpoint.path).map_err(|_| ReadOutcome::Failed)?;
    if !root.is_dir()
        || root.starts_with(protected_dir)
        || protected_dir.starts_with(&root)
        || !target.starts_with(&root)
        || target == root
        || target.starts_with(protected_dir)
        || !target.is_file()
    {
        return Err(ReadOutcome::Failed);
    }
    let name = target
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or(ReadOutcome::Failed)?;
    if name == "heimdall.db"
        || name.starts_with("heimdall.db-")
        || name == "sentry.db"
        || name.starts_with("sentry.db-")
        || name.ends_with("-wal")
        || name.ends_with("-shm")
        || name.ends_with("-journal")
    {
        return Err(ReadOutcome::Failed);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let target_meta = fs::metadata(&target).map_err(|_| ReadOutcome::Failed)?;
        let protected_meta = fs::metadata(&protected).map_err(|_| ReadOutcome::Failed)?;
        if target_meta.dev() == protected_meta.dev() && target_meta.ino() == protected_meta.ino() {
            return Err(ReadOutcome::Failed);
        }
    }
    let db = Connection::open_with_flags(
        &target,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|_| ReadOutcome::Failed)?;
    if internal_marker_count(&db)? >= 2 {
        return Err(ReadOutcome::Failed);
    }
    Ok(target)
}

fn internal_marker_count(db: &Connection) -> Result<i64, ReadOutcome> {
    db.query_row("SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('identities','secret_refs','audit_events','schema_migrations')", [], |row| row.get(0)).map_err(|_| ReadOutcome::Failed)
}

fn secure_connection(path: &Path, template: &SqliteTemplate) -> Result<Connection, ReadOutcome> {
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|_| ReadOutcome::Failed)?;
    if internal_marker_count(&db)? >= 2 {
        return Err(ReadOutcome::Failed);
    }
    db.pragma_update(None, "query_only", true)
        .map_err(|_| ReadOutcome::Failed)?;
    db.busy_timeout(Duration::from_millis(100))
        .map_err(|_| ReadOutcome::Failed)?;
    let table = template.table.clone();
    let columns: BTreeSet<String> = template
        .columns
        .iter()
        .map(|field| field.name.clone())
        .chain(
            template
                .parameters
                .iter()
                .map(|filter| filter.column.clone()),
        )
        .collect();
    db.authorizer(Some(
        move |context: rusqlite::hooks::AuthContext<'_>| match context.action {
            AuthAction::Select => Authorization::Allow,
            AuthAction::Read {
                table_name,
                column_name,
            } if context.database_name == Some("main")
                && table_name == table
                && columns.contains(column_name) =>
            {
                Authorization::Allow
            }
            AuthAction::Function { function_name }
                if function_name.eq_ignore_ascii_case("length") =>
            {
                Authorization::Allow
            }
            _ => Authorization::Deny,
        },
    ));
    Ok(db)
}

fn plan(template: &SqliteTemplate) -> Option<String> {
    if !template.valid() {
        return None;
    }
    let mut projected = Vec::new();
    for (index, field) in template.columns.iter().enumerate() {
        if field.kind == "text" {
            projected.push(format!("CASE WHEN length(CAST(\"{}\" AS BLOB)) <= {MAX_CELL_BYTES} THEN \"{}\" ELSE NULL END AS \"{}\"", field.name, field.name, field.name));
            projected.push(format!("CASE WHEN length(CAST(\"{}\" AS BLOB)) > {MAX_CELL_BYTES} THEN 1 ELSE 0 END AS \"_heimdall_oversize_{index}\"", field.name));
        } else {
            projected.push(format!("\"{}\"", field.name));
        }
    }
    let mut sql = format!(
        "SELECT {} FROM main.\"{}\"",
        projected.join(","),
        template.table
    );
    for (index, filter) in template.parameters.iter().enumerate() {
        sql.push_str(if index == 0 { " WHERE " } else { " AND " });
        sql.push_str(&format!("\"{}\"=?{}", filter.column, index + 1));
    }
    sql.push_str(&format!(" LIMIT {}", template.limit));
    Some(sql)
}

pub struct SqliteJob {
    pub endpoint: SqliteEndpoint,
    pub allowed_root: PathBuf,
    pub protected_db: PathBuf,
    pub template: SqliteTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn execute(
    job: SqliteJob,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.template.valid() || !job.template.accepts(&job.parameters) || !job.result_policy.valid()
    {
        return Err(ReadOutcome::Failed);
    }
    let path = validate_path(&job.endpoint, &job.allowed_root, &job.protected_db)?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if job.deadline_epoch <= now {
        return Err(ReadOutcome::Failed);
    }
    let cutoff = Instant::now()
        + Duration::from_millis(job.template.timeout_ms)
            .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let cancelled = Arc::new(AtomicBool::new(*cancel.borrow()));
    let signal = cancelled.clone();
    let watcher = tokio::spawn(async move {
        while cancel.changed().await.is_ok() {
            if *cancel.borrow() {
                signal.store(true, Ordering::SeqCst);
                break;
            }
        }
    });
    let result = tokio::task::spawn_blocking(move || {
        execute_blocking(job, path, cutoff, cancelled, batches)
    })
    .await
    .map_err(|_| ReadOutcome::Failed)?;
    watcher.abort();
    result
}

fn execute_blocking(
    job: SqliteJob,
    path: PathBuf,
    cutoff: Instant,
    cancelled: Arc<AtomicBool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    let db = secure_connection(&path, &job.template)?;
    let signal = cancelled.clone();
    db.progress_handler(
        1000,
        Some(move || signal.load(Ordering::SeqCst) || Instant::now() >= cutoff),
    );
    let sql = plan(&job.template).ok_or(ReadOutcome::Failed)?;
    let mut statement = db.prepare(&sql).map_err(|_| ReadOutcome::Failed)?;
    let values: Vec<rusqlite::types::Value> = job
        .template
        .parameters
        .iter()
        .map(|filter| {
            let value = &job.parameters[&filter.name];
            match filter.kind.as_str() {
                "integer" => rusqlite::types::Value::Integer(value.as_i64().unwrap()),
                "real" => rusqlite::types::Value::Real(value.as_f64().unwrap()),
                "boolean" => rusqlite::types::Value::Integer(i64::from(value.as_bool().unwrap())),
                "text" => rusqlite::types::Value::Text(value.as_str().unwrap().to_owned()),
                _ => unreachable!(),
            }
        })
        .collect();
    let mut rows = statement
        .query(params_from_iter(values))
        .map_err(|_| ReadOutcome::Failed)?;
    let names = job.template.column_names();
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    let mut total_rows = 0usize;
    while let Some(row) = rows.next().map_err(|_| {
        if cancelled.load(Ordering::SeqCst) {
            ReadOutcome::CancelledConfirmed
        } else {
            ReadOutcome::Failed
        }
    })? {
        if cancelled.load(Ordering::SeqCst) {
            return Err(ReadOutcome::CancelledConfirmed);
        }
        if Instant::now() >= cutoff {
            return Err(ReadOutcome::Failed);
        }
        let mut object = Map::new();
        let mut wire_index = 0usize;
        for (index, field) in job.template.columns.iter().enumerate() {
            let raw = row.get_ref(wire_index).map_err(|_| ReadOutcome::Failed)?;
            let value = match (field.kind.as_str(), raw) {
                (_, ValueRef::Null) => Value::Null,
                ("integer", ValueRef::Integer(value)) => Value::from(value),
                ("real", ValueRef::Real(value)) => serde_json::Number::from_f64(value)
                    .map(Value::Number)
                    .ok_or(ReadOutcome::Failed)?,
                ("boolean", ValueRef::Integer(value @ 0..=1)) => Value::Bool(value == 1),
                ("text", ValueRef::Text(value)) if value.len() <= MAX_CELL_BYTES => Value::String(
                    std::str::from_utf8(value)
                        .map_err(|_| ReadOutcome::Failed)?
                        .to_owned(),
                ),
                _ => return Err(ReadOutcome::Failed),
            };
            object.insert(field.name.clone(), value);
            wire_index += 1;
            if field.kind == "text" {
                if row
                    .get::<_, i64>(wire_index)
                    .map_err(|_| ReadOutcome::Failed)?
                    != 0
                {
                    return Err(ReadOutcome::Failed);
                }
                if row
                    .as_ref()
                    .column_name(wire_index)
                    .map_err(|_| ReadOutcome::Failed)?
                    != format!("_heimdall_oversize_{index}")
                {
                    return Err(ReadOutcome::Failed);
                }
                wire_index += 1;
            }
        }
        let safe = job
            .result_policy
            .inspect(&Value::Object(object), &names, &Default::default())
            .map_err(|_| ReadOutcome::Failed)?;
        let row_bytes = serde_json::to_vec(&safe)
            .map_err(|_| ReadOutcome::Failed)?
            .len();
        if row_bytes + 2 > MAX_BATCH_BYTES
            || total_bytes + row_bytes + 1 > MAX_RESULT_BYTES
            || total_rows >= job.template.limit as usize
        {
            return Err(ReadOutcome::Failed);
        }
        if batch_bytes + row_bytes + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
            batches
                .blocking_send(std::mem::take(&mut batch))
                .map_err(|_| ReadOutcome::Failed)?;
            batch_bytes = 2;
        }
        batch_bytes += row_bytes + 1;
        total_bytes += row_bytes + 1;
        total_rows += 1;
        batch.push(safe);
    }
    if !batch.is_empty() {
        batches
            .blocking_send(batch)
            .map_err(|_| ReadOutcome::Failed)?;
    }
    Ok(total_rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expired_sqlite_cutoff_releases_no_batch_and_missing_file_fails() {
        let root = tempfile::tempdir().unwrap();
        let private = root.path().join("private");
        let external = root.path().join("external");
        fs::create_dir_all(&private).unwrap();
        fs::create_dir_all(&external).unwrap();
        let protected = private.join("heimdall.db");
        Connection::open(&protected).unwrap();
        let file = external.join("orders.db");
        let db = Connection::open(&file).unwrap();
        db.execute_batch("CREATE TABLE orders(id INTEGER); INSERT INTO orders VALUES (1)")
            .unwrap();
        drop(db);
        let template = SqliteTemplate {
            table: "orders".into(),
            columns: vec![SqliteField {
                name: "id".into(),
                kind: "integer".into(),
            }],
            parameters: vec![],
            limit: 10,
            timeout_ms: 100,
        };
        let job = SqliteJob {
            endpoint: SqliteEndpoint {
                path: file.to_string_lossy().into(),
            },
            allowed_root: external.clone(),
            protected_db: protected.clone(),
            template,
            parameters: serde_json::json!({}),
            result_policy: ResultPolicy::default(),
            deadline_epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 5,
        };
        let (sender, mut receiver) = mpsc::channel(1);
        assert_eq!(
            execute_blocking(
                job,
                file,
                Instant::now() - Duration::from_millis(1),
                Arc::new(AtomicBool::new(false)),
                sender
            ),
            Err(ReadOutcome::Failed)
        );
        assert!(receiver.try_recv().is_err());
        assert!(validate_path(
            &SqliteEndpoint {
                path: external.join("missing.db").to_string_lossy().into()
            },
            &external,
            &protected
        )
        .is_err());
    }

    #[tokio::test]
    async fn external_read_inspects_types_and_fails_on_large_or_unexpected_values() {
        let root = tempfile::tempdir().unwrap();
        let private = root.path().join("private");
        let external = root.path().join("external");
        fs::create_dir_all(&private).unwrap();
        fs::create_dir_all(&external).unwrap();
        let protected = private.join("heimdall.db");
        Connection::open(&protected).unwrap();
        let file = external.join("orders.db");
        let db = Connection::open(&file).unwrap();
        db.execute_batch("CREATE TABLE orders(id INTEGER, status TEXT, paid INTEGER, amount REAL); INSERT INTO orders VALUES (7,'open',1,12.5); CREATE TABLE wide_orders(id INTEGER, status TEXT)").unwrap();
        db.execute(
            "INSERT INTO wide_orders VALUES (1,?1)",
            ["x".repeat(100_000)],
        )
        .unwrap();
        drop(db);
        let template = SqliteTemplate {
            table: "orders".into(),
            columns: vec![
                SqliteField {
                    name: "id".into(),
                    kind: "integer".into(),
                },
                SqliteField {
                    name: "status".into(),
                    kind: "text".into(),
                },
                SqliteField {
                    name: "paid".into(),
                    kind: "boolean".into(),
                },
                SqliteField {
                    name: "amount".into(),
                    kind: "real".into(),
                },
            ],
            parameters: vec![SqliteFilter {
                name: "id".into(),
                column: "id".into(),
                kind: "integer".into(),
                max_length: None,
            }],
            limit: 10,
            timeout_ms: 1000,
        };
        let make_job = |template: SqliteTemplate| SqliteJob {
            endpoint: SqliteEndpoint {
                path: file.to_string_lossy().into(),
            },
            allowed_root: external.clone(),
            protected_db: protected.clone(),
            template,
            parameters: serde_json::json!({"id":7}),
            result_policy: ResultPolicy::default(),
            deadline_epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                + 5,
        };
        let (_sender, cancel) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(2);
        assert_eq!(
            execute(make_job(template.clone()), cancel, batch_tx).await,
            Ok(1)
        );
        assert_eq!(
            batch_rx.recv().await.unwrap(),
            vec![serde_json::json!({"id":7,"status":"open","paid":true,"amount":12.5})]
        );
        let mut wrong = template.clone();
        wrong.columns[1].kind = "integer".into();
        let (_sender, cancel) = watch::channel(false);
        let (batch_tx, _batch_rx) = mpsc::channel(1);
        assert_eq!(
            execute(make_job(wrong), cancel, batch_tx).await,
            Err(ReadOutcome::Failed)
        );
        let wide = SqliteTemplate {
            table: "wide_orders".into(),
            columns: vec![SqliteField {
                name: "status".into(),
                kind: "text".into(),
            }],
            parameters: vec![],
            limit: 1,
            timeout_ms: 1000,
        };
        let (_sender, cancel) = watch::channel(false);
        let (batch_tx, _batch_rx) = mpsc::channel(1);
        let mut job = make_job(wide);
        job.parameters = serde_json::json!({});
        assert_eq!(
            execute(job, cancel, batch_tx).await,
            Err(ReadOutcome::Failed)
        );
    }
    #[cfg(unix)]
    #[test]
    fn refuses_internal_database_symlink_hardlink_copy_sidecars_and_attach() {
        let root = tempfile::tempdir().unwrap();
        let protected_dir = root.path().join("private");
        let external = root.path().join("external");
        fs::create_dir_all(&protected_dir).unwrap();
        fs::create_dir_all(&external).unwrap();
        let internal = protected_dir.join("heimdall.db");
        let db = Connection::open(&internal).unwrap();
        db.execute_batch("CREATE TABLE identities(id TEXT); CREATE TABLE secret_refs(id TEXT)")
            .unwrap();
        drop(db);
        let template = SqliteTemplate {
            table: "orders".into(),
            columns: vec![SqliteField {
                name: "id".into(),
                kind: "integer".into(),
            }],
            parameters: vec![],
            limit: 10,
            timeout_ms: 1000,
        };
        let target = external.join("orders.db");
        let db = Connection::open(&target).unwrap();
        db.execute_batch("CREATE TABLE orders(id INTEGER); INSERT INTO orders VALUES (1)")
            .unwrap();
        drop(db);
        let endpoint = SqliteEndpoint {
            path: target.to_string_lossy().into(),
        };
        assert!(validate_path(&endpoint, &external, &internal).is_ok());
        let db = secure_connection(&target, &template).unwrap();
        assert!(db
            .execute(
                "ATTACH DATABASE ?1 AS second",
                [internal.to_string_lossy().as_ref()]
            )
            .is_err());
        let link = external.join("linked.db");
        std::os::unix::fs::symlink(&internal, &link).unwrap();
        assert!(validate_path(
            &SqliteEndpoint {
                path: link.to_string_lossy().into()
            },
            &external,
            &internal
        )
        .is_err());
        let hardlink = external.join("hardlink.db");
        fs::hard_link(&internal, &hardlink).unwrap();
        assert!(validate_path(
            &SqliteEndpoint {
                path: hardlink.to_string_lossy().into()
            },
            &external,
            &internal
        )
        .is_err());
        let copy = external.join("copy.db");
        fs::copy(&internal, &copy).unwrap();
        assert!(validate_path(
            &SqliteEndpoint {
                path: copy.to_string_lossy().into()
            },
            &external,
            &internal
        )
        .is_err());
        assert!(secure_connection(&copy, &template).is_err());
        let sidecar = external.join("orders.db-wal");
        fs::write(&sidecar, b"not a database").unwrap();
        assert!(validate_path(
            &SqliteEndpoint {
                path: sidecar.to_string_lossy().into()
            },
            &external,
            &internal
        )
        .is_err());
    }
}

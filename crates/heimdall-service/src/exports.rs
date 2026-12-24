//! Result files for agents. A large result goes to a private file the agent queries with its
//! own tools instead of paging it through the conversation. Off until the operator turns it
//! on, and every file goes away: when the agent says it is done, or after the hours chosen.
use crate::{
    api::{administrator, run, ApiError},
    operations::{audit, AuditMeta},
    paging::{schema, SchemaField},
    store::{Principal, Store, StoreError},
    AppState,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::get,
    Json, Router,
};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

const SETTINGS_FILE: &str = "exports.json";
const FOLDER: &str = "exports";
/// Files one agent may hold at a time.
const MAX_LIVE: i64 = 50;
/// Rows shown with the path, so the agent knows what the file looks like.
const SAMPLE_ROWS: usize = 3;
const SAMPLE_TEXT: usize = 200;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    enabled: bool,
    /// How long a file lives when the agent never says it is done.
    hours: u32,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            enabled: false,
            hours: 4,
        }
    }
}

#[derive(Serialize)]
struct Status {
    #[serde(flatten)]
    settings: Settings,
    folder: String,
    files: i64,
    bytes: i64,
}

#[derive(Clone, Copy, PartialEq)]
pub enum Format {
    Jsonl,
    Csv,
}

impl Format {
    pub fn parse(name: Option<&str>) -> Option<Self> {
        match name {
            None | Some("jsonl") => Some(Self::Jsonl),
            Some("csv") => Some(Self::Csv),
            _ => None,
        }
    }

    fn extension(self) -> &'static str {
        match self {
            Self::Jsonl => "jsonl",
            Self::Csv => "csv",
        }
    }
}

#[derive(Serialize)]
pub struct Export {
    export_id: String,
    path: String,
    /// The same file seen from WSL, when Heimdall runs on Windows.
    #[serde(skip_serializing_if = "Option::is_none")]
    wsl_path: Option<String>,
    format: &'static str,
    rows: i64,
    bytes: u64,
    columns: Vec<SchemaField>,
    sample: Vec<Value>,
    expires_at: String,
    next: &'static str,
}

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}

fn epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub fn routes() -> Router<AppState> {
    Router::new().route(
        "/v1/control/exports",
        get(status).post(change).delete(remove_all),
    )
}

async fn status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Status>, ApiError> {
    administrator(&state, &headers).await?;
    Ok(Json(run(state.store, Store::export_status).await?))
}

async fn change(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(settings): Json<Settings>,
) -> Result<Json<Status>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    if !(1..=720).contains(&settings.hours) {
        return Err(ApiError::invalid());
    }
    let status = run(state.store, move |store| {
        let wire = serde_json::to_vec(&settings).map_err(internal)?;
        fs::write(store.data_dir().join(SETTINGS_FILE), wire).map_err(internal)?;
        if !settings.enabled {
            store.remove_exports("disabled", &actor.id)?;
        }
        store.export_status()
    })
    .await?;
    tracing::info!(
        enabled = settings.enabled,
        hours = settings.hours,
        "result files setting changed"
    );
    Ok(Json(status))
}

async fn remove_all(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let actor = administrator(&state, &headers).await?;
    run(state.store, move |store| {
        store.remove_exports("operator", &actor.id)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Removes what is due, at start and every minute. A file that expired while Heimdall was
/// closed goes on the next start.
pub fn start(store: Arc<Store>) {
    tokio::spawn(async move {
        loop {
            let store = store.clone();
            match tokio::task::spawn_blocking(move || store.expire_exports()).await {
                Ok(Ok(())) => {}
                _ => tracing::warn!("could not remove expired result files; trying again"),
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });
}

fn wsl_path(path: &str) -> Option<String> {
    let (drive, rest) = path.split_once(":\\")?;
    let drive = drive
        .chars()
        .last()
        .filter(char::is_ascii_alphabetic)?
        .to_ascii_lowercase();
    Some(format!("/mnt/{drive}/{}", rest.replace('\\', "/")))
}

fn csv_cell(value: Option<&Value>) -> String {
    let text = match value {
        None | Some(Value::Null) => return String::new(),
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
    };
    // An empty text keeps its quotes, so it differs from a null.
    if text.is_empty() || text.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text
    }
}

fn shorten(value: Value) -> Value {
    match value {
        Value::String(text) if text.chars().count() > SAMPLE_TEXT => Value::String(format!(
            "{}…",
            text.chars().take(SAMPLE_TEXT).collect::<String>()
        )),
        Value::Array(_) | Value::Object(_) if value.to_string().len() > SAMPLE_TEXT => {
            json!("(long value)")
        }
        other => other,
    }
}

fn write_rows(
    rows: &[Value],
    columns: &[SchemaField],
    format: Format,
) -> Result<Vec<u8>, StoreError> {
    let mut out = Vec::new();
    if format == Format::Csv {
        let line = |cells: Vec<String>| format!("{}\r\n", cells.join(","));
        let header = columns
            .iter()
            .map(|column| csv_cell(Some(&json!(column.name))))
            .collect();
        out.extend(line(header).into_bytes());
        for row in rows {
            let cells = columns
                .iter()
                .map(|column| csv_cell(row.get(&column.name)))
                .collect();
            out.extend(line(cells).into_bytes());
        }
        return Ok(out);
    }
    for row in rows {
        serde_json::to_writer(&mut out, row).map_err(internal)?;
        out.push(b'\n');
    }
    Ok(out)
}

/// `true` once the file is gone, including when it already was.
fn delete(path: &Path) -> bool {
    match fs::remove_file(path) {
        Ok(()) => true,
        Err(error) => error.kind() == io::ErrorKind::NotFound,
    }
}

impl Store {
    fn data_dir(&self) -> PathBuf {
        self.db
            .path()
            .parent()
            .unwrap_or(Path::new("."))
            .to_path_buf()
    }

    fn exports_folder(&self) -> PathBuf {
        self.data_dir().join(FOLDER)
    }

    pub fn export_settings(&self) -> Settings {
        fs::read(self.data_dir().join(SETTINGS_FILE))
            .ok()
            .and_then(|wire| serde_json::from_slice(&wire).ok())
            .unwrap_or_default()
    }

    pub fn exports_enabled(&self) -> bool {
        self.export_settings().enabled
    }

    fn export_status(&self) -> Result<Status, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let (files, bytes) = db
            .query_row(
                "SELECT count(*),COALESCE(sum(byte_count),0) FROM result_exports WHERE removed_at IS NULL",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(internal)?;
        Ok(Status {
            settings: self.export_settings(),
            folder: self.exports_folder().to_string_lossy().into_owned(),
            files,
            bytes,
        })
    }

    /// Writes a completed result to a private file for the agent that asked for it.
    pub fn export_result(
        &self,
        actor: &Principal,
        request_id: &str,
        format: Format,
    ) -> Result<Export, StoreError> {
        let settings = self.export_settings();
        if !settings.enabled {
            return Err(StoreError::Forbidden);
        }
        let request = self.result_access(actor, request_id)?;
        let info = self.result_stream_info(actor, request_id)?;
        let mut rows = Vec::new();
        for sequence in 1..=info.batch_count {
            rows.extend(self.result_batch(actor, request_id, sequence)?.rows);
        }
        let columns = schema(&rows);
        let wire = write_rows(&rows, &columns, format)?;
        let db = self.db.connect().map_err(internal)?;
        let live: i64 = db
            .query_row(
                "SELECT count(*) FROM result_exports WHERE agent_id=?1 AND removed_at IS NULL",
                [&actor.id],
                |row| row.get(0),
            )
            .map_err(internal)?;
        if live >= MAX_LIVE {
            return Err(StoreError::QueueBudgetExceeded);
        }
        let folder = self.exports_folder();
        crate::db::secure_directory(&folder).map_err(internal)?;
        let id = Uuid::new_v4().to_string();
        let file_name = format!("{id}.{}", format.extension());
        let path = folder.join(&file_name);
        let expires = epoch() + i64::from(settings.hours) * 3600;
        // The row comes first: a crash between the two leaves nothing without an expiry.
        db.execute(
            "INSERT INTO result_exports(id,request_id,connection_id,agent_id,file_name,row_count,byte_count,expires_epoch) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![id, request_id, request.connection_id, actor.id, file_name, rows.len() as i64, wire.len() as i64, expires],
        )
        .map_err(internal)?;
        if crate::vault::write_private(&path, &wire).is_err() {
            let _ = db.execute("DELETE FROM result_exports WHERE id=?1", [&id]);
            return Err(StoreError::Unavailable);
        }
        audit(
            &db,
            &request.connection_id,
            &actor.id,
            "result_exported",
            AuditMeta {
                correlation_id: &request.correlation_id,
                details: Some(&json!({ "export_id": id, "rows": rows.len(), "bytes": wire.len() })),
                ..AuditMeta::new("written")
            },
        )?;
        let expires_at = db
            .query_row(
                "SELECT strftime('%Y-%m-%dT%H:%M:%SZ',?1,'unixepoch')",
                [expires],
                |row| row.get(0),
            )
            .map_err(internal)?;
        let path = path.to_string_lossy().into_owned();
        Ok(Export {
            export_id: id,
            wsl_path: if cfg!(windows) { wsl_path(&path) } else { None },
            path,
            format: format.extension(),
            rows: rows.len() as i64,
            bytes: wire.len() as u64,
            columns,
            sample: rows
                .into_iter()
                .take(SAMPLE_ROWS)
                .map(|row| match row {
                    Value::Object(map) => Value::Object(
                        map.into_iter()
                            .map(|(name, value)| (name, shorten(value)))
                            .collect(),
                    ),
                    other => shorten(other),
                })
                .collect(),
            expires_at,
            next: "Query the file with your own tools (jq, DuckDB, pandas, grep) instead of printing it whole. As soon as you no longer need it, call heimdall_release_export with export_id; otherwise Heimdall deletes it at expires_at. Do not copy it elsewhere unless the user asks.",
        })
    }

    /// The agent is done with its file.
    pub fn release_export(&self, actor: &Principal, id: &str) -> Result<(), StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let owned: Option<bool> = db
            .query_row(
                "SELECT removed_at IS NULL FROM result_exports WHERE id=?1 AND agent_id=?2",
                params![id, actor.id],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?;
        match owned {
            None => Err(StoreError::NotFound),
            Some(false) => Ok(()),
            Some(true) => self.remove_where(&db, "id=?1", [id], "agent_done", &actor.id),
        }
    }

    fn remove_exports(&self, reason: &str, actor_id: &str) -> Result<(), StoreError> {
        let db = self.db.connect().map_err(internal)?;
        self.remove_where(&db, "1=1", [], reason, actor_id)
    }

    /// Deletes the files first and only then marks them: a file still open on Windows stays
    /// listed and is tried again a minute later.
    fn remove_where(
        &self,
        db: &rusqlite::Connection,
        condition: &str,
        values: impl rusqlite::Params,
        reason: &str,
        actor_id: &str,
    ) -> Result<(), StoreError> {
        let mut statement = db
            .prepare(&format!("SELECT id,file_name,connection_id,agent_id FROM result_exports WHERE removed_at IS NULL AND {condition}"))
            .map_err(internal)?;
        let due = statement
            .query_map(values, |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?;
        let mut kept = false;
        for (id, file_name, connection_id, agent_id) in due {
            if !delete(&self.exports_folder().join(file_name)) {
                kept = true;
                continue;
            }
            db.execute(
                "UPDATE result_exports SET removed_at=CURRENT_TIMESTAMP,removed_reason=?2 WHERE id=?1",
                params![id, reason],
            )
            .map_err(internal)?;
            audit(
                db,
                &connection_id,
                if actor_id.is_empty() {
                    &agent_id
                } else {
                    actor_id
                },
                "result_file_removed",
                AuditMeta {
                    details: Some(&json!({ "export_id": id })),
                    ..AuditMeta::new(reason)
                },
            )?;
        }
        if kept {
            return Err(StoreError::StorageBusy);
        }
        Ok(())
    }

    fn expire_exports(&self) -> Result<(), StoreError> {
        let db = self.db.connect().map_err(internal)?;
        self.remove_where(
            &db,
            "(expires_epoch<=?1 OR connection_id IN (SELECT id FROM connections WHERE revoked_at IS NOT NULL))",
            [epoch()],
            "expired",
            "",
        )?;
        // Files nothing in the database answers for (after "erase everything" or a restore).
        let Ok(entries) = fs::read_dir(self.exports_folder()) else {
            return Ok(());
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let ours = name
                .strip_suffix(".jsonl")
                .or_else(|| name.strip_suffix(".csv"))
                .is_some_and(|id| Uuid::parse_str(id).is_ok());
            if !ours {
                continue;
            }
            let live: i64 = db
                .query_row(
                    "SELECT count(*) FROM result_exports WHERE file_name=?1 AND removed_at IS NULL",
                    [&name],
                    |row| row.get(0),
                )
                .map_err(internal)?;
            if live == 0 {
                delete(&entry.path());
            }
        }
        Ok(())
    }

    /// "Erase everything" takes the files along, with nothing left to answer for them.
    pub(crate) fn erase_exports(&self) {
        let _ = fs::remove_file(self.data_dir().join(SETTINGS_FILE));
        let _ = self.expire_exports();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_keep_every_value_readable() {
        let rows = [
            json!({"id": 1, "name": "Ana, \"A\"", "tags": ["x"]}),
            json!({"id": 2, "name": null, "extra": ""}),
        ];
        let columns = schema(&rows);
        let csv = String::from_utf8(write_rows(&rows, &columns, Format::Csv).unwrap()).unwrap();
        assert_eq!(
            csv,
            "id,name,tags,extra\r\n1,\"Ana, \"\"A\"\"\",\"[\"\"x\"\"]\",\r\n2,,,\"\"\r\n"
        );
        let jsonl = String::from_utf8(write_rows(&rows, &columns, Format::Jsonl).unwrap()).unwrap();
        let back: Vec<Value> = jsonl
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(back, rows);
        assert_eq!(
            wsl_path(r"C:\Users\ana\Heimdall\exports\a.jsonl").as_deref(),
            Some("/mnt/c/Users/ana/Heimdall/exports/a.jsonl")
        );
        assert_eq!(wsl_path("/home/ana/x"), None);
    }
}

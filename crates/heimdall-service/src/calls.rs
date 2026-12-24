//! The calls of an API connection: read from its documentation, each with its own permission,
//! valid for every agent that may use the connection.
use crate::{
    api::{administrator, principal, run, ApiError},
    operations::{audit, require_scope, AuditMeta},
    patterns::Slot,
    store::{Principal, Store, StoreError},
    worker::WorkerProcess,
    AppState,
};
use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use heimdall_connectors::api::{
    catalog::{self, Call, Place},
    grpc_docs,
    import::{Imported, Source},
};
use heimdall_domain::Role;
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use zeroize::Zeroizing;

/// `requests.source` of a command that came from a call.
pub(crate) const CALL: &str = "call";

pub type Limits = BTreeMap<String, Slot>;

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}

pub fn has_calls(kind: &str) -> bool {
    matches!(kind, "http" | "graphql" | "soap" | "grpc")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Ask,
    Allow,
    Block,
}

impl Mode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Ask => "ask",
            Self::Allow => "allow",
            Self::Block => "block",
        }
    }

    fn parse(text: &str) -> Self {
        match text {
            "allow" => Self::Allow,
            "block" => Self::Block,
            _ => Self::Ask,
        }
    }
}

#[derive(Serialize)]
pub struct CallView {
    #[serde(flatten)]
    pub call: Call,
    pub mode: Mode,
    pub limits: Limits,
    pub uses: i64,
    pub last_used_at: Option<String>,
}

#[derive(Serialize)]
pub struct CallList {
    pub calls: Vec<CallView>,
    pub calls_only: bool,
    pub source: Option<String>,
}

/// What the operator chose to keep of a documentation.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallChanges {
    #[serde(default)]
    pub calls: Vec<Call>,
    #[serde(default)]
    pub remove: Vec<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModeChange {
    pub names: Vec<String>,
    pub mode: Mode,
    #[serde(default)]
    pub limits: Limits,
}

/// A call as an agent asked for it, with the command it became.
pub(crate) struct Prepared {
    pub name: String,
    /// As stored: the permission only counts if the call is still this one.
    pub stored: String,
    pub call: Call,
    pub params: Map<String, Value>,
    pub command: Value,
}

impl Prepared {
    /// What the operator sees: the call by name, with the values the agent sent.
    pub(crate) fn shown(&self) -> Value {
        json!({"name": self.name, "title": self.call.title, "params": self.params})
    }
}

/// `body.quantity` inside the parameters. `None` when it is missing, or when another spelling of
/// the same field is there too, since some servers would read that one.
fn lookup<'a>(params: &'a Map<String, Value>, path: &str) -> Option<&'a Value> {
    // A parameter's own name may have a dot.
    if let Some(value) = params.get(path) {
        return Some(value);
    }
    let mut parts = path.split('.');
    let mut value = params.get(parts.next()?)?;
    for part in parts {
        let map = value.as_object()?;
        if map
            .keys()
            .filter(|key| key.eq_ignore_ascii_case(part))
            .count()
            != 1
        {
            return None;
        }
        value = map.get(part)?;
    }
    Some(value)
}

fn holds_variable(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.contains_key("$var") || map.values().any(holds_variable),
        Value::Array(items) => items.iter().any(holds_variable),
        _ => false,
    }
}

/// Whether an allowed call may run now, with these values.
fn within(call: &Call, params: &Map<String, Value>, limits: &Limits) -> bool {
    // A secret of the connection goes out only when somebody reads where it is going.
    if params.values().any(holds_variable) {
        return false;
    }
    let mut all = params.clone();
    for param in &call.params {
        if let (Some(value), true) = (
            &param.value,
            params.get(&param.name).is_none_or(Value::is_null),
        ) {
            all.insert(param.name.clone(), value.clone());
        }
    }
    let one = |value: &Value, slot: &Slot| {
        let text = match value {
            Value::String(text) => text.clone(),
            Value::Number(number) => number.to_string(),
            Value::Bool(flag) => flag.to_string(),
            _ => return false,
        };
        slot.accepts(&text)
    };
    // Encoded, these cannot change the address, but a server that decodes twice would think so.
    let plain_path = call
        .params
        .iter()
        .filter(|param| param.place == Place::Path)
        .filter_map(|param| all.get(&param.name))
        .all(|value| {
            value.as_str().is_none_or(|text| {
                !text.contains(['/', '\\', '%', '?', '#', ';']) && !text.contains("..")
            })
        });
    plain_path
        && limits.iter().all(|(path, slot)| match lookup(&all, path) {
            Some(Value::Array(items)) => {
                !items.is_empty() && items.iter().all(|item| one(item, slot))
            }
            Some(value) => one(value, slot),
            // Left out, the server's own default would apply, and nobody here knows it.
            None => false,
        })
}

/// The answer the catalog has for a command, if it has one.
pub(crate) fn decision(
    db: &rusqlite::Connection,
    connection_id: &str,
    kind: &str,
    command: &Value,
    prepared: Option<&Prepared>,
) -> Result<Option<(bool, &'static str)>, StoreError> {
    if !has_calls(kind) {
        return Ok(None);
    }
    if let Some(prepared) = prepared {
        let found: Option<(String, String)> = db
            .query_row(
                "SELECT mode,limits_json FROM api_calls WHERE connection_id=?1 AND name=?2 AND call_json=?3",
                params![connection_id, prepared.name, prepared.stored],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(internal)?;
        let Some((mode, limits)) = found else {
            return Ok(None);
        };
        return Ok(match Mode::parse(&mode) {
            Mode::Block => Some((false, "call_blocked")),
            Mode::Ask => None,
            Mode::Allow => {
                let limits: Limits = serde_json::from_str(&limits).map_err(internal)?;
                within(&prepared.call, &prepared.params, &limits).then_some((true, "call_allowed"))
            }
        });
    }
    let only: bool = db
        .query_row(
            "SELECT calls_only FROM connections WHERE id=?1",
            [connection_id],
            |row| row.get(0),
        )
        .map_err(internal)?;
    if only {
        return Ok(Some((false, "calls_only")));
    }
    let mut blocked = db
        .prepare("SELECT call_json FROM api_calls WHERE connection_id=?1 AND mode='block'")
        .map_err(internal)?;
    let rows = blocked
        .query_map([connection_id], |row| row.get::<_, String>(0))
        .map_err(internal)?;
    for row in rows {
        let call: Call = serde_json::from_str(&row.map_err(internal)?).map_err(internal)?;
        if catalog::covers(kind, &call, command) {
            return Ok(Some((false, "call_blocked")));
        }
    }
    Ok(None)
}

pub(crate) fn count_use(
    db: &rusqlite::Connection,
    connection_id: &str,
    name: &str,
) -> Result<(), StoreError> {
    db.execute(
        "UPDATE api_calls SET uses=uses+1,last_used_at=CURRENT_TIMESTAMP WHERE connection_id=?1 AND name=?2",
        params![connection_id, name],
    )
    .map_err(internal)?;
    Ok(())
}

pub(crate) fn set_mode(
    db: &rusqlite::Connection,
    actor_id: &str,
    connection_id: &str,
    name: &str,
    mode: Mode,
    limits: &Limits,
) -> Result<(), StoreError> {
    let changed = db
        .execute(
            "UPDATE api_calls SET mode=?3,limits_json=?4 WHERE connection_id=?1 AND name=?2",
            params![
                connection_id,
                name,
                mode.as_str(),
                serde_json::to_string(limits).map_err(internal)?
            ],
        )
        .map_err(internal)?;
    if changed == 0 {
        return Err(StoreError::NotFound);
    }
    audit(
        db,
        connection_id,
        actor_id,
        "call_permission_changed",
        AuditMeta {
            details: Some(&json!({"call": name, "limits": limits})),
            ..AuditMeta::new(mode.as_str())
        },
    )
}

/// Whether a call can be kept: a readable name, and a template of its kind.
fn valid_call(kind: &str, call: &Call) -> bool {
    let text = |key: &str| call.template[key].as_str().unwrap_or("");
    let name = |text: &str| {
        !text.is_empty()
            && text.len() <= 256
            && !text.contains(|c: char| c.is_whitespace() || "<>&\"'/=".contains(c))
    };
    fn fields(value: &Value, name: &dyn Fn(&str) -> bool, depth: usize) -> bool {
        value.is_null()
            || (depth < 20
                && value.as_array().is_some_and(|items| {
                    items.iter().all(|item| {
                        name(item["name"].as_str().unwrap_or(""))
                            && fields(&item["fields"], name, depth + 1)
                    })
                }))
    }
    let shape = match kind {
        "http" => {
            let headers = &call.template["headers"];
            text("path").starts_with('/')
                && matches!(
                    text("method"),
                    "GET" | "POST" | "PUT" | "PATCH" | "DELETE" | "HEAD" | "OPTIONS"
                )
                && (headers.is_null()
                    || headers
                        .as_object()
                        .is_some_and(|map| map.values().all(Value::is_string)))
        }
        "graphql" => !text("query").trim().is_empty() && name(text("field")),
        "grpc" => text("method").starts_with('/') && text("method").matches('/').count() == 2,
        "soap" => {
            name(text("element"))
                && matches!(text("version"), "1.1" | "1.2")
                && !text("action").contains(['"', '\r', '\n'])
                && fields(&call.template["fields"], &name, 0)
        }
        _ => false,
    };
    let mut names = HashSet::new();
    shape
        && catalog::valid_name(&call.name)
        && call.params.len() <= 300
        && call
            .params
            .iter()
            .all(|param| !param.name.is_empty() && names.insert(&param.name))
        && serde_json::to_vec(call).is_ok_and(|bytes| bytes.len() <= catalog::MAX_CALL_BYTES)
}

/// What a new version of the documentation does to the calls a connection has.
#[derive(Default, Serialize)]
struct Comparison {
    new: Vec<String>,
    changed: Vec<String>,
    same: Vec<String>,
    removed: Vec<String>,
}

fn same_request(old: &Call, new: &Call) -> bool {
    old.template == new.template && old.params == new.params
}

fn compare(old: &[CallView], new: &[Call]) -> Comparison {
    let known: HashMap<&str, &Call> = old
        .iter()
        .map(|view| (view.call.name.as_str(), &view.call))
        .collect();
    let mut out = Comparison::default();
    for call in new {
        match known.get(call.name.as_str()) {
            None => out.new.push(call.name.clone()),
            Some(old) if same_request(old, call) => out.same.push(call.name.clone()),
            Some(_) => out.changed.push(call.name.clone()),
        }
    }
    let found: HashSet<&str> = new.iter().map(|call| call.name.as_str()).collect();
    out.removed = known
        .keys()
        .filter(|name| !found.contains(**name))
        .map(|name| (*name).to_owned())
        .collect();
    out.removed.sort();
    out
}

impl Store {
    fn read_calls(
        &self,
        db: &rusqlite::Connection,
        connection_id: &str,
    ) -> Result<Vec<CallView>, StoreError> {
        let mut statement = db
            .prepare("SELECT call_json,mode,limits_json,uses,last_used_at FROM api_calls WHERE connection_id=?1 ORDER BY position,name")
            .map_err(internal)?;
        let rows = statement
            .query_map([connection_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })
            .map_err(internal)?;
        rows.map(|row| {
            let (call, mode, limits, uses, last_used_at) = row.map_err(internal)?;
            Ok(CallView {
                call: serde_json::from_str(&call).map_err(internal)?,
                mode: Mode::parse(&mode),
                limits: serde_json::from_str(&limits).map_err(internal)?,
                uses,
                last_used_at,
            })
        })
        .collect()
    }

    /// The calls of a connection the actor may use or approve.
    pub fn calls(&self, actor: &Principal, connection_id: &str) -> Result<CallList, StoreError> {
        self.connection(actor, connection_id)?;
        let db = self.db.connect().map_err(internal)?;
        let (calls_only, source) = db
            .query_row(
                "SELECT calls_only,docs_source FROM connections WHERE id=?1",
                [connection_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(internal)?;
        Ok(CallList {
            calls: self.read_calls(&db, connection_id)?,
            calls_only,
            source,
        })
    }

    /// Adds, updates and removes calls. A new one asks for approval; an allowed one that changed
    /// goes back to asking; a blocked one stays blocked.
    pub fn change_calls(
        &self,
        actor: &Principal,
        connection_id: &str,
        changes: CallChanges,
    ) -> Result<CallList, StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let kind = self.connection(actor, connection_id)?.kind;
        let mut names = HashSet::new();
        let valid = has_calls(kind)
            && changes
                .source
                .as_ref()
                .is_none_or(|text| text.len() <= 2_000)
            && (kind == "grpc" || changes.schema.is_none())
            && changes
                .calls
                .iter()
                .all(|call| valid_call(kind, call) && names.insert(&call.name));
        if !valid {
            return Err(StoreError::Invalid);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let old: HashMap<String, CallView> = self
            .read_calls(&tx, connection_id)?
            .into_iter()
            .map(|view| (view.call.name.clone(), view))
            .collect();
        for name in &changes.remove {
            tx.execute(
                "DELETE FROM api_calls WHERE connection_id=?1 AND name=?2",
                params![connection_id, name],
            )
            .map_err(internal)?;
        }
        for (position, call) in changes.calls.iter().enumerate() {
            let keeps = old
                .get(&call.name)
                .is_some_and(|view| view.mode == Mode::Block || same_request(&view.call, call));
            tx.execute(
                "INSERT INTO api_calls(connection_id,name,call_json,position) VALUES (?1,?2,?3,?4) ON CONFLICT(connection_id,name) DO UPDATE SET call_json=excluded.call_json,position=excluded.position,mode=CASE WHEN ?5 THEN mode ELSE 'ask' END,limits_json=CASE WHEN ?5 THEN limits_json ELSE '{}' END",
                params![connection_id, call.name, serde_json::to_string(call).map_err(internal)?, position as i64, keeps],
            )
            .map_err(internal)?;
        }
        let total: i64 = tx
            .query_row(
                "SELECT count(*) FROM api_calls WHERE connection_id=?1",
                [connection_id],
                |row| row.get(0),
            )
            .map_err(internal)?;
        if total > catalog::MAX_CALLS as i64 {
            return Err(StoreError::TooLarge);
        }
        if let Some(new) = &changes.schema {
            let old: Option<String> = tx
                .query_row(
                    "SELECT message_schema FROM connections WHERE id=?1",
                    [connection_id],
                    |row| row.get(0),
                )
                .map_err(internal)?;
            let schema = grpc_docs::merged(old.as_deref(), new).map_err(|_| StoreError::Invalid)?;
            tx.execute(
                "UPDATE connections SET message_schema=?2 WHERE id=?1",
                params![connection_id, schema],
            )
            .map_err(internal)?;
        }
        if let Some(source) = changes.source.as_deref().filter(|text| !text.is_empty()) {
            tx.execute(
                "UPDATE connections SET docs_source=?2 WHERE id=?1",
                params![connection_id, source],
            )
            .map_err(internal)?;
        }
        audit(
            &tx,
            connection_id,
            &actor.id,
            "calls_changed",
            AuditMeta {
                details: Some(
                    &json!({"saved": changes.calls.len(), "removed": changes.remove.len()}),
                ),
                ..AuditMeta::new("saved")
            },
        )?;
        tx.commit().map_err(internal)?;
        self.calls(actor, connection_id)
    }

    /// Gives a new connection the calls of another; all of them ask for approval.
    pub fn copy_calls(
        &self,
        actor: &Principal,
        from: &str,
        to: &str,
    ) -> Result<CallList, StoreError> {
        let list = self.calls(actor, from)?;
        let schema = self
            .db
            .connect()
            .map_err(internal)?
            .query_row(
                "SELECT message_schema FROM connections WHERE id=?1",
                [from],
                |row| row.get(0),
            )
            .map_err(internal)?;
        self.change_calls(
            actor,
            to,
            CallChanges {
                calls: list.calls.into_iter().map(|view| view.call).collect(),
                remove: Vec::new(),
                source: list.source,
                schema,
            },
        )
    }

    pub fn call_modes(
        &self,
        actor: &Principal,
        connection_id: &str,
        change: &ModeChange,
    ) -> Result<CallList, StoreError> {
        if !actor.has(Role::Administer) {
            return Err(StoreError::Forbidden);
        }
        let limited = !change.limits.is_empty();
        if change.names.is_empty()
            || change.limits.len() > 20
            || (limited && (change.mode != Mode::Allow || change.names.len() != 1))
            || change
                .limits
                .iter()
                .any(|(name, slot)| slot.check(name).is_err())
        {
            return Err(StoreError::Invalid);
        }
        if limited {
            // A limit on a parameter that does not exist would make every call ask.
            let list = self.calls(actor, connection_id)?;
            let view = list
                .calls
                .iter()
                .find(|view| view.call.name == change.names[0])
                .ok_or(StoreError::NotFound)?;
            let known = |path: &String| {
                let first = path.split('.').next().unwrap_or("");
                view.call.params.iter().any(|param| param.name == *path)
                    || view.call.params.iter().any(|param| param.name == first)
            };
            if !change.limits.keys().all(known) {
                return Err(StoreError::Invalid);
            }
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        require_scope(&tx, actor, connection_id, Role::Administer)?;
        for name in &change.names {
            set_mode(
                &tx,
                &actor.id,
                connection_id,
                name,
                change.mode,
                &change.limits,
            )?;
        }
        tx.commit().map_err(internal)?;
        self.calls(actor, connection_id)
    }

    /// Turns `{"call": name, "params": {...}}` into the command it stands for. `None` when the
    /// command is not a call; an error text when the agent has something to fix.
    pub(crate) fn prepare_call(
        &self,
        actor: &Principal,
        connection_id: &str,
        command: &Value,
    ) -> Result<Option<Result<Prepared, String>>, StoreError> {
        let kind = self.connection(actor, connection_id)?.kind;
        let Some(name) = command["call"].as_str().filter(|_| has_calls(kind)) else {
            return Ok(None);
        };
        let extra = command
            .as_object()
            .into_iter()
            .flat_map(Map::keys)
            .find(|key| !matches!(key.as_str(), "call" | "params"));
        if let Some(extra) = extra {
            return Ok(Some(Err(format!(
                "A command with 'call' takes only 'params' besides it, not '{extra}'."
            ))));
        }
        let empty = Map::new();
        let params = match &command["params"] {
            Value::Null => &empty,
            Value::Object(map) => map,
            _ => return Ok(Some(Err("'params' must be an object.".into()))),
        };
        let stored: Option<String> = self
            .db
            .connect()
            .map_err(internal)?
            .query_row(
                "SELECT call_json FROM api_calls WHERE connection_id=?1 AND name=?2",
                params![connection_id, name],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?;
        let Some(stored) = stored else {
            return Ok(Some(Err(format!(
                "This connection has no call named '{name}'. Find it with heimdall_list_calls."
            ))));
        };
        let call: Call = serde_json::from_str(&stored).map_err(internal)?;
        Ok(Some(match catalog::resolve(kind, &call, params) {
            Ok(command) => {
                let command = heimdall_connectors::command::canonical(&command);
                if serde_json::to_vec(&command).map_err(internal)?.len() > 16_384 {
                    Err("The finished command is over 16 KB. Send less data in each call.".into())
                } else {
                    Ok(Prepared {
                        name: name.to_owned(),
                        params: params.clone(),
                        stored,
                        call,
                        command,
                    })
                }
            }
            Err(why) => Err(why),
        }))
    }

    /// The calls as an agent browses them.
    pub fn agent_calls(
        &self,
        actor: &Principal,
        connection_id: &str,
        name: Option<&str>,
        search: Option<&str>,
    ) -> Result<Value, StoreError> {
        const PAGE: usize = 50;
        let list = self.calls(actor, connection_id)?;
        let permission = |view: &CallView| match view.mode {
            Mode::Allow if view.limits.is_empty() => json!("runs without asking"),
            Mode::Allow => json!({"runs without asking when": view.limits}),
            Mode::Ask => json!("asks for approval"),
            Mode::Block => json!("blocked"),
        };
        if let Some(name) = name {
            let view = list
                .calls
                .iter()
                .find(|view| view.call.name == name)
                .ok_or(StoreError::NotFound)?;
            return Ok(json!({
                "name": view.call.name,
                "title": view.call.title,
                "group": view.call.group,
                "description": view.call.description,
                "params": view.call.params,
                "permission": permission(view),
                "sends": view.call.template,
            }));
        }
        let words: Vec<String> = search
            .unwrap_or("")
            .to_lowercase()
            .split_whitespace()
            .map(str::to_owned)
            .collect();
        let found: Vec<&CallView> = list
            .calls
            .iter()
            .filter(|view| {
                let call = &view.call;
                let text = format!(
                    "{} {} {} {} {}",
                    call.name, call.title, call.group, call.description, call.template
                )
                .to_lowercase();
                words.iter().all(|word| text.contains(word.as_str()))
            })
            .collect();
        let calls: Vec<Value> = found
            .iter()
            .take(PAGE)
            .map(|view| {
                let params: Vec<String> = view
                    .call
                    .params
                    .iter()
                    .map(|param| format!("{}{}", param.name, if param.required { "*" } else { "" }))
                    .collect();
                json!({
                    "name": view.call.name,
                    "title": view.call.title,
                    "group": view.call.group,
                    "params": params,
                    "permission": permission(view),
                })
            })
            .collect();
        let mut answer = json!({
            "calls": calls,
            "found": found.len(),
            "other_commands": if list.calls_only { "blocked" } else { "allowed, each one asks for approval" },
        });
        if found.len() > PAGE {
            let mut groups: BTreeMap<&str, usize> = BTreeMap::new();
            for view in &found {
                *groups.entry(view.call.group.as_str()).or_default() += 1;
            }
            answer["groups"] = json!(groups);
            answer["next"] = json!("Showing the first 50. Narrow it with search.");
        }
        Ok(answer)
    }
}

// --- Routes ----------------------------------------------------------------------------------

pub fn routes() -> Router<AppState> {
    /// Room for a large OpenAPI file, and for the calls that come out of it.
    const DOCUMENT: usize = 48 * 1024 * 1024;
    Router::new()
        .route("/v1/connections/import", post(import))
        .route(
            "/v1/connections/{id}/calls",
            get(list_calls).put(change_calls),
        )
        .layer(DefaultBodyLimit::max(DOCUMENT))
        .route("/v1/connections/{id}/calls/mode", post(change_modes))
        .route("/v1/connections/{id}/calls/copy", post(copy_calls))
}

fn parse<T>(body: Result<Json<T>, axum::extract::rejection::JsonRejection>) -> Result<T, ApiError> {
    body.map(|Json(value)| value)
        .map_err(|_| StoreError::Invalid.into())
}

type Body<T> = Result<Json<T>, axum::extract::rejection::JsonRejection>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportBody {
    kind: String,
    /// As typed so far; without it, the saved one.
    #[serde(default)]
    endpoint: Option<Value>,
    #[serde(default)]
    password: String,
    #[serde(default)]
    connection_id: Option<String>,
    #[serde(default)]
    source: Source,
}

#[derive(Serialize)]
struct ImportAnswer {
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    found: Option<Imported>,
    /// Against what the connection already has.
    #[serde(skip_serializing_if = "Option::is_none")]
    comparison: Option<Comparison>,
}

/// Reads a documentation without saving anything: the operator picks what to keep.
async fn import(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Body<ImportBody>,
) -> Result<Json<ImportAnswer>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let mut body = parse(body)?;
    let mut known = None;
    if let Some(id) = body.connection_id.take() {
        let list = run(state.store.clone(), move |store| {
            Ok((store.calls(&actor, &id)?, store.probe_material(&id)?))
        })
        .await?;
        let (list, (kind, endpoint, secret)) = list;
        if kind != body.kind {
            return Err(StoreError::Invalid.into());
        }
        // The saved secret only goes along with the saved address: another one could be anybody's.
        let typed = body.endpoint.take();
        let same = typed
            .as_ref()
            .is_none_or(|typed| same_address(typed, &endpoint));
        if body.password.is_empty() && same {
            body.password = secret.to_string();
        }
        body.endpoint = Some(typed.unwrap_or(endpoint));
        known = Some(list);
    }
    let binary = state.worker.lock().await.binary.clone();
    let result = WorkerProcess::import_calls(
        &binary,
        &body.kind,
        body.endpoint,
        Zeroizing::new(std::mem::take(&mut body.password)),
        serde_json::to_value(&body.source).map_err(|_| ApiError::internal())?,
    )
    .await
    .unwrap_or_else(|error| {
        tracing::warn!(%error, "documentation import failed");
        Err(
            "A leitura parou no meio: a documentação é grande demais ou o destino não respondeu."
                .into(),
        )
    });
    Ok(Json(match result {
        Ok(found) => ImportAnswer {
            error: None,
            comparison: known.map(|list| compare(&list.calls, &found.calls)),
            found: Some(found),
        },
        Err(error) => ImportAnswer {
            error: Some(error),
            found: None,
            comparison: None,
        },
    }))
}

fn same_address(a: &Value, b: &Value) -> bool {
    let scheme = |value: &Value| {
        value["scheme"] == json!("https")
            || value["https"] == json!(true)
            || value["tls"].is_string()
    };
    a["host"] == b["host"]
        && a["port"] == b["port"]
        && scheme(a) == scheme(b)
        // An OAuth secret goes to the token address too.
        && a["auth"]["token_url"] == b["auth"]["token_url"]
}

async fn list_calls(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<CallList>, ApiError> {
    let actor = principal(&state, &headers).await?;
    if actor.kind != heimdall_domain::IdentityKind::Operator {
        return Err(StoreError::Forbidden.into());
    }
    Ok(Json(
        run(state.store, move |store| store.calls(&actor, &id)).await?,
    ))
}

async fn change_calls(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Body<CallChanges>,
) -> Result<Json<CallList>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse(body)?;
    Ok(Json(
        run(state.store, move |store| {
            store.change_calls(&actor, &id, body)
        })
        .await?,
    ))
}

async fn change_modes(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Body<ModeChange>,
) -> Result<Json<CallList>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse(body)?;
    Ok(Json(
        run(state.store, move |store| {
            store.call_modes(&actor, &id, &body)
        })
        .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyBody {
    from: String,
}

async fn copy_calls(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Body<CopyBody>,
) -> Result<StatusCode, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse(body)?;
    run(state.store, move |store| {
        store.copy_calls(&actor, &body.from, &id)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call() -> Call {
        serde_json::from_value(json!({"name": "add", "params": [
            {"name": "id", "in": "path", "required": true},
            {"name": "limit", "in": "query", "value": 10},
            {"name": "body", "in": "body"},
        ], "template": {"method": "POST", "path": "/orders/{id}"}}))
        .unwrap()
    }

    #[test]
    fn limits_hold_for_every_way_of_writing_a_value() {
        let limits: Limits = serde_json::from_value(json!({
            "limit": {"type": "integer", "min": 1, "max": 100},
            "body.quantity": {"type": "integer", "max": 5},
        }))
        .unwrap();
        let fits = |params: Value| within(&call(), params.as_object().unwrap(), &limits);
        assert!(fits(json!({"id": "João 1", "body": {"quantity": 5}})));
        assert!(fits(
            json!({"id": 1, "limit": "100", "body": {"quantity": 1}})
        ));
        for params in [
            json!({"id": 1, "limit": 101, "body": {"quantity": 1}}),
            json!({"id": 1, "limit": [1, 101], "body": {"quantity": 1}}),
            json!({"id": 1, "body": {"quantity": 6}}),
            json!({"id": 1, "body": {"quantity": 1, "Quantity": 900}}),
            json!({"id": 1, "body": "{\"quantity\": 900}"}),
            json!({"id": 1}),
            json!({"id": "a/b", "body": {"quantity": 1}}),
            json!({"id": "%2e%2e", "body": {"quantity": 1}}),
            json!({"id": 1, "body": {"quantity": 1, "note": {"$var": "KEY"}}}),
        ] {
            assert!(!fits(params.clone()), "{params}");
        }
    }

    #[test]
    fn a_call_has_to_be_well_formed() {
        assert!(valid_call("http", &call()));
        assert!(!valid_call("grpc", &call()));
        let mut bad = call();
        bad.template["path"] = json!("orders");
        assert!(!valid_call("http", &bad));
        let mut bad = call();
        bad.params.push(bad.params[0].clone());
        assert!(!valid_call("http", &bad));
        let soap = |fields: Value| {
            valid_call("soap", &serde_json::from_value(json!({"name": "x", "template": {"element": "Get", "version": "1.1", "fields": fields}})).unwrap())
        };
        assert!(soap(json!([{"name": "id"}])));
        assert!(!soap(json!([{"name": "id><x"}])));
    }

    #[test]
    fn new_documentation_is_compared_with_what_is_there() {
        let view = |name: &str| CallView {
            call: Call {
                name: name.into(),
                ..call()
            },
            mode: Mode::Ask,
            limits: Limits::new(),
            uses: 0,
            last_used_at: None,
        };
        let mut changed = Call {
            name: "b".into(),
            ..call()
        };
        changed.params.pop();
        let mut retitled = Call {
            name: "a".into(),
            ..call()
        };
        retitled.title = "New title".into();
        let new = [
            retitled,
            changed,
            Call {
                name: "d".into(),
                ..call()
            },
        ];
        let out = compare(&[view("a"), view("b"), view("c")], &new);
        assert_eq!(
            (out.same, out.changed),
            (vec!["a".to_owned()], vec!["b".to_owned()])
        );
        assert_eq!(
            (out.new, out.removed),
            (vec!["d".to_owned()], vec!["c".to_owned()])
        );
    }
}

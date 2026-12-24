//! Bounded, policy-bound result pages for model consumption.
use crate::store::{Principal, Store, StoreError};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use heimdall_domain::transform::TRANSFORM_VERSION;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    sync::OnceLock,
    time::{SystemTime, UNIX_EPOCH},
};
use tiktoken_rs::CoreBPE;

const PAGE_VERSION: u16 = 1;
const CURSOR_TTL_SECONDS: i64 = 600;
const MAX_PAGE_ROWS: u32 = 100;
const MAX_PAGE_BYTES: usize = 64 * 1024;
const MAX_PAGE_TOKENS: usize = 4_000;

#[derive(Debug, Default, Deserialize)]
pub struct PageQuery {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
    pub tokenizer: Option<String>,
    pub max_tokens: Option<usize>,
    pub max_bytes: Option<usize>,
}

#[derive(Serialize)]
pub struct PageResponse {
    pub version: u16,
    pub request_id: String,
    pub transform_version: u16,
    pub transform: String,
    pub schema: Vec<SchemaField>,
    pub rows: Vec<Value>,
    pub coverage: Coverage,
    pub next_cursor: Option<String>,
    pub budget: BudgetReport,
}

#[derive(Serialize)]
pub struct SchemaField {
    pub name: String,
    pub value_kind: &'static str,
}

#[derive(Serialize)]
pub struct Coverage {
    pub kind: String,
    pub partial: bool,
    pub truncated: bool,
    pub units: &'static str,
    pub emitted_rows: usize,
    pub stored_rows: i64,
}

#[derive(Serialize)]
pub struct BudgetReport {
    pub tokenizer: &'static str,
    pub tokens: usize,
    pub estimated: bool,
    pub bytes: usize,
    pub max_tokens: Option<usize>,
    pub max_bytes: usize,
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    version: u16,
    request_id: String,
    actor_id: String,
    connection_id: String,
    revision: i64,
    policy_version: i64,
    sequence: i64,
    index: usize,
    expires_at: i64,
}

struct CursorScope<'a> {
    request_id: &'a str,
    actor_id: &'a str,
    connection_id: &'a str,
    revision: i64,
    policy_version: i64,
}

impl Cursor {
    fn valid_for(&self, scope: &CursorScope<'_>, batch_count: i64, now: i64) -> bool {
        self.version == PAGE_VERSION
            && self.request_id == scope.request_id
            && self.actor_id == scope.actor_id
            && self.connection_id == scope.connection_id
            && self.revision == scope.revision
            && self.policy_version == scope.policy_version
            && self.expires_at > now
            && self.sequence >= 1
            && self.sequence <= batch_count
            && self.index <= 10_000_000
    }
}

struct LocatedRow {
    value: Value,
    next_sequence: i64,
    next_index: usize,
}

fn epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn bpe() -> Result<&'static CoreBPE, StoreError> {
    static BPE: OnceLock<Result<CoreBPE, ()>> = OnceLock::new();
    BPE.get_or_init(|| tiktoken_rs::cl100k_base().map_err(|_| ()))
        .as_ref()
        .map_err(|_| StoreError::Unavailable)
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "unknown",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Columns in the order the source returned them.
pub(crate) fn schema(rows: &[Value]) -> Vec<SchemaField> {
    let mut fields = Vec::<SchemaField>::new();
    for row in rows {
        if let Some(object) = row.as_object() {
            for (name, value) in object {
                let detected = kind(value);
                match fields.iter_mut().find(|field| &field.name == name) {
                    Some(field) if field.value_kind == "unknown" => field.value_kind = detected,
                    Some(_) => {}
                    None => fields.push(SchemaField {
                        name: name.clone(),
                        value_kind: detected,
                    }),
                }
            }
        }
    }
    fields
}

fn measure(response: &mut PageResponse, known: bool) -> Result<(), StoreError> {
    for _ in 0..16 {
        let wire = serde_json::to_vec(response).map_err(|_| StoreError::Internal)?;
        let bytes = wire.len();
        let tokens = if known {
            bpe()?.count_ordinary(std::str::from_utf8(&wire).map_err(|_| StoreError::Internal)?)
        } else {
            bytes.div_ceil(4)
        };
        if response.budget.bytes == bytes && response.budget.tokens == tokens {
            return Ok(());
        }
        response.budget.bytes = bytes;
        response.budget.tokens = tokens;
    }
    Err(StoreError::Internal)
}

impl Store {
    fn encode_cursor(&self, cursor: &Cursor) -> Result<String, StoreError> {
        let json = serde_json::to_vec(cursor).map_err(|_| StoreError::Internal)?;
        let encrypted = self
            .vault
            .encrypt("result-cursor-v1", &json)
            .map_err(|_| StoreError::Unavailable)?;
        Ok(URL_SAFE_NO_PAD.encode(encrypted))
    }

    fn decode_cursor(&self, encoded: &str) -> Result<Cursor, StoreError> {
        if encoded.len() > 4096 {
            return Err(StoreError::Invalid);
        }
        let blob = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| StoreError::Invalid)?;
        let clear = self
            .vault
            .decrypt("result-cursor-v1", &blob)
            .map_err(|_| StoreError::Invalid)?;
        serde_json::from_slice(&clear).map_err(|_| StoreError::Invalid)
    }

    pub fn result_page(
        &self,
        actor: &Principal,
        id: &str,
        query: PageQuery,
    ) -> Result<PageResponse, StoreError> {
        let limit = query.limit.unwrap_or(50);
        let max_bytes = query.max_bytes.unwrap_or(16_384);
        if !(1..=MAX_PAGE_ROWS).contains(&limit) || !(512..=MAX_PAGE_BYTES).contains(&max_bytes) {
            return Err(StoreError::Invalid);
        }
        let known = match query.tokenizer.as_deref() {
            Some("cl100k_base") => true,
            None | Some("unknown") => false,
            _ => return Err(StoreError::Invalid),
        };
        let max_tokens = if known {
            let value = query.max_tokens.unwrap_or(MAX_PAGE_TOKENS);
            if !(1..=MAX_PAGE_TOKENS).contains(&value) {
                return Err(StoreError::Invalid);
            }
            Some(value)
        } else {
            if query.max_tokens.is_some() {
                return Err(StoreError::Invalid);
            }
            None
        };
        let request = self.result_access(actor, id)?;
        if request.state != "completed" {
            return Err(StoreError::NotFound);
        }
        let info = self.result_stream_info(actor, id)?;
        let metadata = self.result_metadata(actor, id)?;
        let db = self.db.connect().map_err(|_| StoreError::Internal)?;
        let revision: i64 = db
            .query_row("SELECT revision FROM requests WHERE id=?1", [id], |r| {
                r.get(0)
            })
            .map_err(|_| StoreError::Internal)?;
        let start = if let Some(encoded) = query.cursor.as_deref() {
            let cursor = self.decode_cursor(encoded)?;
            if !cursor.valid_for(
                &CursorScope {
                    request_id: id,
                    actor_id: &actor.id,
                    connection_id: &request.connection_id,
                    revision,
                    policy_version: request.policy_version,
                },
                info.batch_count,
                epoch(),
            ) {
                return Err(StoreError::Invalid);
            }
            (cursor.sequence, cursor.index)
        } else {
            (1_i64, 0_usize)
        };
        let mut located = Vec::new();
        let mut sequence = start.0;
        let mut index = start.1;
        while located.len() < limit as usize && sequence <= info.batch_count {
            let batch = self.result_batch(actor, id, sequence)?;
            if index >= batch.rows.len() {
                return Err(StoreError::Invalid);
            }
            let length = batch.rows.len();
            for (offset, value) in batch.rows.into_iter().enumerate().skip(index) {
                let (next_sequence, next_index) = if offset + 1 == length {
                    (sequence + 1, 0)
                } else {
                    (sequence, offset + 1)
                };
                located.push(LocatedRow {
                    value,
                    next_sequence,
                    next_index,
                });
                if located.len() == limit as usize {
                    break;
                }
            }
            let (next_sequence, next_index) = located
                .last()
                .map(|row| (row.next_sequence, row.next_index))
                .unwrap_or((sequence + 1, 0));
            sequence = next_sequence;
            index = next_index;
        }
        let coverage_kind = metadata
            .summary
            .get("coverage")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_owned();
        let partial = metadata
            .summary
            .get("partial")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        loop {
            if located.is_empty() && start.0 <= info.batch_count {
                return Err(StoreError::TooLarge);
            }
            let position = located
                .last()
                .map(|row| (row.next_sequence, row.next_index))
                .unwrap_or(start);
            let has_more = position.0 <= info.batch_count;
            let next_cursor = if has_more {
                Some(self.encode_cursor(&Cursor {
                    version: PAGE_VERSION,
                    request_id: id.into(),
                    actor_id: actor.id.clone(),
                    connection_id: request.connection_id.clone(),
                    revision,
                    policy_version: request.policy_version,
                    sequence: position.0,
                    index: position.1,
                    expires_at: epoch() + CURSOR_TTL_SECONDS,
                })?)
            } else {
                None
            };
            let rows: Vec<Value> = located.iter().map(|row| row.value.clone()).collect();
            let mut response = PageResponse {
                version: PAGE_VERSION,
                request_id: id.into(),
                transform_version: metadata
                    .summary
                    .get("transform_version")
                    .and_then(Value::as_u64)
                    .unwrap_or(TRANSFORM_VERSION as u64) as u16,
                transform: metadata
                    .summary
                    .get("transform")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .into(),
                schema: schema(&rows),
                coverage: Coverage {
                    kind: coverage_kind.clone(),
                    partial,
                    truncated: has_more || coverage_kind == "limited",
                    units: "rows",
                    emitted_rows: rows.len(),
                    stored_rows: info.row_count,
                },
                rows,
                next_cursor,
                budget: BudgetReport {
                    tokenizer: if known { "cl100k_base" } else { "unknown" },
                    tokens: 0,
                    estimated: !known,
                    bytes: 0,
                    max_tokens,
                    max_bytes,
                },
            };
            measure(&mut response, known)?;
            let wire = serde_json::to_vec(&response).map_err(|_| StoreError::Internal)?;
            if wire.len() <= max_bytes
                && max_tokens.is_none_or(|limit| response.budget.tokens <= limit)
                && response.budget.bytes == wire.len()
            {
                return Ok(response);
            }
            if located.is_empty() {
                return Err(StoreError::TooLarge);
            }
            located.pop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_domain::{IdentityKind, Role};

    #[test]
    fn cursor_rejects_other_identity_scope_revision_policy_and_expiry() {
        let actor = Principal {
            id: "agent-a".into(),
            kind: IdentityKind::Agent,
            roles: vec![Role::Execute],
        };
        let cursor = Cursor {
            version: PAGE_VERSION,
            request_id: "request".into(),
            actor_id: actor.id.clone(),
            connection_id: "connection".into(),
            revision: 2,
            policy_version: 3,
            sequence: 1,
            index: 0,
            expires_at: 100,
        };
        let mut scope = CursorScope {
            request_id: "request",
            actor_id: &actor.id,
            connection_id: "connection",
            revision: 2,
            policy_version: 3,
        };
        assert!(cursor.valid_for(&scope, 1, 99));
        scope.actor_id = "agent-b";
        assert!(!cursor.valid_for(&scope, 1, 99));
        scope.actor_id = &actor.id;
        scope.connection_id = "other";
        assert!(!cursor.valid_for(&scope, 1, 99));
        scope.connection_id = "connection";
        scope.revision = 3;
        assert!(!cursor.valid_for(&scope, 1, 99));
        scope.revision = 2;
        scope.policy_version = 4;
        assert!(!cursor.valid_for(&scope, 1, 99));
        scope.policy_version = 3;
        assert!(!cursor.valid_for(&scope, 1, 100));
    }

    #[test]
    fn token_budget_measures_the_complete_serialized_envelope() {
        let mut response = PageResponse {
            version: PAGE_VERSION,
            request_id: "request".into(),
            transform_version: TRANSFORM_VERSION,
            transform: "rows".into(),
            schema: vec![SchemaField {
                name: "name".into(),
                value_kind: "string",
            }],
            rows: vec![serde_json::json!({"name":"synthetic"})],
            coverage: Coverage {
                kind: "limited".into(),
                partial: true,
                truncated: true,
                units: "rows",
                emitted_rows: 1,
                stored_rows: 100,
            },
            next_cursor: Some("opaque-cursor".into()),
            budget: BudgetReport {
                tokenizer: "cl100k_base",
                tokens: 0,
                estimated: false,
                bytes: 0,
                max_tokens: Some(4000),
                max_bytes: 65536,
            },
        };
        measure(&mut response, true).unwrap();
        let wire = serde_json::to_string(&response).unwrap();
        assert_eq!(response.budget.bytes, wire.len());
        assert_eq!(response.budget.tokens, bpe().unwrap().count_ordinary(&wire));
        let metadata_tokens = response.budget.tokens;
        response.schema.clear();
        response.coverage.kind.clear();
        response.next_cursor = None;
        response.budget.bytes = 0;
        response.budget.tokens = 0;
        measure(&mut response, true).unwrap();
        assert!(metadata_tokens > response.budget.tokens);
    }
}

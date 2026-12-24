//! Batch sends: one message or API call per row of a result the agent already has, approved once
//! by the operator. Heimdall writes every command before the approval, so what is approved is
//! exactly what goes out, and the rows never travel through the agent.
use crate::{
    calls::Prepared,
    operations::{call_id, AgentRisk, SubmitInput},
    store::{Principal, Store, StoreError},
};
use heimdall_connectors::batch::{self, MAX_BYTES, MAX_ITEMS};
use rusqlite::{params, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, HashSet};
use uuid::Uuid;

/// `requests.source` of a batch.
pub(crate) const BATCH: &str = "batch";
const MAX_COMMAND_BYTES: usize = 16_384;
/// Commands shown on the card before the operator opens the whole list.
const PREVIEW: usize = 3;
const PAGE: usize = 10;
/// Rows named one by one in the summary the agent gets.
const PROBLEMS: usize = 20;

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchInput {
    pub connection_id: String,
    pub source_request_id: String,
    pub command: Value,
    pub purpose: String,
    pub risk: AgentRisk,
    #[serde(default)]
    pub from_row: Option<usize>,
    #[serde(default)]
    pub to_row: Option<usize>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub deadline_epoch: Option<i64>,
}

struct Source {
    rows: Vec<Value>,
    total: usize,
    connection: String,
    executed_at: Option<String>,
}

type Checked<T> = Result<Result<T, String>, StoreError>;

impl Store {
    /// The rows `from..=to` of a finished result of this same agent.
    fn batch_rows(
        &self,
        actor: &Principal,
        id: &str,
        from: usize,
        to: Option<usize>,
    ) -> Checked<Source> {
        let missing = || {
            "source_request_id is not a completed request of yours with a stored result.".to_owned()
        };
        let request = match self.result_access(actor, id) {
            Ok(request) if request.state == "completed" => request,
            Ok(_) | Err(StoreError::NotFound) => return Ok(Err(missing())),
            Err(error) => return Err(error),
        };
        let (owner, source, connection): (String, Option<String>, String) = self
            .db
            .connect()
            .map_err(internal)?
            .query_row(
                "SELECT s.agent_id,r.source,c.name FROM requests r JOIN sessions s ON s.id=r.session_id JOIN connections c ON c.id=r.connection_id WHERE r.id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(internal)?;
        if owner != actor.id || source.as_deref() == Some(BATCH) {
            return Ok(Err(missing()));
        }
        if self.result_metadata(actor, id)?.summary["partial"] == json!(true) {
            return Ok(Err(
                "The source result is not complete, so rows would be left out without anyone noticing. Run a query that returns all of them.".into(),
            ));
        }
        let info = self.result_stream_info(actor, id)?;
        let total = info.row_count as usize;
        if total == 0 {
            return Ok(Err("The source result has no rows.".into()));
        }
        let last = to.unwrap_or(total).min(total);
        if from == 0 || from > last {
            return Ok(Err(format!(
                "from_row and to_row must be inside the result, which has {total} rows."
            )));
        }
        let count = last - from + 1;
        if count > MAX_ITEMS {
            return Ok(Err(format!(
                "That is {count} rows, and a batch takes up to {MAX_ITEMS}. Send a part of it with from_row and to_row, one batch at a time; the operator approves each one."
            )));
        }
        let mut rows = Vec::with_capacity(count);
        let mut seen = 0;
        for sequence in 1..=info.batch_count {
            for row in self.result_batch(actor, id, sequence)?.rows {
                seen += 1;
                // A failed query, or the note that the result was cut, is a row with only an error.
                let only_error = row
                    .as_object()
                    .is_some_and(|map| map.len() == 1 && map.contains_key("error"));
                if only_error {
                    return Ok(Err(
                        "The source result is an error or was cut before the end. Run a query that returns all the rows.".into(),
                    ));
                }
                if (from..=last).contains(&seen) {
                    rows.push(row);
                }
            }
        }
        Ok(Ok(Source {
            rows,
            total,
            connection,
            executed_at: request.executed_at,
        }))
    }

    /// Writes the commands and leaves them waiting for the operator, always. The inner error
    /// tells the agent what to fix; then nothing was recorded.
    pub fn submit_batch(&self, actor: &Principal, input: BatchInput) -> Checked<Value> {
        self.ensure_command_operation(actor, &input.connection_id)?;
        let kind = self.connection(actor, &input.connection_id)?.kind;
        if !batch::supports(kind) {
            return Ok(Err(
                "A batch goes to RabbitMQ, Kafka, SQS or an API connection (HTTP, GraphQL, SOAP, gRPC). In a database, one command already does it: INSERT ... SELECT, or an INSERT with several rows.".into(),
            ));
        }
        if let Err(why) = batch::check(kind, &input.command) {
            return Ok(Err(why));
        }
        let from = input.from_row.unwrap_or(1);
        let source = match self.batch_rows(actor, &input.source_request_id, from, input.to_row)? {
            Ok(source) => source,
            Err(why) => return Ok(Err(why)),
        };
        let db = self.db.connect().map_err(internal)?;
        let mut commands = Vec::with_capacity(source.rows.len());
        let mut empty_rows = 0;
        let mut empty_columns = BTreeSet::new();
        let mut bytes = 0;
        for (index, row) in source.rows.iter().enumerate() {
            let at = from + index;
            let (command, empty) = match batch::render(kind, &input.command, row) {
                Ok(done) => done,
                Err(why) => return Ok(Err(format!("Row {at}: {why}"))),
            };
            let call: Option<Prepared> = if command.get("call").is_none() {
                None
            } else {
                match self.prepare_call(actor, &input.connection_id, &command)? {
                    Some(Ok(call)) => Some(call),
                    Some(Err(why)) => return Ok(Err(format!("Row {at}: {why}"))),
                    None => None,
                }
            };
            let command = call.as_ref().map_or(command, |call| call.command.clone());
            let size = serde_json::to_vec(&command).map_err(internal)?.len();
            bytes += size;
            if size > MAX_COMMAND_BYTES {
                return Ok(Err(format!("Row {at}: the message is over 16 KB.")));
            }
            if bytes > MAX_BYTES {
                return Ok(Err(
                    "The messages are over 4 MB together. Send fewer rows with to_row.".into(),
                ));
            }
            if !heimdall_connectors::command::valid(kind, &command) {
                return Ok(Err(format!(
                    "Row {at}: not a command this connection takes. See command_fields in heimdall_list_connections."
                )));
            }
            if crate::operations::is_blocked(
                &db,
                &input.connection_id,
                kind,
                &command,
                call.as_ref(),
            )? {
                return Ok(Err(format!(
                    "Row {at}: the operator blocked this command on this connection. Do not work around it."
                )));
            }
            if !empty.is_empty() {
                empty_rows += 1;
                empty_columns.extend(empty);
            }
            commands.push(command);
        }
        let distinct: HashSet<String> = commands.iter().map(Value::to_string).collect();
        let duplicates = commands.len() - distinct.len();
        let count = commands.len();
        let preview: Vec<Value> = commands.iter().take(PREVIEW).cloned().collect();
        let parameters = batch::payload(from, commands);
        let hash = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&parameters).map_err(internal)?)
        );
        let sent_before: Option<String> = db
            .query_row(
                "SELECT max(created_at) FROM requests WHERE connection_id=?1 AND payload_hash=?2 AND state NOT IN ('awaiting_approval','denied','cancelled_confirmed')",
                params![input.connection_id, hash],
                |row| row.get(0),
            )
            .map_err(internal)?;
        let shown = json!({
            "count": count,
            "first": from,
            "destination": batch::destination(kind, &input.command),
            "template": input.command,
            "source": {
                "request_id": input.source_request_id,
                "connection": source.connection,
                "executed_at": source.executed_at,
                "rows": source.total,
            },
            "checks": {
                "duplicates": duplicates,
                "empty_rows": empty_rows,
                "empty_columns": empty_columns,
                "agent_said_low": input.risk.level == "low",
                "sent_before": sent_before,
            },
            "preview": preview,
        });
        // Many effects at once are never a low risk, whatever the agent thinks of each one.
        let risk = AgentRisk {
            level: if input.risk.level == "low" {
                "moderate".into()
            } else {
                input.risk.level
            },
            reason: input.risk.reason,
        };
        let session_id = match input.session_id {
            Some(id) => id,
            None => self.create_session(actor)?,
        };
        let record = self.submit(
            actor,
            SubmitInput {
                session_id,
                connection_id: input.connection_id.clone(),
                operation_id: crate::operations::command_operation_id(&input.connection_id),
                revision: 1,
                parameters,
                purpose: input.purpose,
                idempotency_key: input
                    .idempotency_key
                    .unwrap_or_else(|| Uuid::new_v4().to_string()),
                deadline_epoch: input
                    .deadline_epoch
                    .unwrap_or_else(crate::operations::default_deadline),
            },
            Some(&risk),
            Some(BATCH),
            None,
            Some(&shown),
        )?;
        let mut value = serde_json::to_value(record).map_err(internal)?;
        value["batch"] = json!({
            "count": count,
            "first_command": shown["preview"][0],
            "checks": shown["checks"],
        });
        Ok(Ok(value))
    }

    /// The commands of a batch for the operator, a page at a time, each with its answer when there
    /// is one. `search` looks inside the command; `problems` keeps only what was not confirmed.
    pub fn batch_items(
        &self,
        actor: &Principal,
        id: &str,
        offset: usize,
        search: &str,
        problems: bool,
    ) -> Result<Value, StoreError> {
        self.request(actor, id)?;
        let db = self.db.connect().map_err(internal)?;
        let payload: Option<Vec<u8>> = db
            .query_row(
                "SELECT protected_payload FROM requests WHERE id=?1 AND source=?2",
                params![id, BATCH],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?;
        let clear = self
            .vault
            .decrypt(id, &payload.ok_or(StoreError::NotFound)?)
            .map_err(|_| StoreError::NotFound)?;
        let payload: Value = serde_json::from_slice(&clear).map_err(internal)?;
        let (first, commands) = batch::commands(&payload).ok_or(StoreError::NotFound)?;
        let answers: HashMap<u64, Value> = answers(&db, &self.vault, id)?
            .into_iter()
            .filter_map(|row| Some((row["row"].as_u64()?, row)))
            .collect();
        let search = search.trim().to_lowercase();
        let found: Vec<Value> = commands
            .iter()
            .enumerate()
            .filter(|(_, command)| {
                search.is_empty()
                    // A message inside the command is text: its quotes are read as shown.
                    || command
                        .to_string()
                        .replace("\\\"", "\"")
                        .to_lowercase()
                        .contains(&search)
            })
            .map(|(index, command)| {
                let row = (first + index) as u64;
                let mut item = answers.get(&row).cloned().unwrap_or(json!({ "row": row }));
                item["command"] = command.clone();
                item
            })
            .filter(|item| {
                !problems
                    || item["status"]
                        .as_str()
                        .is_some_and(|status| status != "confirmed")
            })
            .collect();
        Ok(json!({
            "total": commands.len(),
            "matching": found.len(),
            "page": PAGE,
            "items": found.into_iter().skip(offset).take(PAGE).collect::<Vec<_>>(),
        }))
    }
}

/// Every answer stored so far, whatever became of the run.
fn answers(
    db: &rusqlite::Connection,
    vault: &crate::vault::Vault,
    id: &str,
) -> Result<Vec<Value>, StoreError> {
    let mut statement = db
        .prepare("SELECT b.attempt_id,b.sequence,b.encrypted_rows FROM result_batches b JOIN jobs j ON j.attempt_id=b.attempt_id WHERE j.request_id=?1 AND b.result_id=?1 ORDER BY b.sequence")
        .map_err(internal)?;
    let batches = statement
        .query_map([id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Vec<u8>>(2)?,
            ))
        })
        .map_err(internal)?;
    let mut rows = Vec::new();
    for batch in batches {
        let (attempt, sequence, encrypted) = batch.map_err(internal)?;
        let clear = vault
            .decrypt(&format!("{id}:{attempt}:{sequence}"), &encrypted)
            .map_err(|_| StoreError::Unavailable)?;
        rows.extend(serde_json::from_slice::<Vec<Value>>(&clear).map_err(internal)?);
    }
    Ok(rows)
}

/// What became of a batch, counted when its run ends. `None` when the request is not one. The
/// commands without an answer are uncertain only as far as the worker could have gone.
pub(crate) fn outcome(
    db: &rusqlite::Connection,
    vault: &crate::vault::Vault,
    id: &str,
    dispatched: bool,
) -> Result<Option<Value>, StoreError> {
    let found: Option<(String, Vec<u8>)> = db
        .query_row(
            "SELECT c.kind,r.protected_call FROM requests r JOIN connections c ON c.id=r.connection_id WHERE r.id=?1 AND r.source=?2",
            params![id, BATCH],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(internal)?;
    let Some((kind, shown)) = found else {
        return Ok(None);
    };
    let shown = vault
        .decrypt(&call_id(id), &shown)
        .map_err(|_| StoreError::Unavailable)?;
    let shown: Value = serde_json::from_slice(&shown).map_err(internal)?;
    let number = |name: &str| shown[name].as_u64().unwrap_or(0) as usize;
    Ok(Some(tally(
        &kind,
        number("first"),
        number("count"),
        &answers(db, vault, id)?,
        dispatched,
    )))
}

fn tally(kind: &str, first: usize, total: usize, rows: &[Value], dispatched: bool) -> Value {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    let mut problems = Vec::new();
    let mut resume = None;
    let mut stopped = Value::Null;
    for row in rows {
        let status = row["status"].as_str().unwrap_or("uncertain");
        *counts.entry(status).or_default() += 1;
        match status {
            "confirmed" => {}
            "not_sent" => {
                if resume.is_none() {
                    resume = row["row"].as_u64().map(|row| row as usize);
                    stopped = row["detail"].clone();
                }
            }
            _ if problems.len() < PROBLEMS => {
                let mut problem = Map::new();
                for name in ["row", "status", "detail"] {
                    problem.insert(name.into(), row[name].clone());
                }
                problems.push(Value::Object(problem));
            }
            _ => {}
        }
    }
    let lost = total.saturating_sub(rows.len());
    let count = |status: &str| counts.get(status).copied().unwrap_or(0);
    let mut uncertain = count("uncertain");
    let mut not_sent = count("not_sent");
    if lost > 0 {
        let maybe = if dispatched {
            batch::in_flight(kind, rows.len()).min(lost)
        } else {
            0
        };
        uncertain += maybe;
        not_sent += lost - maybe;
        if lost > maybe {
            resume = resume.or(Some(first + rows.len() + maybe));
        }
        stopped = json!("O Heimdall perdeu o processo de envio no meio do lote.");
    }
    json!({
        "total": total,
        "confirmed": count("confirmed"),
        "failed": count("failed"),
        "uncertain": uncertain,
        "not_sent": not_sent,
        "stopped": stopped,
        "problems": problems,
        "resume_from_row": resume,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_worker_leaves_only_its_last_group_uncertain() {
        let row = |row: usize, status: &str| json!({"row": row, "status": status, "detail": "x"});
        let rows: Vec<Value> = (1..=101).map(|n| row(n, "confirmed")).collect();
        let lost = tally("rabbitmq", 1, 812, &rows, true);
        assert_eq!(
            (
                &lost["confirmed"],
                &lost["uncertain"],
                &lost["not_sent"],
                &lost["resume_from_row"]
            ),
            (&json!(101), &json!(100), &json!(611), &json!(202))
        );
        // Never dispatched: nothing left.
        let never = tally("http", 1, 5, &[], false);
        assert_eq!(
            (&never["uncertain"], &never["not_sent"]),
            (&json!(0), &json!(5))
        );
        let stopped = tally(
            "http",
            11,
            3,
            &[row(11, "confirmed"), row(12, "failed"), row(13, "not_sent")],
            true,
        );
        assert_eq!(stopped["resume_from_row"], 13);
        assert_eq!(stopped["problems"][0]["row"], 12);
        assert_eq!(stopped["stopped"], "x");
    }
}

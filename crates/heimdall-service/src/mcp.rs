//! Stateless Streamable HTTP tools for the declared MCP 2025-11-25 revision.
use crate::{
    operations::{CommandInput, SubmitInput},
    paging::PageQuery,
    store::{Principal, Store, StoreError},
    AppState,
};
use axum::{
    extract::{rejection::JsonRejection, State},
    http::{header::AUTHORIZATION, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

const PROTOCOL_VERSION: &str = "2025-11-25";

/// Sent once at `initialize`; MCP clients pass it to the model.
const INSTRUCTIONS: &str = "Heimdall runs commands on the user's systems (databases, APIs, queues, storage) on your behalf. A human operator reviews each new command before it runs, using the exact command plus two things you write: the objective (purpose) and your risk assessment (risk). The operator decides from them, so write both with care.

Objective (purpose, up to 200 characters): what you want to achieve and why, tied to the user's task. Name the data you need or the change you make and its scope. Good: \"Count orders stuck in pending since yesterday to answer the user's question about the checkout outage.\" Bad: \"Run query\".

Risk (risk.level and risk.reason): before sending, think through what the command can do on this connection, then pick one level:
- low: reads a bounded amount of data with no side effects. Examples: SELECT with a selective WHERE on indexed columns or a small LIMIT, an HTTP GET, reading one key.
- moderate: changes a few known rows or objects that are easy to undo, creates new objects, or reads that may be heavy (scan of a large table, unbounded result, aggregation over many rows, a query that holds locks for long).
- high: changes or deletes many rows or anything hard to undo. Examples: UPDATE or DELETE without a tight WHERE, DROP, TRUNCATE, ALTER on a large or busy table, schema migrations, deleting files, buckets or queues, purging messages, anything that can lock production, affect other people or cost money.
Weigh the connection's tags (production versus staging), table size, locks, transactions, how many rows change and whether it can be undone. When unsure, choose the higher level. In risk.reason (up to 400 characters) say what the command touches, roughly how much, and what could go wrong.

Never understate the risk to get approval faster: the operator sees the exact command. Split risky work into small steps, and read before you write (for example, count the rows an UPDATE will touch first). If the operator denies a command and left a comment, follow the comment: it may say what to change. Without a comment, stop and ask the user; do not resend it reworded.

Flow:
1. heimdall_list_connections to pick the connection and see the command fields of its kind. Read its notes: the operator wrote them for you. To learn table and column names, use heimdall_describe_structure instead of writing your own catalogue query: the operator may let it run without asking. A database connection whose endpoint has an empty database is a multi-database connection: set the command's database field to the database to run in (for example, first list the databases: SELECT name FROM sys.databases on SQL Server, SHOW DATABASES on MySQL, SELECT datname FROM pg_database on PostgreSQL, {\"listDatabases\": 1} on MongoDB). A connection with a database set runs only there; leave database out. An API connection that shows calls has its documentation loaded: find the call with heimdall_list_calls and send {\"call\": name, \"params\": {...}} instead of writing the request yourself; the operator may let it run without asking. Never send a key or an Authorization header: Heimdall signs every call.
2. heimdall_run_command. It returns at once with the request ID, usually in state awaiting_approval.
3. heimdall_wait_request with that ID, or with request_ids for several. It holds the call open while the operator decides and the command runs, and returns when the request finishes or after wait_seconds. If it answers waiting: true, call heimdall_wait_request again with the same ID, and keep calling it until waiting is false. Waiting is normal: the operator approves in the Heimdall panel, outside this conversation.
4. completed: the answer already has the first rows in result, with executed_at and duration_ms; only call heimdall_get_result_page for the rows after next_cursor. denied: follow the comment, or ask the user how to proceed. failed, cancelled or outcome_unknown: failure says why; report it, and check whether a write took effect before sending it again.

Do not ask the user whether they approved, and do not wait for them to type that they did: heimdall_wait_request finds out by itself. Tell the user once that the command is waiting for approval in Heimdall, then keep waiting. To send several related commands, send them all first and then wait for all of them in one heimdall_wait_request call, so the operator can review them together.

Many similar commands: when you expect to run the same command several times with different values, or many simple SELECTs, ask once with heimdall_request_pattern instead of making the operator approve each one. The operator sees the whole pattern and what may vary, and once it is approved your matching commands run without asking. Ask for the narrowest pattern that does the job: name the tables, give integers a range, prefer one_of when the values are known. Patterns you already have are in heimdall_list_connections. A command that does not match simply waits for approval as usual.

One message or API call for each row of a query (publish 300 orders, cancel 80 by API): use heimdall_run_batch, with one approval for all, instead of one request each.";

/// Added to the instructions only while the operator has agent approval turned on.
const AGENT_APPROVAL_INSTRUCTIONS: &str = "

Agent approval is on: the operator lets you approve your own requests with heimdall_approve_request, but only with the user's explicit consent in this conversation. Before calling it, show the user the exact command, the connection, your objective and your risk assessment, ask whether to run it, and wait for their answer. Ask with your client's question box when it has one (for example AskUserQuestion in Claude Code), with options such as \"Yes, run it\" and \"No\"; a plain question in the chat also works. Call it only after a clear yes: put the option the user picked in user_reply with answered_with \"choice\", or quote what they typed with answered_with \"text\". Never approve on your own judgment, on a vague or earlier answer, or for a command different from the one the user saw. If the user says no, cancel the request with heimdall_cancel_request. Heimdall records your declaration for audit.";

/// Lets agents approve their own requests (with the user's consent). Off unless this file exists.
pub const AGENT_APPROVAL_FILE: &str = "agent-approval";

fn agent_approval_flag(state: &AppState) -> std::path::PathBuf {
    state
        .database
        .path()
        .parent()
        .unwrap_or(std::path::Path::new("."))
        .join(AGENT_APPROVAL_FILE)
}

pub fn agent_approval_enabled(state: &AppState) -> bool {
    agent_approval_flag(state).exists()
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentApproval {
    enabled: bool,
}

pub fn routes() -> axum::Router<AppState> {
    axum::Router::new().route(
        "/v1/control/agent-approval",
        axum::routing::get(agent_approval_status).post(set_agent_approval),
    )
}

async fn agent_approval_status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<AgentApproval>, crate::api::ApiError> {
    crate::api::administrator(&state, &headers).await?;
    Ok(Json(AgentApproval {
        enabled: agent_approval_enabled(&state),
    }))
}

async fn set_agent_approval(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(choice): Json<AgentApproval>,
) -> Result<Json<AgentApproval>, crate::api::ApiError> {
    crate::api::administrator(&state, &headers).await?;
    let file = agent_approval_flag(&state);
    let written = if choice.enabled {
        std::fs::write(&file, b"on\n")
    } else {
        match std::fs::remove_file(&file) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            other => other,
        }
    };
    written.map_err(|_| crate::api::ApiError::internal())?;
    tracing::info!(enabled = choice.enabled, "agent approval changed");
    Ok(Json(AgentApproval {
        enabled: agent_approval_enabled(&state),
    }))
}

/// Longest a single heimdall_wait_request holds the call; the agent calls again after it.
const MAX_WAIT_SECONDS: u64 = 600;
/// Default hold, under the 60 s tool timeout some clients (Codex) use.
const DEFAULT_WAIT_SECONDS: u64 = 50;

fn is_waiting(state: &str) -> bool {
    matches!(state, "awaiting_approval" | "queued" | "executing")
}

fn next_step(state: &str, agent_approval: bool) -> &'static str {
    match state {
        "awaiting_approval" if agent_approval => "Still waiting for approval. Call heimdall_wait_request again with the same request_id. Do not ask the user whether they approved. Use heimdall_approve_request only if the user explicitly agreed to this exact command in this conversation.",
        "awaiting_approval" => "Still waiting for the operator, who approves in the Heimdall panel. Call heimdall_wait_request again with the same request_id; do not ask the user whether they approved.",
        "queued" | "executing" => "Approved and running. Call heimdall_wait_request again with the same request_id.",
        "completed" => "Finished. The first rows are in result; if it has next_cursor, read the rest with heimdall_get_result_page.",
        other => no_result_message(other),
    }
}

fn tool_error_code(code: &str) -> Value {
    json!({"isError":true,"content":[{"type":"text","text":json!({"code":code}).to_string()}]})
}

fn rpc_result(id: Value, result: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"result":result})
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

fn tool_result(value: Value) -> Value {
    json!({"content":[{"type":"text","text":value.to_string()}]})
}

fn tool_error(error: StoreError) -> Value {
    let code = match error {
        StoreError::Invalid => "invalid_request",
        StoreError::Forbidden => "forbidden",
        StoreError::NotFound => "not_found",
        StoreError::Conflict => "conflict",
        StoreError::RepeatedOperation => {
            "repeated_operation_poll_existing_or_retry_after_60_seconds"
        }
        StoreError::QueueBudgetExceeded => "queue_budget_exceeded_wait_for_existing_requests",
        StoreError::DispatchSuspended => "dispatch_suspended_wait_for_administrator_resume",
        StoreError::StorageBusy => "storage_busy_retry_later_no_dispatch_recorded",
        StoreError::Unavailable => "unavailable",
        StoreError::TooLarge => "too_large",
        StoreError::Internal => "internal",
    };
    json!({"isError":true,"content":[{"type":"text","text":json!({"code":code}).to_string()}]})
}

fn no_result_message(state: &str) -> &'static str {
    match state {
        "denied" => "The operator denied this request. It never ran, so it has no result. If there is a comment, follow it; otherwise do not resend it reworded, ask the user how to proceed.",
        "awaiting_approval" => "The request is still waiting for the operator. Poll heimdall_get_request and read the result once it is completed.",
        "queued" | "executing" => "The request is still running. Poll heimdall_get_request and read the result once it is completed.",
        "cancelled_confirmed" => "The request was cancelled and the target confirmed it stopped. There is no result.",
        "failed" => "The request did not finish; failure says why. There is no result.",
        "outcome_unknown" => "Heimdall lost track of this run; failure says why. It may have run on the target, so check before sending a write again.",
        _ => "This request has no result to read.",
    }
}

fn known_arguments(arguments: &Value, names: &[&str]) -> bool {
    arguments
        .as_object()
        .is_some_and(|object| object.keys().all(|name| names.contains(&name.as_str())))
}

fn tools_list(agent_approval: bool, exports: bool) -> Value {
    let mut tools = json!([
        {"name":"heimdall_list_connections","description":"List the connections this token may use: id, name, kind, non-secret endpoint, tags, the operator's notes, the patterns you may use without asking, the names of the connection's variables and the fields of a command for heimdall_run_command. Credentials and variable values are never returned. Pick the connection yourself (for example the one tagged staging rather than production).","inputSchema":{"type":"object","properties":{},"additionalProperties":false}},
        {"name":"heimdall_run_command","description":"Run any command you write yourself on a connection: SQL (statement), HTTP/REST (method, path, body, headers), GraphQL (query, variables), SOAP (envelope, action), gRPC (method, message as JSON), or a call of the connection's list on any of these four (call, params: see heimdall_list_calls), MongoDB (command document), Redis (args), Memcached, DynamoDB/SQS (action + payload), S3/MinIO (method, path), SSH (command: one shell command, without a terminal, starting in the login's home folder; optional stdin; the result has exit_code, stdout and stderr, and a long output goes on in the next rows), SFTP (action: list|read|write|delete|mkdir|rmdir|rename|stat), RabbitMQ (action: publish|get), Kafka (action: produce|consume). heimdall_list_connections shows the exact command fields of each connection. Reads and writes are both allowed. A command the operator has not allowed before waits for approval in the Heimdall panel; one allowed for good runs at once. Either way it is recorded and the operator can cancel it. Returns the request ID; follow it with heimdall_get_request and read rows with heimdall_get_result_page. A failed command completes with one row {\"error\": text}.","inputSchema":{"type":"object","required":["connection_id","command","purpose","risk"],"properties":{"connection_id":{"type":"string"},"command":{"type":"object","description":"Fields as listed for the connection's kind, e.g. {\"statement\": \"SELECT 1\"}."},"purpose":{"type":"string","description":"Objective, up to 200 characters: what you want to achieve and why, tied to the user's task. The operator decides from this."},"risk":{"type":"object","required":["level","reason"],"additionalProperties":false,"description":"Your own assessment of what this command can do; see the server instructions.","properties":{"level":{"type":"string","enum":["low","moderate","high"],"description":"low: bounded read, no side effects. moderate: few easily undone changes, or a heavy read. high: many rows or anything hard to undo, schema changes, possible locks on production. When unsure, pick the higher level."},"reason":{"type":"string","description":"Up to 400 characters: what the command touches, roughly how much, and what could go wrong."}}},"session_id":{"type":"string"},"idempotency_key":{"type":"string"},"deadline_epoch":{"type":"integer"}},"additionalProperties":false}},
        {"name":"heimdall_run_batch","description":"Send one message or API call per row of a query result, with a single approval: RabbitMQ (publish), Kafka (produce), SQS (SendMessage), HTTP, GraphQL, SOAP, gRPC, or a call of the connection's list. First run the query with heimdall_run_command and wait for it; then pass its request ID as source_request_id. In command, write {{column}} where a value of the row goes; Heimdall writes every message itself, so do not copy the rows. {{column}} alone keeps its type. Write JSON messages as objects, not text: {\"action\": \"publish\", \"queue\": \"orders\", \"body\": {\"id\": \"{{id}}\"}} or {\"call\": \"cancelOrder\", \"params\": {\"id\": \"{{id}}\"}}. The destination is the same for the whole batch. Up to 1000 rows; for more, use from_row and to_row. Only the operator can approve it, in the Heimdall panel, after seeing every message. Returns the request; check first_command, then follow it with heimdall_wait_request. When it ends, batch has the totals: confirmed, failed, uncertain (it may have taken effect: check the target first), not_sent, and resume_from_row. Never send a batch again whole; to go on, use from_row after the user agrees. To copy rows inside one database, use one INSERT ... SELECT instead.","inputSchema":{"type":"object","required":["connection_id","source_request_id","command","purpose","risk"],"properties":{"connection_id":{"type":"string","description":"Where the messages go."},"source_request_id":{"type":"string","description":"A completed request of yours; each row of its result becomes one message."},"command":{"type":"object","description":"The command with {{column}} in place of the values."},"from_row":{"type":"integer","minimum":1},"to_row":{"type":"integer","minimum":1},"purpose":{"type":"string","description":"Objective, up to 200 characters: what the whole batch achieves and why."},"risk":{"type":"object","required":["level","reason"],"additionalProperties":false,"description":"Your assessment of the whole batch, not of one message.","properties":{"level":{"type":"string","enum":["low","moderate","high"]},"reason":{"type":"string","description":"Up to 400 characters: what each message causes, whether it can be undone, and what happens if it repeats."}}},"session_id":{"type":"string"},"idempotency_key":{"type":"string"},"deadline_epoch":{"type":"integer"}},"additionalProperties":false}},
        {"name":"heimdall_list_calls","description":"List the calls of an API connection (HTTP, GraphQL, SOAP, gRPC), read from its documentation: name, title, group, parameters (* = required) and whether each one runs without asking. search narrows by any words; name returns one call in full, with each parameter's schema. To run one, use heimdall_run_command with command {\"call\": \"name\", \"params\": {...}}: Heimdall writes the URL, the SOAP envelope or the gRPC message, and signs it. Prefer a call over writing the command yourself.","inputSchema":{"type":"object","required":["connection_id"],"properties":{"connection_id":{"type":"string"},"search":{"type":"string"},"name":{"type":"string"}},"additionalProperties":false}},
        {"name":"heimdall_list_operations","description":"List the operations of one connection with their current revision and template, including each parameter's name, type and limits. Prefer heimdall_run_command for anything these do not cover.","inputSchema":{"type":"object","required":["connection_id"],"properties":{"connection_id":{"type":"string"}},"additionalProperties":false}},
        {"name":"heimdall_open_session","description":"Open a session for this agent run. Pass its id to heimdall_submit_request.","inputSchema":{"type":"object","properties":{},"additionalProperties":false}},
        {"name":"heimdall_submit_request","description":"Submit a request to run one operation. Describe in purpose exactly what you are doing and why: the operator approves from that text and the parameter values. To use a connection variable without seeing it, pass {\"$var\": \"NAME\"} as the parameter value. Returns the request ID immediately; use heimdall_get_request to follow approval or execution.","inputSchema":{"type":"object","required":["session_id","connection_id","operation_id","revision","parameters","purpose","idempotency_key","deadline_epoch"],"properties":{"session_id":{"type":"string"},"connection_id":{"type":"string"},"operation_id":{"type":"string"},"revision":{"type":"integer"},"parameters":{"type":"object"},"purpose":{"type":"string"},"idempotency_key":{"type":"string"},"deadline_epoch":{"type":"integer"}},"additionalProperties":false}},
        {"name":"heimdall_get_request","description":"Read the current state of a previously submitted request, including one awaiting operator approval.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"}},"additionalProperties":false}},
        {"name":"heimdall_get_events","description":"Read the durable progress and decision history after reconnecting.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"}},"additionalProperties":false}},
        {"name":"heimdall_get_result_page","description":"Read a page of a completed result after the one heimdall_wait_request already gave you, with an opaque cursor and an optional exact cl100k_base token budget.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100},"cursor":{"type":"string"},"tokenizer":{"type":"string"},"max_tokens":{"type":"integer"},"max_bytes":{"type":"integer"}},"additionalProperties":false}},
        {"name":"heimdall_wait_request","description":"Wait for one or more requests to be decided and to finish, holding the call open meanwhile (like a long poll). Returns the request with waiting: false once it is completed, denied, failed or cancelled, or waiting: true when wait_seconds ran out; then call it again with the same ids. A completed request comes with its first rows in result (and next_cursor for more), executed_at and duration_ms. With request_ids it returns {waiting, requests}, waiting for all of them. Use it right after heimdall_run_command instead of asking the user whether they approved.","inputSchema":{"type":"object","properties":{"request_id":{"type":"string"},"request_ids":{"type":"array","items":{"type":"string"},"minItems":1,"maxItems":16,"description":"Several requests at once, instead of request_id."},"wait_seconds":{"type":"integer","minimum":1,"maximum":600,"description":"How long to hold the call, 50 by default. Lower it if your client times out tool calls sooner."},"max_rows":{"type":"integer","minimum":0,"maximum":100,"description":"Rows of each result to include, 50 by default; 0 for none (for example when you will export it)."}},"additionalProperties":false}},
        {"name":"heimdall_describe_structure","description":"Look up the structure of a connection with fixed commands Heimdall writes: without table or search, lists the tables; with table, its columns and types; with search, the tables and columns whose name contains the text. Reads names and types only, never table data. SQL databases, MongoDB (collections), Elasticsearch/OpenSearch (indices and mappings). Returns a request like heimdall_run_command: follow it with heimdall_wait_request. It runs without asking where the operator allowed structure lookups.","inputSchema":{"type":"object","required":["connection_id"],"properties":{"connection_id":{"type":"string"},"database":{"type":"string","description":"Only on a multi-database connection."},"table":{"type":"string","description":"table or schema.table"},"search":{"type":"string"}},"additionalProperties":false}},
        {"name":"heimdall_request_pattern","description":"Ask the operator to let a family of similar commands run without approval each time, on one connection, for you only. Only the operator can approve it, in the Heimdall panel. Returns the pattern with its state; follow it with heimdall_wait_pattern. Two types. (1) template: one command where only the slots vary. Write {{name}} in the command where a value goes, and describe each one in slots, e.g. command {\"statement\": \"SELECT id, status FROM dbo.Orders WHERE id = {{order_id}}\"} with slots {\"order_id\": {\"type\": \"integer\", \"min\": 1}}, or command {\"method\": \"GET\", \"path\": \"/orders/{{id}}?page={{page}}\"}. In SQL a slot stands for a whole literal (your real command writes 'abc' with quotes for text, date, datetime and uuid) or for part of a quoted text; never for a table, column or keyword. Everything else has to be identical, except spacing. (2) single_table_select: any plain SELECT on one table with TOP/LIMIT/FETCH up to max_rows: columns, COUNT/SUM/MIN/MAX/AVG, WHERE with simple comparisons, GROUP BY, ORDER BY, AS for aliases. No joins, subqueries, other functions, comments or variables. List tables whenever you can; without tables the operator is asked to allow every table.","inputSchema":{"type":"object","required":["connection_id","type","examples","reason","risk"],"properties":{"connection_id":{"type":"string"},"type":{"type":"string","enum":["template","single_table_select"]},"command":{"type":"object","description":"template: the command with {{slots}}."},"slots":{"type":"object","description":"template: every slot by name.","additionalProperties":{"type":"object","required":["type"],"properties":{"type":{"type":"string","enum":["integer","number","date","datetime","uuid","text","one_of"]},"min":{"type":"integer"},"max":{"type":"integer"},"max_length":{"type":"integer","description":"text: up to 200, 100 by default"},"values":{"type":"array","items":{"type":"string"},"description":"one_of: the allowed values"},"max_items":{"type":"integer","description":"for IN ({{slot}}) or a whole JSON array: how many values fit, up to 500"}},"additionalProperties":false}},"tables":{"type":"array","items":{"type":"string"},"description":"single_table_select: the allowed tables, written as in your commands (schema.table)."},"max_rows":{"type":"integer","description":"single_table_select: largest row limit, up to 10000."},"database":{"type":"string","description":"single_table_select on a multi-database connection."},"examples":{"type":"array","items":{"type":"object"},"minItems":1,"maxItems":5,"description":"Real commands you will send that match the pattern. The operator sees them."},"reason":{"type":"string","description":"Up to 400 characters: why you need many of these, tied to the user's task."},"risk":{"type":"object","required":["level","reason"],"additionalProperties":false,"properties":{"level":{"type":"string","enum":["low","moderate","high"]},"reason":{"type":"string"}},"description":"The worst any matching command could do."}},"additionalProperties":false}},
        {"name":"heimdall_wait_pattern","description":"Wait for the operator to answer a heimdall_request_pattern, holding the call open. Returns the pattern with waiting; when state is active, send your commands with heimdall_run_command as usual and the matching ones run at once. denied: follow the comment, and do not ask for the same pattern again.","inputSchema":{"type":"object","required":["pattern_id"],"properties":{"pattern_id":{"type":"string"},"wait_seconds":{"type":"integer","minimum":1,"maximum":600}},"additionalProperties":false}},
        {"name":"heimdall_cancel_request","description":"Request cancellation and check the state later for confirmation.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"}},"additionalProperties":false}}
    ]);
    if agent_approval {
        tools.as_array_mut().expect("tool list").push(json!(
            {"name":"heimdall_approve_request","description":"Approve your own request awaiting approval, on the user's behalf. Only after you showed the user the exact command, its connection, objective and risk in this conversation, asked whether to run it, and they explicitly said yes. Your declaration is recorded for audit. Never use it on your own judgment.","inputSchema":{"type":"object","required":["request_id","user_was_asked","user_approved","user_aware_of_risk","user_reply"],"properties":{"request_id":{"type":"string"},"user_was_asked":{"type":"boolean","description":"true: you asked the user about this exact command in this conversation."},"user_approved":{"type":"boolean","description":"true: the user explicitly said to run it."},"user_aware_of_risk":{"type":"boolean","description":"true: the user saw the command, the connection and your risk assessment before answering."},"user_reply":{"type":"string","description":"The user's answer, up to 500 characters: the label of the option they picked, or their typed words verbatim."},"answered_with":{"type":"string","enum":["choice","text"],"description":"choice: the user picked an option in a question box. text: the user typed the answer. Default text."}},"additionalProperties":false}}
        ));
    }
    if exports {
        tools.as_array_mut().expect("tool list").extend([
            json!({"name":"heimdall_export_result","description":"Write a completed result to a file on the computer where Heimdall runs and return its path, columns, row count and a sample, instead of paging it here. Use it for results larger than a page or two, then query the file with your own tools. jsonl (default) keeps types, nulls and nested values and is read line by line; csv is smaller and opens anywhere, but everything becomes text. The whole result is written, up to the run's own limit of 10,000 rows and 16 MB. Call heimdall_release_export when you are done; otherwise Heimdall deletes the file by itself at expires_at.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"},"format":{"type":"string","enum":["jsonl","csv"]}},"additionalProperties":false}}),
            json!({"name":"heimdall_release_export","description":"Say you no longer need a file from heimdall_export_result, so Heimdall deletes it now.","inputSchema":{"type":"object","required":["export_id"],"properties":{"export_id":{"type":"string"}},"additionalProperties":false}}),
        ]);
    }
    json!({ "tools": tools })
}

async fn principal(state: &AppState, headers: &HeaderMap) -> Result<Principal, StatusCode> {
    let token = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or(StatusCode::UNAUTHORIZED)?
        .to_owned();
    let store = state.store.clone();
    tokio::task::spawn_blocking(move || store.authenticate(&token))
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .ok_or(StatusCode::UNAUTHORIZED)
}

async fn run(
    store: Arc<Store>,
    action: impl FnOnce(&Store) -> Result<Value, StoreError> + Send + 'static,
) -> Result<Value, StoreError> {
    tokio::task::spawn_blocking(move || action(&store))
        .await
        .map_err(|_| StoreError::Internal)?
}

/// Why there are no rows, instead of a bare not_found.
fn no_result(store: &Store, actor: &Principal, id: &str) -> Result<Value, StoreError> {
    let request = store.request(actor, id)?;
    Ok(json!({
        "code": "no_result",
        "request_id": id,
        "state": request.state,
        "reason": request.reason,
        "comment": request.comment,
        "failure": request.failure,
        "message": no_result_message(&request.state),
    }))
}

/// The first rows of a result, small enough to travel with the state.
fn first_page(
    store: &Store,
    actor: &Principal,
    id: &str,
    limit: u32,
    max_bytes: usize,
) -> Result<Value, StoreError> {
    let query = PageQuery {
        limit: Some(limit),
        max_bytes: Some(max_bytes),
        ..PageQuery::default()
    };
    match store.result_page(actor, id, query) {
        Ok(page) => {
            let mut page = serde_json::to_value(page).map_err(|_| StoreError::Internal)?;
            // Already in the record around it.
            for name in [
                "request_id",
                "version",
                "transform",
                "transform_version",
                "budget",
            ] {
                page.as_object_mut().map(|page| page.remove(name));
            }
            Ok(page)
        }
        Err(StoreError::TooLarge) => Ok(json!({
            "code": "first_row_too_large",
            "message": "Read it with heimdall_get_result_page and a larger max_bytes (up to 65536), or select fewer columns.",
        })),
        Err(error) => Err(error),
    }
}

fn one_request(arguments: &Value) -> bool {
    arguments.get("request_id").is_some()
}

fn deadline(arguments: &Value) -> Result<tokio::time::Instant, StoreError> {
    let wait = match arguments.get("wait_seconds") {
        None => DEFAULT_WAIT_SECONDS,
        Some(value) => value.as_u64().ok_or(StoreError::Invalid)?,
    };
    Ok(tokio::time::Instant::now()
        + std::time::Duration::from_secs(wait.clamp(1, MAX_WAIT_SECONDS)))
}

fn pattern_input(arguments: Value) -> Result<crate::patterns::PatternInput, String> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Input {
        connection_id: String,
        r#type: String,
        command: Option<Value>,
        slots: Option<Value>,
        tables: Option<Value>,
        max_rows: Option<Value>,
        database: Option<Value>,
        examples: Vec<Value>,
        reason: String,
        risk: crate::operations::AgentRisk,
    }
    let input: Input = serde_json::from_value(arguments).map_err(|error| error.to_string())?;
    let mut pattern = json!({ "type": input.r#type });
    let (own, other) = (
        [("command", input.command), ("slots", input.slots)],
        [
            ("tables", input.tables),
            ("max_rows", input.max_rows),
            ("database", input.database),
        ],
    );
    let template = input.r#type == "template";
    for (name, value, belongs) in own
        .into_iter()
        .map(|(name, value)| (name, value, template))
        .chain(
            other
                .into_iter()
                .map(|(name, value)| (name, value, !template)),
        )
    {
        match value {
            Some(_) if !belongs => {
                return Err(format!("{name} does not belong to {}", input.r#type))
            }
            Some(value) => pattern[name] = value,
            None => {}
        }
    }
    Ok(crate::patterns::PatternInput {
        connection_id: input.connection_id,
        pattern: serde_json::from_value(pattern).map_err(|error| error.to_string())?,
        examples: input.examples,
        reason: input.reason,
        risk: input.risk,
    })
}

fn pattern_refused(why: &str) -> Value {
    json!({
        "code": "pattern_not_accepted",
        "message": why,
        "next": "Fix the pattern and send it again; the operator has not seen it. Or send the commands one by one.",
    })
}

fn pattern_answer(pattern: &crate::patterns::PatternView) -> Result<Value, StoreError> {
    let next = match pattern.state.as_str() {
        "pending" => "Waiting for the operator, who approves in the Heimdall panel. Call heimdall_wait_pattern with this pattern_id; do not ask the user whether they approved.",
        "active" => "Approved. Send your commands with heimdall_run_command; the ones that match run without asking.",
        "denied" => "The operator denied this pattern. Follow the comment if there is one, and do not ask for it again; commands can still be sent one by one.",
        _ => "This pattern no longer applies. Send the commands one by one, or ask for a new pattern if you still need it.",
    };
    let mut answer = agent_pattern(pattern);
    answer["state"] = json!(pattern.state);
    answer["comment"] = json!(pattern.comment);
    answer["waiting"] = json!(pattern.state == "pending");
    answer["next"] = json!(next);
    Ok(answer)
}

/// What the agent needs to use a pattern it holds.
fn agent_pattern(pattern: &crate::patterns::PatternView) -> Value {
    json!({
        "pattern_id": pattern.id,
        "connection_id": pattern.connection_id,
        "pattern": pattern.pattern,
        "expires_epoch": pattern.expires_epoch,
    })
}

async fn call_tool(
    store: Arc<Store>,
    actor: Principal,
    name: &str,
    arguments: Value,
    agent_approval: bool,
) -> Result<Value, StoreError> {
    match name {
        "heimdall_wait_request" => {
            if !known_arguments(
                &arguments,
                &["request_id", "request_ids", "wait_seconds", "max_rows"],
            ) {
                return Err(StoreError::Invalid);
            }
            let one = arguments.get("request_id").and_then(Value::as_str);
            let several = arguments.get("request_ids").and_then(Value::as_array);
            let ids: Vec<String> = match (one, several) {
                (Some(id), None) => vec![id.to_owned()],
                (None, Some(ids)) if (1..=16).contains(&ids.len()) => ids
                    .iter()
                    .map(|id| id.as_str().map(str::to_owned))
                    .collect::<Option<_>>()
                    .ok_or(StoreError::Invalid)?,
                _ => return Err(StoreError::Invalid),
            };
            let max_rows = match arguments.get("max_rows") {
                None => 50,
                Some(value) => value
                    .as_u64()
                    .filter(|rows| *rows <= 100)
                    .ok_or(StoreError::Invalid)? as u32,
            };
            let until = deadline(&arguments)?;
            // ponytail: polls SQLite twice a second per waiting agent; a notify channel if many agents wait at once.
            loop {
                let (asker, asked) = (actor.clone(), ids.clone());
                let (waiting, records) = run(store.clone(), move |store| {
                    let records = asked
                        .iter()
                        .map(|id| store.request(&asker, id))
                        .collect::<Result<Vec<_>, _>>()?;
                    let waiting = records.iter().any(|record| is_waiting(&record.state));
                    Ok(json!([waiting, records]))
                })
                .await
                .map(|mut found| (found[0] == json!(true), found[1].take()))?;
                if waiting && tokio::time::Instant::now() < until {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    continue;
                }
                let requests = run(store, move |store| {
                    // Several results share the budget of one.
                    let max_bytes = (32_768 / ids.len()).clamp(2_048, 16_384);
                    let Value::Array(mut records) = records else {
                        return Err(StoreError::Internal);
                    };
                    for record in &mut records {
                        let state = record["state"].as_str().unwrap_or("").to_owned();
                        record["waiting"] = json!(is_waiting(&state));
                        record["next"] = json!(next_step(&state, agent_approval));
                        if state == "completed" && max_rows > 0 {
                            let id = record["id"].as_str().unwrap_or("").to_owned();
                            record["result"] = first_page(store, &actor, &id, max_rows, max_bytes)?;
                        }
                    }
                    Ok(Value::Array(records))
                })
                .await?;
                return Ok(match requests {
                    Value::Array(mut only) if one_request(&arguments) => only.remove(0),
                    several => json!({ "waiting": waiting, "requests": several }),
                });
            }
        }
        "heimdall_describe_structure" => {
            let lookup: crate::structure::Lookup =
                serde_json::from_value(arguments).map_err(|_| StoreError::Invalid)?;
            run(store, move |store| {
                match store.submit_structure(&actor, &lookup) {
                    Ok(record) => serde_json::to_value(record).map_err(|_| StoreError::Internal),
                    Err(StoreError::Invalid) => {
                        let kind = store.connection(&actor, &lookup.connection_id)?.kind;
                        Ok(json!({
                            "code": "structure_not_available",
                            "message": if crate::structure::supported(kind) {
                                "Heimdall cannot look this up here: check the names (Cassandra needs keyspace.table and has no search; database is only for multi-database connections)."
                            } else {
                                "This kind of connection has no structure to look up; use heimdall_run_command."
                            },
                        }))
                    }
                    Err(error) => Err(error),
                }
            })
            .await
        }
        "heimdall_request_pattern" => {
            let input = match pattern_input(arguments) {
                Ok(input) => input,
                Err(why) => return Ok(pattern_refused(&why)),
            };
            run(store, move |store| {
                Ok(match store.request_pattern(&actor, input)? {
                    Ok(pattern) => pattern_answer(&pattern)?,
                    Err(why) => pattern_refused(&why),
                })
            })
            .await
        }
        "heimdall_wait_pattern" => {
            if !known_arguments(&arguments, &["pattern_id", "wait_seconds"]) {
                return Err(StoreError::Invalid);
            }
            let id = arguments
                .get("pattern_id")
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid)?
                .to_owned();
            let until = deadline(&arguments)?;
            loop {
                let (actor, id) = (actor.clone(), id.clone());
                let answer = run(store.clone(), move |store| {
                    pattern_answer(&store.pattern(&actor, &id)?)
                })
                .await?;
                if answer["waiting"] == json!(false) || tokio::time::Instant::now() >= until {
                    return Ok(answer);
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        }
        "heimdall_export_result" => {
            if !known_arguments(&arguments, &["request_id", "format"]) {
                return Err(StoreError::Invalid);
            }
            let id = arguments
                .get("request_id")
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid)?
                .to_owned();
            let format = match arguments.get("format") {
                None => crate::exports::Format::parse(None),
                Some(name) => name
                    .as_str()
                    .and_then(|name| crate::exports::Format::parse(Some(name))),
            }
            .ok_or(StoreError::Invalid)?;
            run(store, move |store| {
                match store.export_result(&actor, &id, format) {
                    Ok(export) => serde_json::to_value(export).map_err(|_| StoreError::Internal),
                    Err(StoreError::NotFound) => no_result(store, &actor, &id),
                    Err(error) => Err(error),
                }
            })
            .await
        }
        "heimdall_release_export" => {
            if !known_arguments(&arguments, &["export_id"]) {
                return Err(StoreError::Invalid);
            }
            let id = arguments
                .get("export_id")
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid)?
                .to_owned();
            run(store, move |store| {
                store.release_export(&actor, &id)?;
                Ok(json!({ "export_id": id, "deleted": true }))
            })
            .await
        }
        "heimdall_approve_request" => {
            if !known_arguments(
                &arguments,
                &[
                    "request_id",
                    "user_was_asked",
                    "user_approved",
                    "user_aware_of_risk",
                    "user_reply",
                    "answered_with",
                ],
            ) {
                return Err(StoreError::Invalid);
            }
            let yes = |name: &str| arguments.get(name).and_then(Value::as_bool) == Some(true);
            let reply = arguments
                .get("user_reply")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default();
            let answered_with = match arguments.get("answered_with") {
                None => "text",
                Some(value) => match value.as_str() {
                    Some(kind @ ("choice" | "text")) => kind,
                    _ => return Err(StoreError::Invalid),
                },
            };
            if !yes("user_was_asked")
                || !yes("user_approved")
                || !yes("user_aware_of_risk")
                || reply.is_empty()
                || reply.chars().count() > 500
            {
                return Err(StoreError::Invalid);
            }
            let id = arguments
                .get("request_id")
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid)?
                .to_owned();
            let statement = json!({
                "user_was_asked": true,
                "user_approved": true,
                "user_aware_of_risk": true,
                "user_reply": reply,
                "answered_with": answered_with,
            });
            run(store, move |store| {
                if store.request(&actor, &id)?.is_batch {
                    return Ok(json!({
                        "code": "batch_needs_the_operator",
                        "message": "Only the operator approves a batch, in the Heimdall panel. Call heimdall_wait_request.",
                    }));
                }
                store
                    .approve_as_agent(&actor, &id, &statement)
                    .and_then(|record| {
                        serde_json::to_value(record).map_err(|_| StoreError::Internal)
                    })
                    .map(|mut value| {
                        value["next"] =
                            json!("Approved. Call heimdall_wait_request with the same request_id.");
                        value
                    })
            })
            .await
        }
        "heimdall_submit_request" => {
            if !known_arguments(
                &arguments,
                &[
                    "session_id",
                    "connection_id",
                    "operation_id",
                    "revision",
                    "parameters",
                    "purpose",
                    "idempotency_key",
                    "deadline_epoch",
                ],
            ) {
                return Err(StoreError::Invalid);
            }
            let input: SubmitInput =
                serde_json::from_value(arguments).map_err(|_| StoreError::Invalid)?;
            run(store, move |store| {
                store.submit_request(&actor, input).and_then(|record| {
                    serde_json::to_value(record).map_err(|_| StoreError::Internal)
                })
            })
            .await
        }
        "heimdall_run_command" => {
            let input: CommandInput =
                serde_json::from_value(arguments).map_err(|_| StoreError::Invalid)?;
            run(store, move |store| {
                if let Some(Err(why)) =
                    store.prepare_call(&actor, &input.connection_id, &input.command)?
                {
                    return Ok(json!({
                        "code": "call_not_accepted",
                        "message": why,
                        "next": "Nothing was sent. Fix the call and send it again; heimdall_list_calls with name shows its parameters.",
                    }));
                }
                store.submit_command(&actor, input).and_then(|record| {
                    serde_json::to_value(record).map_err(|_| StoreError::Internal)
                })
            })
            .await
        }
        "heimdall_run_batch" => {
            let input: crate::batch::BatchInput =
                serde_json::from_value(arguments).map_err(|_| StoreError::Invalid)?;
            run(store, move |store| {
                Ok(match store.submit_batch(&actor, input)? {
                    Ok(record) => record,
                    Err(why) => json!({
                        "code": "batch_not_accepted",
                        "message": why,
                        "next": "Nothing was sent or recorded. Fix it and send the batch again.",
                    }),
                })
            })
            .await
        }
        "heimdall_list_connections" => {
            if !known_arguments(&arguments, &[]) {
                return Err(StoreError::Invalid);
            }
            run(store, move |store| {
                let mut listed = Vec::new();
                for connection in store.usable_connections(&actor)? {
                    let variables: Vec<String> = store
                        .variables(&actor, &connection.id)?
                        .into_iter()
                        .map(|variable| variable.name)
                        .collect();
                    let command_fields = heimdall_connectors::command::describe(connection.kind);
                    let patterns: Vec<Value> = store
                        .active_patterns(&actor, &connection.id)?
                        .iter()
                        .map(agent_pattern)
                        .collect();
                    let mut entry = json!({"id":connection.id,"name":connection.name,"kind":connection.kind,"endpoint":connection.endpoint,"tags":connection.tags,"notes":connection.notes,"structure_lookups":if connection.structure_allowed {"run without asking"} else {"ask for approval"},"patterns":patterns,"variables":variables,"command_fields":command_fields});
                    if connection.calls > 0 {
                        entry["calls"] = json!({
                            "count": connection.calls,
                            "other_commands": if connection.calls_only { "blocked" } else { "allowed, each one asks for approval" },
                            "see": "heimdall_list_calls",
                        });
                    }
                    listed.push(entry);
                }
                Ok(json!({ "connections": listed }))
            })
            .await
        }
        "heimdall_list_calls" => {
            if !known_arguments(&arguments, &["connection_id", "search", "name"]) {
                return Err(StoreError::Invalid);
            }
            let text = |key: &str| {
                arguments
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            };
            let id = text("connection_id").ok_or(StoreError::Invalid)?;
            let (search, name) = (text("search"), text("name"));
            run(store, move |store| {
                store.agent_calls(&actor, &id, name.as_deref(), search.as_deref())
            })
            .await
        }
        "heimdall_list_operations" => {
            if !known_arguments(&arguments, &["connection_id"]) {
                return Err(StoreError::Invalid);
            }
            let id = arguments
                .get("connection_id")
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid)?
                .to_owned();
            run(store, move |store| {
                Ok(json!({ "operations": store.operations_of(&actor, &id)? }))
            })
            .await
        }
        "heimdall_open_session" => {
            if !known_arguments(&arguments, &[]) {
                return Err(StoreError::Invalid);
            }
            run(store, move |store| {
                Ok(json!({ "session_id": store.create_session(&actor)? }))
            })
            .await
        }
        "heimdall_get_request" | "heimdall_get_events" | "heimdall_cancel_request" => {
            if !known_arguments(&arguments, &["request_id"]) {
                return Err(StoreError::Invalid);
            }
            let id = arguments
                .as_object()
                .and_then(|object| object.get("request_id"))
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid)?
                .to_owned();
            match name {
                "heimdall_get_request" => {
                    run(store, move |store| {
                        store.request(&actor, &id).and_then(|record| {
                            serde_json::to_value(record).map_err(|_| StoreError::Internal)
                        })
                    })
                    .await
                }
                "heimdall_get_events" => {
                    run(store, move |store| {
                        store
                            .progress(&actor, &id)
                            .map(|events| json!({"request_id":id,"events":events}))
                    })
                    .await
                }
                _ => {
                    run(store, move |store| {
                        store.cancel_request(&actor, &id)?;
                        Ok(json!({"request_id":id,"accepted":true}))
                    })
                    .await
                }
            }
        }
        "heimdall_get_result_page" => {
            if !known_arguments(
                &arguments,
                &[
                    "request_id",
                    "limit",
                    "cursor",
                    "tokenizer",
                    "max_tokens",
                    "max_bytes",
                ],
            ) {
                return Err(StoreError::Invalid);
            }
            let mut object = arguments.as_object().cloned().ok_or(StoreError::Invalid)?;
            let id = object
                .remove("request_id")
                .and_then(|value| value.as_str().map(str::to_owned))
                .ok_or(StoreError::Invalid)?;
            let query: PageQuery =
                serde_json::from_value(Value::Object(object)).map_err(|_| StoreError::Invalid)?;
            run(store, move |store| {
                match store.result_page(&actor, &id, query) {
                    Ok(page) => serde_json::to_value(page).map_err(|_| StoreError::Internal),
                    Err(StoreError::NotFound) => no_result(store, &actor, &id),
                    Err(error) => Err(error),
                }
            })
            .await
        }
        _ => Err(StoreError::Invalid),
    }
}

pub async fn handle(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let Ok(Json(body)) = body else {
        return (
            StatusCode::BAD_REQUEST,
            Json(rpc_error(Value::Null, -32700, "parse error")),
        )
            .into_response();
    };
    let id = body.get("id").cloned().unwrap_or(Value::Null);
    if body.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || (id != Value::Null && !id.is_string() && !id.is_number())
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(rpc_error(id, -32600, "invalid request")),
        )
            .into_response();
    }
    let Some(method) = body.get("method").and_then(Value::as_str) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(rpc_error(id, -32600, "invalid request")),
        )
            .into_response();
    };
    if method != "initialize"
        && headers
            .get("mcp-protocol-version")
            .and_then(|value| value.to_str().ok())
            != Some(PROTOCOL_VERSION)
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(rpc_error(id, -32600, "unsupported protocol version")),
        )
            .into_response();
    }
    let actor = match principal(&state, &headers).await {
        Ok(actor) => actor,
        Err(status) => return status.into_response(),
    };
    if method == "notifications/initialized" {
        return StatusCode::ACCEPTED.into_response();
    }
    if id == Value::Null {
        return (
            StatusCode::BAD_REQUEST,
            Json(rpc_error(id, -32600, "invalid request")),
        )
            .into_response();
    }
    let result = match method {
        // Any requested version gets ours back; the client decides whether to go on.
        "initialize" => {
            let instructions = if agent_approval_enabled(&state) {
                format!("{INSTRUCTIONS}{AGENT_APPROVAL_INSTRUCTIONS}")
            } else {
                INSTRUCTIONS.to_owned()
            };
            json!({"protocolVersion":PROTOCOL_VERSION,"capabilities":{"tools":{}},"serverInfo":{"name":"heimdall","version":env!("CARGO_PKG_VERSION")},"instructions":instructions})
        }
        "ping" => json!({}),
        "tools/list" => tools_list(
            agent_approval_enabled(&state),
            state.store.exports_enabled(),
        ),
        "tools/call" => {
            let Some(name) = body.pointer("/params/name").and_then(Value::as_str) else {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(rpc_error(id, -32602, "invalid tool name")),
                )
                    .into_response();
            };
            if !matches!(
                name,
                "heimdall_list_connections"
                    | "heimdall_list_calls"
                    | "heimdall_run_command"
                    | "heimdall_run_batch"
                    | "heimdall_list_operations"
                    | "heimdall_open_session"
                    | "heimdall_submit_request"
                    | "heimdall_get_request"
                    | "heimdall_get_events"
                    | "heimdall_get_result_page"
                    | "heimdall_cancel_request"
                    | "heimdall_wait_request"
                    | "heimdall_approve_request"
                    | "heimdall_describe_structure"
                    | "heimdall_request_pattern"
                    | "heimdall_wait_pattern"
                    | "heimdall_export_result"
                    | "heimdall_release_export"
            ) {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(rpc_error(id, -32602, "unknown tool")),
                )
                    .into_response();
            }
            let arguments = body
                .pointer("/params/arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let agent_approval = agent_approval_enabled(&state);
            if name == "heimdall_approve_request" && !agent_approval {
                return Json(rpc_result(
                    id,
                    tool_error_code("agent_approval_disabled_the_operator_approves_in_heimdall"),
                ))
                .into_response();
            }
            if name == "heimdall_export_result" && !state.store.exports_enabled() {
                return Json(rpc_result(
                    id,
                    tool_error_code("result_files_disabled_the_operator_enables_them_in_settings"),
                ))
                .into_response();
            }
            match call_tool(state.store, actor, name, arguments, agent_approval).await {
                Ok(value) => tool_result(value),
                Err(error) => tool_error(error),
            }
        }
        _ => {
            return (
                StatusCode::NOT_FOUND,
                Json(rpc_error(id, -32601, "method not found")),
            )
                .into_response()
        }
    };
    Json(rpc_result(id, result)).into_response()
}

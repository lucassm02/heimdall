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

Never understate the risk to get approval faster: the operator sees the exact command. Split risky work into small steps, and read before you write (for example, count the rows an UPDATE will touch first). If the operator denies a command, stop and ask the user; do not resend it reworded.

Flow:
1. heimdall_list_connections to pick the connection and see the command fields of its kind. A database connection whose endpoint has an empty database is a multi-database connection: set the command's database field to the database to run in (for example, first list the databases: SELECT name FROM sys.databases on SQL Server, SHOW DATABASES on MySQL, SELECT datname FROM pg_database on PostgreSQL, {\"listDatabases\": 1} on MongoDB). A connection with a database set runs only there; leave database out.
2. heimdall_run_command. It returns at once with the request ID, usually in state awaiting_approval.
3. heimdall_wait_request with that ID. It holds the call open while the operator decides and the command runs, and returns when the request finishes or after wait_seconds. If it answers waiting: true, call heimdall_wait_request again with the same ID, and keep calling it until waiting is false. Waiting is normal: the operator approves in the Heimdall panel, outside this conversation.
4. completed: read the rows with heimdall_get_result_page. denied: stop and ask the user how to proceed. failed or cancelled: report it.

Do not ask the user whether they approved, and do not wait for them to type that they did: heimdall_wait_request finds out by itself. Tell the user once that the command is waiting for approval in Heimdall, then keep waiting. To send several related commands, send them all first and then wait for each one, so the operator can review them together.";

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
        "completed" => "Finished. Read the rows with heimdall_get_result_page.",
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
        "denied" => "The operator denied this request. It never ran, so it has no result. Do not resend it reworded; ask the user how to proceed.",
        "awaiting_approval" => "The request is still waiting for the operator. Poll heimdall_get_request and read the result once it is completed.",
        "queued" | "executing" => "The request is still running. Poll heimdall_get_request and read the result once it is completed.",
        "cancelled_confirmed" => "The request was cancelled and the target confirmed it stopped. There is no result.",
        "failed" => "The request did not finish (it failed or was cancelled before the target confirmed). There is no result; check heimdall_get_events.",
        _ => "This request has no result to read.",
    }
}

fn known_arguments(arguments: &Value, names: &[&str]) -> bool {
    arguments
        .as_object()
        .is_some_and(|object| object.keys().all(|name| names.contains(&name.as_str())))
}

fn tools_list(agent_approval: bool) -> Value {
    let mut tools = json!([
        {"name":"heimdall_list_connections","description":"List the connections this token may use: id, name, kind, non-secret endpoint, tags, the names of the connection's variables and the fields of a command for heimdall_run_command. Credentials and variable values are never returned. Pick the connection yourself (for example the one tagged staging rather than production).","inputSchema":{"type":"object","properties":{},"additionalProperties":false}},
        {"name":"heimdall_run_command","description":"Run any command you write yourself on a connection: SQL (statement), HTTP/REST (method, path, body, headers), GraphQL, SOAP, gRPC, MongoDB (command document), Redis (args), Memcached, DynamoDB/SQS (action + payload), S3/MinIO (method, path), SFTP (action: list|read|write|delete|mkdir|rmdir|rename|stat), RabbitMQ (action: publish|get), Kafka (action: produce|consume). heimdall_list_connections shows the exact command fields of each connection. Reads and writes are both allowed. A command the operator has not allowed before waits for approval in the Heimdall panel; one allowed for good runs at once. Either way it is recorded and the operator can cancel it. Returns the request ID; follow it with heimdall_get_request and read rows with heimdall_get_result_page. A failed command completes with one row {\"error\": text}.","inputSchema":{"type":"object","required":["connection_id","command","purpose","risk"],"properties":{"connection_id":{"type":"string"},"command":{"type":"object","description":"Fields as listed for the connection's kind, e.g. {\"statement\": \"SELECT 1\"}."},"purpose":{"type":"string","description":"Objective, up to 200 characters: what you want to achieve and why, tied to the user's task. The operator decides from this."},"risk":{"type":"object","required":["level","reason"],"additionalProperties":false,"description":"Your own assessment of what this command can do; see the server instructions.","properties":{"level":{"type":"string","enum":["low","moderate","high"],"description":"low: bounded read, no side effects. moderate: few easily undone changes, or a heavy read. high: many rows or anything hard to undo, schema changes, possible locks on production. When unsure, pick the higher level."},"reason":{"type":"string","description":"Up to 400 characters: what the command touches, roughly how much, and what could go wrong."}}},"session_id":{"type":"string"},"idempotency_key":{"type":"string"},"deadline_epoch":{"type":"integer"}},"additionalProperties":false}},
        {"name":"heimdall_list_operations","description":"List the operations of one connection with their current revision and template, including each parameter's name, type and limits. Prefer heimdall_run_command for anything these do not cover.","inputSchema":{"type":"object","required":["connection_id"],"properties":{"connection_id":{"type":"string"}},"additionalProperties":false}},
        {"name":"heimdall_open_session","description":"Open a session for this agent run. Pass its id to heimdall_submit_request.","inputSchema":{"type":"object","properties":{},"additionalProperties":false}},
        {"name":"heimdall_submit_request","description":"Submit a request to run one operation. Describe in purpose exactly what you are doing and why: the operator approves from that text and the parameter values. To use a connection variable without seeing it, pass {\"$var\": \"NAME\"} as the parameter value. Returns the request ID immediately; use heimdall_get_request to follow approval or execution.","inputSchema":{"type":"object","required":["session_id","connection_id","operation_id","revision","parameters","purpose","idempotency_key","deadline_epoch"],"properties":{"session_id":{"type":"string"},"connection_id":{"type":"string"},"operation_id":{"type":"string"},"revision":{"type":"integer"},"parameters":{"type":"object"},"purpose":{"type":"string"},"idempotency_key":{"type":"string"},"deadline_epoch":{"type":"integer"}},"additionalProperties":false}},
        {"name":"heimdall_get_request","description":"Read the current state of a previously submitted request, including one awaiting operator approval.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"}},"additionalProperties":false}},
        {"name":"heimdall_get_events","description":"Read the durable progress and decision history after reconnecting.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"}},"additionalProperties":false}},
        {"name":"heimdall_get_result_page","description":"Read a completed, inspected result page with an opaque cursor and an optional exact cl100k_base token budget.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100},"cursor":{"type":"string"},"tokenizer":{"type":"string"},"max_tokens":{"type":"integer"},"max_bytes":{"type":"integer"}},"additionalProperties":false}},
        {"name":"heimdall_wait_request","description":"Wait for a request to be decided and to finish, holding the call open meanwhile (like a long poll). Returns the request with waiting: false once it is completed, denied, failed or cancelled, or waiting: true when wait_seconds ran out; then call it again with the same request_id. Use it right after heimdall_run_command instead of asking the user whether they approved.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"},"wait_seconds":{"type":"integer","minimum":1,"maximum":600,"description":"How long to hold the call, 50 by default. Lower it if your client times out tool calls sooner."}},"additionalProperties":false}},
        {"name":"heimdall_cancel_request","description":"Request cancellation and check the state later for confirmation.","inputSchema":{"type":"object","required":["request_id"],"properties":{"request_id":{"type":"string"}},"additionalProperties":false}}
    ]);
    if agent_approval {
        tools.as_array_mut().expect("tool list").push(json!(
            {"name":"heimdall_approve_request","description":"Approve your own request awaiting approval, on the user's behalf. Only after you showed the user the exact command, its connection, objective and risk in this conversation, asked whether to run it, and they explicitly said yes. Your declaration is recorded for audit. Never use it on your own judgment.","inputSchema":{"type":"object","required":["request_id","user_was_asked","user_approved","user_aware_of_risk","user_reply"],"properties":{"request_id":{"type":"string"},"user_was_asked":{"type":"boolean","description":"true: you asked the user about this exact command in this conversation."},"user_approved":{"type":"boolean","description":"true: the user explicitly said to run it."},"user_aware_of_risk":{"type":"boolean","description":"true: the user saw the command, the connection and your risk assessment before answering."},"user_reply":{"type":"string","description":"The user's answer, up to 500 characters: the label of the option they picked, or their typed words verbatim."},"answered_with":{"type":"string","enum":["choice","text"],"description":"choice: the user picked an option in a question box. text: the user typed the answer. Default text."}},"additionalProperties":false}}
        ));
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

async fn call_tool(
    store: Arc<Store>,
    actor: Principal,
    name: &str,
    arguments: Value,
    agent_approval: bool,
) -> Result<Value, StoreError> {
    match name {
        "heimdall_wait_request" => {
            if !known_arguments(&arguments, &["request_id", "wait_seconds"]) {
                return Err(StoreError::Invalid);
            }
            let id = arguments
                .get("request_id")
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid)?
                .to_owned();
            let wait = match arguments.get("wait_seconds") {
                None => DEFAULT_WAIT_SECONDS,
                Some(value) => value.as_u64().ok_or(StoreError::Invalid)?,
            }
            .clamp(1, MAX_WAIT_SECONDS);
            let until = tokio::time::Instant::now() + std::time::Duration::from_secs(wait);
            // ponytail: polls SQLite twice a second per waiting agent; a notify channel if many agents wait at once.
            loop {
                let (actor, id) = (actor.clone(), id.clone());
                let store = store.clone();
                let record = tokio::task::spawn_blocking(move || store.request(&actor, &id))
                    .await
                    .map_err(|_| StoreError::Internal)??;
                let waiting = is_waiting(&record.state);
                if !waiting || tokio::time::Instant::now() >= until {
                    let next = next_step(&record.state, agent_approval);
                    let mut value =
                        serde_json::to_value(record).map_err(|_| StoreError::Internal)?;
                    value["waiting"] = json!(waiting);
                    value["next"] = json!(next);
                    return Ok(value);
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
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
                store.submit_command(&actor, input).and_then(|record| {
                    serde_json::to_value(record).map_err(|_| StoreError::Internal)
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
                    listed.push(json!({"id":connection.id,"name":connection.name,"kind":connection.kind,"endpoint":connection.endpoint,"tags":connection.tags,"variables":variables,"command_fields":command_fields}));
                }
                Ok(json!({ "connections": listed }))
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
                    // Say why there are no rows instead of a bare not_found.
                    Err(StoreError::NotFound) => {
                        let request = store.request(&actor, &id)?;
                        Ok(json!({
                            "code": "no_result",
                            "request_id": id,
                            "state": request.state,
                            "reason": request.reason,
                            "message": no_result_message(&request.state),
                        }))
                    }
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
        "tools/list" => tools_list(agent_approval_enabled(&state)),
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
                    | "heimdall_run_command"
                    | "heimdall_list_operations"
                    | "heimdall_open_session"
                    | "heimdall_submit_request"
                    | "heimdall_get_request"
                    | "heimdall_get_events"
                    | "heimdall_get_result_page"
                    | "heimdall_cancel_request"
                    | "heimdall_wait_request"
                    | "heimdall_approve_request"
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

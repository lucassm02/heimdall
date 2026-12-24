//! A batch send: one message or call per row of a result, approved once. The gateway writes
//! every command before the approval (`render`); the worker sends exactly those (`run`).
use crate::{
    api::auth::{redact_text, Shared, SHARED},
    command::{canonical, dispatch, publish, valid, CommandError, CommandJob},
    kafka::KafkaEndpoint,
    rabbitmq::RabbitEndpoint,
};
use futures_util::future::join_all;
use lapin::publisher_confirm::Confirmation;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use serde_json::{json, Map, Value};
use std::time::{Duration, SystemTime};
use tokio::{
    sync::{mpsc, watch},
    time::{sleep_until, timeout, Instant},
};

/// Commands one approval may cover, and their size together.
pub const MAX_ITEMS: usize = 1000;
pub const MAX_BYTES: usize = 4 * 1024 * 1024;
/// ponytail: the same pace for every API; a setting of the connection if one needs another.
const API_PACE: Duration = Duration::from_millis(100);
const API_TIMEOUT: Duration = Duration::from_secs(60);
const API_ERRORS_IN_A_ROW: usize = 5;
/// Times an API may ask to wait for the same call, and the longest wait it gets.
const API_WAITS: u32 = 5;
const API_LONGEST_WAIT: u64 = 300;
const CONFIRM_TIMEOUT: Duration = Duration::from_secs(30);
/// What is kept of each answer: a thousand of them fit in one result.
const MAX_ANSWER: usize = 8 * 1024;

pub fn supports(kind: &str) -> bool {
    is_queue(kind) || is_api(kind)
}

fn is_queue(kind: &str) -> bool {
    matches!(kind, "rabbitmq" | "kafka" | "sqs")
}

fn is_api(kind: &str) -> bool {
    matches!(kind, "http" | "graphql" | "soap" | "grpc")
}

/// How many go out together. The first one always goes alone.
fn group_size(kind: &str, sent: usize) -> usize {
    match kind {
        _ if sent == 0 => 1,
        "rabbitmq" | "kafka" => 100,
        "sqs" => 10,
        _ => 1,
    }
}

/// Of the commands without an answer when the worker was lost, how many may have gone out.
pub fn in_flight(kind: &str, answered: usize) -> usize {
    group_size(kind, answered)
}

// --- Writing the commands -----------------------------------------------------------------

/// How a value goes into the place it was written for.
#[derive(Clone, Copy, PartialEq)]
enum Style {
    /// JSON: a lone `{{column}}` keeps its type.
    Json,
    Text,
    Path,
    Form,
    Xml,
}

const KEPT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// `text` cut at its `{{column}}`: the text before, the column, and what is left.
fn next_slot(text: &str) -> Option<(&str, &str, &str)> {
    let start = text.find("{{")?;
    let rest = &text[start + 2..];
    let end = rest.find("}}")?;
    let name = rest[..end].trim();
    (!name.is_empty() && !name.contains(['{', '}', '"', '\n']))
        .then(|| (&text[..start], name, &rest[end + 2..]))
}

fn has_slot(value: &Value) -> bool {
    match value {
        Value::String(text) => next_slot(text).is_some(),
        Value::Array(items) => items.iter().any(has_slot),
        Value::Object(map) => map.values().any(has_slot),
        _ => false,
    }
}

fn holds_variable(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.contains_key("$var") || map.values().any(holds_variable),
        Value::Array(items) => items.iter().any(holds_variable),
        _ => false,
    }
}

fn has_slot_in_name(value: &Value) -> bool {
    match value {
        Value::Object(map) => map
            .iter()
            .any(|(key, item)| next_slot(key).is_some() || has_slot_in_name(item)),
        Value::Array(items) => items.iter().any(has_slot_in_name),
        _ => false,
    }
}

/// How a text body takes values, or why it cannot.
fn body_style(body: &Value, headers: &Value) -> Result<Style, String> {
    let Some(text) = body.as_str().filter(|_| has_slot(body)) else {
        return Ok(Style::Json);
    };
    let form = headers.as_object().is_some_and(|map| {
        map.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("content-type")
                && value
                    .as_str()
                    .is_some_and(|value| value.contains("x-www-form-urlencoded"))
        })
    });
    match text.trim_start().chars().next() {
        // `{{column}}` alone also starts with a brace.
        Some('{' | '[') if !text.trim_start().starts_with("{{") => {
            Err("Write a JSON message as a JSON object, not as text, so Heimdall can escape each value.".into())
        }
        Some('<') => Ok(Style::Xml),
        _ if form => Ok(Style::Form),
        _ => Ok(Style::Json),
    }
}

/// Where values may go in each field. `None`: the field is the same for the whole batch.
fn style_of(kind: &str, field: &str, template: &Value) -> Result<Option<Style>, String> {
    Ok(match (kind, field) {
        ("rabbitmq", "body") | ("kafka", "value") => {
            Some(body_style(&template[field], &Value::Null)?)
        }
        ("kafka", "key") => Some(Style::Text),
        ("http", "path") => Some(Style::Path),
        ("http", "body") => Some(body_style(&template["body"], &template["headers"])?),
        ("http", "headers") | ("grpc", "metadata") => Some(Style::Text),
        ("graphql", "variables") | ("grpc", "message") => Some(Style::Json),
        ("soap", "envelope") => Some(Style::Xml),
        _ => None,
    })
}

/// Checks the template before any row is read. The error is for the agent.
pub fn check(kind: &str, template: &Value) -> Result<(), String> {
    let Some(fields) = template.as_object() else {
        return Err("command must be an object.".into());
    };
    if !has_slot(template) {
        return Err("command has no {{column}}, so every message would be the same. Write {{column}} where a value of the row goes.".into());
    }
    if has_slot_in_name(template) {
        return Err("{{column}} stands for a value, never for the name of a field.".into());
    }
    if fields.contains_key("call") {
        // The list of calls knows where each parameter goes.
        return if is_api(kind) && !has_slot(&template["call"]) {
            Ok(())
        } else {
            Err("call must be the name of one call of this connection.".into())
        };
    }
    let action = template["action"].as_str().unwrap_or("");
    let named = |field: &str| {
        template[field]
            .as_str()
            .is_some_and(|text| !text.is_empty())
    };
    match kind {
        "rabbitmq" if action != "publish" || !(named("queue") || named("exchange")) => {
            return Err("In RabbitMQ a batch is {\"action\": \"publish\", \"queue\" (or \"exchange\" and \"routing_key\"), \"body\"}.".into())
        }
        "kafka" if action != "produce" || !named("topic") => {
            return Err("In Kafka a batch is {\"action\": \"produce\", \"topic\", \"value\", optional \"key\"}.".into())
        }
        "sqs" if action != "SendMessage" || template["payload"]["QueueUrl"].as_str().is_none() => {
            return Err("In SQS a batch is {\"action\": \"SendMessage\", \"payload\": {\"QueueUrl\", \"MessageBody\", ...}}.".into())
        }
        _ => {}
    }
    if is_queue(kind) && holds_variable(template) {
        return Err("A batch to a queue cannot use connection variables.".into());
    }
    if kind == "sqs" {
        if has_slot(&template["payload"]["QueueUrl"]) {
            return Err("QueueUrl is the same for the whole batch.".into());
        }
        body_style(&template["payload"]["MessageBody"], &Value::Null)?;
        return Ok(());
    }
    for (name, value) in fields {
        if style_of(kind, name, template)?.is_none() && has_slot(value) {
            return Err(format!(
                "'{name}' is the same for the whole batch and cannot have {{{{column}}}}."
            ));
        }
    }
    Ok(())
}

/// A column, or a path inside a nested one (`address.city`).
fn cell<'a>(row: &'a Value, name: &str) -> Result<&'a Value, String> {
    let found = row
        .get(name)
        .or_else(|| name.split('.').try_fold(row, |value, part| value.get(part)));
    let Some(value) = found else {
        let columns: Vec<&str> = row
            .as_object()
            .into_iter()
            .flat_map(Map::keys)
            .map(String::as_str)
            .collect();
        return Err(format!(
            "the result has no column '{name}'. It has: {}.",
            columns.join(", ")
        ));
    };
    if holds_variable(value) {
        // Sent on, data that looks like a variable would be swapped for the secret itself.
        return Err(format!(
            "column '{name}' holds something written like a connection variable."
        ));
    }
    if was_cut(value) {
        return Err(format!(
            "column '{name}' was cut in the result because it is too long."
        ));
    }
    Ok(value)
}

fn was_cut(value: &Value) -> bool {
    match value {
        Value::String(text) => text.ends_with(crate::command::CUT),
        Value::Array(items) => items.iter().any(was_cut),
        Value::Object(map) => map.values().any(was_cut),
        _ => false,
    }
}

fn plain(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn fill(
    value: &Value,
    style: Style,
    row: &Value,
    empty: &mut Vec<String>,
) -> Result<Value, String> {
    Ok(match value {
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| fill(item, style, row, empty))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, item)| Ok((key.clone(), fill(item, style, row, empty)?)))
                .collect::<Result<_, String>>()?,
        ),
        Value::String(text) => {
            let mut note = |name: &str, found: &Value| {
                if matches!(found, Value::Null)
                    || found.as_str().is_some_and(|t| t.trim().is_empty())
                {
                    empty.push(name.to_owned());
                }
            };
            if let (Style::Json, Some(("", name, ""))) = (style, next_slot(text.trim())) {
                let found = cell(row, name)?;
                note(name, found);
                return Ok(found.clone());
            }
            let mut out = String::with_capacity(text.len());
            let mut rest = text.as_str();
            while let Some((before, name, after)) = next_slot(rest) {
                out.push_str(before);
                let found = cell(row, name)?;
                note(name, found);
                let text = plain(found);
                match style {
                    // An empty or a dot segment would call another address.
                    Style::Path if !out.contains('?') && matches!(text.trim(), "" | "." | "..") => {
                        return Err(format!(
                            "column '{name}' is empty, and it is part of the address."
                        ));
                    }
                    Style::Path | Style::Form => {
                        out.push_str(&utf8_percent_encode(&text, KEPT).to_string())
                    }
                    Style::Xml => out.push_str(&crate::api::wsdl::escape(&text)),
                    Style::Json | Style::Text => out.push_str(&text),
                }
                rest = after;
            }
            out.push_str(rest);
            Value::String(out)
        }
        other => other.clone(),
    })
}

/// Queues carry text: a JSON message is written out.
fn as_text(value: Value) -> Value {
    match value {
        Value::String(_) => value,
        Value::Null => json!(""),
        other => Value::String(other.to_string()),
    }
}

/// The command of one row, and the columns that were empty in it.
pub fn render(kind: &str, template: &Value, row: &Value) -> Result<(Value, Vec<String>), String> {
    let mut empty = Vec::new();
    let mut out = Map::new();
    for (name, value) in template.as_object().into_iter().flatten() {
        let filled = if template.get("call").is_some() {
            fill(value, Style::Json, row, &mut empty)?
        } else if kind == "sqs" && name == "payload" {
            let mut payload = Map::new();
            for (name, value) in value.as_object().into_iter().flatten() {
                let filled = if name == "MessageBody" {
                    as_text(fill(
                        value,
                        body_style(value, &Value::Null)?,
                        row,
                        &mut empty,
                    )?)
                } else {
                    fill(value, Style::Text, row, &mut empty)?
                };
                payload.insert(name.clone(), filled);
            }
            Value::Object(payload)
        } else {
            match style_of(kind, name, template)? {
                None => value.clone(),
                Some(style) => {
                    let filled = fill(value, style, row, &mut empty)?;
                    if matches!(
                        (kind, name.as_str()),
                        ("rabbitmq", "body") | ("kafka", "value")
                    ) {
                        as_text(filled)
                    } else {
                        filled
                    }
                }
            }
        };
        out.insert(name.clone(), filled);
    }
    if kind == "http" {
        let broken = |value: &Value| value.as_str().is_some_and(|v| v.contains(['\r', '\n']));
        if out
            .get("headers")
            .and_then(Value::as_object)
            .is_some_and(|headers| headers.values().any(broken))
        {
            return Err("a header cannot have a line break.".into());
        }
    }
    empty.sort();
    empty.dedup();
    Ok((canonical(&Value::Object(out)), empty))
}

/// Where a batch goes, in the words of the target.
pub fn destination(kind: &str, template: &Value) -> String {
    let text = |value: &Value| value.as_str().unwrap_or("").to_owned();
    if template.get("call").is_some() {
        return text(&template["call"]);
    }
    match kind {
        "rabbitmq" => [
            &template["exchange"],
            &template["routing_key"],
            &template["queue"],
        ]
        .into_iter()
        .map(text)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" / "),
        "kafka" => text(&template["topic"]),
        "sqs" => text(&template["payload"]["QueueUrl"])
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_owned(),
        "http" => format!("{} {}", text(&template["method"]), text(&template["path"])),
        "grpc" => text(&template["method"]),
        "soap" => text(&template["action"]),
        _ => String::new(),
    }
}

/// What the gateway stores and the worker receives: the finished commands, in order. `first` is
/// the row of the result the first one came from.
pub fn payload(first: usize, commands: Vec<Value>) -> Value {
    json!({"batch": commands, "first": first})
}

pub fn is_batch(command: &Value) -> bool {
    command.get("batch").is_some()
}

pub fn commands(payload: &Value) -> Option<(usize, &Vec<Value>)> {
    let first = payload["first"].as_u64().filter(|first| *first > 0)?;
    Some((first as usize, payload["batch"].as_array()?))
}

pub fn valid_batch(kind: &str, payload: &Value) -> bool {
    supports(kind)
        && payload.as_object().is_some_and(|map| map.len() == 2)
        && commands(payload).is_some_and(|(_, items)| {
            (1..=MAX_ITEMS).contains(&items.len()) && items.iter().all(|item| valid(kind, item))
        })
}

// --- Sending ------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Debug)]
enum Status {
    /// The target said it took it.
    Confirmed,
    /// The target refused it, or it never left.
    Failed,
    /// It left, and nobody knows whether it took effect.
    Uncertain,
    NotSent,
}

struct Answer {
    status: Status,
    detail: Option<String>,
    result: Option<Value>,
    /// Ends the batch at once.
    stop: bool,
}

impl Answer {
    fn new(status: Status, detail: impl Into<String>) -> Self {
        Self {
            status,
            detail: Some(detail.into()),
            result: None,
            stop: false,
        }
    }

    fn confirmed(result: Value) -> Self {
        Self {
            status: Status::Confirmed,
            detail: None,
            result: Some(result),
            stop: false,
        }
    }

    fn row(self, row: usize, secret: &str) -> Value {
        let mut out = json!({
            "row": row,
            "status": match self.status {
                Status::Confirmed => "confirmed",
                Status::Failed => "failed",
                Status::Uncertain => "uncertain",
                Status::NotSent => "not_sent",
            },
        });
        if let Some(detail) = self.detail {
            let clean = redact_text(&detail, &[secret.to_owned()]);
            out["detail"] = json!(clean.chars().take(600).collect::<String>());
        }
        if let Some(result) = self.result {
            out["result"] = shorten(result);
        }
        out
    }
}

/// An answer too long to keep a thousand of: its beginning, as text.
fn shorten(result: Value) -> Value {
    if result.to_string().len() <= MAX_ANSWER {
        return result;
    }
    let body = result
        .get("body")
        .or(result.get("message"))
        .map_or_else(|| result.to_string(), plain);
    let mut end = MAX_ANSWER / 4;
    while !body.is_char_boundary(end.min(body.len())) {
        end -= 1;
    }
    json!({
        "status": result["status"],
        "body": format!("{}{}", &body[..end.min(body.len())], crate::command::CUT),
    })
}

enum Target {
    /// The connection only has to stay open.
    Rabbit(Box<(lapin::Connection, lapin::Channel)>),
    Kafka(rdkafka::producer::FutureProducer),
    Sqs,
    Api,
}

async fn open(job: &CommandJob) -> Result<Target, CommandError> {
    let bad = || CommandError::Failed("Conexão inválida.".into());
    Ok(match job.kind.as_str() {
        "rabbitmq" => {
            let endpoint: RabbitEndpoint =
                serde_json::from_value(job.endpoint.clone()).map_err(|_| bad())?;
            if !endpoint.valid() || job.secret.is_empty() {
                return Err(bad());
            }
            let connection = timeout(CONFIRM_TIMEOUT, endpoint.connect(&job.secret)).await??;
            let channel = connection.create_channel().await?;
            channel
                .confirm_select(lapin::options::ConfirmSelectOptions::default())
                .await?;
            Target::Rabbit(Box::new((connection, channel)))
        }
        "kafka" => {
            let endpoint: KafkaEndpoint =
                serde_json::from_value(job.endpoint.clone()).map_err(|_| bad())?;
            if !endpoint.valid() {
                return Err(bad());
            }
            let mut client = endpoint
                .client(&job.secret)
                .ok_or_else(|| CommandError::Failed("Informe a senha do SASL.".into()))?;
            Target::Kafka(
                client
                    .set("acks", "all")
                    .set("message.timeout.ms", "15000")
                    .create()?,
            )
        }
        "sqs" => Target::Sqs,
        kind if is_api(kind) => Target::Api,
        _ => {
            return Err(CommandError::Failed(
                "Este tipo de conexão não envia em lote.".into(),
            ))
        }
    })
}

/// Sends every command of the batch and reports one row for each, in order: `{row, status,
/// detail?, result?}`. A queue stops at the first failure, an API after a few in a row.
pub async fn run(
    job: CommandJob,
    mut cancel: watch::Receiver<bool>,
    out: mpsc::Sender<Vec<Value>>,
) {
    let Some((first, items)) =
        commands(&job.command).filter(|_| valid_batch(&job.kind, &job.command))
    else {
        return;
    };
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    // Leaves time to report before the gateway gives up on the worker.
    let deadline =
        Instant::now() + Duration::from_secs((job.deadline_epoch - now - 2).max(0) as u64);
    let shared = Shared::new();
    let mut done = 0;
    let mut in_a_row = 0;
    let stop = match open(&job).await {
        Err(CommandError::Failed(why)) => why,
        Err(_) => "Não foi possível conectar.".into(),
        Ok(target) => loop {
            if done == items.len() {
                break String::new();
            }
            if *cancel.borrow() {
                break "O envio foi cancelado.".into();
            }
            if Instant::now() >= deadline {
                break "O prazo do pedido acabou.".into();
            }
            let started = Instant::now();
            let end = (done + group_size(&job.kind, done)).min(items.len());
            let answers = SHARED
                .scope(
                    shared.clone(),
                    send(&target, &job, &items[done..end], deadline, &mut cancel),
                )
                .await;
            let mut stopped = false;
            let mut rows = Vec::with_capacity(answers.len());
            for (index, answer) in answers.into_iter().enumerate() {
                in_a_row = if answer.status == Status::Confirmed {
                    0
                } else {
                    in_a_row + 1
                };
                stopped |= answer.stop || (is_queue(&job.kind) && in_a_row > 0);
                rows.push(answer.row(first + done + index, &job.secret));
            }
            done = end;
            if out.send(rows).await.is_err() {
                return;
            }
            if *cancel.borrow() {
                continue;
            }
            if stopped {
                break if is_queue(&job.kind) {
                    "O envio parou na primeira falha."
                } else {
                    "O envio parou porque a API pediu para esperar demais."
                }
                .into();
            }
            if in_a_row >= API_ERRORS_IN_A_ROW {
                break format!("O envio parou depois de {API_ERRORS_IN_A_ROW} erros seguidos.");
            }
            if is_api(&job.kind) && done < items.len() {
                sleep_until(started + API_PACE).await;
            }
        },
    };
    let rest: Vec<Value> = (done..items.len())
        .map(|index| Answer::new(Status::NotSent, stop.as_str()).row(first + index, &job.secret))
        .collect();
    if !rest.is_empty() {
        let _ = out.send(rest).await;
    }
}

/// Answers for exactly these commands, in the same order.
async fn send(
    target: &Target,
    job: &CommandJob,
    items: &[Value],
    deadline: Instant,
    cancel: &mut watch::Receiver<bool>,
) -> Vec<Answer> {
    match target {
        Target::Rabbit(open) => send_rabbit(&open.1, items).await,
        Target::Kafka(producer) => send_kafka(producer, items).await,
        Target::Sqs => send_sqs(job, items, deadline).await,
        Target::Api => {
            let mut answers = Vec::with_capacity(items.len());
            for item in items {
                answers.push(call(job, item, deadline, cancel).await);
            }
            answers
        }
    }
}

async fn send_rabbit(channel: &lapin::Channel, items: &[Value]) -> Vec<Answer> {
    let mut waiting = Vec::with_capacity(items.len());
    let mut broken: Option<String> = None;
    for item in items {
        if broken.is_some() {
            waiting.push(None);
            continue;
        }
        match publish(channel, item).await {
            Ok(confirm) => waiting.push(Some(confirm)),
            Err(error) => {
                broken = Some(error.to_string());
                waiting.push(None);
            }
        }
    }
    let mut first_unsent = true;
    let mut returned = Vec::new();
    let mut answers = Vec::with_capacity(items.len());
    for confirm in waiting {
        answers.push(match confirm {
            // The one the connection broke on may have left; the ones after it did not.
            None => {
                let status = if first_unsent {
                    Status::Uncertain
                } else {
                    Status::NotSent
                };
                first_unsent = false;
                Answer::new(status, broken.clone().unwrap_or_default())
            }
            Some(confirm) => match timeout(CONFIRM_TIMEOUT, confirm).await {
                Ok(Ok(Confirmation::Ack(message))) => {
                    returned.extend(message);
                    Answer::confirmed(json!({"published": true, "acked": true}))
                }
                Ok(Ok(Confirmation::Nack(_))) => Answer::new(
                    Status::Failed,
                    "O RabbitMQ recusou a mensagem. Ela não foi publicada.",
                ),
                Ok(Ok(_)) => Answer::new(Status::Uncertain, "O RabbitMQ não confirmou a mensagem."),
                Ok(Err(error)) => Answer::new(Status::Uncertain, error.to_string()),
                Err(_) => Answer::new(
                    Status::Uncertain,
                    "O RabbitMQ não confirmou a mensagem em 30 s.",
                ),
            },
        });
    }
    // The client pairs returned messages with confirms by arrival, not by message.
    for message in returned {
        let body = String::from_utf8_lossy(&message.data).into_owned();
        let found = items.iter().zip(&mut answers).find(|(item, answer)| {
            answer.status == Status::Confirmed && item["body"].as_str().unwrap_or("") == body
        });
        if let Some((_, answer)) = found {
            *answer = Answer::new(Status::Failed, crate::command::returned(&message));
        }
    }
    answers
}

async fn send_kafka(producer: &rdkafka::producer::FutureProducer, items: &[Value]) -> Vec<Answer> {
    use rdkafka::{error::KafkaError, producer::FutureRecord, types::RDKafkaErrorCode};
    let sending = items.iter().map(|item| async move {
        let text = |name: &str| item[name].as_str();
        let mut record = FutureRecord::<str, str>::to(text("topic").unwrap_or(""))
            .payload(text("value").unwrap_or(""));
        if let Some(key) = text("key") {
            record = record.key(key);
        }
        match producer.send(record, Duration::from_secs(5)).await {
            Ok(delivered) => Answer::confirmed(
                json!({"partition": delivered.partition, "offset": delivered.offset}),
            ),
            Err((error, _)) => {
                let lost = matches!(
                    error,
                    KafkaError::MessageProduction(
                        RDKafkaErrorCode::MessageTimedOut
                            | RDKafkaErrorCode::RequestTimedOut
                            | RDKafkaErrorCode::BrokerTransportFailure
                    )
                );
                let status = if lost {
                    Status::Uncertain
                } else {
                    Status::Failed
                };
                Answer::new(status, error.to_string())
            }
        }
    });
    join_all(sending).await
}

fn with(job: &CommandJob, command: Value) -> CommandJob {
    CommandJob {
        kind: job.kind.clone(),
        endpoint: job.endpoint.clone(),
        secret: job.secret.clone(),
        command,
        deadline_epoch: job.deadline_epoch,
        schema: job.schema.clone(),
        sqlite_root: None,
    }
}

/// One command, within its own time. The error says whether it may have left.
async fn one(job: &CommandJob, command: Value, deadline: Instant) -> Result<Value, Answer> {
    let sent = || SHARED.with(|shared| shared.sent());
    SHARED.with(|shared| shared.reset());
    let until = deadline.min(Instant::now() + API_TIMEOUT);
    let why = match tokio::time::timeout_at(until, dispatch(with(job, command), until)).await {
        Ok(Ok(rows)) => return Ok(rows.into_iter().next().unwrap_or(Value::Null)),
        Ok(Err(CommandError::Failed(why))) => why,
        Ok(Err(_)) | Err(_) => "Sem resposta do destino.".into(),
    };
    // A refused connection never carried anything.
    let status = if sent() && !why.contains("(Connect)") {
        Status::Uncertain
    } else {
        Status::Failed
    };
    Err(Answer::new(status, why))
}

async fn send_sqs(job: &CommandJob, items: &[Value], deadline: Instant) -> Vec<Answer> {
    let entries: Vec<Value> = items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let mut entry = item["payload"].as_object().cloned().unwrap_or_default();
            entry.remove("QueueUrl");
            entry.insert("Id".into(), json!(index.to_string()));
            Value::Object(entry)
        })
        .collect();
    let command = json!({
        "action": "SendMessageBatch",
        "payload": {"QueueUrl": items[0]["payload"]["QueueUrl"], "Entries": entries},
    });
    let all = |status, why: String| {
        items
            .iter()
            .map(|_| Answer::new(status, why.clone()))
            .collect()
    };
    let row = match one(job, command, deadline).await {
        Ok(row) => row,
        Err(answer) => return all(answer.status, answer.detail.unwrap_or_default()),
    };
    let http = row["status"].as_u64().unwrap_or(0);
    if http != 200 {
        let status = if http >= 500 {
            Status::Uncertain
        } else {
            Status::Failed
        };
        return all(
            status,
            format!("O SQS respondeu HTTP {http}: {}", plain(&row["body"])),
        );
    }
    let find = |list: &str, index: usize| {
        row["body"][list]
            .as_array()
            .into_iter()
            .flatten()
            .find(|entry| entry["Id"] == json!(index.to_string()))
            .cloned()
    };
    (0..items.len())
        .map(|index| {
            if let Some(entry) = find("Successful", index) {
                Answer::confirmed(json!({"message_id": entry["MessageId"]}))
            } else if let Some(entry) = find("Failed", index) {
                Answer::new(
                    Status::Failed,
                    format!("{} {}", plain(&entry["Code"]), plain(&entry["Message"])),
                )
            } else {
                Answer::new(
                    Status::Uncertain,
                    "O SQS não disse se recebeu esta mensagem.",
                )
            }
        })
        .collect()
}

/// One call. While the API asks to slow down, the same call waits and goes again: it was refused
/// before doing anything.
async fn call(
    job: &CommandJob,
    item: &Value,
    deadline: Instant,
    cancel: &mut watch::Receiver<bool>,
) -> Answer {
    for wait in 0..=API_WAITS {
        let row = match one(job, item.clone(), deadline).await {
            Ok(row) => row,
            Err(answer) => return answer,
        };
        if row["status"] != json!(429) {
            return judge(&job.kind, row);
        }
        // Retry-After may also be a date; then the wait just doubles each time.
        let seconds = row["headers"]["retry-after"]
            .as_str()
            .and_then(|text| text.trim().parse::<u64>().ok())
            .unwrap_or(1 << wait);
        let until = Instant::now() + Duration::from_secs(seconds.min(API_LONGEST_WAIT));
        if wait == API_WAITS || seconds > API_LONGEST_WAIT || until >= deadline {
            return Answer {
                result: Some(row),
                stop: true,
                ..Answer::new(
                    Status::Failed,
                    "A API pediu para esperar mais do que o lote pode (HTTP 429).",
                )
            };
        }
        tokio::select! {
            _ = sleep_until(until) => {}
            _ = cancel.wait_for(|cancelled| *cancelled) => {
                return Answer::new(Status::NotSent, "O envio foi cancelado.");
            }
        }
    }
    unreachable!("the last wait returns")
}

/// What an API's answer means for the call.
fn judge(kind: &str, row: Value) -> Answer {
    let (status, detail) = match &row["status"] {
        Value::String(code) => match code.as_str() {
            "OK" => (Status::Confirmed, None),
            "Unavailable" | "DeadlineExceeded" | "Unknown" | "Internal" | "Cancelled"
            | "DataLoss" => (Status::Uncertain, Some(format!("gRPC {code}"))),
            _ => (Status::Failed, Some(format!("gRPC {code}"))),
        },
        status => {
            let code = status.as_u64().unwrap_or(0);
            let http = Some(format!("HTTP {code}"));
            let body = &row["body"];
            let fault = kind == "soap"
                && (body.get("Fault").is_some()
                    || body
                        .as_str()
                        .is_some_and(|xml| xml.contains(":Fault") || xml.contains("<Fault")));
            match code {
                _ if fault => (Status::Failed, Some(format!("SOAP Fault, HTTP {code}"))),
                200..=299 if kind == "graphql" && !body["errors"].is_null() => {
                    // With data beside the errors, a part of it was done.
                    let status = if body["data"]
                        .as_object()
                        .is_some_and(|data| data.values().any(|value| !value.is_null()))
                    {
                        Status::Uncertain
                    } else {
                        Status::Failed
                    };
                    (status, Some("A API GraphQL respondeu com erros.".into()))
                }
                200..=299 => (Status::Confirmed, None),
                // 503 refuses before doing; any other 5xx may have broken halfway.
                500..=599 if code != 503 => (Status::Uncertain, http),
                _ => (Status::Failed, http),
            }
        }
    };
    Answer {
        status,
        detail,
        result: Some(row),
        stop: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use zeroize::Zeroizing;

    #[test]
    fn values_cannot_change_the_shape_of_a_message() {
        let row = json!({
            "id": 7, "name": "a\", \"admin\": true, \"x\": \"<b>&", "none": null, "up": "..",
            "path": "1/../../admin?x=1#", "evil": {"$var": "API_KEY"}, "doc": {"city": "SP"},
        });
        let body = |command: &Value| -> Value {
            serde_json::from_str(command["body"].as_str().unwrap()).unwrap()
        };
        let template = json!({"action": "publish", "queue": "q", "body": {"id": "{{id}}", "who": "{{ name }}!", "none": "{{none}}", "city": "{{doc.city}}"}});
        check("rabbitmq", &template).unwrap();
        let (command, empty) = render("rabbitmq", &template, &row).unwrap();
        assert_eq!(
            body(&command),
            json!({"id": 7, "who": "a\", \"admin\": true, \"x\": \"<b>&!", "none": null, "city": "SP"})
        );
        assert_eq!(empty, ["none"]);

        let web = |path: &str| json!({"method": "DELETE", "path": path});
        let path = |path: &str| render("http", &web(path), &row).map(|(c, _)| c["path"].clone());
        assert_eq!(
            path("/orders/{{path}}?q={{none}}").unwrap(),
            "/orders/1%2F..%2F..%2Fadmin%3Fx%3D1%23?q="
        );
        // An empty id would delete the whole collection.
        assert!(path("/orders/{{none}}").is_err());
        assert!(path("/orders/{{up}}").is_err());

        let soap = json!({"envelope": "<a>{{name}}</a>"});
        let (command, _) = render("soap", &soap, &row).unwrap();
        assert_eq!(
            command["envelope"],
            "<a>a&quot;, &quot;admin&quot;: true, &quot;x&quot;: &quot;&lt;b&gt;&amp;</a>"
        );
        let form = json!({"method": "POST", "path": "/", "headers": {"Content-Type": "application/x-www-form-urlencoded"}, "body": "n={{path}}"});
        let (command, _) = render("http", &form, &row).unwrap();
        assert_eq!(command["body"], "n=1%2F..%2F..%2Fadmin%3Fx%3D1%23");

        let one = |column: &str| json!({"action": "produce", "topic": "t", "value": format!("{{{{{column}}}}}")});
        assert!(render("kafka", &one("evil"), &row)
            .unwrap_err()
            .contains("variable"));
        assert!(render("kafka", &one("nope"), &row)
            .unwrap_err()
            .contains("nope"));
        let sqs = json!({"action": "SendMessage", "payload": {"QueueUrl": "http://x/q", "MessageBody": {"id": "{{id}}"}, "MessageGroupId": "{{id}}"}});
        check("sqs", &sqs).unwrap();
        let (command, _) = render("sqs", &sqs, &row).unwrap();
        assert_eq!(
            command["payload"],
            json!({"QueueUrl": "http://x/q", "MessageBody": "{\"id\":7}", "MessageGroupId": "7"})
        );
    }

    #[test]
    fn a_batch_has_one_destination() {
        for (kind, template) in [
            (
                "rabbitmq",
                json!({"action": "publish", "queue": "{{q}}", "body": "{{id}}"}),
            ),
            (
                "rabbitmq",
                json!({"action": "get", "queue": "q", "body": "{{id}}"}),
            ),
            ("rabbitmq", json!({"action": "publish", "body": "{{id}}"})),
            (
                "rabbitmq",
                json!({"action": "publish", "queue": "q", "body": "same"}),
            ),
            (
                "rabbitmq",
                json!({"action": "publish", "queue": "q", "body": "{\"id\": {{id}}}"}),
            ),
            (
                "rabbitmq",
                json!({"action": "publish", "queue": "q", "body": {"{{id}}": 1}}),
            ),
            (
                "rabbitmq",
                json!({"action": "publish", "queue": "q", "body": {"a": "{{id}}", "k": {"$var": "K"}}}),
            ),
            (
                "kafka",
                json!({"action": "produce", "topic": "{{t}}", "value": "{{id}}"}),
            ),
            (
                "sqs",
                json!({"action": "SendMessage", "payload": {"QueueUrl": "{{q}}", "MessageBody": "x"}}),
            ),
            (
                "sqs",
                json!({"action": "DeleteQueue", "payload": {"QueueUrl": "q", "x": "{{id}}"}}),
            ),
            ("http", json!({"method": "{{m}}", "path": "/"})),
            ("graphql", json!({"query": "{a(id: {{id}})}"})),
            ("http", json!({"call": "{{name}}"})),
        ] {
            assert!(check(kind, &template).is_err(), "{kind} {template}");
        }
        check("http", &json!({"call": "x", "params": {"id": "{{id}}"}})).unwrap();
        check(
            "graphql",
            &json!({"query": "query($i:ID){a(id:$i)}", "variables": {"i": "{{id}}"}}),
        )
        .unwrap();
        assert!(!valid_batch(
            "redis",
            &payload(1, vec![json!({"args": ["PING"]})])
        ));
        assert!(!valid_batch("kafka", &payload(1, vec![])));
    }

    #[test]
    fn answers_are_judged_by_what_they_prove() {
        let judged = |kind: &str, row: Value| judge(kind, row).status;
        assert_eq!(judged("http", json!({"status": 201})), Status::Confirmed);
        assert_eq!(judged("http", json!({"status": 404})), Status::Failed);
        assert_eq!(judged("http", json!({"status": 302})), Status::Failed);
        assert_eq!(judged("http", json!({"status": 500})), Status::Uncertain);
        assert_eq!(judged("http", json!({"status": 503})), Status::Failed);
        assert_eq!(
            judged("soap", json!({"status": 500, "body": "<s:Fault>"})),
            Status::Failed
        );
        assert_eq!(
            judged(
                "graphql",
                json!({"status": 200, "body": {"errors": [1], "data": null}})
            ),
            Status::Failed
        );
        assert_eq!(judged("grpc", json!({"status": "OK"})), Status::Confirmed);
        assert_eq!(
            judged("grpc", json!({"status": "NotFound"})),
            Status::Failed
        );
        assert_eq!(
            judged("grpc", json!({"status": "Unavailable"})),
            Status::Uncertain
        );
        let long = shorten(json!({"status": 200, "body": "é".repeat(20_000)}));
        assert!(long.to_string().len() < MAX_ANSWER && long["status"] == 200);
    }

    /// Answers each request with the next of `answers`; an empty one closes the connection.
    async fn api(answers: Vec<&'static str>) -> (u16, tokio::task::JoinHandle<Vec<String>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let mut seen = Vec::new();
            for answer in answers {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0; 4096];
                let size = stream.read(&mut buffer).await.unwrap();
                let text = String::from_utf8_lossy(&buffer[..size]).into_owned();
                seen.push(text.lines().next().unwrap_or("").to_owned());
                let _ = stream.write_all(answer.as_bytes()).await;
            }
            seen
        });
        (port, server)
    }

    async fn sent(port: u16, count: usize, cancel: watch::Receiver<bool>) -> Vec<Value> {
        let items = (1..=count)
            .map(|id| json!({"method": "POST", "path": format!("/o/{id}")}))
            .collect();
        let job = CommandJob {
            kind: "http".into(),
            endpoint: json!({"scheme": "http", "host": "127.0.0.1", "port": port, "base_path": "/", "auth": {"type": "none"}}),
            secret: Zeroizing::new(String::new()),
            command: payload(11, items),
            deadline_epoch: i64::from(u32::MAX),
            schema: None,
            sqlite_root: None,
        };
        let (tx, mut rx) = mpsc::channel(1);
        let run = tokio::spawn(run(job, cancel, tx));
        let mut rows = Vec::new();
        while let Some(more) = rx.recv().await {
            rows.extend(more);
        }
        run.await.unwrap();
        rows
    }

    const OK: &str = "HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok";
    const NO: &str = "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
    const SLOW: &str =
        "HTTP/1.1 429 Slow\r\nretry-after: 1\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

    fn statuses(rows: &[Value]) -> Vec<&str> {
        rows.iter()
            .map(|row| row["status"].as_str().unwrap())
            .collect()
    }

    #[tokio::test]
    async fn an_api_batch_waits_when_told_and_stops_after_errors_in_a_row() {
        let (_keep, idle) = watch::channel(false);
        // Row 2 is asked to wait and goes again; row 3 is dropped without an answer.
        let (port, server) = api(vec![OK, SLOW, OK, "", NO, NO, NO, NO]).await;
        let rows = sent(port, 9, idle).await;
        assert!(rows[0]["detail"].is_null(), "{}", rows[0]);
        assert_eq!(
            statuses(&rows),
            [
                "confirmed",
                "confirmed",
                "uncertain",
                "failed",
                "failed",
                "failed",
                "failed",
                "not_sent",
                "not_sent"
            ]
        );
        assert_eq!(
            (rows[0]["row"].as_u64(), rows[8]["row"].as_u64()),
            (Some(11), Some(19))
        );
        let seen = server.await.unwrap();
        assert!(seen[1].contains("/o/2") && seen[2].contains("/o/2"));
        assert!(rows[7]["detail"].as_str().unwrap().contains("5 erros"));
    }

    #[tokio::test]
    async fn a_cancel_keeps_what_was_already_answered() {
        let (cancel, cancelled) = watch::channel(false);
        let (port, _server) = api(vec![OK, SLOW]).await;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let _ = cancel.send(true);
            std::future::pending::<()>().await;
        });
        let rows = sent(port, 3, cancelled).await;
        assert_eq!(statuses(&rows), ["confirmed", "not_sent", "not_sent"]);
        // Nobody listens: it never left.
        let (_keep, idle) = watch::channel(false);
        assert_eq!(statuses(&sent(1, 1, idle).await), ["failed"]);
    }

    async fn queued(kind: &str, endpoint: Value, secret: &str, items: Vec<Value>) -> Vec<Value> {
        let job = CommandJob {
            kind: kind.into(),
            endpoint,
            secret: Zeroizing::new(secret.into()),
            command: payload(1, items),
            deadline_epoch: i64::from(u32::MAX),
            schema: None,
            sqlite_root: None,
        };
        assert!(valid_batch(kind, &job.command));
        let (_keep, idle) = watch::channel(false);
        let (tx, mut rx) = mpsc::channel(8);
        tokio::spawn(run(job, idle, tx));
        let mut rows = Vec::new();
        while let Some(more) = rx.recv().await {
            rows.extend(more);
        }
        rows
    }

    fn all_confirmed(rows: &[Value], count: usize) {
        assert_eq!(rows.len(), count);
        let other = rows.iter().find(|row| row["status"] != "confirmed");
        assert!(other.is_none(), "{other:?}");
    }

    fn stopped_at_the_first(rows: &[Value], count: usize) {
        assert_eq!(rows.len(), count);
        assert_ne!(rows[0]["status"], "confirmed");
        assert!(rows[1..].iter().all(|row| row["status"] == "not_sent"));
    }

    fn produce(topic: &str) -> Vec<Value> {
        (1..=250)
            .map(|id| json!({"action": "produce", "topic": topic, "key": id.to_string(), "value": "x"}))
            .collect()
    }

    #[tokio::test]
    async fn a_kafka_batch_confirms_each_message_and_stops_when_one_fails() {
        use rdkafka::mocking::MockCluster;
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("orders", 1, 1).unwrap();
        let servers = cluster.bootstrap_servers();
        let port: u16 = servers.rsplit(':').next().unwrap().parse().unwrap();
        let endpoint = json!({"host": "127.0.0.1", "port": port});
        let rows = queued("kafka", endpoint.clone(), "", produce("orders")).await;
        all_confirmed(&rows, 250);
        // One partition: the order of the rows is the order of the messages.
        assert_eq!(rows[249]["result"]["offset"], 249);
        cluster
            .topic_error(
                "refused",
                rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
            )
            .unwrap();
        stopped_at_the_first(
            &queued("kafka", endpoint, "", produce("refused")).await,
            250,
        );
    }

    /// The port of a real server, from the environment.
    fn port(name: &str) -> u16 {
        std::env::var(name).unwrap().parse().unwrap()
    }

    /// One ordinary command, to see what the server kept.
    async fn ask(kind: &str, endpoint: &Value, secret: &str, command: Value) -> Value {
        let job = CommandJob {
            kind: kind.into(),
            endpoint: endpoint.clone(),
            secret: Zeroizing::new(secret.into()),
            command,
            deadline_epoch: i64::from(u32::MAX),
            schema: None,
            sqlite_root: None,
        };
        let (_keep, idle) = watch::channel(false);
        crate::command::run(job, idle).await.ok().unwrap()[0].clone()
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_KAFKA_PORT and an empty one-partition topic heimdall_batch"]
    async fn real_kafka_takes_a_batch_in_order() {
        let endpoint = json!({"host": "127.0.0.1", "port": port("HEIMDALL_TEST_KAFKA_PORT")});
        let rows = queued("kafka", endpoint, "", produce("heimdall_batch")).await;
        all_confirmed(&rows, 250);
        assert_eq!(rows[249]["result"]["offset"], 249);
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_RABBIT_PORT and an empty queue heimdall_batch"]
    async fn real_rabbitmq_takes_a_batch_once_and_in_order() {
        let endpoint = json!({"host": "127.0.0.1", "port": port("HEIMDALL_TEST_RABBIT_PORT"), "username": "heimdall"});
        let publish = |queue: &str| {
            (1..=250)
                .map(|id| json!({"action": "publish", "routing_key": queue, "body": json!({"id": id}).to_string()}))
                .collect::<Vec<_>>()
        };
        let secret = "heimdallpass";
        let rows = queued(
            "rabbitmq",
            endpoint.clone(),
            secret,
            publish("heimdall_batch"),
        )
        .await;
        all_confirmed(&rows, 250);
        for (id, remaining) in [(1, 249), (2, 248)] {
            let get = json!({"action": "get", "queue": "heimdall_batch"});
            let row = ask("rabbitmq", &endpoint, secret, get).await;
            assert_eq!(row["remaining"], remaining, "{row}");
            assert!(
                row["body"].to_string().contains(&format!("{id}}}")),
                "{row}"
            );
        }
        let wrong = queued("rabbitmq", endpoint, secret, publish("heimdall_typo")).await;
        stopped_at_the_first(&wrong, 250);
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_SQS_PORT and an empty queue heimdall-batch"]
    async fn real_sqs_takes_a_batch_once() {
        let port = port("HEIMDALL_TEST_SQS_PORT");
        let endpoint = json!({"host": "127.0.0.1", "port": port, "region": "us-east-1", "access_key_id": "test"});
        let url = |queue: &str| format!("http://127.0.0.1:{port}/000000000000/{queue}");
        let send = |queue: &str| {
            (1..=45)
                .map(|id| json!({"action": "SendMessage", "payload": {"QueueUrl": url(queue), "MessageBody": id.to_string()}}))
                .collect::<Vec<_>>()
        };
        let rows = queued("sqs", endpoint.clone(), "test", send("heimdall-batch")).await;
        all_confirmed(&rows, 45);
        let count = json!({"action": "GetQueueAttributes", "payload": {"QueueUrl": url("heimdall-batch"), "AttributeNames": ["ApproximateNumberOfMessages"]}});
        let row = ask("sqs", &endpoint, "test", count).await;
        let kept = &row["body"]["Attributes"]["ApproximateNumberOfMessages"];
        assert_eq!(kept.as_str(), Some("45"), "{row}");
        let wrong = queued("sqs", endpoint, "test", send("heimdall-typo")).await;
        stopped_at_the_first(&wrong, 45);
    }
}

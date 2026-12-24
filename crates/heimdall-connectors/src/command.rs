//! Free-form commands an agent writes itself. The operator approves each exact command (or
//! allows it for good); this module only checks its shape and runs it against the destination.
use crate::{
    api::auth::{client, net_error, read, redact, sign, ApiAuth, FixedHeaders},
    cassandra::CassandraEndpoint,
    elasticsearch::ElasticsearchEndpoint,
    graphql::GraphQlEndpoint,
    grpc::GrpcEndpoint,
    http::HttpEndpoint,
    kafka::KafkaEndpoint,
    key_value::KeyValueEndpoint,
    mongo::MongoEndpoint,
    mysql::MySqlEndpoint,
    oracle::OracleEndpoint,
    rabbitmq::RabbitEndpoint,
    s3::S3Endpoint,
    sftp::SftpEndpoint,
    soap::SoapEndpoint,
    sql_server::SqlServerEndpoint,
    sqlite::SqliteEndpoint,
    sqs::SqsEndpoint,
    ssh::SshEndpoint,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::{path::PathBuf, time::SystemTime};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    sync::watch,
    time::{timeout_at, Duration, Instant},
};
use zeroize::Zeroizing;

/// Longest text kept in one cell; the rest is cut and marked.
const MAX_TEXT: usize = 60_000;
/// Rows returned by one command.
pub const MAX_ROWS: usize = 10_000;
const MAX_BODY: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy)]
enum Field {
    Text,
    Object,
    Strings,
    Any,
}

/// Fields of each kind's command: (name, type, required). The console builds its forms
/// from the same list.
fn shape(kind: &str) -> Option<&'static [(&'static str, Field, bool)]> {
    use Field::*;
    Some(match kind {
        // `database` picks the database on a connection made without one.
        "postgres" | "sql_server" | "mysql" | "mariadb" => {
            &[("statement", Text, true), ("database", Text, false)]
        }
        "oracle" | "sqlite" | "cassandra" => &[("statement", Text, true)],
        "http" | "elasticsearch" | "opensearch" => &[
            ("method", Text, true),
            ("path", Text, true),
            ("body", Any, false),
            ("headers", Object, false),
        ],
        "s3" | "minio" => &[
            ("method", Text, true),
            ("path", Text, true),
            ("query", Text, false),
            ("body", Text, false),
        ],
        "graphql" => &[("query", Text, true), ("variables", Object, false)],
        // `version` 1.1 (default) or 1.2; `response` json turns the answer's XML into JSON.
        "soap" => &[
            ("action", Text, false),
            ("envelope", Text, true),
            ("version", Text, false),
            ("response", Text, false),
        ],
        // The message in JSON, or already encoded in `message_base64`.
        "grpc" => &[
            ("method", Text, true),
            ("message", Any, false),
            ("message_base64", Text, false),
            ("metadata", Object, false),
        ],
        "mongo" => &[("command", Object, true), ("database", Text, false)],
        "redis" => &[("args", Strings, true)],
        "memcached" => &[("command", Text, true), ("data", Text, false)],
        "dynamodb" | "sqs" => &[("action", Text, true), ("payload", Object, true)],
        // `stdin` may be a variable, for a command that reads a password.
        "ssh" => &[("command", Text, true), ("stdin", Text, false)],
        "sftp" => &[
            ("action", Text, true),
            ("path", Text, true),
            ("content", Text, false),
            ("to", Text, false),
        ],
        "rabbitmq" => &[
            ("action", Text, true),
            ("exchange", Text, false),
            ("routing_key", Text, false),
            ("queue", Text, false),
            ("body", Text, false),
        ],
        "kafka" => &[
            ("action", Text, true),
            ("topic", Text, true),
            ("key", Text, false),
            ("value", Text, false),
            ("group_id", Text, false),
            ("max_messages", Any, false),
        ],
        _ => return None,
    })
}

/// The command fields of a kind, for agents: {name: "text" | "object" | ..., required}.
pub fn describe(kind: &str) -> Value {
    let Some(fields) = shape(kind) else {
        return Value::Null;
    };
    Value::Array(
        fields
            .iter()
            .map(|(name, field, required)| {
                json!({
                    "name": name,
                    "type": match field {
                        Field::Text => "string",
                        Field::Object => "object",
                        Field::Strings => "array of strings",
                        Field::Any => "any JSON",
                    },
                    "required": required,
                })
            })
            .collect(),
    )
}

/// True when `command` is an object with exactly this kind's fields, each of the right type.
pub fn valid(kind: &str, command: &Value) -> bool {
    let (Some(fields), Some(object)) = (shape(kind), command.as_object()) else {
        return false;
    };
    let given = |name: &str| object.get(name).is_some_and(|value| !value.is_null());
    if kind == "grpc" && given("message") == given("message_base64") {
        return false;
    }
    object
        .keys()
        .all(|key| fields.iter().any(|(name, _, _)| name == key))
        && fields
            .iter()
            .all(|(name, field, required)| match (object.get(*name), field) {
                (None | Some(Value::Null), _) => !required,
                (Some(Value::String(text)), Field::Text) => !required || !text.trim().is_empty(),
                (Some(Value::Object(_)), Field::Object) => true,
                (Some(Value::Array(items)), Field::Strings) => {
                    !items.is_empty() && items.iter().all(Value::is_string)
                }
                (Some(_), Field::Any) => true,
                _ => false,
            })
}

/// Same JSON with object keys sorted, so equal commands hash the same.
pub fn canonical(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort();
            Value::Object(
                keys.into_iter()
                    .map(|key| (key.clone(), canonical(&map[key])))
                    .collect(),
            )
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical).collect()),
        other => other.clone(),
    }
}

pub struct CommandJob {
    pub kind: String,
    pub endpoint: Value,
    pub secret: Zeroizing<String>,
    pub command: Value,
    pub deadline_epoch: i64,
    /// gRPC only: the descriptors read from the documentation, in base64.
    pub schema: Option<String>,
    /// SQLite only: the folder files may live in, and Heimdall's own database.
    pub sqlite_root: Option<(PathBuf, PathBuf)>,
}

pub enum CommandError {
    /// Heimdall stopped waiting; the target may still finish the command.
    Cancelled,
    /// The target itself confirmed it stopped the command.
    CancelledConfirmed,
    Failed(String),
}

impl<E: std::fmt::Display> From<E> for CommandError {
    fn from(error: E) -> Self {
        Self::Failed(error.to_string())
    }
}

type Rows = Result<Vec<Value>, CommandError>;

fn fail<T>(message: impl Into<String>) -> Result<T, CommandError> {
    Err(CommandError::Failed(message.into()))
}

/// Marks a text that was cut to fit.
pub(crate) const CUT: &str = "…[cortado]";

fn text(value: impl Into<String>) -> Value {
    let mut value = value.into();
    if value.len() > MAX_TEXT {
        let mut cut = MAX_TEXT;
        while !value.is_char_boundary(cut) {
            cut -= 1;
        }
        value.truncate(cut);
        value.push_str(CUT);
    }
    Value::String(value)
}

/// Keeps every string in a JSON document under the cell limit.
fn trim(value: Value) -> Value {
    match value {
        Value::String(value) => text(value),
        Value::Array(items) => Value::Array(items.into_iter().map(trim).collect()),
        Value::Object(map) => Value::Object(map.into_iter().map(|(k, v)| (k, trim(v))).collect()),
        other => other,
    }
}

fn field<'a>(command: &'a Value, name: &str) -> Option<&'a str> {
    command.get(name).and_then(Value::as_str)
}

fn endpoint<T: for<'de> Deserialize<'de>>(value: &Value) -> Result<T, CommandError> {
    serde_json::from_value(value.clone())
        .map_err(|_| CommandError::Failed("Conexão inválida.".into()))
}

/// Runs the command until it finishes, the deadline passes or the operator cancels.
pub async fn run(mut job: CommandJob, mut cancel: watch::Receiver<bool>) -> Rows {
    if !valid(&job.kind, &job.command) {
        return fail("Comando com formato inválido para este tipo de conexão.");
    }
    scope(&job.kind, &mut job.endpoint, &job.command)?;
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    if job.deadline_epoch <= now {
        return fail("O prazo do pedido já passou.");
    }
    let deadline = Instant::now() + Duration::from_secs((job.deadline_epoch - now) as u64);
    // These targets get the cancel themselves and stop the command on the server; the rest
    // are abandoned locally and may still finish on the target.
    if matches!(
        job.kind.as_str(),
        "postgres" | "sql_server" | "mysql" | "mariadb" | "oracle" | "sqlite" | "mongo" | "ssh"
    ) {
        return timeout_at(deadline, stoppable(job, cancel, deadline))
            .await
            .unwrap_or_else(|_| fail("Tempo esgotado."));
    }
    tokio::select! {
        result = timeout_at(deadline, dispatch(job, deadline)) => result.unwrap_or_else(|_| fail("Tempo esgotado.")),
        _ = wait_cancel(&mut cancel) => Err(CommandError::Cancelled),
    }
}

/// A connection made without a database reaches every database its login can: the command's
/// `database` picks one. A connection with a database runs only there.
fn scope(kind: &str, endpoint: &mut Value, command: &Value) -> Result<(), CommandError> {
    let Some(wanted) = field(command, "database").filter(|name| !name.trim().is_empty()) else {
        return Ok(());
    };
    match endpoint.get("database").and_then(Value::as_str).unwrap_or("") {
        "" => {
            // The login still lives where it did: MongoDB users of a multi-database
            // connection authenticate against admin unless told otherwise.
            if kind == "mongo" && endpoint.get("auth_source").is_none_or(Value::is_null) {
                endpoint["auth_source"] = json!("admin");
            }
            endpoint["database"] = json!(wanted);
            Ok(())
        }
        fixed if fixed == wanted => Ok(()),
        fixed => Err(CommandError::Failed(format!(
            "Esta conexão só acessa o banco {fixed}. Para escolher o banco em cada comando, use uma conexão cadastrada sem banco."
        ))),
    }
}

/// Connection test for the kinds without a dedicated one: a harmless command that has to sign
/// in and get an answer (MongoDB `ping`, Redis `PING`, Memcached `version`, `GET /` on HTTP
/// targets, the standard gRPC health check). `None`: no probe for this kind here.
pub async fn probe(
    kind: &str,
    endpoint: Value,
    secret: Zeroizing<String>,
) -> Option<Result<(), String>> {
    let command = match kind {
        "mongo" => json!({"command": {"ping": 1}}),
        "redis" => json!({"args": ["PING"]}),
        "memcached" => json!({"command": "version"}),
        "http" | "elasticsearch" | "opensearch" => json!({"method": "GET", "path": "/"}),
        "graphql" => json!({"query": "query HeimdallProbe{__typename}"}),
        // An empty envelope: any answer but 401/403 shows the service is there and took the login.
        "soap" => {
            json!({"envelope": "<?xml version=\"1.0\"?><Envelope xmlns=\"http://schemas.xmlsoap.org/soap/envelope/\"><Body/></Envelope>"})
        }
        "grpc" => json!({"method": "/grpc.health.v1.Health/Check", "message_base64": ""}),
        _ => return None,
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    let job = CommandJob {
        kind: kind.to_owned(),
        endpoint,
        secret,
        command,
        deadline_epoch: 0,
        schema: None,
        sqlite_root: None,
    };
    let (_keep, idle) = watch::channel(false);
    let work = async {
        if kind == "mongo" {
            stoppable(job, idle, deadline).await
        } else {
            dispatch(job, deadline).await
        }
    };
    let rows = match timeout_at(deadline, work).await {
        Err(_) => return Some(Err("O destino não respondeu em 20 s.".into())),
        Ok(Err(CommandError::Failed(error))) => return Some(Err(error)),
        Ok(Err(_)) => return Some(Err("O teste foi interrompido.".into())),
        Ok(Ok(rows)) => rows,
    };
    let first = rows.first().cloned().unwrap_or(Value::Null);
    Some(probe_verdict(kind, &first))
}

/// Reads the probe's first row: a refused login or an unreachable service fails the test.
fn probe_verdict(kind: &str, first: &Value) -> Result<(), String> {
    if let Some(error) = first.get("error").and_then(Value::as_str) {
        return Err(error.to_owned());
    }
    match (kind, &first["status"]) {
        ("grpc", Value::String(code)) => match code.as_str() {
            "Unauthenticated" | "PermissionDenied" => {
                Err(format!("O servidor gRPC recusou o acesso ({code})."))
            }
            "Unavailable" | "DeadlineExceeded" => {
                Err(format!("O servidor gRPC não respondeu ({code})."))
            }
            // OK, or the service just lacks the health check: it answered.
            _ => Ok(()),
        },
        (_, Value::Number(status)) if matches!(status.as_u64(), Some(401 | 403)) => {
            Err(format!("O destino recusou as credenciais (HTTP {status})."))
        }
        ("graphql", status) if first["body"]["data"]["__typename"].is_null() => Err(format!(
            "O endereço respondeu HTTP {status}, mas não como uma API GraphQL. Confira o caminho."
        )),
        _ => Ok(()),
    }
}

/// Targets with a server-side cancel: each one stops the running command on the server and
/// reports `CancelledConfirmed` only when the server says it stopped.
async fn stoppable(job: CommandJob, cancel: watch::Receiver<bool>, deadline: Instant) -> Rows {
    let statement = field(&job.command, "statement").unwrap_or("").to_owned();
    let secret = job.secret.clone();
    match job.kind.as_str() {
        "postgres" => postgres(&job.endpoint, &secret, &statement, cancel).await,
        "sql_server" => sql_server(endpoint(&job.endpoint)?, &secret, &statement, cancel).await,
        "mysql" | "mariadb" => mysql(endpoint(&job.endpoint)?, &secret, &statement, cancel).await,
        "oracle" => {
            let timeout = deadline.saturating_duration_since(Instant::now());
            oracle(endpoint(&job.endpoint)?, secret, statement, timeout, cancel).await
        }
        "sqlite" => {
            let Some((root, protected)) = job.sqlite_root.clone() else {
                return fail("SQLite sem pasta liberada.");
            };
            sqlite(endpoint(&job.endpoint)?, root, protected, statement, cancel).await
        }
        "mongo" => mongo(endpoint(&job.endpoint)?, &secret, &job.command, cancel).await,
        "ssh" => {
            ssh(
                endpoint(&job.endpoint)?,
                secret,
                job.command,
                deadline,
                cancel,
            )
            .await
        }
        _ => fail("Este tipo de conexão não aceita comandos."),
    }
}

pub(crate) async fn dispatch(job: CommandJob, deadline: Instant) -> Rows {
    let command = &job.command;
    let secret = job.secret.clone();
    match job.kind.as_str() {
        "cassandra" => {
            cassandra(
                endpoint(&job.endpoint)?,
                &secret,
                field(command, "statement").unwrap_or(""),
            )
            .await
        }
        "http" => {
            let endpoint: HttpEndpoint = endpoint(&job.endpoint)?;
            if !endpoint.valid() {
                return fail("Conexão inválida.");
            }
            let host = crate::bracket(&endpoint.host);
            let base = format!(
                "{}://{host}:{}{}",
                endpoint.scheme,
                endpoint.port,
                endpoint.base_path.trim_end_matches('/')
            );
            let auth = endpoint.signing();
            web(&base, command, &auth, &endpoint.headers, &secret).await
        }
        "elasticsearch" | "opensearch" => {
            let endpoint: ElasticsearchEndpoint = endpoint(&job.endpoint)?;
            if !endpoint.valid() {
                return fail("Conexão inválida.");
            }
            let base = format!(
                "{}://{}:{}",
                crate::scheme(endpoint.https),
                crate::bracket(&endpoint.host),
                endpoint.port
            );
            let auth = endpoint
                .username
                .map_or(ApiAuth::None, |username| ApiAuth::Basic { username });
            web(&base, command, &auth, &None, &secret).await
        }
        "graphql" => {
            let endpoint: GraphQlEndpoint = endpoint(&job.endpoint)?;
            if !endpoint.valid() {
                return fail("Conexão inválida.");
            }
            let url = format!(
                "{}://{}:{}",
                crate::scheme(endpoint.https),
                crate::bracket(&endpoint.host),
                endpoint.port
            );
            let body = json!({"query": command["query"], "variables": command.get("variables").cloned().unwrap_or(json!({}))});
            web(
                &url,
                &json!({"method": "POST", "path": endpoint.path, "body": body}),
                &endpoint.signing(),
                &endpoint.headers,
                &secret,
            )
            .await
        }
        "soap" => soap(endpoint(&job.endpoint)?, command, &secret).await,
        "grpc" => {
            let schema = job.schema.as_deref();
            grpc(endpoint(&job.endpoint)?, &secret, command, schema, deadline).await
        }
        "redis" => redis(endpoint(&job.endpoint)?, &secret, command).await,
        "memcached" => memcached(endpoint(&job.endpoint)?, command).await,
        "dynamodb" | "sqs" => {
            let (host, port, region, key, https) = if job.kind == "sqs" {
                let e: SqsEndpoint = endpoint(&job.endpoint)?;
                if !e.valid() {
                    return fail("Conexão inválida.");
                }
                (e.host, e.port, e.region, e.access_key_id, e.https)
            } else {
                let e: crate::dynamodb::DynamoEndpoint = endpoint(&job.endpoint)?;
                if !e.valid() {
                    return fail("Conexão inválida.");
                }
                (e.host, e.port, e.region, e.access_key_id, e.https)
            };
            let action = field(command, "action").unwrap_or("");
            if !action.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return fail("Ação inválida.");
            }
            let (target, service) = if job.kind == "sqs" {
                ("AmazonSQS", "sqs")
            } else {
                ("DynamoDB_20120810", "dynamodb")
            };
            let signing = ApiAuth::Aws {
                access_key_id: key,
                region,
                service: service.into(),
            };
            let base = format!(
                "{}://{}:{port}",
                crate::scheme(https),
                crate::bracket(&host)
            );
            let headers = json!({"content-type":"application/x-amz-json-1.0","x-amz-target":format!("{target}.{action}")});
            web(&base, &json!({"method":"POST","path":"/","body":serde_json::to_string(&command["payload"])?,"headers":headers}), &signing, &None, &secret).await
        }
        "s3" | "minio" => {
            let e: S3Endpoint = endpoint(&job.endpoint)?;
            if !e.valid() {
                return fail("Conexão inválida.");
            }
            let base = format!(
                "{}://{}:{}",
                crate::scheme(e.https),
                crate::bracket(&e.host),
                e.port
            );
            let signing = ApiAuth::Aws {
                access_key_id: e.access_key_id,
                region: e.region,
                service: "s3".into(),
            };
            let mut request = command.clone();
            if let Some(query) = field(command, "query").filter(|q| !q.is_empty()) {
                request["path"] = json!(format!(
                    "{}?{}",
                    field(command, "path").unwrap_or("/"),
                    query.trim_start_matches('?')
                ));
            }
            web(&base, &request, &signing, &None, &secret).await
        }
        "sftp" => {
            let endpoint: SftpEndpoint = endpoint(&job.endpoint)?;
            let command = command.clone();
            let timeout = deadline
                .saturating_duration_since(Instant::now())
                .as_millis()
                .max(1000) as u64;
            tokio::task::spawn_blocking(move || sftp(endpoint, &secret, &command, timeout)).await?
        }
        "rabbitmq" => rabbitmq(endpoint(&job.endpoint)?, &secret, command).await,
        "kafka" => kafka(endpoint(&job.endpoint)?, &secret, command, deadline).await,
        _ => fail("Este tipo de conexão não aceita comandos."),
    }
}

// --- SQL ---------------------------------------------------------------------------------

#[derive(Deserialize)]
struct PgEndpoint {
    host: String,
    port: u16,
    database: String,
    username: String,
    #[serde(default)]
    ssl_mode: Option<String>,
}

async fn postgres(
    value: &Value,
    password: &str,
    statement: &str,
    mut cancel: watch::Receiver<bool>,
) -> Rows {
    let target: PgEndpoint = endpoint(value)?;
    if !crate::valid_host(&target.host) || target.port == 0 {
        return fail("Conexão inválida.");
    }
    let mut config = tokio_postgres::Config::new();
    config
        .host(&target.host)
        .port(target.port)
        .user(&target.username)
        .password(password)
        .application_name("heimdall_worker")
        .connect_timeout(Duration::from_secs(5));
    // Empty: the server's default (the login's own database); commands may name another.
    if !target.database.is_empty() {
        config.dbname(&target.database);
    }
    let client = crate::pg_connect(&mut config, target.ssl_mode.as_deref())
        .await
        .map_err(pg_error)?;
    if *cancel.borrow_and_update() {
        return Err(CommandError::CancelledConfirmed);
    }
    // Describing the statement runs nothing; it only tells each column's type, so
    // numbers and booleans come back as JSON values. Several statements can't be
    // described, and their cells stay text.
    let types: Vec<tokio_postgres::types::Type> = match client.prepare(statement).await {
        Ok(prepared) => prepared
            .columns()
            .iter()
            .map(|c| c.type_().clone())
            .collect(),
        Err(_) => Vec::new(),
    };
    let token = client.cancel_token();
    let query = client.simple_query(statement);
    tokio::pin!(query);
    let messages = tokio::select! {
        result = &mut query => result.map_err(pg_error)?,
        _ = wait_cancel(&mut cancel) => {
            // Not reaching the server leaves the command running there: report a local cancel.
            if crate::pg_cancel(&token, target.ssl_mode.as_deref()).await.is_err() {
                return Err(CommandError::Cancelled);
            }
            return match tokio::time::timeout(Duration::from_secs(5), &mut query).await {
                Ok(Err(error)) if error.code() == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED) => {
                    Err(CommandError::CancelledConfirmed)
                }
                // The command finished before the cancel landed, or no answer came.
                _ => Err(CommandError::Cancelled),
            };
        }
    };
    let mut rows = Vec::new();
    let mut returned_rows = false;
    for message in messages {
        match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => {
                returned_rows = true;
                let mut object = Map::new();
                for (index, column) in row.columns().iter().enumerate() {
                    let value = match row.get(index) {
                        None => Value::Null,
                        Some(cell) => pg_value(cell, types.get(index)),
                    };
                    object.insert(column.name().to_owned(), value);
                }
                push(&mut rows, Value::Object(object))?;
            }
            tokio_postgres::SimpleQueryMessage::CommandComplete(count) if !returned_rows => {
                rows.push(json!({ "rows_affected": count }));
            }
            _ => {}
        }
    }
    Ok(rows)
}

/// Resolves once the operator asks to cancel; never if the sender is gone.
async fn wait_cancel(cancel: &mut watch::Receiver<bool>) {
    loop {
        if *cancel.borrow_and_update() {
            return;
        }
        if cancel.changed().await.is_err() {
            std::future::pending::<()>().await
        }
    }
}

/// A PostgreSQL text cell as JSON: numbers, booleans and JSON documents keep their type.
fn pg_value(cell: &str, kind: Option<&tokio_postgres::types::Type>) -> Value {
    use tokio_postgres::types::Type;
    match kind {
        Some(&Type::INT2 | &Type::INT4 | &Type::INT8 | &Type::OID) => {
            cell.parse::<i64>().map_or_else(|_| text(cell), Value::from)
        }
        Some(&Type::FLOAT4 | &Type::FLOAT8) => cell
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map_or_else(|| text(cell), Value::Number),
        // Only when the number survives the round trip; long decimals stay exact as text.
        Some(&Type::NUMERIC) => cell
            .parse::<f64>()
            .ok()
            .filter(|n| n.to_string() == cell)
            .and_then(serde_json::Number::from_f64)
            .map_or_else(|| text(cell), Value::Number),
        Some(&Type::BOOL) => Value::Bool(cell == "t"),
        Some(&Type::JSON | &Type::JSONB) => {
            serde_json::from_str(cell).map_or_else(|_| text(cell), trim)
        }
        _ => text(cell),
    }
}

fn pg_error(error: tokio_postgres::Error) -> CommandError {
    CommandError::Failed(match std::error::Error::source(&error) {
        Some(source) => format!("{error}: {source}"),
        None => error.to_string(),
    })
}

fn push(rows: &mut Vec<Value>, row: Value) -> Result<(), CommandError> {
    if rows.len() >= MAX_ROWS {
        return fail(format!(
            "O resultado passou de {MAX_ROWS} linhas; limite a consulta."
        ));
    }
    rows.push(row);
    Ok(())
}

async fn sql_server(
    endpoint: SqlServerEndpoint,
    password: &str,
    statement: &str,
    mut cancel: watch::Receiver<bool>,
) -> Rows {
    use futures_util::TryStreamExt;
    let mut client = crate::sql_server::connect_detailed(&endpoint, password)
        .await
        .map_err(CommandError::Failed)?;
    if *cancel.borrow_and_update() {
        return Err(CommandError::CancelledConfirmed);
    }
    // The statement travels alone: text appended to the batch would become part of a
    // CREATE PROCEDURE body and break CREATE VIEW, which must be the only statement.
    let work = async {
        let mut stream = client.simple_query(statement).await?;
        let mut returned_rows = false;
        let mut rows = Vec::new();
        while let Some(item) = stream.try_next().await? {
            // The column list comes first, even for a query that finds nothing.
            returned_rows = true;
            let Some(row) = item.into_row() else {
                continue;
            };
            let mut object = Map::new();
            for (column, data) in row.cells() {
                object.insert(column.name().to_owned(), mssql_value(data));
            }
            push(&mut rows, Value::Object(object))?;
        }
        drop(stream);
        if !returned_rows {
            // @@ROWCOUNT outlives the batch: what an UPDATE or DELETE without OUTPUT changed.
            let count = client
                .simple_query("SELECT ROWCOUNT_BIG()")
                .await?
                .into_row()
                .await?
                .and_then(|row| row.get::<i64, _>(0));
            rows.push(json!({ "rows_affected": count }));
        }
        Ok(rows)
    };
    let finished = tokio::select! {
        result = work => Some(result),
        _ = wait_cancel(&mut cancel) => None,
    };
    if let Some(result) = finished {
        return result;
    }
    // The next call on this session sends Attention, SQL Server's own cancel, and waits
    // until the server acknowledges that the batch stopped.
    Err(
        match crate::sql_server::cancel_and_confirm(&mut client).await {
            heimdall_domain::ReadOutcome::CancelledConfirmed => CommandError::CancelledConfirmed,
            _ => CommandError::Cancelled,
        },
    )
}

/// A SQL Server cell as JSON: dates and times in ISO 8601, binary as the `0x…` literal T-SQL takes.
fn mssql_value(data: &mssql::ColumnData<'_>) -> Value {
    use mssql::ColumnData;
    const DAYS_1900: i64 = -25_567;
    const DAYS_0001: i64 = -719_162;
    let nanos =
        |time: mssql::time::Time| time.increments() * 10u64.pow(9 - u32::from(time.scale().min(9)));
    let shown = |value: Option<String>| value.map_or(Value::Null, text);
    match data {
        ColumnData::U8(v) => json!(v),
        ColumnData::I16(v) => json!(v),
        ColumnData::I32(v) => json!(v),
        ColumnData::I64(v) => json!(v),
        ColumnData::F32(v) => json!(v),
        ColumnData::F64(v) => json!(v),
        ColumnData::Bit(v) => json!(v),
        ColumnData::String(v) => shown(v.as_ref().map(|s| s.to_string())),
        ColumnData::Guid(v) => shown(v.map(|g| g.to_string())),
        ColumnData::Numeric(v) => shown(v.map(|n| n.to_string())),
        ColumnData::Binary(v) => shown(v.as_ref().map(|bytes| hex(bytes))),
        ColumnData::Xml(v) => shown(v.as_ref().map(|xml| xml.to_string())),
        ColumnData::DateTime(v) => shown(v.map(|d| {
            // 1/300 s, shown in the milliseconds SQL Server itself rounds to.
            let millis = (u64::from(d.seconds_fragments()) * 1000 + 150) / 300;
            iso_date_time(DAYS_1900 + i64::from(d.days()), millis * 1_000_000, 3)
        })),
        ColumnData::SmallDateTime(v) => shown(v.map(|d| {
            let nanos = u64::from(d.seconds_fragments()) * 60_000_000_000;
            iso_date_time(DAYS_1900 + i64::from(d.days()), nanos, 0)
        })),
        ColumnData::Date(v) => shown(v.map(|d| iso_date(DAYS_0001 + i64::from(d.days())))),
        ColumnData::Time(v) => shown(v.map(|t| iso_time(nanos(t), t.scale()))),
        ColumnData::DateTime2(v) => shown(v.map(|d| {
            let days = DAYS_0001 + i64::from(d.date().days());
            iso_date_time(days, nanos(d.time()), d.time().scale())
        })),
        ColumnData::DateTimeOffset(v) => shown(v.map(|d| {
            // On the wire the moment is UTC; the offset says how the value was written.
            let (at, offset) = (d.datetime2(), i64::from(d.offset()));
            let utc = i128::from(DAYS_0001 + i64::from(at.date().days())) * DAY_NANOS as i128
                + i128::from(nanos(at.time()));
            let local = utc + i128::from(offset) * 60_000_000_000;
            format!(
                "{}{}{:02}:{:02}",
                iso_date_time(
                    local.div_euclid(DAY_NANOS as i128) as i64,
                    local.rem_euclid(DAY_NANOS as i128) as u64,
                    at.time().scale()
                ),
                if offset < 0 { '-' } else { '+' },
                offset.abs() / 60,
                offset.abs() % 60
            )
        })),
        other => text(format!("{other:?}")),
    }
}

const DAY_NANOS: u64 = 86_400_000_000_000;

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    // Two characters per byte; past the cell limit `text` cuts and marks the value.
    let mut out = String::from("0x");
    for byte in bytes.iter().take(MAX_TEXT) {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Days since 1970-01-01 as `YYYY-MM-DD` (proleptic Gregorian calendar).
fn iso_date(days: i64) -> String {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Nanoseconds since midnight as `HH:MM:SS`, with `scale` decimal places.
fn iso_time(nanos: u64, scale: u8) -> String {
    let seconds = nanos / 1_000_000_000;
    let mut out = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if scale > 0 {
        let fraction = format!("{:09}", nanos % 1_000_000_000);
        out.push('.');
        out.push_str(&fraction[..usize::from(scale.min(9))]);
    }
    out
}

/// The current instant, as in `2026-01-31T12:00:00Z`.
pub(crate) fn now_utc() -> String {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let day = DAY_NANOS / 1_000_000_000;
    format!(
        "{}Z",
        iso_date_time((now / day) as i64, now % day * 1_000_000_000, 0)
    )
}

fn iso_date_time(days: i64, nanos: u64, scale: u8) -> String {
    // Rounding 23:59:59.999 up lands on the next day.
    let days = days + (nanos / DAY_NANOS) as i64;
    format!("{}T{}", iso_date(days), iso_time(nanos % DAY_NANOS, scale))
}

async fn mysql(
    endpoint: MySqlEndpoint,
    password: &str,
    statement: &str,
    mut cancel: watch::Receiver<bool>,
) -> Rows {
    let mut conn = crate::mysql::connect_detailed(&endpoint, password)
        .await
        .map_err(CommandError::Failed)?;
    if *cancel.borrow_and_update() {
        return Err(CommandError::CancelledConfirmed);
    }
    let thread = conn.id();
    let rows = {
        let work = mysql_rows(&mut conn, statement);
        tokio::pin!(work);
        tokio::select! {
            rows = &mut work => rows,
            _ = wait_cancel(&mut cancel) => {
                // KILL QUERY from a second session stops the statement on the server; a user may
                // always kill its own threads. The running call then fails with 1317.
                let killed = async {
                    use mysql_async::prelude::Queryable;
                    let mut side = crate::mysql::connect_detailed(&endpoint, password).await?;
                    side.query_drop(format!("KILL QUERY {thread}")).await.map_err(|e| e.to_string())?;
                    let _ = side.disconnect().await;
                    Ok::<_, String>(())
                }.await;
                if killed.is_err() {
                    return Err(CommandError::Cancelled);
                }
                return match tokio::time::timeout(Duration::from_secs(5), &mut work).await {
                    Ok(Err(CommandError::CancelledConfirmed)) => Err(CommandError::CancelledConfirmed),
                    _ => Err(CommandError::Cancelled),
                };
            }
        }
    };
    let _ = conn.disconnect().await;
    rows
}

/// MySQL error 1317: the statement was interrupted by KILL QUERY.
fn my_error(error: mysql_async::Error) -> CommandError {
    match &error {
        mysql_async::Error::Server(server) if server.code == 1317 => {
            CommandError::CancelledConfirmed
        }
        _ => CommandError::Failed(error.to_string()),
    }
}

async fn mysql_rows(conn: &mut mysql_async::Conn, statement: &str) -> Rows {
    use mysql_async::prelude::Queryable;
    let mut result = conn.query_iter(statement).await.map_err(my_error)?;
    let mut rows = Vec::new();
    while !result.is_empty() {
        let set: Vec<mysql_async::Row> = result.collect().await.map_err(my_error)?;
        if set.is_empty() {
            rows.push(json!({ "rows_affected": result.affected_rows() }));
        }
        for row in set {
            let mut object = Map::new();
            for (index, column) in row.columns_ref().iter().enumerate() {
                let value = match row.as_ref(index) {
                    None | Some(mysql_async::Value::NULL) => Value::Null,
                    Some(mysql_async::Value::Int(v)) => json!(v),
                    Some(mysql_async::Value::UInt(v)) => json!(v),
                    Some(mysql_async::Value::Float(v)) => json!(v),
                    Some(mysql_async::Value::Double(v)) => json!(v),
                    Some(mysql_async::Value::Bytes(v)) => text(String::from_utf8_lossy(v)),
                    Some(other) => text(other.as_sql(true).trim_matches('\'').to_owned()),
                };
                object.insert(column.name_str().into_owned(), value);
            }
            push(&mut rows, Value::Object(object))?;
        }
    }
    Ok(rows)
}

/// Oracle has no in-band cancel in this driver: the session's SID and serial number go to a
/// second session that runs ALTER SYSTEM CANCEL SQL (needs the ALTER SYSTEM privilege). The
/// running call then fails with ORA-01013 and the uncommitted work rolls back.
async fn oracle(
    endpoint: OracleEndpoint,
    password: Zeroizing<String>,
    statement: String,
    timeout: Duration,
    mut cancel: watch::Receiver<bool>,
) -> Rows {
    let session = std::sync::Arc::new(std::sync::OnceLock::new());
    let work = tokio::task::spawn_blocking({
        let (endpoint, password, session) = (endpoint.clone(), password.clone(), session.clone());
        move || oracle_rows(endpoint, &password, &statement, timeout, &session)
    });
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => result?,
        _ = wait_cancel(&mut cancel) => {
            let Some((sid, serial)) = session.get().copied() else {
                return Err(CommandError::Cancelled);
            };
            let sent = tokio::task::spawn_blocking(move || {
                let side = crate::oracle::connect_detailed(&endpoint, &password)?;
                side.execute(&format!("ALTER SYSTEM CANCEL SQL '{sid}, {serial}'"), &[])
                    .map_err(|error| error.to_string())
            })
            .await;
            if !matches!(sent, Ok(Ok(_))) {
                return Err(CommandError::Cancelled);
            }
            match tokio::time::timeout(Duration::from_secs(5), &mut work).await {
                Ok(Ok(Err(CommandError::CancelledConfirmed))) => Err(CommandError::CancelledConfirmed),
                _ => Err(CommandError::Cancelled),
            }
        }
    }
}

/// ORA-01013: the call was cancelled. ponytail: matched on the message, the driver has no code accessor we use.
fn ora_error(error: oracledb::Error) -> CommandError {
    let message = error.to_string();
    if message.contains("ORA-01013") {
        CommandError::CancelledConfirmed
    } else {
        CommandError::Failed(message)
    }
}

fn oracle_rows(
    endpoint: OracleEndpoint,
    password: &str,
    statement: &str,
    timeout: Duration,
    session: &std::sync::OnceLock<(usize, usize)>,
) -> Rows {
    let connection =
        crate::oracle::connect_detailed(&endpoint, password).map_err(CommandError::Failed)?;
    connection.set_call_timeout(Some(timeout))?;
    let _ = session.set((connection.session_id()?, connection.serial_num()?));
    let head = statement.trim_start().to_ascii_uppercase();
    if !(head.starts_with("SELECT") || head.starts_with("WITH")) {
        let result = connection.execute(statement, &[]).map_err(ora_error)?;
        connection.commit().map_err(ora_error)?;
        return Ok(vec![json!({ "rows_affected": result.rows_affected() })]);
    }
    let cursor = connection.query(statement, &[]).map_err(ora_error)?;
    let names: Vec<String> = cursor
        .columns()
        .iter()
        .map(|c| c.name().to_owned())
        .collect();
    let mut rows = Vec::new();
    for row in cursor {
        let row = row.map_err(ora_error)?;
        let mut object = Map::new();
        for (index, name) in names.iter().enumerate() {
            let value = row.get::<Option<String>>(index)?.map_or(Value::Null, text);
            object.insert(name.clone(), value);
        }
        push(&mut rows, Value::Object(object))?;
    }
    Ok(rows)
}

/// SQLite runs in this process: on cancel the engine is interrupted, the statement stops
/// with SQLITE_INTERRUPT and its uncommitted changes roll back.
async fn sqlite(
    endpoint: SqliteEndpoint,
    root: PathBuf,
    protected: PathBuf,
    statement: String,
    mut cancel: watch::Receiver<bool>,
) -> Rows {
    let handle = std::sync::Arc::new(std::sync::OnceLock::new());
    let work = tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || sqlite_rows(endpoint, root, protected, &statement, &handle)
    });
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => result?,
        _ = wait_cancel(&mut cancel) => {
            let Some(handle) = handle.get() else {
                return Err(CommandError::Cancelled);
            };
            handle.interrupt();
            match tokio::time::timeout(Duration::from_secs(5), &mut work).await {
                Ok(Ok(Err(CommandError::CancelledConfirmed))) => Err(CommandError::CancelledConfirmed),
                _ => Err(CommandError::Cancelled),
            }
        }
    }
}

fn sqlite_error(error: rusqlite::Error) -> CommandError {
    match error.sqlite_error_code() {
        Some(rusqlite::ErrorCode::OperationInterrupted) => CommandError::CancelledConfirmed,
        _ => CommandError::Failed(error.to_string()),
    }
}

fn sqlite_rows(
    endpoint: SqliteEndpoint,
    root: PathBuf,
    protected: PathBuf,
    statement: &str,
    handle: &std::sync::OnceLock<rusqlite::InterruptHandle>,
) -> Rows {
    use rusqlite::types::ValueRef;
    let path = crate::sqlite::validate_path(&endpoint, &root, &protected)
        .map_err(|_| CommandError::Failed("Arquivo fora da pasta liberada.".into()))?;
    let db = rusqlite::Connection::open(path)?;
    let _ = handle.set(db.get_interrupt_handle());
    db.busy_timeout(Duration::from_secs(5))?;
    let mut prepared = db.prepare(statement).map_err(sqlite_error)?;
    if prepared.column_count() == 0 {
        let changed = prepared.execute([]).map_err(sqlite_error)?;
        return Ok(vec![json!({ "rows_affected": changed })]);
    }
    let names: Vec<String> = prepared
        .column_names()
        .iter()
        .map(|s| s.to_string())
        .collect();
    let mut cursor = prepared.query([]).map_err(sqlite_error)?;
    let mut rows = Vec::new();
    while let Some(row) = cursor.next().map_err(sqlite_error)? {
        let mut object = Map::new();
        for (index, name) in names.iter().enumerate() {
            let value = match row.get_ref(index)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(v) => json!(v),
                ValueRef::Real(v) => json!(v),
                ValueRef::Text(v) => text(String::from_utf8_lossy(v)),
                ValueRef::Blob(v) => json!(format!("<{} bytes>", v.len())),
            };
            object.insert(name.clone(), value);
        }
        push(&mut rows, Value::Object(object))?;
    }
    Ok(rows)
}

async fn cassandra(endpoint: CassandraEndpoint, password: &str, statement: &str) -> Rows {
    use scylla::value::Row;
    let session = crate::cassandra::connect(&endpoint, password)
        .await
        .map_err(|_| CommandError::Failed("Não foi possível conectar ao Cassandra.".into()))?;
    let result = session.query_unpaged(statement, ()).await?;
    let Ok(result) = result.into_rows_result() else {
        return Ok(vec![json!({ "ok": true })]);
    };
    let names: Vec<String> = result
        .column_specs()
        .iter()
        .map(|c| c.name().to_owned())
        .collect();
    let mut rows = Vec::new();
    for row in result.rows::<Row>()? {
        let mut object = Map::new();
        for (name, value) in names.iter().zip(row?.columns) {
            object.insert(name.clone(), value.map_or(Value::Null, cql));
        }
        push(&mut rows, Value::Object(object))?;
    }
    Ok(rows)
}

fn cql(value: scylla::value::CqlValue) -> Value {
    use scylla::value::CqlValue::*;
    match value {
        Boolean(v) => json!(v),
        TinyInt(v) => json!(v),
        SmallInt(v) => json!(v),
        Int(v) => json!(v),
        BigInt(v) => json!(v),
        Float(v) => json!(v),
        Double(v) => json!(v),
        Text(v) | Ascii(v) => text(v),
        Uuid(v) => json!(v.to_string()),
        Timeuuid(v) => json!(v.to_string()),
        Inet(v) => json!(v.to_string()),
        Counter(v) => json!(v.0),
        Blob(v) => text(hex(&v)),
        Date(v) => json!(iso_date(i64::from(v.0) - (1 << 31))),
        Time(v) => json!(iso_time(v.0.max(0) as u64, 9)),
        Timestamp(v) => json!(format!(
            "{}Z",
            iso_date_time(
                v.0.div_euclid(86_400_000),
                v.0.rem_euclid(86_400_000) as u64 * 1_000_000,
                3
            )
        )),
        Duration(v) => json!(format!("{}mo{}d{}ns", v.months, v.days, v.nanoseconds)),
        Varint(v) => json!(big_decimal(v.as_signed_bytes_be_slice(), 0)),
        Decimal(v) => {
            let (digits, scale) = v.as_signed_be_bytes_slice_and_exponent();
            json!(big_decimal(digits, scale))
        }
        Empty => json!(""),
        List(items) | Set(items) | Vector(items) => {
            Value::Array(items.into_iter().map(cql).collect())
        }
        Tuple(items) => Value::Array(
            items
                .into_iter()
                .map(|item| item.map_or(Value::Null, cql))
                .collect(),
        ),
        Map(items) => Value::Object(
            items
                .into_iter()
                .map(|(key, value)| {
                    let key = match cql(key) {
                        Value::String(key) => key,
                        other => other.to_string(),
                    };
                    (key, cql(value))
                })
                .collect(),
        ),
        UserDefinedType { fields, .. } => Value::Object(
            fields
                .into_iter()
                .map(|(name, value)| (name, value.map_or(Value::Null, cql)))
                .collect(),
        ),
        other => text(format!("{other:?}")),
    }
}

/// A two's complement big-endian integer with `scale` decimal places, in exact digits.
/// ponytail: past 128 bits it comes back as hex; use a bignum crate if anyone needs more.
fn big_decimal(bytes: &[u8], scale: i32) -> String {
    if bytes.len() > 16 {
        return format!("{}e{}", hex(bytes), -i64::from(scale));
    }
    let negative = bytes.first().is_some_and(|byte| byte & 0x80 != 0);
    let mut wide = [if negative { 0xff } else { 0 }; 16];
    wide[16 - bytes.len()..].copy_from_slice(bytes);
    let value = i128::from_be_bytes(wide);
    if !(1..=60).contains(&scale) {
        return if scale == 0 {
            value.to_string()
        } else {
            format!("{value}e{}", -i64::from(scale))
        };
    }
    let scale = scale as usize;
    let digits = format!("{:0>width$}", value.unsigned_abs(), width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    format!("{}{whole}.{fraction}", if negative { "-" } else { "" })
}

// --- HTTP family ----------------------------------------------------------------------------

/// One HTTP call: `{method, path, body?, headers?}` relative to `base`.
async fn web(
    base: &str,
    command: &Value,
    auth: &ApiAuth,
    fixed: &FixedHeaders,
    secret: &str,
) -> Rows {
    let method = field(command, "method")
        .unwrap_or("GET")
        .to_ascii_uppercase();
    let method = reqwest::Method::from_bytes(method.as_bytes())
        .map_err(|_| CommandError::Failed("Método HTTP inválido.".into()))?;
    let path = field(command, "path").unwrap_or("/");
    // A URL reader takes %2e for a dot, so `/%2e%2e/` also goes up.
    let climbs = path
        .split('?')
        .next()
        .unwrap_or("")
        .split('/')
        .any(|part| part.to_ascii_lowercase().replace("%2e", ".") == "..");
    if !path.starts_with('/') || climbs || path.contains(['\\', '#', '\t', '\r', '\n']) {
        return fail("O caminho precisa começar com / e não pode subir de pasta nem ter # ou \\.");
    }
    let mut url = reqwest::Url::parse(&format!("{base}{path}"))
        .map_err(|_| CommandError::Failed("Caminho inválido.".into()))?;
    let body: Vec<u8> = match command.get("body") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::String(text)) => text.clone().into_bytes(),
        Some(other) => serde_json::to_vec(other)?,
    };
    let sent: Vec<(String, String)> = match command.get("headers") {
        Some(Value::Object(map)) => map
            .iter()
            .map(|(name, value)| {
                let value = value
                    .as_str()
                    .map_or_else(|| value.to_string(), str::to_owned);
                (name.to_ascii_lowercase(), value)
            })
            .collect(),
        _ => Vec::new(),
    };
    let names: Vec<&str> = sent.iter().map(|(name, _)| name.as_str()).collect();
    if let Some(why) = auth.refuses(&names, fixed) {
        return fail(why);
    }
    let mut headers: Vec<(String, String)> = fixed
        .iter()
        .flatten()
        .map(|(name, value)| (name.to_ascii_lowercase(), value.clone()))
        .collect();
    headers.extend(sent);
    if !body.is_empty() && !headers.iter().any(|(name, _)| name == "content-type") {
        let json = command.get("body").is_some_and(|b| !b.is_string());
        headers.push((
            "content-type".into(),
            if json {
                "application/json"
            } else {
                "text/plain; charset=utf-8"
            }
            .into(),
        ));
    }
    let signature = sign(auth, secret).await.map_err(CommandError::Failed)?;
    if let Some((name, value)) = &signature.query {
        if url.query_pairs().any(|(other, _)| other == name.as_str()) {
            return fail(format!(
                "O parâmetro {name} é preenchido pelo Heimdall, com a chave da conexão. Envie o comando sem ele."
            ));
        }
        url.query_pairs_mut().append_pair(name, value);
    }
    if let ApiAuth::Aws {
        access_key_id,
        region,
        service,
    } = auth
    {
        aws_headers(
            &method,
            &url,
            &mut headers,
            &body,
            [access_key_id, region, service],
            secret,
        )?;
    }
    headers.extend(signature.headers);
    let mut request = client()?.request(method, url).body(body);
    for (name, value) in &headers {
        request = request.header(name, value);
    }
    crate::api::auth::mark_sent();
    let response = request
        .send()
        .await
        .map_err(|error| CommandError::Failed(net_error(error)))?;
    let status = response.status().as_u16();
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    let content_type = header("content-type").unwrap_or("").to_owned();
    // The ones that say what to do next; cookies and the rest stay out.
    let mut useful = Map::new();
    for name in response.headers().keys().map(|name| name.as_str()) {
        let wanted = matches!(
            name,
            "location" | "link" | "retry-after" | "etag" | "x-total-count" | "x-request-id"
        ) || name.contains("ratelimit")
            || name.contains("rate-limit");
        if let Some(value) = header(name).filter(|_| wanted) {
            useful.insert(name.to_owned(), json!(value));
        }
    }
    let bytes = read(response, MAX_BODY)
        .await
        .map_err(CommandError::Failed)?;
    let body = serde_json::from_slice::<Value>(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    let mut row = json!({"status": status, "content_type": content_type, "body": body});
    if !useful.is_empty() {
        row["headers"] = Value::Object(useful);
    }
    if (300..400).contains(&status) && row["headers"]["location"].is_string() {
        row["note"] = json!(
            "O Heimdall não segue redirecionamentos, para a credencial não ir a outro endereço."
        );
    }
    // Hidden before the text is cut: a cut in the middle of the key would leave half of it.
    Ok(vec![trim(redact(row, &signature.secrets))])
}

/// Signature Version 4 over the final URL, headers and body.
fn aws_headers(
    method: &reqwest::Method,
    url: &reqwest::Url,
    headers: &mut Vec<(String, String)>,
    body: &[u8],
    [key, region, service]: [&String; 3],
    secret: &str,
) -> Result<(), CommandError> {
    use aws_sigv4::http_request::{
        sign, PayloadChecksumKind, SignableBody, SignableRequest, SigningSettings,
    };
    use aws_sigv4::sign::v4;
    let host = match url.port() {
        Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
        None => url.host_str().unwrap_or_default().to_owned(),
    };
    headers.push(("host".into(), host));
    let identity =
        aws_credential_types::Credentials::new(key, secret, None, None, "heimdall_vault").into();
    let mut settings = SigningSettings::default();
    if service == "s3" {
        settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    }
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name(service)
        .time(SystemTime::now())
        .settings(settings)
        .build()?
        .into();
    let request = SignableRequest::new(
        method.as_str(),
        url.as_str(),
        headers.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        SignableBody::Bytes(body),
    )?;
    let (instructions, _) = sign(request, &params)?.into_parts();
    for (name, value) in instructions.headers() {
        headers.push((name.to_owned(), value.to_owned()));
    }
    headers.retain(|(name, _)| name != "host");
    Ok(())
}

// --- gRPC ------------------------------------------------------------------------------------

#[derive(Default, Clone)]
pub(crate) struct RawCodec;

impl tonic::codec::Codec for RawCodec {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = RawCodec;
    type Decoder = RawCodec;
    fn encoder(&mut self) -> Self::Encoder {
        RawCodec
    }
    fn decoder(&mut self) -> Self::Decoder {
        RawCodec
    }
}

impl tonic::codec::Encoder for RawCodec {
    type Item = Vec<u8>;
    type Error = tonic::Status;
    fn encode(
        &mut self,
        item: Vec<u8>,
        dst: &mut tonic::codec::EncodeBuf<'_>,
    ) -> Result<(), tonic::Status> {
        use bytes::BufMut;
        dst.put_slice(&item);
        Ok(())
    }
}

impl tonic::codec::Decoder for RawCodec {
    type Item = Vec<u8>;
    type Error = tonic::Status;
    fn decode(
        &mut self,
        src: &mut tonic::codec::DecodeBuf<'_>,
    ) -> Result<Option<Vec<u8>>, tonic::Status> {
        use bytes::Buf;
        let mut out = vec![0; src.remaining()];
        src.copy_to_slice(&mut out);
        Ok(Some(out))
    }
}

async fn grpc(
    endpoint: GrpcEndpoint,
    secret: &str,
    command: &Value,
    schema: Option<&str>,
    deadline: Instant,
) -> Rows {
    use base64::{engine::general_purpose::STANDARD, Engine};
    if !endpoint.valid() {
        return fail("Conexão inválida.");
    }
    let method = field(command, "method").unwrap_or("");
    if !method.starts_with('/') || method.matches('/').count() != 2 {
        return fail("Use o método no formato /pacote.Servico/Metodo.");
    }
    let mut extra = Vec::new();
    if let Some(Value::Object(map)) = command.get("metadata") {
        for (name, value) in map {
            let Some(value) = value.as_str() else {
                return fail(format!("O metadado {name} precisa ser um texto."));
            };
            extra.push((name.to_ascii_lowercase(), value.to_owned()));
        }
    }
    let names: Vec<&str> = extra.iter().map(|(name, _)| name.as_str()).collect();
    if let Some(why) = endpoint.signing().refuses(&names, &endpoint.headers) {
        return fail(why);
    }
    let mut session = crate::api::grpc_docs::Session::open(&endpoint, secret, deadline)
        .await
        .map_err(CommandError::Failed)?;
    let json = command.get("message").filter(|message| !message.is_null());
    let described = match (json, schema) {
        (None, _) => None,
        (Some(_), Some(schema)) => {
            Some(crate::api::grpc_docs::method(schema, method).map_err(CommandError::Failed)?)
        }
        (Some(_), None) => Some(
            session
                .reflected_method(method)
                .await
                .map_err(CommandError::Failed)?,
        ),
    };
    let message = match (&described, json) {
        (Some(described), Some(json)) => {
            crate::api::grpc_docs::encode(&described.input(), json).map_err(CommandError::Failed)?
        }
        _ => STANDARD
            .decode(field(command, "message_base64").unwrap_or(""))
            .map_err(|_| CommandError::Failed("message_base64 não é base64.".into()))?,
    };
    crate::api::auth::mark_sent();
    let row = match session
        .unary(method, message, &extra)
        .await
        .map_err(CommandError::Failed)?
    {
        Ok(reply) => match &described {
            Some(described) => json!({
                "status": "OK",
                "message": crate::api::grpc_docs::decode(described.output(), &reply)
                    .map_err(CommandError::Failed)?,
            }),
            None => json!({"status": "OK", "message_base64": STANDARD.encode(reply)}),
        },
        Err(status) => {
            json!({"status": format!("{:?}", status.code()), "message": status.message()})
        }
    };
    Ok(vec![trim(redact(row, session.secrets()))])
}

async fn soap(endpoint: SoapEndpoint, command: &Value, secret: &str) -> Rows {
    if !endpoint.valid() {
        return fail("Conexão inválida.");
    }
    let action = field(command, "action");
    if action.is_some_and(|action| action.contains(['\r', '\n'])) {
        return fail("SOAPAction inválida.");
    }
    let mut envelope = field(command, "envelope").unwrap_or("").to_owned();
    let headers = match (field(command, "version"), action) {
        (None | Some("" | "1.1"), None) => json!({"content-type": "text/xml; charset=utf-8"}),
        (None | Some("" | "1.1"), Some(action)) => {
            json!({"content-type": "text/xml; charset=utf-8", "soapaction": action})
        }
        // In 1.2 the action is a parameter of the content type.
        (Some("1.2"), action) => match action.map(|action| action.trim_matches('"')) {
            None | Some("") => json!({"content-type": "application/soap+xml; charset=utf-8"}),
            Some(action) => {
                json!({"content-type": format!("application/soap+xml; charset=utf-8; action=\"{action}\"")})
            }
        },
        _ => return fail("version precisa ser 1.1 ou 1.2."),
    };
    let signing = endpoint.signing();
    if let ApiAuth::WsSecurity { username, digest } = &signing {
        envelope = crate::api::wsdl::with_username_token(&envelope, username, secret, *digest)
            .map_err(CommandError::Failed)?;
    }
    let base = format!(
        "{}://{}:{}",
        crate::scheme(endpoint.https),
        crate::bracket(&endpoint.host),
        endpoint.port
    );
    let call =
        json!({"method": "POST", "path": endpoint.path, "body": envelope, "headers": headers});
    let mut rows = web(&base, &call, &signing, &endpoint.headers, secret).await?;
    if field(command, "response") == Some("json") {
        for row in &mut rows {
            if let Some(body) = row["body"]
                .as_str()
                .and_then(crate::api::wsdl::body_as_json)
            {
                row["body"] = body;
            }
        }
    }
    Ok(rows)
}

// --- Document and key-value stores ------------------------------------------------------------

/// The run gets its own appName, so a cancel finds its operations with currentOp ($ownOps)
/// and stops them with killOp; the running command then fails with Interrupted (11601).
async fn mongo(
    endpoint: MongoEndpoint,
    password: &str,
    command: &Value,
    mut cancel: watch::Receiver<bool>,
) -> Rows {
    use mongodb::{
        bson::{doc, Bson},
        Client,
    };
    if !endpoint.valid() {
        return fail("Conexão inválida.");
    }
    let tag = format!(
        "heimdall-{}",
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let mut options = endpoint.client_options(password).await?;
    options.server_selection_timeout = Some(Duration::from_secs(5));
    options.app_name = Some(tag.clone());
    let client = Client::with_options(options)?;
    let Bson::Document(document) = Bson::try_from(command["command"].clone())? else {
        return fail("O comando precisa ser um documento.");
    };
    let database = client.database(endpoint.database_or_admin());
    let work = std::future::IntoFuture::into_future(database.run_command(document));
    tokio::pin!(work);
    let reply = tokio::select! {
        reply = &mut work => reply.map_err(mongo_error)?,
        _ = wait_cancel(&mut cancel) => {
            let admin = client.database("admin");
            let Ok(current) = admin.run_command(doc! {"currentOp": 1, "$ownOps": true, "appName": &tag}).await else {
                return Err(CommandError::Cancelled);
            };
            for op in current.get_array("inprog").map(|ops| ops.as_slice()).unwrap_or_default() {
                if let Some(opid) = op.as_document().and_then(|op| op.get("opid")) {
                    let _ = admin.run_command(doc! {"killOp": 1, "op": opid.clone()}).await;
                }
            }
            return match tokio::time::timeout(Duration::from_secs(5), &mut work).await {
                Ok(Err(error)) if matches!(mongo_error(error.clone()), CommandError::CancelledConfirmed) => {
                    Err(CommandError::CancelledConfirmed)
                }
                _ => Err(CommandError::Cancelled),
            };
        }
    };
    Ok(vec![trim(Bson::Document(reply).into_relaxed_extjson())])
}

/// MongoDB 11601 (Interrupted): killOp stopped the operation.
fn mongo_error(error: mongodb::error::Error) -> CommandError {
    match error.kind.as_ref() {
        mongodb::error::ErrorKind::Command(command) if command.code == 11601 => {
            CommandError::CancelledConfirmed
        }
        _ => CommandError::Failed(error.to_string()),
    }
}

async fn redis(endpoint: KeyValueEndpoint, password: &str, command: &Value) -> Rows {
    if !endpoint.valid() {
        return fail("Conexão inválida.");
    }
    let stream = crate::open(&endpoint.host, endpoint.port, endpoint.tls.as_deref(), &[]).await?;
    let mut reader = BufReader::new(stream);
    let resp = |parts: &[&str]| {
        let mut out = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
            out.extend_from_slice(part.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        out
    };
    for login in endpoint.redis_login(password) {
        let parts: Vec<&str> = login.iter().map(String::as_str).collect();
        reader.get_mut().write_all(&resp(&parts)).await?;
        if let Value::Object(error) = resp_value(&mut reader, 0).await? {
            return fail(
                error
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("AUTH ou SELECT recusado.")
                    .to_owned(),
            );
        }
    }
    let args: Vec<&str> = command["args"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    reader.get_mut().write_all(&resp(&args)).await?;
    Ok(vec![json!({ "reply": resp_value(&mut reader, 0).await? })])
}

/// Reads one RESP2 reply; errors come back as {"error": text}.
fn resp_value<'a>(
    reader: &'a mut BufReader<crate::Stream>,
    depth: usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, CommandError>> + Send + 'a>> {
    Box::pin(async move {
        if depth > 8 {
            return fail("Resposta do Redis aninhada demais.");
        }
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return fail("O Redis fechou a conexão.");
        }
        let line = line.trim_end_matches(['\r', '\n']);
        let (kind, rest) = line.split_at(line.len().min(1));
        Ok(match kind {
            "+" => json!(rest),
            "-" => json!({ "error": rest }),
            ":" => json!(rest.parse::<i64>().unwrap_or_default()),
            "$" => {
                let size: i64 = rest.parse().unwrap_or(-1);
                if size < 0 {
                    return Ok(Value::Null);
                }
                if size as usize > MAX_BODY {
                    return fail("Valor grande demais.");
                }
                let mut bytes = vec![0; size as usize + 2];
                reader.read_exact(&mut bytes).await?;
                bytes.truncate(size as usize);
                text(String::from_utf8_lossy(&bytes))
            }
            "*" => {
                let count: i64 = rest.parse().unwrap_or(-1);
                if count < 0 {
                    return Ok(Value::Null);
                }
                let mut items = Vec::new();
                for _ in 0..count.min(MAX_ROWS as i64) {
                    items.push(resp_value(reader, depth + 1).await?);
                }
                Value::Array(items)
            }
            _ => return fail("Resposta do Redis não reconhecida."),
        })
    })
}

async fn memcached(endpoint: KeyValueEndpoint, command: &Value) -> Rows {
    if !endpoint.valid() {
        return fail("Conexão inválida.");
    }
    let line = field(command, "command").unwrap_or("");
    if line.contains(['\r', '\n']) {
        return fail("O comando é uma linha só.");
    }
    let stream = crate::open(&endpoint.host, endpoint.port, endpoint.tls.as_deref(), &[]).await?;
    let mut reader = BufReader::new(stream);
    let mut request = format!("{line}\r\n");
    if let Some(data) = field(command, "data") {
        request.push_str(data);
        request.push_str("\r\n");
    }
    let reply = MemcachedReply::of(line);
    request.push_str(reply.barrier());
    reader.get_mut().write_all(request.as_bytes()).await?;
    Ok(vec![memcached_reply(&mut reader, reply).await?])
}

/// How a Memcached command's answer ends.
#[derive(Clone, Copy, PartialEq, Debug)]
enum MemcachedReply {
    /// One line: storage, `incr`, `delete`, `version`…
    Line,
    /// Items or statistics, closed by `END` (`EN` in the meta dump).
    UntilEnd,
    /// Meta commands may stay silent (`q` flag), so a `mn` after them marks the end.
    UntilNoop,
    /// `noreply`: nothing comes back; a `version` after it proves the server took the command.
    Nothing,
}

impl MemcachedReply {
    fn of(line: &str) -> Self {
        let words: Vec<&str> = line.split_whitespace().collect();
        match words.as_slice() {
            ["mg" | "ms" | "md" | "ma" | "me", ..] => Self::UntilNoop,
            ["get" | "gets" | "gat" | "gats" | "stats", ..]
            | ["lru_crawler", "metadump" | "mgdump", ..] => Self::UntilEnd,
            [_, .., "noreply"] => Self::Nothing,
            _ => Self::Line,
        }
    }

    fn barrier(self) -> &'static str {
        match self {
            Self::UntilNoop => "mn\r\n",
            Self::Nothing => "version\r\n",
            Self::Line | Self::UntilEnd => "",
        }
    }
}

/// Reads one answer as `{"lines": […]}`. Values are read by their announced size, so a value
/// that looks like a protocol line ("1", "END") never ends the answer early. An answer that
/// could not be read to its end says so in `truncated`.
async fn memcached_reply<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    reply: MemcachedReply,
) -> Result<Value, CommandError> {
    let mut lines = Vec::new();
    let mut size = 0;
    let truncated = loop {
        if lines.len() >= MAX_ROWS || size > MAX_BODY {
            break Some("A resposta passou do limite; peça menos chaves.");
        }
        let mut line = Vec::new();
        if (&mut *reader)
            .take(MAX_BODY as u64)
            .read_until(b'\n', &mut line)
            .await?
            == 0
        {
            break Some("O servidor fechou a conexão antes do fim da resposta.");
        }
        size += line.len();
        let line = String::from_utf8_lossy(&line)
            .trim_end_matches(['\r', '\n'])
            .to_owned();
        let words: Vec<&str> = line.split_whitespace().collect();
        let failed = matches!(
            words.first(),
            Some(&("ERROR" | "CLIENT_ERROR" | "SERVER_ERROR"))
        );
        let done = failed
            || match reply {
                MemcachedReply::Line => true,
                MemcachedReply::UntilEnd => {
                    matches!(line.as_str(), "END" | "EN" | "OK" | "RESET")
                }
                MemcachedReply::UntilNoop => line == "MN",
                MemcachedReply::Nothing => words.first() == Some(&"VERSION"),
            };
        // `VALUE <key> <flags> <bytes> [<cas>]` and `VA <bytes> <flags>*` announce a data block.
        let block = match (reply, words.as_slice()) {
            (MemcachedReply::UntilEnd, ["VALUE", _, _, bytes, ..])
            | (MemcachedReply::UntilNoop, ["VA", bytes, ..]) => bytes.parse::<usize>().ok(),
            _ => None,
        };
        // The barrier's own answer is not part of the command's.
        if !done || failed || matches!(reply, MemcachedReply::Line | MemcachedReply::UntilEnd) {
            lines.push(text(line));
        }
        if done {
            break None;
        }
        if let Some(bytes) = block {
            if size + bytes > MAX_BODY {
                break Some("A resposta passou do limite; peça menos chaves.");
            }
            let mut data = vec![0; bytes + 2];
            if reader.read_exact(&mut data).await.is_err() {
                break Some("O servidor fechou a conexão antes do fim da resposta.");
            }
            size += data.len();
            data.truncate(bytes);
            lines.push(text(String::from_utf8_lossy(&data)));
        }
    };
    let mut row = json!({ "lines": lines });
    if let Some(reason) = truncated {
        row["truncated"] = json!(reason);
    }
    Ok(row)
}

// --- Files and messaging -----------------------------------------------------------------------

/// One shell command. A cancel, the deadline or too much output stops it on the server.
async fn ssh(
    endpoint: SshEndpoint,
    secret: Zeroizing<String>,
    command: Value,
    deadline: Instant,
    cancel: watch::Receiver<bool>,
) -> Rows {
    let time = deadline.saturating_duration_since(Instant::now());
    let ending = tokio::task::spawn_blocking(move || {
        crate::ssh::exec(
            &endpoint,
            &secret,
            field(&command, "command").unwrap_or(""),
            field(&command, "stdin").unwrap_or("").as_bytes(),
            time,
            &cancel,
        )
    })
    .await?;
    match ending {
        Ok(crate::ssh::Ending::Rows(rows)) => Ok(rows),
        Ok(crate::ssh::Ending::Cancelled(true)) => Err(CommandError::CancelledConfirmed),
        Ok(crate::ssh::Ending::Cancelled(false)) => Err(CommandError::Cancelled),
        Err(error) => fail(error),
    }
}

fn sftp(endpoint: SftpEndpoint, key: &str, command: &Value, timeout_ms: u64) -> Rows {
    use std::io::{Read, Write};
    let relative = field(command, "path").unwrap_or("");
    let inside = |path: &str| -> Result<std::path::PathBuf, CommandError> {
        if path.split('/').any(|part| part == "..") {
            return fail("O caminho não pode subir de pasta.");
        }
        Ok(std::path::Path::new(&endpoint.root).join(path.trim_start_matches('/')))
    };
    let path = inside(relative)?;
    let (_session, sftp) =
        crate::sftp::open(&endpoint, key, timeout_ms).map_err(CommandError::Failed)?;
    let row = match field(command, "action").unwrap_or("") {
        "list" => {
            let entries = sftp.readdir(&path)?;
            let items: Vec<Value> = entries
                .into_iter()
                .take(MAX_ROWS)
                .map(|(name, stat)| json!({"name": name.file_name().map(|n| n.to_string_lossy().into_owned()), "size": stat.size, "dir": stat.is_dir()}))
                .collect();
            return Ok(items);
        }
        "read" => {
            let mut file = sftp.open(&path)?;
            let mut bytes = Vec::new();
            std::io::Read::by_ref(&mut file).take(MAX_BODY as u64 + 1).read_to_end(&mut bytes)?;
            if bytes.len() > MAX_BODY {
                return fail("O arquivo passou de 8 MB.");
            }
            json!({"path": relative, "content": text(String::from_utf8_lossy(&bytes))})
        }
        "write" => {
            let content = field(command, "content").unwrap_or("");
            sftp.create(&path)?.write_all(content.as_bytes())?;
            json!({"path": relative, "written_bytes": content.len()})
        }
        "delete" => {
            sftp.unlink(&path)?;
            json!({"path": relative, "deleted": true})
        }
        "mkdir" => {
            sftp.mkdir(&path, 0o755)?;
            json!({"path": relative, "created": true})
        }
        "rmdir" => {
            sftp.rmdir(&path)?;
            json!({"path": relative, "removed": true})
        }
        "rename" => {
            let to = inside(field(command, "to").unwrap_or(""))?;
            sftp.rename(&path, &to, None)?;
            json!({"path": relative, "to": field(command, "to")})
        }
        "stat" => {
            let stat = sftp.stat(&path)?;
            json!({"path": relative, "size": stat.size, "dir": stat.is_dir(), "modified": stat.mtime})
        }
        _ => return fail("Ação de SFTP desconhecida: use list, read, write, delete, mkdir, rmdir, rename ou stat."),
    };
    Ok(vec![row])
}

/// Publishes one message; the confirm says whether a queue took it.
pub(crate) async fn publish(
    channel: &lapin::Channel,
    command: &Value,
) -> lapin::Result<lapin::publisher_confirm::PublisherConfirm> {
    channel
        .basic_publish(
            field(command, "exchange").unwrap_or(""),
            field(command, "routing_key")
                .or(field(command, "queue"))
                .unwrap_or(""),
            lapin::options::BasicPublishOptions {
                // Without it the server drops a message no queue takes, and still confirms.
                mandatory: true,
                ..Default::default()
            },
            field(command, "body").unwrap_or("").as_bytes(),
            lapin::BasicProperties::default().with_delivery_mode(2),
        )
        .await
}

pub(crate) fn returned(message: &lapin::message::BasicReturnMessage) -> String {
    format!(
        "A mensagem não chegou a nenhuma fila e foi devolvida pelo RabbitMQ ({} {}). Confira o nome da fila, ou o exchange e a routing key.",
        message.reply_code, message.reply_text
    )
}

async fn rabbitmq(endpoint: RabbitEndpoint, password: &str, command: &Value) -> Rows {
    use lapin::{options::*, publisher_confirm::Confirmation};
    if !endpoint.valid() || password.is_empty() {
        return fail("Conexão inválida.");
    }
    let connection = endpoint.connect(password).await?;
    let channel = connection.create_channel().await?;
    let row = match field(command, "action").unwrap_or("") {
        "publish" => {
            channel
                .confirm_select(ConfirmSelectOptions::default())
                .await?;
            match publish(&channel, command).await?.await? {
                Confirmation::Ack(None) => json!({"published": true, "acked": true}),
                Confirmation::Ack(Some(message)) => return fail(returned(&message)),
                _ => return fail("O RabbitMQ recusou a mensagem. Ela não foi publicada."),
            }
        }
        "get" => {
            let queue = field(command, "queue").unwrap_or("");
            match channel
                .basic_get(queue, BasicGetOptions { no_ack: true })
                .await?
            {
                Some(message) => {
                    json!({"queue": queue, "body": text(String::from_utf8_lossy(&message.delivery.data)), "remaining": message.message_count})
                }
                None => json!({"queue": queue, "body": null}),
            }
        }
        _ => return fail("Ação de RabbitMQ desconhecida: use publish ou get."),
    };
    let _ = connection.close(0, "").await;
    Ok(vec![row])
}

async fn kafka(
    endpoint: KafkaEndpoint,
    password: &str,
    command: &Value,
    deadline: Instant,
) -> Rows {
    use rdkafka::{
        consumer::{Consumer, StreamConsumer},
        producer::{FutureProducer, FutureRecord},
        Message,
    };
    if !endpoint.valid() {
        return fail("Conexão inválida.");
    }
    let client = || {
        endpoint
            .client(password)
            .ok_or(CommandError::Failed("Informe a senha do SASL.".into()))
    };
    let topic = field(command, "topic").unwrap_or("");
    match field(command, "action").unwrap_or("") {
        "produce" => {
            let producer: FutureProducer = client()?
                .set("acks", "all")
                .set("message.timeout.ms", "15000")
                .create()?;
            let value = field(command, "value").unwrap_or("");
            let mut record = FutureRecord::<str, str>::to(topic).payload(value);
            if let Some(key) = field(command, "key") {
                record = record.key(key);
            }
            let delivered = producer
                .send(record, Duration::from_secs(5))
                .await
                .map_err(|(error, _)| CommandError::Failed(error.to_string()))?;
            Ok(vec![
                json!({"partition": delivered.partition, "offset": delivered.offset}),
            ])
        }
        "consume" => {
            let max = command
                .get("max_messages")
                .and_then(Value::as_u64)
                .unwrap_or(10)
                .clamp(1, 1000) as usize;
            let consumer: StreamConsumer = client()?
                .set(
                    "group.id",
                    field(command, "group_id").unwrap_or("heimdall-command"),
                )
                .set("auto.offset.reset", "earliest")
                .set("enable.auto.commit", "true")
                .create()?;
            consumer.subscribe(&[topic])?;
            let mut rows = Vec::new();
            // Stops after `max` messages or five quiet seconds.
            while rows.len() < max {
                let wait = (Instant::now() + Duration::from_secs(5)).min(deadline);
                let Ok(message) = timeout_at(wait, consumer.recv()).await else {
                    break;
                };
                let message = message?;
                rows.push(json!({
                    "partition": message.partition(),
                    "offset": message.offset(),
                    "key": message.key().map(|k| text(String::from_utf8_lossy(k))),
                    "value": message.payload().map(|v| text(String::from_utf8_lossy(v))),
                }));
            }
            Ok(rows)
        }
        _ => fail("Ação de Kafka desconhecida: use produce ou consume."),
    }
}

#[cfg(test)]
mod tests {
    async fn memcached_answer(command: &str, wire: &str) -> Value {
        let mut reader = BufReader::new(wire.as_bytes());
        match memcached_reply(&mut reader, MemcachedReply::of(command)).await {
            Ok(row) => row,
            Err(_) => panic!("{command}"),
        }
    }

    #[tokio::test]
    async fn memcached_values_that_look_like_protocol_do_not_end_the_answer() {
        let row = memcached_answer(
            "get a b c",
            "VALUE a 0 1\r\n1\r\nVALUE b 0 3\r\nEND\r\nVALUE c 0 4\r\nx\r\ny\r\nEND\r\n",
        )
        .await;
        assert_eq!(
            row,
            json!({"lines": ["VALUE a 0 1", "1", "VALUE b 0 3", "END", "VALUE c 0 4", "x\r\ny", "END"]})
        );
        assert_eq!(
            memcached_answer("incr n 1", "42\r\n").await,
            json!({"lines": ["42"]})
        );
        let cut = memcached_answer("get a b", "VALUE a 0 1\r\n1\r\n").await;
        assert!(cut["truncated"].is_string());
    }

    #[tokio::test]
    async fn memcached_meta_commands_end_at_their_own_answer() {
        for (command, wire, lines) in [
            ("mg k v", "EN\r\nMN\r\n", json!(["EN"])),
            (
                "mg k v",
                "VA 2 t0\r\nMN\r\nMN\r\n",
                json!(["VA 2 t0", "MN"]),
            ),
            ("md k q", "MN\r\n", json!([])),
            ("ms k 2", "HD\r\nMN\r\n", json!(["HD"])),
            // Servers older than 1.6 do not know them.
            ("mg k v", "ERROR\r\nERROR\r\n", json!(["ERROR"])),
            ("mn", "MN\r\n", json!(["MN"])),
            ("set k 0 0 1 noreply", "VERSION 1.6.0\r\n", json!([])),
        ] {
            let row = memcached_answer(command, wire).await;
            assert_eq!(row, json!({ "lines": lines }), "{command}");
        }
    }

    #[test]
    fn dates_and_binary_are_readable() {
        use mssql::{time, ColumnData};
        let day = time::Date::new(739_607); // 2025-12-23
        let noon = time::Time::new(432_001_234_567, 7);
        let at = time::DateTime2::new(day, noon);
        for (data, shown) in [
            (ColumnData::Date(Some(day)), json!("2025-12-23")),
            (ColumnData::Time(Some(noon)), json!("12:00:00.1234567")),
            (
                ColumnData::DateTime2(Some(at)),
                json!("2025-12-23T12:00:00.1234567"),
            ),
            (
                ColumnData::DateTimeOffset(Some(time::DateTimeOffset::new(at, -780))),
                json!("2025-12-22T23:00:00.1234567-13:00"),
            ),
            (
                ColumnData::DateTime(Some(time::DateTime::new(0, 25_919_999))),
                json!("1900-01-01T23:59:59.997"),
            ),
            (
                ColumnData::SmallDateTime(Some(time::SmallDateTime::new(59, 61))),
                json!("1900-03-01T01:01:00"),
            ),
            (ColumnData::Date(None), Value::Null),
            (
                ColumnData::Binary(Some(vec![0u8, 0xff].into())),
                json!("0x00ff"),
            ),
        ] {
            assert_eq!(mssql_value(&data), shown);
        }
        assert_eq!(iso_date(0), "1970-01-01");
        assert_eq!(iso_date(11_016), "2000-02-29");
        assert_eq!(iso_date(-719_162), "0001-01-01");
        assert_eq!(big_decimal(&[0xff], 2), "-0.01");
        assert_eq!(big_decimal(&[0x04, 0xd2], 2), "12.34");
        use scylla::value::{CqlDate, CqlTimestamp, CqlValue};
        assert_eq!(cql(CqlValue::Date(CqlDate(1 << 31))), "1970-01-01");
        assert_eq!(
            cql(CqlValue::Timestamp(CqlTimestamp(-1))),
            "1969-12-31T23:59:59.999Z"
        );
    }

    /// Real server: a SELECT carries only its own rows, a write says how many it changed, and
    /// a statement that must be alone in its batch is sent alone.
    #[tokio::test]
    #[ignore = "set HEIMDALL_TEST_MSSQL_CANCEL"]
    async fn sql_server_rows_dates_and_counts() {
        let Ok(target) = std::env::var("HEIMDALL_TEST_MSSQL_CANCEL") else {
            eprintln!("skipped: set HEIMDALL_TEST_MSSQL_CANCEL");
            return;
        };
        let parts: Vec<&str> = target.splitn(5, ':').collect();
        let ask = |statement: &'static str| {
            let job = CommandJob {
                kind: "sql_server".into(),
                endpoint: json!({"host": parts[0], "port": parts[1].parse::<u16>().unwrap(), "database": "tempdb", "username": parts[3], "trust_server_certificate": true}),
                secret: Zeroizing::new(parts[4].to_owned()),
                command: json!({ "statement": statement }),
                deadline_epoch: 4_000_000_000,
                schema: None,
                sqlite_root: None,
            };
            async move {
                let (_cancel, receiver) = watch::channel(false);
                match run(job, receiver).await {
                    Ok(rows) => Value::Array(rows),
                    Err(CommandError::Failed(error)) => panic!("{statement}: {error}"),
                    Err(_) => panic!("{statement}: cancelled"),
                }
            }
        };
        assert_eq!(
            ask("SELECT CAST('2026-01-02T03:04:05.67' AS datetime2(2)) AS at, CAST('2026-01-02' AS date) AS day, 0x0aff AS bin").await,
            json!([{"at": "2026-01-02T03:04:05.67", "day": "2026-01-02", "bin": "0x0aff"}])
        );
        assert_eq!(ask("SELECT 1 AS n WHERE 1 = 0").await, json!([]));
        assert_eq!(
            ask("DECLARE @t TABLE(n int); INSERT INTO @t VALUES (1),(2),(3)").await,
            json!([{"rows_affected": 3}])
        );
        ask("CREATE OR ALTER PROCEDURE dbo.heimdall_alone AS SELECT 7 AS n").await;
        assert_eq!(ask("EXEC dbo.heimdall_alone").await, json!([{ "n": 7 }]));
        ask("DROP PROCEDURE dbo.heimdall_alone").await;
    }

    /// A long command, cancelled after a second, must end as confirmed by the server.
    /// `target` is `host:port:database:user:password`; the test is skipped when it is unset.
    async fn cancel_is_confirmed(
        kind: &str,
        variable: &str,
        statement: &str,
        command: fn(&str) -> Value,
    ) {
        let Ok(target) = std::env::var(variable) else {
            eprintln!("skipped: set {variable}");
            return;
        };
        let parts: Vec<&str> = target.splitn(5, ':').collect();
        let mut endpoint = serde_json::json!({"host": parts[0], "port": parts[1].parse::<u16>().unwrap(), "database": parts[2], "username": parts[3]});
        if kind == "mongo" {
            endpoint["auth_source"] = json!("admin");
        }
        if kind == "sql_server" {
            endpoint["trust_server_certificate"] = json!(true);
        }
        let job = CommandJob {
            kind: kind.into(),
            endpoint,
            secret: Zeroizing::new(parts[4].to_owned()),
            command: command(statement),
            deadline_epoch: 4_000_000_000,
            schema: None,
            sqlite_root: None,
        };
        let (cancel, receiver) = watch::channel(false);
        let started = std::time::Instant::now();
        let running = tokio::spawn(run(job, receiver));
        tokio::time::sleep(Duration::from_secs(1)).await;
        cancel.send(true).unwrap();
        assert!(matches!(
            running.await.unwrap(),
            Err(CommandError::CancelledConfirmed)
        ));
        assert!(started.elapsed() < Duration::from_secs(15));
    }

    #[tokio::test]
    #[ignore = "set HEIMDALL_TEST_MYSQL_CANCEL"]
    async fn mysql_cancel_kills_the_query() {
        cancel_is_confirmed(
            "mysql",
            "HEIMDALL_TEST_MYSQL_CANCEL",
            "SELECT SLEEP(30)",
            |s| json!({ "statement": s }),
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "set HEIMDALL_TEST_MSSQL_CANCEL"]
    async fn sql_server_cancel_sends_attention() {
        cancel_is_confirmed(
            "sql_server",
            "HEIMDALL_TEST_MSSQL_CANCEL",
            "WAITFOR DELAY '00:00:30'",
            |s| json!({ "statement": s }),
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "set HEIMDALL_TEST_MONGO_CANCEL"]
    async fn mongo_cancel_kills_the_operation() {
        cancel_is_confirmed("mongo", "HEIMDALL_TEST_MONGO_CANCEL", "", |_| {
            // Server-side JavaScript sleeps for 30 s inside one aggregation (MongoDB 5.1+).
            json!({ "command": {"aggregate": 1, "cursor": {}, "pipeline": [
                {"$documents": [{}]},
                {"$match": {"$expr": {"$function": {"body": "function() { sleep(30000); return true }", "args": [], "lang": "js"}}}}
            ]} })
        })
        .await;
    }

    /// A connection without a database signs in and runs each command in the database it names.
    #[tokio::test]
    #[ignore = "set HEIMDALL_TEST_PG_PLAIN, HEIMDALL_TEST_MSSQL_CANCEL or HEIMDALL_TEST_MONGO_CANCEL"]
    async fn multi_database_connections_reach_the_named_database() {
        let cases: [(&str, &str, &str, Value, &str); 3] = [
            (
                "postgres",
                "HEIMDALL_TEST_PG_PLAIN",
                "postgres",
                json!({"statement": "SELECT current_database() AS db", "database": "postgres"}),
                "db",
            ),
            (
                "sql_server",
                "HEIMDALL_TEST_MSSQL_CANCEL",
                "tempdb",
                json!({"statement": "SELECT DB_NAME() AS db", "database": "tempdb"}),
                "db",
            ),
            (
                "mongo",
                "HEIMDALL_TEST_MONGO_CANCEL",
                "local",
                json!({"command": {"dbStats": 1}, "database": "local"}),
                "db",
            ),
        ];
        for (kind, variable, wanted, command, column) in cases {
            let Ok(target) = std::env::var(variable) else {
                eprintln!("skipped {kind}: set {variable}");
                continue;
            };
            let parts: Vec<&str> = target.splitn(5, ':').collect();
            let mut endpoint = json!({"host": parts[0], "port": parts[1].parse::<u16>().unwrap(), "database": "", "username": parts[3]});
            if kind == "sql_server" {
                endpoint["trust_server_certificate"] = json!(true);
            }
            let job = |command: Value| CommandJob {
                kind: kind.into(),
                endpoint: endpoint.clone(),
                secret: Zeroizing::new(parts[4].to_owned()),
                command,
                deadline_epoch: 4_000_000_000,
                schema: None,
                sqlite_root: None,
            };
            let (_cancel, receiver) = watch::channel(false);
            let rows = match run(job(command), receiver.clone()).await {
                Ok(rows) => rows,
                Err(CommandError::Failed(error)) => panic!("{kind}: {error}"),
                Err(_) => panic!("{kind}: cancelled"),
            };
            assert_eq!(rows[0][column], wanted, "{kind}");
            // Without a database the command still runs, in the login's default database.
            let plain = if kind == "mongo" {
                json!({"command": {"ping": 1}})
            } else {
                json!({"statement": "SELECT 1 AS one"})
            };
            assert!(run(job(plain), receiver).await.is_ok(), "{kind}");
        }
    }

    #[test]
    fn a_command_picks_its_database_only_on_a_multi_database_connection() {
        use super::scope;
        let pick = json!({"statement": "SELECT 1", "database": "sales"});
        let mut open = json!({"host": "db", "database": ""});
        assert!(scope("postgres", &mut open, &pick).is_ok());
        assert_eq!(open["database"], "sales");
        let mut mongo = json!({"host": "db", "database": ""});
        assert!(scope(
            "mongo",
            &mut mongo,
            &json!({"command": {"ping": 1}, "database": "sales"})
        )
        .is_ok());
        assert_eq!(
            (mongo["database"].as_str(), mongo["auth_source"].as_str()),
            (Some("sales"), Some("admin"))
        );
        let mut fixed = json!({"host": "db", "database": "hr"});
        assert!(scope("mysql", &mut fixed, &pick).is_err());
        assert!(scope(
            "mysql",
            &mut fixed,
            &json!({"statement": "SELECT 1", "database": "hr"})
        )
        .is_ok());
        assert!(scope("mysql", &mut fixed, &json!({"statement": "SELECT 1"})).is_ok());
        assert_eq!(fixed["database"], "hr");
    }

    #[test]
    fn probe_verdict_fails_on_refused_logins_and_dead_services() {
        use super::probe_verdict;
        assert!(probe_verdict("http", &json!({"status": 200})).is_ok());
        // Reachable, login accepted: a 404 or a SOAP fault still answers.
        assert!(probe_verdict("soap", &json!({"status": 500})).is_ok());
        assert!(probe_verdict("elasticsearch", &json!({"status": 401})).is_err());
        assert!(probe_verdict("http", &json!({"status": 403})).is_err());
        assert!(probe_verdict(
            "redis",
            &json!({"error": "NOAUTH Authentication required."})
        )
        .is_err());
        assert!(probe_verdict("redis", &json!({"reply": "PONG"})).is_ok());
        assert!(probe_verdict("grpc", &json!({"status": "Ok"})).is_ok());
        assert!(probe_verdict("grpc", &json!({"status": "Unimplemented"})).is_ok());
        assert!(probe_verdict("grpc", &json!({"status": "Unauthenticated"})).is_err());
        assert!(probe_verdict("grpc", &json!({"status": "Unavailable"})).is_err());
    }

    /// Real servers from the CI job: MongoDB (HEIMDALL_TEST_MONGO_CANCEL), Redis
    /// (HEIMDALL_TEST_REDIS_PORT) and Memcached (HEIMDALL_TEST_MEMCACHED_PORT). Unset ones are skipped.
    #[tokio::test]
    #[ignore = "set the HEIMDALL_TEST_* variables of the CI services"]
    async fn probes_sign_in_to_real_servers() {
        use super::probe;
        let secret = |text: &str| Zeroizing::new(text.to_owned());
        if let Ok(target) = std::env::var("HEIMDALL_TEST_MONGO_CANCEL") {
            let parts: Vec<&str> = target.splitn(5, ':').collect();
            let endpoint = json!({"host": parts[0], "port": parts[1].parse::<u16>().unwrap(), "database": parts[2], "username": parts[3], "auth_source": "admin"});
            assert_eq!(
                probe("mongo", endpoint.clone(), secret(parts[4])).await,
                Some(Ok(()))
            );
            assert!(matches!(
                probe("mongo", endpoint, secret("wrong-password")).await,
                Some(Err(_))
            ));
        }
        if let Ok(port) = std::env::var("HEIMDALL_TEST_REDIS_PORT") {
            let endpoint = json!({"host": "127.0.0.1", "port": port.parse::<u16>().unwrap()});
            assert_eq!(probe("redis", endpoint, secret("")).await, Some(Ok(())));
        }
        if let Ok(port) = std::env::var("HEIMDALL_TEST_MEMCACHED_PORT") {
            let endpoint = json!({"host": "127.0.0.1", "port": port.parse::<u16>().unwrap()});
            assert_eq!(probe("memcached", endpoint, secret("")).await, Some(Ok(())));
        }
        // Nothing listens there: the test must fail, not pass.
        let closed = json!({"host": "127.0.0.1", "port": 1});
        assert!(matches!(
            probe("redis", closed, secret("")).await,
            Some(Err(_))
        ));
    }

    /// The interrupt reaches SQLite's engine: a statement that would run for minutes stops
    /// within a second and reports a confirmed cancel.
    #[tokio::test]
    async fn sqlite_cancel_interrupts_the_engine() {
        let root = tempfile::tempdir().unwrap();
        let state = tempfile::tempdir().unwrap();
        let file = root.path().join("data.db");
        rusqlite::Connection::open(&file).unwrap();
        let protected = state.path().join("heimdall.db");
        std::fs::write(&protected, b"").unwrap();
        let job = CommandJob {
            kind: "sqlite".into(),
            endpoint: serde_json::json!({ "path": file.to_string_lossy() }),
            secret: Zeroizing::new(String::new()),
            command: serde_json::json!({ "statement": "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT count(*) FROM n" }),
            deadline_epoch: 4_000_000_000,
            schema: None,
            sqlite_root: Some((root.path().into(), protected)),
        };
        let (cancel, receiver) = watch::channel(false);
        let started = std::time::Instant::now();
        let running = tokio::spawn(run(job, receiver));
        tokio::time::sleep(Duration::from_millis(300)).await;
        cancel.send(true).unwrap();
        assert!(matches!(
            running.await.unwrap(),
            Err(CommandError::CancelledConfirmed)
        ));
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    /// `HEIMDALL_TEST_PG_PLAIN`: host:port:database:user:password of a reachable PostgreSQL.
    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_PG_PLAIN"]
    async fn postgres_cancel_reaches_the_server_and_values_keep_their_type() {
        let parts: Vec<String> = std::env::var("HEIMDALL_TEST_PG_PLAIN")
            .unwrap()
            .split(':')
            .map(str::to_owned)
            .collect();
        let job = |statement: &str| CommandJob {
            kind: "postgres".into(),
            endpoint: serde_json::json!({"host": parts[0], "port": parts[1].parse::<u16>().unwrap(), "database": parts[2], "username": parts[3]}),
            secret: Zeroizing::new(parts[4].clone()),
            command: serde_json::json!({ "statement": statement }),
            deadline_epoch: 4_000_000_000,
            schema: None,
            sqlite_root: None,
        };
        let (_keep, idle) = watch::channel(false);
        let rows = match run(job("SELECT 7 AS n, 2.5::float8 AS f, true AS b, 'x' AS s, '{\"a\":1}'::jsonb AS j, 12345678901234567890.5::numeric AS big"), idle).await {
            Ok(rows) => rows,
            Err(_) => panic!("query failed"),
        };
        assert_eq!(
            rows[0],
            serde_json::json!({"n": 7, "f": 2.5, "b": true, "s": "x", "j": {"a": 1}, "big": "12345678901234567890.5"})
        );
        let (cancel, receiver) = watch::channel(false);
        let started = std::time::Instant::now();
        let running = tokio::spawn(run(job("SELECT pg_sleep(30)"), receiver));
        tokio::time::sleep(Duration::from_secs(1)).await;
        cancel.send(true).unwrap();
        assert!(matches!(
            running.await.unwrap(),
            Err(CommandError::CancelledConfirmed)
        ));
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    /// Needs the containers from the advanced-options check: RabbitMQ on 5673
    /// (vhost "loja"), Redis on 6380 (ACL user "hd"), MySQL on 3307, MongoDB on 27018.
    #[tokio::test]
    #[ignore]
    async fn advanced_options_reach_real_servers() {
        let call = |kind: &str, endpoint: Value, command: Value| {
            let job = CommandJob {
                kind: kind.into(),
                endpoint,
                secret: Zeroizing::new("hdpass".into()),
                command,
                deadline_epoch: 4_000_000_000,
                schema: None,
                sqlite_root: None,
            };
            async move {
                let (_keep, idle) = watch::channel(false);
                run(job, idle).await
            }
        };
        let rabbit =
            json!({"host": "127.0.0.1", "port": 5673, "username": "hd", "virtual_host": "loja"});
        // No such queue: the answer comes back only after signing in.
        let answer = call(
            "rabbitmq",
            rabbit.clone(),
            json!({"action": "publish", "routing_key": "nada", "body": "x"}),
        );
        assert!(
            matches!(answer.await, Err(CommandError::Failed(why)) if why.contains("nenhuma fila"))
        );
        let wrong =
            json!({"host": "127.0.0.1", "port": 5673, "username": "hd", "virtual_host": "outro"});
        assert!(call(
            "rabbitmq",
            wrong,
            json!({"action": "publish", "routing_key": "nada", "body": "x"})
        )
        .await
        .is_err());

        let redis = json!({"host": "127.0.0.1", "port": 6380, "username": "hd", "database": 3});
        assert!(
            call("redis", redis.clone(), json!({"args": ["SET", "k", "v3"]}))
                .await
                .is_ok()
        );
        let other = json!({"host": "127.0.0.1", "port": 6380, "username": "hd", "database": 0});
        let rows = call("redis", other, json!({"args": ["EXISTS", "k"]}))
            .await
            .ok()
            .unwrap();
        assert!(rows[0].to_string().contains('0'), "{rows:?}");
        let rows = call("redis", redis, json!({"args": ["GET", "k"]}))
            .await
            .ok()
            .unwrap();
        assert!(rows[0].to_string().contains("v3"), "{rows:?}");

        let mongo = json!({"host": "127.0.0.1", "port": 27018, "database": "loja", "username": "hd", "auth_source": "admin"});
        assert!(call("mongo", mongo, json!({"command": {"ping": 1}}))
            .await
            .is_ok());
        let no_source =
            json!({"host": "127.0.0.1", "port": 27018, "database": "loja", "username": "hd"});
        assert!(call("mongo", no_source, json!({"command": {"ping": 1}}))
            .await
            .is_err());

        let mysql = |mode: &str| json!({"host": "127.0.0.1", "port": 3307, "database": "hd", "username": "hd", "ssl_mode": mode});
        for mode in ["disabled", "required"] {
            let rows = call(
                "mysql",
                mysql(mode),
                json!({"statement": "SHOW STATUS LIKE 'Ssl_cipher'"}),
            )
            .await
            .ok()
            .unwrap();
            println!("mysql {mode}: {rows:?}");
        }
        assert!(call(
            "mysql",
            mysql("verify_identity"),
            json!({"statement": "SELECT 1"})
        )
        .await
        .is_err());
    }

    /// Needs the TLS containers from the TLS-options check: Redis TLS on 6381, RabbitMQ
    /// amqps on 5674, SFTP on 2223 (`HEIMDALL_TEST_SFTP_KEYS`: host key SHA-256s, comma
    /// separated), grpcbin TLS on 9101, Kafka SASL_SSL on 9193, Cassandra on `HEIMDALL_TEST_CASSANDRA_HOST`:9042 (dc_sul).
    /// All servers use a self-signed certificate, so `verify` must fail.
    #[tokio::test]
    #[ignore]
    async fn tls_and_sign_in_options_reach_real_servers() {
        let call = |kind: &str, endpoint: Value, secret: &str, command: Value| {
            let job = CommandJob {
                kind: kind.into(),
                endpoint,
                secret: Zeroizing::new(secret.into()),
                command,
                deadline_epoch: 4_000_000_000,
                schema: None,
                sqlite_root: None,
            };
            async move {
                let (_keep, idle) = watch::channel(false);
                run(job, idle).await
            }
        };
        let redis = |tls: Option<&str>| json!({"host": "localhost", "port": 6381, "tls": tls});
        let ping = json!({"args": ["PING"]});
        let rows = call("redis", redis(Some("require")), "hdpass", ping.clone())
            .await
            .ok()
            .unwrap();
        assert_eq!(rows[0]["reply"], "PONG", "{rows:?}");
        assert!(call("redis", redis(Some("verify")), "hdpass", ping.clone())
            .await
            .is_err());
        assert!(call("redis", redis(None), "hdpass", ping).await.is_err());

        let rabbit =
            |tls: &str| json!({"host": "localhost", "port": 5674, "username": "hd", "tls": tls});
        let publish = json!({"action": "publish", "routing_key": "nada", "body": "x"});
        let answer = call("rabbitmq", rabbit("require"), "hdpass", publish.clone()).await;
        assert!(matches!(answer, Err(CommandError::Failed(why)) if why.contains("nenhuma fila")));
        assert!(call("rabbitmq", rabbit("verify"), "hdpass", publish)
            .await
            .is_err());

        let keys = std::env::var("HEIMDALL_TEST_SFTP_KEYS").unwrap();
        let mut signed_in = false;
        for key in keys.split(',') {
            let sftp = json!({"host": "localhost", "port": 2223, "username": "hd", "root": "/upload", "host_key_sha256": key, "auth": "password"});
            if call(
                "sftp",
                sftp,
                "hdpass",
                json!({"action": "list", "path": "."}),
            )
            .await
            .is_ok()
            {
                signed_in = true;
            }
        }
        assert!(signed_in);

        let grpc =
            |tls: &str| json!({"host": "localhost", "port": 9101, "bearer": false, "tls": tls});
        let unary = json!({"method": "/grpcbin.GRPCBin/DummyUnary", "message_base64": "CgFh"});
        let rows = match call("grpc", grpc("require"), "", unary.clone()).await {
            Ok(rows) => rows,
            Err(CommandError::Failed(error)) => panic!("grpc: {error}"),
            Err(_) => panic!("grpc cancelled"),
        };
        println!("grpc: {rows:?}");
        assert!(call("grpc", grpc("verify"), "", unary).await.is_err());

        let kafka = |tls: &str| json!({"host": "localhost", "port": 9193, "tls": tls, "sasl_mechanism": "PLAIN", "username": "hd"});
        let produce = json!({"action": "produce", "topic": "heimdall", "value": "x"});
        let rows = call("kafka", kafka("require"), "hdpass", produce.clone())
            .await
            .ok()
            .unwrap();
        println!("kafka: {rows:?}");
        assert!(call("kafka", kafka("require"), "errada", produce.clone())
            .await
            .is_err());
        assert!(call("kafka", kafka("verify"), "hdpass", produce)
            .await
            .is_err());

        let cassandra = json!({"host": std::env::var("HEIMDALL_TEST_CASSANDRA_HOST").unwrap(), "port": 9042, "keyspace": "system", "datacenter": "dc_sul"});
        let rows = match call(
            "cassandra",
            cassandra,
            "",
            json!({"statement": "SELECT data_center FROM system.local"}),
        )
        .await
        {
            Ok(rows) => rows,
            Err(CommandError::Failed(error)) => panic!("cassandra: {error}"),
            Err(_) => panic!("cassandra cancelled"),
        };
        assert!(rows[0].to_string().contains("dc_sul"), "{rows:?}");
    }

    use super::*;

    #[test]
    fn commands_must_match_their_kind() {
        assert!(valid("postgres", &json!({"statement": "select 1"})));
        assert!(!valid("postgres", &json!({"statement": " "})));
        assert!(!valid(
            "postgres",
            &json!({"statement": "select 1", "extra": 1})
        ));
        assert!(valid("http", &json!({"method": "GET", "path": "/x"})));
        assert!(!valid("http", &json!({"path": "/x"})));
        assert!(valid("redis", &json!({"args": ["GET", "k"]})));
        assert!(!valid("redis", &json!({"args": []})));
        assert!(!valid("nope", &json!({})));
    }

    #[test]
    fn canonical_form_ignores_key_order() {
        let a: Value = serde_json::from_str(r#"{"b":1,"a":{"y":2,"x":1}}"#).unwrap();
        let b: Value = serde_json::from_str(r#"{"a":{"x":1,"y":2},"b":1}"#).unwrap();
        assert_eq!(
            serde_json::to_string(&canonical(&a)).unwrap(),
            serde_json::to_string(&canonical(&b)).unwrap()
        );
    }

    #[test]
    fn long_text_is_cut_on_a_char_boundary() {
        let cut = text("é".repeat(MAX_TEXT));
        assert!(cut.as_str().unwrap().ends_with("[cortado]"));
    }
}

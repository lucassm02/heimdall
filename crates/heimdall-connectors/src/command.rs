//! Free-form commands an agent writes itself. The operator approves each exact command (or
//! allows it for good); this module only checks its shape and runs it against the destination.
use crate::{
    cassandra::CassandraEndpoint, elasticsearch::ElasticsearchEndpoint, graphql::GraphQlEndpoint,
    grpc::GrpcEndpoint, http::HttpEndpoint, kafka::KafkaEndpoint, key_value::KeyValueEndpoint,
    mongo::MongoEndpoint, mysql::MySqlEndpoint, oracle::OracleEndpoint, rabbitmq::RabbitEndpoint,
    s3::S3Endpoint, sftp::SftpEndpoint, soap::SoapEndpoint, sql_server::SqlServerEndpoint,
    sqlite::SqliteEndpoint, sqs::SqsEndpoint,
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
        "soap" => &[("action", Text, false), ("envelope", Text, true)],
        "grpc" => &[("method", Text, true), ("message_base64", Text, true)],
        "mongo" => &[("command", Object, true), ("database", Text, false)],
        "redis" => &[("args", Strings, true)],
        "memcached" => &[("command", Text, true), ("data", Text, false)],
        "dynamodb" | "sqs" => &[("action", Text, true), ("payload", Object, true)],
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

fn text(value: impl Into<String>) -> Value {
    let mut value = value.into();
    if value.len() > MAX_TEXT {
        let mut cut = MAX_TEXT;
        while !value.is_char_boundary(cut) {
            cut -= 1;
        }
        value.truncate(cut);
        value.push_str("…[cortado]");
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
        "postgres" | "sql_server" | "mysql" | "mariadb" | "oracle" | "sqlite" | "mongo"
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
        _ => fail("Este tipo de conexão não aceita comandos."),
    }
}

async fn dispatch(job: CommandJob, deadline: Instant) -> Rows {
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
            let auth = (!secret.is_empty()).then(|| Auth::Bearer(secret.to_string()));
            web(&base, command, auth, None).await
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
                .map(|user| Auth::Basic(user, secret.to_string()));
            web(&base, command, auth, None).await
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
            let auth = endpoint.bearer.then(|| Auth::Bearer(secret.to_string()));
            web(
                &url,
                &json!({"method":"POST","path":endpoint.path,"body":body}),
                auth,
                None,
            )
            .await
        }
        "soap" => {
            let endpoint: SoapEndpoint = endpoint(&job.endpoint)?;
            if !crate::valid_host(&endpoint.host)
                || endpoint.port == 0
                || !endpoint.path.starts_with('/')
            {
                return fail("Conexão inválida.");
            }
            let url = format!(
                "{}://{}:{}",
                crate::scheme(endpoint.https),
                crate::bracket(&endpoint.host),
                endpoint.port
            );
            let mut headers = json!({"content-type": "text/xml; charset=utf-8"});
            if let Some(action) = field(command, "action") {
                headers["soapaction"] = json!(action);
            }
            let auth = endpoint
                .username
                .map(|user| Auth::Basic(user, secret.to_string()));
            web(&url, &json!({"method":"POST","path":endpoint.path,"body":command["envelope"],"headers":headers}), auth, None).await
        }
        "grpc" => grpc(endpoint(&job.endpoint)?, &secret, command, deadline).await,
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
            let signing = Signing {
                region,
                key,
                secret: secret.to_string(),
                service,
            };
            let base = format!(
                "{}://{}:{port}",
                crate::scheme(https),
                crate::bracket(&host)
            );
            let headers = json!({"content-type":"application/x-amz-json-1.0","x-amz-target":format!("{target}.{action}")});
            web(&base, &json!({"method":"POST","path":"/","body":serde_json::to_string(&command["payload"])?,"headers":headers}), None, Some(signing)).await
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
            let signing = Signing {
                region: e.region,
                key: e.access_key_id,
                secret: secret.to_string(),
                service: "s3",
            };
            let mut request = command.clone();
            if let Some(query) = field(command, "query").filter(|q| !q.is_empty()) {
                request["path"] = json!(format!(
                    "{}?{}",
                    field(command, "path").unwrap_or("/"),
                    query.trim_start_matches('?')
                ));
            }
            web(&base, &request, None, Some(signing)).await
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
    use mssql::ColumnData;
    let mut client = crate::sql_server::connect_detailed(&endpoint, password)
        .await
        .map_err(CommandError::Failed)?;
    if *cancel.borrow_and_update() {
        return Err(CommandError::CancelledConfirmed);
    }
    // The trailing count reports what an UPDATE or DELETE changed.
    let batch = format!("{statement}\n;SELECT @@ROWCOUNT AS [rows_affected]");
    let finished = tokio::select! {
        result = async { client.simple_query(batch).await?.into_results().await } => Some(result),
        _ = wait_cancel(&mut cancel) => None,
    };
    let Some(sets) = finished else {
        // The next call on this session sends Attention, SQL Server's own cancel, and waits
        // until the server acknowledges that the batch stopped.
        return Err(
            match crate::sql_server::cancel_and_confirm(&mut client).await {
                heimdall_domain::ReadOutcome::CancelledConfirmed => {
                    CommandError::CancelledConfirmed
                }
                _ => CommandError::Cancelled,
            },
        );
    };
    let sets = sets?;
    let mut rows = Vec::new();
    for row in sets.iter().flatten() {
        let mut object = Map::new();
        for (column, data) in row.cells() {
            let value = match data {
                ColumnData::U8(v) => json!(v),
                ColumnData::I16(v) => json!(v),
                ColumnData::I32(v) => json!(v),
                ColumnData::I64(v) => json!(v),
                ColumnData::F32(v) => json!(v),
                ColumnData::F64(v) => json!(v),
                ColumnData::Bit(v) => json!(v),
                ColumnData::String(v) => v.as_ref().map_or(Value::Null, |s| text(s.to_string())),
                ColumnData::Guid(v) => v.map_or(Value::Null, |g| json!(g.to_string())),
                ColumnData::Numeric(v) => v.map_or(Value::Null, |n| json!(n.to_string())),
                other => text(format!("{other:?}")),
            };
            object.insert(column.name().to_owned(), value);
        }
        push(&mut rows, Value::Object(object))?;
    }
    Ok(rows)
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
        List(items) | Set(items) => Value::Array(items.into_iter().map(cql).collect()),
        other => text(format!("{other:?}")),
    }
}

// --- HTTP family ----------------------------------------------------------------------------

enum Auth {
    Bearer(String),
    Basic(String, String),
}

struct Signing {
    region: String,
    key: String,
    secret: String,
    service: &'static str,
}

/// One HTTP call: `{method, path, body?, headers?}` relative to `base`.
async fn web(base: &str, command: &Value, auth: Option<Auth>, signing: Option<Signing>) -> Rows {
    let method = field(command, "method")
        .unwrap_or("GET")
        .to_ascii_uppercase();
    let method = reqwest::Method::from_bytes(method.as_bytes())
        .map_err(|_| CommandError::Failed("Método HTTP inválido.".into()))?;
    let path = field(command, "path").unwrap_or("/");
    if !path.starts_with('/') || path.contains("..") || path.contains("://") {
        return fail("O caminho precisa começar com / e não pode subir de pasta.");
    }
    let url = format!("{base}{path}");
    let body: Vec<u8> = match command.get("body") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::String(text)) => text.clone().into_bytes(),
        Some(other) => serde_json::to_vec(other)?,
    };
    let mut headers: Vec<(String, String)> = Vec::new();
    if let Some(Value::Object(map)) = command.get("headers") {
        for (name, value) in map {
            let lower = name.to_ascii_lowercase();
            if lower == "host" || lower == "authorization" {
                continue;
            }
            headers.push((
                lower,
                value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string()),
            ));
        }
    }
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
    if let Some(signing) = signing {
        use aws_sigv4::http_request::{
            sign, PayloadChecksumKind, SignableBody, SignableRequest, SigningSettings,
        };
        use aws_sigv4::sign::v4;
        let host = reqwest::Url::parse(&url)?;
        let host = match host.port() {
            Some(port) => format!("{}:{port}", host.host_str().unwrap_or_default()),
            None => host.host_str().unwrap_or_default().to_owned(),
        };
        headers.push(("host".into(), host));
        let identity = aws_credential_types::Credentials::new(
            &signing.key,
            &signing.secret,
            None,
            None,
            "heimdall_vault",
        )
        .into();
        let mut settings = SigningSettings::default();
        if signing.service == "s3" {
            settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
        }
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(&signing.region)
            .name(signing.service)
            .time(SystemTime::now())
            .settings(settings)
            .build()?
            .into();
        let request = SignableRequest::new(
            method.as_str(),
            url.as_str(),
            headers.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            SignableBody::Bytes(&body),
        )?;
        let (instructions, _) = sign(request, &params)?.into_parts();
        for (name, value) in instructions.headers() {
            headers.push((name.to_owned(), value.to_owned()));
        }
        headers.retain(|(name, _)| name != "host");
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .build()?;
    let mut request = client.request(method, &url).body(body);
    for (name, value) in &headers {
        request = request.header(name, value);
    }
    request = match auth {
        Some(Auth::Bearer(token)) => request.bearer_auth(token),
        Some(Auth::Basic(user, password)) => request.basic_auth(user, Some(password)),
        None => request,
    };
    let response = request.send().await?;
    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    use futures_util::StreamExt;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if bytes.len() + chunk.len() > MAX_BODY {
            return fail("A resposta passou de 8 MB.");
        }
        bytes.extend_from_slice(&chunk);
    }
    let body = serde_json::from_slice::<Value>(&bytes)
        .map(trim)
        .unwrap_or_else(|_| text(String::from_utf8_lossy(&bytes)));
    Ok(vec![
        json!({"status": status, "content_type": content_type, "body": body}),
    ])
}

// --- gRPC ------------------------------------------------------------------------------------

#[derive(Default, Clone)]
struct RawCodec;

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

async fn grpc(endpoint: GrpcEndpoint, bearer: &str, command: &Value, deadline: Instant) -> Rows {
    use base64::Engine;
    if !endpoint.valid() {
        return fail("Conexão inválida.");
    }
    let method = field(command, "method").unwrap_or("");
    if !method.starts_with('/') || method.matches('/').count() != 2 {
        return fail("Use o método no formato /pacote.Servico/Metodo.");
    }
    let message = base64::engine::general_purpose::STANDARD
        .decode(field(command, "message_base64").unwrap_or(""))
        .map_err(|_| CommandError::Failed("message_base64 não é base64.".into()))?;
    let uri = endpoint.uri().unwrap_or_default();
    let channel = tonic::transport::Endpoint::from_shared(uri)?
        .connect_timeout(Duration::from_secs(5))
        .timeout(deadline.saturating_duration_since(Instant::now()));
    let channel = endpoint.channel(channel).await?;
    let mut client = tonic::client::Grpc::new(channel).max_decoding_message_size(MAX_BODY);
    client.ready().await?;
    let mut request = tonic::Request::new(message);
    if endpoint.bearer {
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {bearer}").parse()?);
    }
    let path: tonic::codegen::http::uri::PathAndQuery = method.parse()?;
    match client.unary(request, path, RawCodec).await {
        Ok(response) => Ok(vec![json!({
            "status": "OK",
            "message_base64": base64::engine::general_purpose::STANDARD.encode(response.into_inner()),
        })]),
        Err(status) => Ok(vec![
            json!({"status": format!("{:?}", status.code()), "message": text(status.message().to_owned())}),
        ]),
    }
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
    reader.get_mut().write_all(request.as_bytes()).await?;
    let mut lines = Vec::new();
    loop {
        let mut reply = String::new();
        if reader.read_line(&mut reply).await? == 0 || lines.len() >= MAX_ROWS {
            break;
        }
        let reply = reply.trim_end_matches(['\r', '\n']).to_owned();
        let done = matches!(
            reply.as_str(),
            "END"
                | "STORED"
                | "NOT_STORED"
                | "EXISTS"
                | "NOT_FOUND"
                | "DELETED"
                | "TOUCHED"
                | "OK"
                | "ERROR"
        ) || reply.starts_with("CLIENT_ERROR")
            || reply.starts_with("SERVER_ERROR")
            || reply.starts_with("VERSION")
            || reply.parse::<u64>().is_ok();
        lines.push(text(reply));
        if done {
            break;
        }
    }
    Ok(vec![json!({ "lines": lines })])
}

// --- Files and messaging -----------------------------------------------------------------------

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
    let (_session, sftp) = crate::sftp::connect(&endpoint, key, timeout_ms)
        .map_err(|_| CommandError::Failed("Não foi possível conectar ao SFTP.".into()))?;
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

async fn rabbitmq(endpoint: RabbitEndpoint, password: &str, command: &Value) -> Rows {
    use lapin::{options::*, BasicProperties};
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
            let confirm = channel
                .basic_publish(
                    field(command, "exchange").unwrap_or(""),
                    field(command, "routing_key")
                        .or(field(command, "queue"))
                        .unwrap_or(""),
                    BasicPublishOptions::default(),
                    field(command, "body").unwrap_or("").as_bytes(),
                    BasicProperties::default().with_delivery_mode(2),
                )
                .await?
                .await?;
            json!({"published": true, "acked": confirm.is_ack()})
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
                sqlite_root: None,
            };
            async move {
                let (_keep, idle) = watch::channel(false);
                run(job, idle).await
            }
        };
        let rabbit =
            json!({"host": "127.0.0.1", "port": 5673, "username": "hd", "virtual_host": "loja"});
        assert!(call(
            "rabbitmq",
            rabbit.clone(),
            json!({"action": "publish", "routing_key": "nada", "body": "x"})
        )
        .await
        .is_ok());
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
        assert!(
            call("rabbitmq", rabbit("require"), "hdpass", publish.clone())
                .await
                .is_ok()
        );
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

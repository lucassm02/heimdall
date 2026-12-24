use crate::{
    control::{BreakerStatus, DispatchStatus},
    mcp,
    operations::{OperationRecord, PolicyRecord, RequestRecord, SubmitInput},
    policy::PolicySet,
    simulation::{SimulateInput, SimulationTarget, SimulationVerdict},
    store::{
        ConnectionRecord, HistoryRecord, IdentityRecord, PgEndpoint, Principal, Store, StoreError,
    },
    AppState,
};
use axum::{
    body::{Body, Bytes},
    extract::{
        rejection::{JsonRejection, QueryRejection},
        Path, Query, State,
    },
    http::{
        header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE},
        HeaderMap, StatusCode,
    },
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{delete, get, post},
    Json, Router,
};
use futures_util::stream;
use heimdall_connectors::cassandra::CassandraEndpoint;
use heimdall_connectors::dynamodb::DynamoEndpoint;
use heimdall_connectors::elasticsearch::ElasticsearchEndpoint;
use heimdall_connectors::kafka::KafkaEndpoint;
use heimdall_connectors::key_value::KeyValueEndpoint;
use heimdall_connectors::mongo::MongoEndpoint;
use heimdall_connectors::mysql::MySqlEndpoint;
use heimdall_connectors::oracle::OracleEndpoint;
use heimdall_connectors::rabbitmq::RabbitEndpoint;
use heimdall_connectors::s3::S3Endpoint;
use heimdall_connectors::sftp::SftpEndpoint;
use heimdall_connectors::sql_server::SqlServerEndpoint;
use heimdall_connectors::sqlite::SqliteEndpoint;
use heimdall_connectors::sqs::SqsEndpoint;
use heimdall_connectors::ssh::SshEndpoint;
use heimdall_domain::{ErrorCode, ErrorResponse, IdentityKind, Role, CONTRACT_VERSION};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::convert::Infallible;
use std::sync::Arc;
use uuid::Uuid;
use zeroize::Zeroizing;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/mcp", post(mcp::handle))
        .route("/v1/identities", get(list_agents).post(create_identity))
        .route("/v1/identities/{id}/tokens", post(issue_token))
        .route("/v1/identities/{id}/revoke", post(revoke_identity))
        .route("/v1/tokens/{id}/revoke", post(revoke_token))
        .route("/v1/sessions", post(create_session))
        .route("/v1/sessions/{id}", get(get_session))
        .route("/v1/sessions/{id}/revoke", post(revoke_session))
        .route("/v1/connections", post(create_connection))
        .route("/v1/connections/{id}", get(get_connection))
        .route("/v1/connections/{id}/grants", post(grant_connection))
        .route("/v1/connections/{id}/settings", post(connection_settings))
        .route(
            "/v1/connections/{id}/variables",
            get(list_variables).post(set_variable),
        )
        .route(
            "/v1/connections/{id}/variables/{name}",
            delete(delete_variable),
        )
        .route("/v1/connections/{id}/rotate", post(rotate_connection))
        .route("/v1/connections/{id}/edit", post(edit_connection))
        .route("/v1/connections/{id}/revoke", post(revoke_connection))
        .route("/v1/connections/test", post(test_draft))
        .route("/v1/connections/host-key", post(ssh_host_key))
        .route("/v1/connections/{id}/test", post(test_connection))
        .route("/v1/connections/{id}/history", get(connection_history))
        .route("/v1/results/{id}", get(get_result_metadata))
        .route("/v1/results/{id}/rows", get(get_result_rows))
        .route("/v1/results/{id}/stream", get(stream_result_rows))
        .route("/v1/results/{id}/page", get(get_result_page))
        .route("/v1/connections/{id}/operations", post(create_operation))
        .route("/v1/operations/{id}/revisions", post(revise_operation))
        .route(
            "/v1/operations/{id}/revisions/{revision}/simulate",
            post(simulate_operation),
        )
        .route("/v1/connections/{id}/policy", post(set_policy))
        .route("/v1/requests", post(submit_request))
        .route("/v1/requests/{id}", get(get_request))
        .route("/v1/requests/{id}/events", get(get_request_events))
        .route("/v1/requests/{id}/stream", get(stream_request_events))
        .route("/v1/requests/{id}/reconcile", post(reconcile_request))
}

pub fn control_routes() -> Router<AppState> {
    Router::new()
        .route("/v1/requests/{id}/cancel", post(cancel_request))
        .route("/v1/requests/{id}/approve", post(approve_request))
        .route("/v1/requests/{id}/deny", post(deny_request))
        .route("/v1/control/dispatch", get(dispatch_status))
        .route("/v1/control/dispatch/suspend", post(suspend_dispatch))
        .route("/v1/control/dispatch/resume", post(resume_dispatch))
        .route("/v1/connections/{id}/breaker", get(breaker_status))
        .route("/v1/control/metrics", get(control_metrics))
        .route("/v1/control/network", get(network_status).post(set_network))
        .route("/v1/control/network/allowlist", post(set_allowlist))
        .merge(crate::wsl::routes())
        .merge(crate::mcp::routes())
        .merge(crate::exports::routes())
        .merge(crate::calls::routes())
        .route("/v1/control/restart", post(restart))
        .route("/v1/updates", get(update_status))
        .route("/v1/updates/check", post(check_updates))
        .route("/v1/updates/download", post(download_update))
        .route("/v1/updates/install", post(install_update))
        .route("/v1/updates/seen", post(updates_seen))
}

async fn update_status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<crate::updates::Status>, ApiError> {
    principal(&state, &headers).await?;
    Ok(Json(crate::updates::status()))
}

async fn check_updates(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<crate::updates::Status>, ApiError> {
    administrator(&state, &headers).await?;
    crate::updates::check().await;
    Ok(Json(crate::updates::status()))
}

#[derive(Deserialize)]
struct DownloadUpdate {
    #[serde(default)]
    language: String,
}

async fn download_update(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<DownloadUpdate>,
) -> Result<Json<crate::updates::Status>, ApiError> {
    administrator(&state, &headers).await?;
    crate::updates::download(&body.language)
        .await
        .map_err(|_| ApiError::invalid())?;
    Ok(Json(crate::updates::status()))
}

async fn install_update(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<crate::updates::Status>, ApiError> {
    administrator(&state, &headers).await?;
    crate::updates::install()
        .await
        .map_err(|_| ApiError::invalid())?;
    Ok(Json(crate::updates::status()))
}

async fn updates_seen(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    principal(&state, &headers).await?;
    crate::updates::seen();
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct NetworkStatus {
    /// What the next start uses: "local" or "network".
    saved: &'static str,
    /// What the running service listens on.
    active: &'static str,
    /// False when the deployment fixed the address (HEIMDALL_BIND), so the setting does nothing.
    configurable: bool,
    /// True when a supervisor (the desktop app) starts the service again after it exits.
    restartable: bool,
    /// Applies immediately; loopback is always admitted.
    allowlist: crate::config::Allowlist,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NetworkChoice {
    scope: String,
}

fn network_file(state: &AppState) -> std::path::PathBuf {
    let dir = state
        .database
        .path()
        .parent()
        .unwrap_or(std::path::Path::new("."));
    dir.join(crate::config::NETWORK_FILE)
}

fn network_status_of(state: &AppState) -> NetworkStatus {
    let (bind, configurable) = crate::config::LISTENING
        .get()
        .copied()
        .unwrap_or((([127, 0, 0, 1], 0).into(), true));
    let scope = |network: bool| if network { "network" } else { "local" };
    NetworkStatus {
        saved: scope(network_file(state).exists()),
        active: scope(!bind.ip().is_loopback()),
        configurable,
        restartable: std::env::var("HEIMDALL_SUPERVISED").is_ok_and(|value| value == "1"),
        allowlist: crate::config::Allowlist::load(
            network_file(state)
                .parent()
                .unwrap_or(std::path::Path::new(".")),
        )
        .unwrap_or_default(),
    }
}

async fn set_allowlist(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut list): Json<crate::config::Allowlist>,
) -> Result<Json<NetworkStatus>, ApiError> {
    administrator(&state, &headers).await?;
    list.entries = list
        .entries
        .iter()
        .map(|entry| entry.trim().to_owned())
        .filter(|entry| !entry.is_empty())
        .collect();
    list.nets().map_err(|_| ApiError::invalid())?;
    let dir = network_file(&state);
    let file = dir
        .parent()
        .unwrap_or(std::path::Path::new("."))
        .join(crate::config::ALLOWLIST_FILE);
    let bytes = serde_json::to_vec_pretty(&list).map_err(|_| ApiError::internal())?;
    std::fs::write(file, bytes).map_err(|_| ApiError::internal())?;
    list.apply().map_err(|_| ApiError::internal())?;
    tracing::info!(
        enabled = list.enabled,
        entries = list.entries.len(),
        "allowed addresses saved"
    );
    Ok(Json(network_status_of(&state)))
}

async fn network_status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<NetworkStatus>, ApiError> {
    administrator(&state, &headers).await?;
    Ok(Json(network_status_of(&state)))
}

async fn set_network(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(choice): Json<NetworkChoice>,
) -> Result<Json<NetworkStatus>, ApiError> {
    administrator(&state, &headers).await?;
    let file = network_file(&state);
    let written = match choice.scope.as_str() {
        "network" => std::fs::write(&file, b"network\n"),
        "local" => match std::fs::remove_file(&file) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            other => other,
        },
        _ => return Err(ApiError::invalid()),
    };
    written.map_err(|_| ApiError::internal())?;
    tracing::info!(scope = %choice.scope, "network access saved; applies on the next start");
    Ok(Json(network_status_of(&state)))
}

/// Exits so the supervisor starts the service again with the saved settings.
async fn restart(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    administrator(&state, &headers).await?;
    if !network_status_of(&state).restartable {
        return Err(ApiError::invalid());
    }
    tracing::info!("restart requested by the operator");
    tokio::spawn(async {
        // Lets the response reach the console first.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        std::process::exit(0);
    });
    Ok(StatusCode::ACCEPTED)
}

async fn control_metrics(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<crate::metrics::MetricsReport>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    Ok(Json(
        run(state.store, move |store| store.metrics_report(&actor)).await?,
    ))
}

async fn breaker_status(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<BreakerStatus>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    Ok(Json(
        run(state.store, move |store| store.breaker_status(&actor, &id)).await?,
    ))
}

async fn dispatch_status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<DispatchStatus>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    Ok(Json(
        run(state.store, move |store| store.dispatch_status(&actor)).await?,
    ))
}

async fn suspend_dispatch(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<DispatchStatus>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    Ok(Json(
        run(state.store, move |store| {
            store.set_dispatch_suspended(&actor, true)
        })
        .await?,
    ))
}

async fn resume_dispatch(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<DispatchStatus>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    Ok(Json(
        run(state.store, move |store| {
            store.set_dispatch_suspended(&actor, false)
        })
        .await?,
    ))
}

#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: ErrorCode,
}

impl ApiError {
    fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            code: ErrorCode::Unauthorized,
        }
    }
    fn forbidden() -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: ErrorCode::Forbidden,
        }
    }
    pub(crate) fn invalid() -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: ErrorCode::InvalidRequest,
        }
    }
    pub(crate) fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: ErrorCode::Internal,
        }
    }
    pub(crate) fn conflict() -> Self {
        StoreError::Conflict.into()
    }
}

impl From<StoreError> for ApiError {
    fn from(value: StoreError) -> Self {
        match value {
            StoreError::Invalid => Self::invalid(),
            StoreError::Forbidden => Self::forbidden(),
            StoreError::NotFound => Self {
                status: StatusCode::NOT_FOUND,
                code: ErrorCode::InvalidRequest,
            },
            StoreError::Conflict => Self {
                status: StatusCode::CONFLICT,
                code: ErrorCode::Conflict,
            },
            StoreError::RepeatedOperation => Self {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: ErrorCode::RepeatedOperation,
            },
            StoreError::QueueBudgetExceeded => Self {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: ErrorCode::QueueBudgetExceeded,
            },
            StoreError::DispatchSuspended => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: ErrorCode::DispatchSuspended,
            },
            StoreError::StorageBusy => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: ErrorCode::StorageBusy,
            },
            StoreError::Unavailable => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: ErrorCode::Unavailable,
            },
            StoreError::TooLarge => Self {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                code: ErrorCode::InvalidRequest,
            },
            StoreError::Internal => Self::internal(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = ErrorResponse {
            contract_version: CONTRACT_VERSION,
            code: self.code,
            message: match self.code {
                ErrorCode::RepeatedOperation => "Repeated operation in this session; poll the existing request or retry after 60 seconds",
                ErrorCode::QueueBudgetExceeded => "Request budget exceeded; wait for existing requests to finish before retrying",
                ErrorCode::DispatchSuspended => "Dispatch is suspended; retry after an administrator resumes it",
                ErrorCode::StorageBusy => "Control storage is busy; retry after a short delay; no new dispatch was recorded",
                _ => "request could not be completed",
            }.into(),
            correlation_id: Uuid::new_v4(),
        };
        (self.status, Json(body)).into_response()
    }
}

fn parse_body<T>(body: Result<Json<T>, JsonRejection>) -> Result<T, ApiError> {
    body.map(|Json(value)| value)
        .map_err(|_| ApiError::invalid())
}

pub(crate) async fn run<T: Send + 'static>(
    store: Arc<Store>,
    action: impl FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(move || action(&store))
        .await
        .map_err(|_| ApiError::internal())?
        .map_err(Into::into)
}

pub(crate) async fn principal(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, ApiError> {
    let token = headers
        .get(AUTHORIZATION)
        .and_then(|header| header.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(ApiError::unauthorized)?
        .to_owned();
    run(state.store.clone(), move |store| store.authenticate(&token))
        .await?
        .ok_or_else(ApiError::unauthorized)
}

pub(crate) async fn administrator(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, ApiError> {
    let actor = principal(state, headers).await?;
    if actor.kind != IdentityKind::Operator || !actor.has(Role::Administer) {
        return Err(ApiError::forbidden());
    }
    Ok(actor)
}

#[derive(Deserialize)]
struct NewIdentity {
    kind: IdentityKind,
    display_name: String,
    roles: Vec<Role>,
}

async fn list_agents(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<IdentityRecord>>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    Ok(Json(
        run(state.store, move |store| store.agents(&actor)).await?,
    ))
}

async fn create_identity(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<NewIdentity>, JsonRejection>,
) -> Result<(StatusCode, Json<IdentityRecord>), ApiError> {
    administrator(&state, &headers).await?;
    let body = parse_body(body)?;
    let record = run(state.store, move |store| {
        store.create_identity(body.kind, body.display_name, body.roles)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(record)))
}

#[derive(Serialize)]
struct TokenResponse {
    id: String,
    identity_id: String,
    token: String,
}

async fn issue_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<TokenResponse>), ApiError> {
    administrator(&state, &headers).await?;
    let issued = run(state.store, move |store| store.issue_token(&id)).await?;
    Ok((
        StatusCode::CREATED,
        Json(TokenResponse {
            id: issued.id,
            identity_id: issued.identity_id,
            token: issued.value,
        }),
    ))
}

async fn revoke_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    administrator(&state, &headers).await?;
    run(state.store, move |store| store.revoke_token(&id)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn revoke_identity(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let actor = administrator(&state, &headers).await?;
    if actor.id == id {
        return Err(ApiError::forbidden());
    }
    run(state.store, move |store| store.revoke_identity(&id)).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct SessionResponse {
    id: String,
    active: bool,
}

async fn create_session(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<SessionResponse>), ApiError> {
    let actor = principal(&state, &headers).await?;
    let id = run(state.store, move |store| store.create_session(&actor)).await?;
    Ok((
        StatusCode::CREATED,
        Json(SessionResponse { id, active: true }),
    ))
}

async fn get_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<SessionResponse>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let query_id = id.clone();
    let active = run(state.store, move |store| {
        store.session_active(&actor, &query_id)
    })
    .await?;
    if !active {
        return Err(StoreError::NotFound.into());
    }
    Ok(Json(SessionResponse { id, active }))
}

async fn revoke_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let actor = principal(&state, &headers).await?;
    run(state.store, move |store| store.revoke_session(&actor, &id)).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct NewConnection {
    name: String,
    endpoint: serde_json::Value,
    #[serde(default)]
    password: String,
    #[serde(default = "default_postgres_kind")]
    kind: String,
    #[serde(default)]
    test_target: bool,
    #[serde(default)]
    tags: Option<Vec<String>>,
    #[serde(default)]
    restricted: Option<bool>,
    #[serde(default)]
    notes: Option<String>,
    /// Duplicating: with an empty `password`, the new connection gets this one's credential.
    #[serde(default)]
    copy_secret_from: Option<String>,
}

fn default_postgres_kind() -> String {
    "postgres".into()
}

async fn create_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<NewConnection>, JsonRejection>,
) -> Result<(StatusCode, Json<ConnectionRecord>), ApiError> {
    let actor = administrator(&state, &headers).await?;
    let mut body = parse_body(body)?;
    let settings = crate::variables::ConnectionSettings {
        tags: body.tags.take(),
        restricted: body.restricted,
        notes: body.notes.take(),
        structure_allowed: None,
        calls_only: None,
    };
    if !settings.valid() {
        return Err(StoreError::Invalid.into());
    }
    if let (true, Some(source)) = (body.password.is_empty(), body.copy_secret_from.take()) {
        let reader = actor.clone();
        let (kind, _, secret) = run(state.store.clone(), move |store| {
            store.connection(&reader, &source)?;
            store.probe_material(&source)
        })
        .await?;
        // The credential only makes sense for the same kind of target.
        if kind != body.kind {
            return Err(StoreError::Invalid.into());
        }
        body.password = secret.to_string();
    }
    let settings_actor = actor.clone();
    let store = state.store.clone();
    let record = run(state.store, move |store| match body.kind.as_str() {
        "postgres" => {
            let endpoint: PgEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            if body.test_target {
                store.create_test_connection(&actor, body.name, endpoint, body.password)
            } else {
                store.create_connection(&actor, body.name, endpoint, body.password)
            }
        }
        "sql_server" => {
            let endpoint: SqlServerEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_sql_server_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "mysql" | "mariadb" => {
            let endpoint: MySqlEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_mysql_connection(
                &actor,
                body.name,
                if body.kind == "mysql" {
                    "mysql"
                } else {
                    "mariadb"
                },
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "oracle" => {
            let endpoint: OracleEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_oracle_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "cassandra" => {
            let endpoint: CassandraEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_cassandra_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "dynamodb" => {
            let endpoint: DynamoEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_dynamodb_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "s3" | "minio" => {
            let endpoint: S3Endpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_s3_connection(
                &actor,
                body.name,
                &body.kind,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "sftp" => {
            let endpoint: SftpEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_sftp_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "ssh" => {
            let endpoint: SshEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_ssh_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "sqs" => {
            let endpoint: SqsEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_sqs_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "rabbitmq" => {
            let endpoint: RabbitEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_rabbitmq_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "kafka" => {
            let endpoint: KafkaEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_kafka_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "sqlite" => {
            let endpoint: SqliteEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_sqlite_connection(&actor, body.name, endpoint, body.test_target)
        }
        "mongo" => {
            let endpoint: MongoEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_mongo_connection(
                &actor,
                body.name,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "redis" | "memcached" => {
            let endpoint: KeyValueEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_key_value_connection(
                &actor,
                body.name,
                if body.kind == "redis" {
                    "redis"
                } else {
                    "memcached"
                },
                endpoint,
                body.password,
                body.test_target,
            )
        }
        "elasticsearch" | "opensearch" => {
            let endpoint: ElasticsearchEndpoint =
                serde_json::from_value(body.endpoint).map_err(|_| StoreError::Invalid)?;
            store.create_search_connection(
                &actor,
                body.name,
                &body.kind,
                endpoint,
                body.password,
                body.test_target,
            )
        }
        kind if crate::calls::has_calls(kind) => {
            let kind = body.kind.clone();
            store.create_api_connection(
                &actor,
                body.name,
                &kind,
                body.endpoint,
                body.password,
                body.test_target,
            )
        }
        _ => Err(StoreError::Invalid),
    })
    .await?;
    let record = if !settings.is_empty() {
        run(store, move |store| {
            store.connection_settings(&settings_actor, &record.id, settings)?;
            store.connection(&settings_actor, &record.id)
        })
        .await?
    } else {
        record
    };
    Ok((StatusCode::CREATED, Json(record)))
}

async fn connection_settings(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<crate::variables::ConnectionSettings>, JsonRejection>,
) -> Result<Json<ConnectionRecord>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse_body(body)?;
    let record = run(state.store, move |store| {
        store.connection_settings(&actor, &id, body)?;
        store.connection(&actor, &id)
    })
    .await?;
    Ok(Json(record))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VariableRequest {
    name: String,
    value: String,
}

async fn list_variables(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Vec<crate::variables::VariableView>>, ApiError> {
    let actor = principal(&state, &headers).await?;
    Ok(Json(
        run(state.store, move |store| store.variables(&actor, &id)).await?,
    ))
}

async fn set_variable(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<VariableRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<crate::variables::VariableView>), ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse_body(body)?;
    let view = run(state.store, move |store| {
        store.set_variable(&actor, &id, &body.name, body.value)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn delete_variable(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, name)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let actor = administrator(&state, &headers).await?;
    run(state.store, move |store| {
        store.delete_variable(&actor, &id, &name)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<ConnectionRecord>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let record = run(state.store, move |store| store.connection(&actor, &id)).await?;
    Ok(Json(record))
}

#[derive(Deserialize)]
struct GrantRequest {
    identity_id: String,
    role: Role,
}

async fn grant_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<GrantRequest>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse_body(body)?;
    run(state.store, move |store| {
        store.grant(&actor, &id, &body.identity_id, body.role)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct PasswordRequest {
    password: String,
}

async fn rotate_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<PasswordRequest>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse_body(body)?;
    run(state.store, move |store| {
        store.rotate_connection(&actor, &id, body.password)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EditConnection {
    name: String,
    endpoint: Value,
    /// Empty keeps the credential in the vault.
    #[serde(default)]
    password: String,
}

async fn edit_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<EditConnection>, JsonRejection>,
) -> Result<Json<ConnectionRecord>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse_body(body)?;
    let record = run(state.store, move |store| {
        store.edit_connection(&actor, &id, body.name, body.endpoint, body.password)
    })
    .await?;
    Ok(Json(record))
}

async fn revoke_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let actor = administrator(&state, &headers).await?;
    run(state.store, move |store| {
        store.revoke_connection(&actor, &id)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct TestResponse {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

async fn test_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<TestResponse>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let (kind, endpoint, secret) = run(state.store.clone(), move |store| {
        store.connection(&actor, &id)?;
        store.probe_material(&id)
    })
    .await?;
    probe(&state, &kind, endpoint, secret).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DraftTest {
    kind: String,
    endpoint: Value,
    #[serde(default)]
    password: String,
    /// While editing: an empty password tests with this connection's stored secret.
    #[serde(default)]
    connection_id: Option<String>,
}

/// Tests a connection before it is saved; the secret only passes through to the worker.
async fn test_draft(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<DraftTest>, JsonRejection>,
) -> Result<Json<TestResponse>, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse_body(body)?;
    let secret = match (body.password.is_empty(), body.connection_id) {
        (true, Some(id)) => {
            run(state.store.clone(), move |store| {
                store.connection(&actor, &id)?;
                store.probe_material(&id)
            })
            .await?
            .2
        }
        _ => Zeroizing::new(body.password),
    };
    probe(&state, &body.kind, body.endpoint, secret).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SshServer {
    host: String,
    port: u16,
}

#[derive(Serialize)]
struct HostKey {
    #[serde(skip_serializing_if = "Option::is_none")]
    host_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// Reads the key an SSH server presents, so the operator compares it instead of typing it.
async fn ssh_host_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<SshServer>, JsonRejection>,
) -> Result<Json<HostKey>, ApiError> {
    administrator(&state, &headers).await?;
    let server = parse_body(body)?;
    let endpoint = serde_json::json!({ "host": server.host, "port": server.port });
    let result = state
        .worker
        .lock()
        .await
        .test_target("ssh_host_key", endpoint, Zeroizing::new(String::new()))
        .await
        .map_err(|_| ApiError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: ErrorCode::Unavailable,
        })?;
    Ok(Json(match result {
        Ok(host_key) => HostKey {
            host_key,
            error: None,
        },
        Err(error) => HostKey {
            host_key: None,
            error: Some(error),
        },
    }))
}

async fn probe(
    state: &AppState,
    kind: &str,
    endpoint: Value,
    secret: Zeroizing<String>,
) -> Result<Json<TestResponse>, ApiError> {
    if kind == "sqlite" {
        let result = run(state.store.clone(), move |store| {
            Ok(store.test_sqlite(endpoint))
        })
        .await?;
        return Ok(Json(TestResponse {
            ok: result.is_ok(),
            error: result.err(),
        }));
    }
    let result = state
        .worker
        .lock()
        .await
        .test_target(kind, endpoint, secret)
        .await
        .map_err(|_| ApiError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: ErrorCode::Unavailable,
        })?;
    Ok(Json(TestResponse {
        ok: result.is_ok(),
        error: result.err(),
    }))
}

async fn connection_history(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Vec<HistoryRecord>>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let history = run(state.store, move |store| store.history(&actor, &id)).await?;
    Ok(Json(history))
}

async fn get_result_metadata(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let result = run(state.store, move |store| store.result_metadata(&actor, &id)).await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(result)))
}

async fn get_result_rows(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let result = run(state.store, move |store| store.result_data(&actor, &id)).await?;
    let started = std::time::Instant::now();
    let response = ([(CACHE_CONTROL, "no-store")], Json(result)).into_response();
    crate::metrics::observe(crate::metrics::Metric::DeliveryHandoff, started.elapsed());
    Ok(response)
}

async fn stream_result_rows(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let actor = principal(&state, &headers).await?;
    let info_actor = actor.clone();
    let info_id = id.clone();
    let info = run(state.store.clone(), move |store| {
        store.result_stream_info(&info_actor, &info_id)
    })
    .await?;
    let output = stream::unfold(
        (state.store, actor, id, 1_i64, 0_i64, info),
        |(store, actor, id, next, emitted, info)| async move {
            if next == 0 {
                return None;
            }
            if next > info.batch_count {
                let check_store = store.clone();
                let check_actor = actor.clone();
                let check_id = id.clone();
                let authorized = matches!(
                    tokio::task::spawn_blocking(
                        move || check_store.result_stream_info(&check_actor, &check_id)
                    )
                    .await,
                    Ok(Ok(_))
                );
                let end = serde_json::json!({"complete":authorized && emitted == info.row_count,"row_count":emitted});
                let frame = Bytes::from(format!("{end}\n"));
                return Some((
                    Ok::<_, Infallible>(frame),
                    (store, actor, id, 0, emitted, info),
                ));
            }
            let query_store = store.clone();
            let query_actor = actor.clone();
            let query_id = id.clone();
            match tokio::task::spawn_blocking(move || {
                query_store.result_batch(&query_actor, &query_id, next)
            })
            .await
            {
                Ok(Ok(batch)) => {
                    let count = batch.rows.len() as i64;
                    match serde_json::to_vec(&batch) {
                        Ok(mut frame) => {
                            frame.push(b'\n');
                            Some((
                                Ok(Bytes::from(frame)),
                                (store, actor, id, next + 1, emitted + count, info),
                            ))
                        }
                        Err(_) => Some((
                            Ok(Bytes::from_static(b"{\"complete\":false}\n")),
                            (store, actor, id, 0, emitted, info),
                        )),
                    }
                }
                _ => Some((
                    Ok(Bytes::from_static(b"{\"complete\":false}\n")),
                    (store, actor, id, 0, emitted, info),
                )),
            }
        },
    );
    Ok((
        [
            (CONTENT_TYPE, "application/x-ndjson"),
            (CACHE_CONTROL, "no-store"),
        ],
        Body::from_stream(output),
    ))
}

async fn get_result_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    query: Result<Query<crate::paging::PageQuery>, QueryRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid())?;
    let actor = principal(&state, &headers).await?;
    let page = run(state.store, move |store| {
        store.result_page(&actor, &id, query)
    })
    .await?;
    let started = std::time::Instant::now();
    let response = ([(CACHE_CONTROL, "no-store")], Json(page)).into_response();
    crate::metrics::observe(crate::metrics::Metric::DeliveryHandoff, started.elapsed());
    Ok(response)
}

async fn get_request_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Vec<crate::execution::ProgressEvent>>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let events = run(state.store, move |store| store.progress(&actor, &id)).await?;
    Ok(Json(events))
}

#[derive(Deserialize)]
struct EventStreamQuery {
    after: Option<i64>,
}

async fn stream_request_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    query: Result<Query<EventStreamQuery>, QueryRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid())?;
    let after = query.after.unwrap_or(0);
    if after < 0 {
        return Err(ApiError::invalid());
    }
    let actor = principal(&state, &headers).await?;
    let authorized_actor = actor.clone();
    let authorized_id = id.clone();
    run(state.store.clone(), move |store| {
        store.request(&authorized_actor, &authorized_id)
    })
    .await?;
    let events = stream::unfold(
        (state.store, actor, id, after),
        |(store, actor, id, after)| async move {
            loop {
                let query_store = store.clone();
                let query_actor = actor.clone();
                let query_id = id.clone();
                match tokio::task::spawn_blocking(move || {
                    query_store.next_progress(&query_actor, &query_id, after)
                })
                .await
                {
                    Ok(Ok(Some(event))) => {
                        let next = event.sequence;
                        let data = serde_json::to_string(&event).unwrap_or_default();
                        return Some((
                            Ok::<_, std::convert::Infallible>(
                                Event::default()
                                    .event("progress")
                                    .id(next.to_string())
                                    .data(data),
                            ),
                            (store, actor, id, next),
                        ));
                    }
                    Ok(Ok(None)) => tokio::time::sleep(std::time::Duration::from_millis(250)).await,
                    _ => return None,
                }
            }
        },
    );
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

async fn cancel_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let actor = principal(&state, &headers).await?;
    run(state.store, move |store| store.cancel_request(&actor, &id)).await?;
    Ok(StatusCode::ACCEPTED)
}

#[derive(Deserialize)]
struct ReconcileInput {
    retry: bool,
}

async fn reconcile_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<ReconcileInput>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let actor = administrator(&state, &headers).await?;
    let input = parse_body(body)?;
    run(state.store, move |store| {
        store.reconcile_request(&actor, &id, input.retry)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct NewOperation {
    name: String,
    template: serde_json::Value,
}

async fn create_operation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<NewOperation>, JsonRejection>,
) -> Result<(StatusCode, Json<OperationRecord>), ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse_body(body)?;
    let record = run(state.store, move |store| {
        store.create_operation_definition(&actor, &id, &body.name, body.template)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn revise_operation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<serde_json::Value>, JsonRejection>,
) -> Result<(StatusCode, Json<OperationRecord>), ApiError> {
    let actor = administrator(&state, &headers).await?;
    let template = parse_body(body)?;
    let record = run(state.store, move |store| {
        store.revise_operation_definition(&actor, &id, template)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn simulate_operation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, revision)): Path<(String, i64)>,
    body: Result<Json<SimulateInput>, JsonRejection>,
) -> Result<Json<SimulationVerdict>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let input = parse_body(body)?;
    let prepared = run(state.store.clone(), {
        let actor = actor.clone();
        move |store| store.prepare_simulation(&actor, &id, revision, input)
    })
    .await?;
    let deadline_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ApiError::from(StoreError::Unavailable))?
        .as_secs() as i64
        + 15;
    let mut worker = state.worker.lock().await;
    let simulated = match &prepared.target {
        SimulationTarget::Postgres(endpoint) => {
            worker
                .simulate_read(
                    endpoint.clone(),
                    prepared.password.clone(),
                    prepared.template.clone(),
                    prepared.parameters.clone(),
                    prepared.result_policy.clone(),
                    deadline_epoch,
                )
                .await
        }
        SimulationTarget::Http(endpoint) => {
            worker
                .simulate_http(
                    endpoint.clone(),
                    prepared.password.clone(),
                    prepared.template.clone(),
                    prepared.parameters.clone(),
                    prepared.result_policy.clone(),
                    deadline_epoch,
                )
                .await
        }
    };
    let (outcome, rows) = simulated.map_err(|error| {
        tracing::warn!(%error, "simulation worker failed");
        ApiError::from(StoreError::Unavailable)
    })?;
    drop(worker);
    let verdict = run(state.store, move |store| {
        store.record_simulation(&actor, &prepared, outcome, rows)
    })
    .await?;
    Ok(Json(verdict))
}

async fn set_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Result<Json<PolicySet>, JsonRejection>,
) -> Result<(StatusCode, Json<PolicyRecord>), ApiError> {
    let actor = administrator(&state, &headers).await?;
    let policy = parse_body(body)?;
    let record = run(state.store, move |store| {
        store.set_policy(&actor, &id, policy)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn submit_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<SubmitInput>, JsonRejection>,
) -> Result<(StatusCode, Json<RequestRecord>), ApiError> {
    let actor = principal(&state, &headers).await?;
    let input = parse_body(body)?;
    let record = run(state.store, move |store| {
        store.submit_request(&actor, input)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn get_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<RequestRecord>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let record = run(state.store, move |store| store.request(&actor, &id)).await?;
    Ok(Json(record))
}

/// `?always=true` keeps the decision for this exact command on its connection.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Remember {
    #[serde(default)]
    always: bool,
}

async fn approve_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(choice): Query<Remember>,
) -> Result<Json<RequestRecord>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let record = run(state.store, move |store| {
        store.decide_request_with(&actor, &id, true, choice.always, "")
    })
    .await?;
    Ok(Json(record))
}

/// What the operator tells the agent when denying; it travels in the body, never in the URL.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Denial {
    #[serde(default)]
    comment: String,
}

async fn deny_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(choice): Query<Remember>,
    denial: Option<Json<Denial>>,
) -> Result<Json<RequestRecord>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let Json(denial) = denial.unwrap_or_default();
    let record = run(state.store, move |store| {
        store.decide_request_with(&actor, &id, false, choice.always, &denial.comment)
    })
    .await?;
    Ok(Json(record))
}

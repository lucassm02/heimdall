use crate::{
    store::{
        ConnectionRecord, HistoryRecord, IdentityRecord, PgEndpoint, Principal, ResultMetadata,
        Store, StoreError,
    },
    AppState,
};
use axum::{
    extract::{rejection::JsonRejection, Path, State},
    http::{header::AUTHORIZATION, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use sentry_domain::{ErrorCode, ErrorResponse, IdentityKind, Role, CONTRACT_VERSION};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/identities", post(create_identity))
        .route("/v1/identities/{id}/tokens", post(issue_token))
        .route("/v1/identities/{id}/revoke", post(revoke_identity))
        .route("/v1/tokens/{id}/revoke", post(revoke_token))
        .route("/v1/sessions", post(create_session))
        .route("/v1/sessions/{id}", get(get_session))
        .route("/v1/sessions/{id}/revoke", post(revoke_session))
        .route("/v1/connections", post(create_connection))
        .route("/v1/connections/{id}", get(get_connection))
        .route("/v1/connections/{id}/grants", post(grant_connection))
        .route("/v1/connections/{id}/rotate", post(rotate_connection))
        .route("/v1/connections/{id}/revoke", post(revoke_connection))
        .route("/v1/connections/{id}/test", post(test_connection))
        .route("/v1/connections/{id}/history", get(connection_history))
        .route("/v1/results/{id}", get(get_result_metadata))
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
    fn invalid() -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: ErrorCode::InvalidRequest,
        }
    }
    fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: ErrorCode::Internal,
        }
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
            StoreError::Unavailable => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: ErrorCode::Unavailable,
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
            message: "request could not be completed".into(),
            correlation_id: Uuid::new_v4(),
        };
        (self.status, Json(body)).into_response()
    }
}

fn parse_body<T>(body: Result<Json<T>, JsonRejection>) -> Result<T, ApiError> {
    body.map(|Json(value)| value)
        .map_err(|_| ApiError::invalid())
}

async fn run<T: Send + 'static>(
    store: Arc<Store>,
    action: impl FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(move || action(&store))
        .await
        .map_err(|_| ApiError::internal())?
        .map_err(Into::into)
}

async fn principal(state: &AppState, headers: &HeaderMap) -> Result<Principal, ApiError> {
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

async fn administrator(state: &AppState, headers: &HeaderMap) -> Result<Principal, ApiError> {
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
    endpoint: PgEndpoint,
    password: String,
}

async fn create_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<NewConnection>, JsonRejection>,
) -> Result<(StatusCode, Json<ConnectionRecord>), ApiError> {
    let actor = administrator(&state, &headers).await?;
    let body = parse_body(body)?;
    let record = run(state.store, move |store| {
        store.create_connection(&actor, body.name, body.endpoint, body.password)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(record)))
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
}

async fn test_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<TestResponse>, ApiError> {
    administrator(&state, &headers).await?;
    let (endpoint, password) =
        run(state.store.clone(), move |store| store.test_material(&id)).await?;
    if !endpoint.is_loopback() {
        return Err(ApiError {
            status: StatusCode::NOT_IMPLEMENTED,
            code: ErrorCode::Unavailable,
        });
    }
    let ok = state
        .worker
        .lock()
        .await
        .test_connection(endpoint, password)
        .await
        .map_err(|_| ApiError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: ErrorCode::Unavailable,
        })?;
    Ok(Json(TestResponse { ok }))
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
) -> Result<Json<ResultMetadata>, ApiError> {
    let actor = principal(&state, &headers).await?;
    let result = run(state.store, move |store| store.result_metadata(&actor, &id)).await?;
    Ok(Json(result))
}

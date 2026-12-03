pub mod api;
pub mod config;
pub mod db;
pub mod execution;
pub mod mcp;
pub mod operations;
pub mod paging;
pub mod policy;
pub mod store;
pub mod vault;
pub mod worker;

use axum::{extract::State, http::StatusCode, routing::get, Json, Router};
use serde::Serialize;
use std::sync::Arc;
use tower::limit::ConcurrencyLimitLayer;

#[derive(Clone)]
pub struct AppState {
    pub database: Arc<db::Database>,
    pub store: Arc<store::Store>,
    pub worker: Arc<tokio::sync::Mutex<worker::WorkerProcess>>,
}

#[derive(Serialize)]
struct Health {
    status: &'static str,
    schema_version: Option<u32>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .merge(api::routes())
        .layer(ConcurrencyLimitLayer::new(128))
        .with_state(state)
}

async fn live() -> Json<Health> {
    Json(Health {
        status: "alive",
        schema_version: None,
    })
}

async fn ready(State(state): State<AppState>) -> Result<Json<Health>, StatusCode> {
    if !state
        .worker
        .lock()
        .await
        .is_alive()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let database = state.database.clone();
    let result = tokio::task::spawn_blocking(move || database.check_ready())
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    result.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(Health {
        status: "ready",
        schema_version: Some(db::SCHEMA_VERSION),
    }))
}

pub mod api;
pub mod auth;
pub mod config;
pub mod console;
pub mod control;
pub mod db;
pub mod execution;
pub mod mcp;
pub mod metrics;
pub mod operations;
pub mod paging;
pub mod policy;
pub mod risk;
pub mod simulation;
pub mod stdio;
pub mod store;
pub mod variables;
pub mod vault;
#[cfg(windows)]
pub mod winsec;
pub mod worker;
pub mod wsl;

use axum::{extract::State, http::StatusCode, response::IntoResponse, routing::get, Json, Router};
use serde::Serialize;
use std::sync::Arc;
use tower::limit::ConcurrencyLimitLayer;
use tower_http::services::ServeDir;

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
    let console_dir =
        std::env::var("HEIMDALL_CONSOLE_DIR").unwrap_or_else(|_| "console/dist".into());
    Router::new()
        // The bare address is what people type into a browser.
        .route(
            "/",
            get(|| async { axum::response::Redirect::temporary("/console/") }),
        )
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .merge(api::routes().layer(ConcurrencyLimitLayer::new(128)))
        .merge(api::control_routes().layer(ConcurrencyLimitLayer::new(64)))
        .merge(console::routes())
        .nest_service("/console", ServeDir::new(console_dir))
        .layer(axum::middleware::from_fn(admit))
        .with_state(state)
}

/// Refuses peers outside the allowlist before any handler runs.
async fn admit(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let peer = request
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|info| info.0.ip());
    if peer.is_some_and(|ip| !config::allowed(ip)) {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(request).await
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

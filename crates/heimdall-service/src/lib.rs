pub mod api;
pub mod auth;
pub mod batch;
pub mod calls;
pub mod config;
pub mod console;
pub mod control;
pub mod db;
pub mod execution;
pub mod exports;
pub mod mcp;
pub mod metrics;
pub mod operations;
pub mod paging;
pub mod patterns;
pub mod policy;
pub mod risk;
pub mod simulation;
pub mod stdio;
pub mod store;
pub mod structure;
pub mod updates;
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
        .merge(console(console_dir))
        .layer(axum::middleware::from_fn(admit))
        .with_state(state)
}

/// The built console at `/console`, with the cache policy below.
fn console<S: Clone + Send + Sync + 'static>(dir: String) -> Router<S> {
    Router::new().nest_service(
        "/console",
        tower::ServiceBuilder::new()
            .layer(axum::middleware::from_fn(console_cache))
            .service(ServeDir::new(dir)),
    )
}

/// Vite names each asset after its content, so assets can be kept for good. Everything else
/// (index.html above all) is revalidated on every load; without that, a webview kept
/// showing an old console after an update or even a reinstall.
async fn console_cache(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let asset = request.uri().path().contains("/assets/");
    let mut response = next.run(request).await;
    let policy = if asset && response.status().is_success() {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static(policy),
    );
    response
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

#[cfg(test)]
mod tests {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    #[tokio::test]
    async fn the_console_page_is_revalidated_and_assets_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("assets")).unwrap();
        std::fs::write(dir.path().join("index.html"), "<html></html>").unwrap();
        std::fs::write(dir.path().join("assets/index-abc123.js"), "1").unwrap();
        let app: axum::Router = super::console(dir.path().to_string_lossy().into_owned());
        let policy = |path: &'static str| {
            let app = app.clone();
            async move {
                let response = app
                    .oneshot(Request::get(path).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                (
                    response.status().as_u16(),
                    response.headers()["cache-control"]
                        .to_str()
                        .unwrap()
                        .to_owned(),
                )
            }
        };
        assert_eq!(policy("/console/").await, (200, "no-cache".into()));
        assert_eq!(
            policy("/console/index.html").await,
            (200, "no-cache".into())
        );
        assert_eq!(
            policy("/console/assets/index-abc123.js").await,
            (200, "public, max-age=31536000, immutable".into())
        );
        // A missing asset must not be remembered as missing.
        assert_eq!(
            policy("/console/assets/gone.js").await,
            (404, "no-cache".into())
        );
    }
}

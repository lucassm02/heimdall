//! Loopback HTTP adapter for the external SDK example.
use axum::{
    extract::Query,
    http::{header::AUTHORIZATION, HeaderMap, StatusCode},
    routing::get,
    Json, Router,
};
use heimdall_connector_echo::EchoConnector;
use heimdall_connector_sdk::{run_conformance, Connector, ExecutionRequest, Outcome};
use serde_json::{json, Value};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::{net::TcpListener, sync::watch};
use uuid::Uuid;
use zeroize::Zeroizing;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let token = std::env::var("HEIMDALL_ECHO_TOKEN")?;
    if token.is_empty() || token.len() > 4096 {
        return Err("HEIMDALL_ECHO_TOKEN must be set".into());
    }
    let bind = std::env::var("HEIMDALL_ECHO_BIND").unwrap_or_else(|_| "127.0.0.1:18083".into());
    let address: std::net::SocketAddr = bind.parse()?;
    if !address.ip().is_loopback() {
        return Err("echo adapter must bind to loopback".into());
    }
    let app = Router::new()
        .route("/manifest", get(manifest))
        .route("/echo", get(echo))
        .with_state(token);
    axum::serve(TcpListener::bind(address).await?, app).await?;
    Ok(())
}

async fn manifest() -> Json<heimdall_connector_sdk::ConnectorManifest> {
    Json(EchoConnector.manifest())
}

async fn echo(
    headers: HeaderMap,
    Query(parameters): Query<std::collections::HashMap<String, String>>,
    axum::extract::State(token): axum::extract::State<String>,
) -> Result<Json<Value>, StatusCode> {
    let bearer = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if bearer != token {
        return Err(StatusCode::UNAUTHORIZED);
    }
    if parameters.len() != 1 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let message = parameters.get("message").ok_or(StatusCode::BAD_REQUEST)?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let request = ExecutionRequest {
        correlation_id: Uuid::new_v4(),
        attempt_id: Uuid::new_v4(),
        operation: "echo".into(),
        endpoint: json!({"kind":"local_echo"}),
        credential: Zeroizing::new(String::new()),
        parameters: json!({"message":message}),
        deadline_epoch: now + 4,
        max_rows: 1,
        max_bytes: 1024,
    };
    let (_sender, cancel) = watch::channel(false);
    let result = run_conformance(&EchoConnector, request, cancel)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    if result.summary.outcome != Outcome::Completed || result.rows.len() != 1 {
        return Err(StatusCode::BAD_GATEWAY);
    }
    Ok(Json(
        result
            .rows
            .into_iter()
            .next()
            .ok_or(StatusCode::BAD_GATEWAY)?,
    ))
}

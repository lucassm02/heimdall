use sentry_service::{config::Config, db::Database, router, worker::WorkerProcess, AppState};
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let config = Config::from_env()?;
    let database = Arc::new(Database::initialize(config.data_dir)?);
    database.check_ready()?;
    let worker = Arc::new(tokio::sync::Mutex::new(
        WorkerProcess::start(&config.worker_bin).await?,
    ));
    let listener = TcpListener::bind(config.bind).await?;
    tracing::info!(address = %config.bind, "sentry service listening");
    axum::serve(listener, router(AppState { database, worker })).await?;
    Ok(())
}

use sentry_service::{
    config::Config, db::Database, router, store::Store, vault::Vault, worker::WorkerProcess,
    AppState,
};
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
    let vault = Arc::new(Vault::from_env()?);
    let database = Arc::new(Database::initialize(config.data_dir)?);
    vault.verify_or_initialize(&database)?;
    database.check_ready()?;
    let store = Arc::new(Store::new(database.clone(), vault));
    match std::env::args().nth(1).as_deref() {
        Some("bootstrap") => {
            let issued = store
                .bootstrap_admin()
                .map_err(|_| "bootstrap failed; an administrator may already exist")?;
            println!(
                "operator_id={} token_id={} token={}",
                issued.identity_id, issued.id, issued.value
            );
            return Ok(());
        }
        None => {}
        Some(_) => return Err("unsupported command".into()),
    }
    if !store.has_admin()? {
        return Err("bootstrap an administrator before starting the service".into());
    }
    let worker = Arc::new(tokio::sync::Mutex::new(
        WorkerProcess::start(&config.worker_bin).await?,
    ));
    sentry_service::execution::start_dispatchers(store.clone(), config.worker_bin.clone());
    let listener = TcpListener::bind(config.bind).await?;
    tracing::info!(address = %config.bind, "sentry service listening");
    axum::serve(
        listener,
        router(AppState {
            database,
            store,
            worker,
        }),
    )
    .await?;
    Ok(())
}

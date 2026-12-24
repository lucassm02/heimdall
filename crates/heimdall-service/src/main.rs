use heimdall_service::{
    config::Config, db::Database, router, store::Store, vault::Vault, worker::WorkerProcess,
    AppState,
};
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // stdout carries protocol messages only, so this mode skips logging setup.
    if std::env::args().nth(1).as_deref() == Some("mcp-stdio") {
        return heimdall_service::stdio::bridge().await;
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "restore") {
        if args.len() != 3 {
            return Err("usage: heimdall-service restore <snapshot.db> <new-data-dir>".into());
        }
        let vault = Arc::new(Vault::from_env()?);
        let database = Arc::new(Database::restore_backup(
            std::path::Path::new(&args[1]),
            std::path::Path::new(&args[2]),
        )?);
        vault.verify_or_initialize(&database)?;
        let store = Store::new(database, vault);
        let (old_leases, ready, uncertain) = store.reconcile_restored_queue()?;
        println!("restore ready: dispatch suspended, old_leases={old_leases}, ready_jobs={ready}, uncertain_jobs={uncertain}");
        return Ok(());
    }
    if args.first().is_some_and(|arg| arg == "init-key") {
        if args.len() != 2 {
            return Err("usage: heimdall-service init-key <new-key-file>".into());
        }
        Vault::create_key_file(std::path::Path::new(&args[1]))?;
        println!("master key created: {}", args[1]);
        return Ok(());
    }
    let config = Config::from_env()?;
    let vault = Arc::new(Vault::from_env()?);
    let data_dir = config.data_dir.clone();
    let database = Arc::new(Database::initialize(config.data_dir)?);
    vault.verify_or_initialize(&database)?;
    database.check_ready()?;
    let store = Arc::new(Store::new(database.clone(), vault));
    if args.first().is_some_and(|arg| arg == "reset-password") {
        store.reset_password()?;
        println!("console password cleared: the next console visit asks for a new one");
        return Ok(());
    }
    match args.first().map(String::as_str) {
        Some("bootstrap") if args.len() <= 2 => {
            let issued = store
                .bootstrap_admin()
                .map_err(|_| "bootstrap failed; an administrator may already exist")?;
            // With a path, the token goes only to a new private file (used by the desktop app).
            if let Some(path) = args.get(1) {
                heimdall_service::vault::write_private(
                    std::path::Path::new(path),
                    issued.value.as_bytes(),
                )?;
                println!("operator_id={} token_id={}", issued.identity_id, issued.id);
            } else {
                println!(
                    "operator_id={} token_id={} token={}",
                    issued.identity_id, issued.id, issued.value
                );
            }
            return Ok(());
        }
        Some("backup") if args.len() == 2 => {
            database.online_backup(std::path::Path::new(&args[1]))?;
            println!("backup ready: {}", args[1]);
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
    heimdall_service::execution::start_dispatchers(store.clone(), config.worker_bin.clone());
    heimdall_service::exports::start(store.clone());
    heimdall_service::updates::start(&data_dir);
    let listener = TcpListener::bind(config.bind).await?;
    tracing::info!(address = %config.bind, "heimdall service listening");
    axum::serve(
        listener,
        router(AppState {
            database,
            store,
            worker,
        })
        .into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .await?;
    Ok(())
}

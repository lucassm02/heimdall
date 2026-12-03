//! Separate worker process. It accepts only framed commands from the gateway.
use sentry_domain::{ErrorCode, WorkerCommand, WorkerEvent, CONTRACT_VERSION};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::time::{timeout, Duration};
use zeroize::{Zeroize, Zeroizing};

#[tokio::main]
async fn main() -> io::Result<()> {
    let mut lines = BufReader::new(io::stdin()).lines();
    let mut stdout = io::stdout();
    while let Some(mut line) = lines.next_line().await? {
        let command = serde_json::from_str::<WorkerCommand>(&line);
        line.zeroize();
        let event = match command {
            Ok(WorkerCommand::Ping {
                contract_version,
                correlation_id,
            }) if contract_version == CONTRACT_VERSION => WorkerEvent::Pong {
                contract_version: CONTRACT_VERSION,
                correlation_id,
            },
            Ok(WorkerCommand::Ping { correlation_id, .. }) => WorkerEvent::Rejected {
                contract_version: CONTRACT_VERSION,
                correlation_id,
                code: ErrorCode::InvalidRequest,
            },
            Ok(WorkerCommand::Execute {
                contract_version,
                request,
            }) => WorkerEvent::Rejected {
                contract_version: CONTRACT_VERSION,
                correlation_id: request.correlation_id,
                code: if contract_version == CONTRACT_VERSION {
                    ErrorCode::Unavailable
                } else {
                    ErrorCode::InvalidRequest
                },
            },
            Ok(WorkerCommand::TestConnection {
                contract_version,
                correlation_id,
                host,
                port,
                database,
                username,
                password,
            }) => {
                let password = Zeroizing::new(password);
                let ok = contract_version == CONTRACT_VERSION
                    && test_postgres(&host, port, &database, &username, &password).await;
                WorkerEvent::ConnectionTested {
                    contract_version: CONTRACT_VERSION,
                    correlation_id,
                    ok,
                }
            }
            Err(_) => continue,
        };
        let wire = serde_json::to_vec(&event).map_err(io::Error::other)?;
        stdout.write_all(&wire).await?;
        stdout.write_all(b"\n").await?;
        stdout.flush().await?;
    }
    Ok(())
}

async fn test_postgres(
    host: &str,
    port: u16,
    database: &str,
    username: &str,
    password: &str,
) -> bool {
    if !matches!(host, "localhost" | "127.0.0.1" | "::1") {
        return false;
    }
    let mut config = tokio_postgres::Config::new();
    config
        .host(host)
        .port(port)
        .dbname(database)
        .user(username)
        .password(password)
        .connect_timeout(Duration::from_secs(5));
    let Ok(Ok((client, connection))) = timeout(
        Duration::from_secs(8),
        config.connect(tokio_postgres::NoTls),
    )
    .await
    else {
        return false;
    };
    tokio::spawn(async move {
        let _ = connection.await;
    });
    matches!(
        timeout(Duration::from_secs(5), client.simple_query("SELECT 1")).await,
        Ok(Ok(_))
    )
}

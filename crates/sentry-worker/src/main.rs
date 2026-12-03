//! Separate worker process. It accepts only framed commands from the gateway.
use sentry_connectors::{postgres::ReadJob, Connector, PostgresConnector};
use sentry_domain::{ErrorCode, ReadOutcome, WorkerCommand, WorkerEvent, CONTRACT_VERSION};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, watch};
use tokio::time::{timeout, Duration};
use zeroize::{Zeroize, Zeroizing};

#[tokio::main]
async fn main() -> io::Result<()> {
    let mut lines = BufReader::new(io::stdin()).lines();
    let mut stdout = io::stdout();
    let (events_tx, mut events_rx) = mpsc::channel::<WorkerEvent>(2);
    let mut active: Option<(uuid::Uuid, watch::Sender<bool>)> = None;
    loop {
        tokio::select! {
        Some(event) = events_rx.recv() => {
            if let WorkerEvent::ReadFinished { attempt_id, .. } | WorkerEvent::SimulationFinished { attempt_id, .. } = &event {
                if active.as_ref().is_some_and(|(id, _)| id == attempt_id) { active = None; }
            }
            write_event(&mut stdout, &event).await?;
        }
        line = lines.next_line() => {
        let Some(mut line) = line? else { break };
        let command = serde_json::from_str::<WorkerCommand>(&line);
        line.zeroize();
        let event = match command {
            Ok(WorkerCommand::Ping {
                contract_version,
                correlation_id,
            }) if contract_version == CONTRACT_VERSION => Some(WorkerEvent::Pong {
                contract_version: CONTRACT_VERSION,
                correlation_id,
            }),
            Ok(WorkerCommand::Ping { correlation_id, .. }) => Some(WorkerEvent::Rejected {
                contract_version: CONTRACT_VERSION,
                correlation_id,
                code: ErrorCode::InvalidRequest,
            }),
            Ok(WorkerCommand::Execute {
                contract_version,
                request,
            }) => Some(WorkerEvent::Rejected {
                contract_version: CONTRACT_VERSION,
                correlation_id: request.correlation_id,
                code: if contract_version == CONTRACT_VERSION {
                    ErrorCode::Unavailable
                } else {
                    ErrorCode::InvalidRequest
                },
            }),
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
                Some(WorkerEvent::ConnectionTested {
                    contract_version: CONTRACT_VERSION,
                    correlation_id,
                    ok,
                })
            }
            Ok(WorkerCommand::ExecuteRead { contract_version, correlation_id, attempt_id, host, port, database, username, password, template, parameters, deadline_epoch, result_policy }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    let job = ReadJob { host, port, database, username, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                        let forward = tokio::spawn(async move {
                            let mut sequence = 0u32;
                            while let Some(rows) = batch_rx.recv().await {
                                sequence += 1;
                                if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                            }
                        });
                        let (outcome,row_count) = match PostgresConnector.execute_read(job, cancel_rx, batch_tx).await {
                            Ok(count) => (ReadOutcome::Completed, count as u64),
                            Err(ReadOutcome::CancelledConfirmed) => (ReadOutcome::CancelledConfirmed, 0),
                            Err(_) => (ReadOutcome::Failed, 0),
                        };
                        let _ = forward.await;
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::SimulateRead { contract_version, correlation_id, attempt_id, host, port, database, username, password, template, parameters, deadline_epoch, result_policy }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let job = ReadJob { host, port, database, username, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                    tokio::spawn(async move {
                        let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                        let drain = tokio::spawn(async move { while batch_rx.recv().await.is_some() {} });
                        let (outcome, row_count) = match PostgresConnector.execute_read(job, cancel_rx, batch_tx).await {
                            Ok(count) => (ReadOutcome::Completed, count as u64),
                            Err(value) => (value, 0),
                        };
                        let _ = drain.await;
                        let _ = tx.send(WorkerEvent::SimulationFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::Cancel { contract_version, correlation_id, attempt_id }) => {
                if contract_version == CONTRACT_VERSION && active.as_ref().is_some_and(|(id, _)| *id == attempt_id) {
                    if let Some((_, tx)) = &active { let _ = tx.send(true); }
                    None
                } else {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                }
            }
            Err(_) => None,
        };
        if let Some(event) = event { write_event(&mut stdout, &event).await?; }
        }
        }
    }
    Ok(())
}

async fn write_event(stdout: &mut io::Stdout, event: &WorkerEvent) -> io::Result<()> {
    stdout
        .write_all(&serde_json::to_vec(event).map_err(io::Error::other)?)
        .await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await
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

//! Separate worker process. It accepts only framed commands from the gateway.
use heimdall_connectors::{
    cassandra::{self, CassandraEndpoint, CassandraJob, CassandraTemplate},
    dynamodb::{self, DynamoEndpoint, DynamoJob, DynamoTemplate},
    elasticsearch::{self, ElasticsearchEndpoint, ElasticsearchJob, ElasticsearchTemplate},
    graphql::{self, GraphQlEndpoint, GraphQlJob, GraphQlTemplate},
    grpc::{self, GrpcEndpoint, GrpcJob, GrpcTemplate},
    http::{self, HttpEndpoint, HttpFailure, HttpJob, HttpTemplate},
    kafka::{self, KafkaEndpoint, KafkaJob, KafkaTemplate},
    key_value::{self, KeyValueEndpoint, KeyValueJob, KeyValueTemplate, Protocol},
    mongo::{self, MongoEndpoint, MongoJob, MongoTemplate},
    mysql::{self, MySqlEndpoint, MySqlJob, MySqlTemplate},
    oracle::{self, OracleEndpoint, OracleJob, OracleTemplate},
    postgres::ReadJob,
    rabbitmq::{self, RabbitEndpoint, RabbitJob, RabbitTemplate},
    s3::{self, S3Endpoint, S3Job, S3Template},
    sftp::{self, SftpEndpoint, SftpJob, SftpTemplate},
    soap::{self, SoapEndpoint, SoapJob, SoapTemplate},
    sql_server::{self, SqlServerEndpoint, SqlServerJob, SqlServerTemplate},
    sqlite::{self, SqliteEndpoint, SqliteJob, SqliteTemplate},
    sqs::{self, SqsEndpoint, SqsJob, SqsTemplate},
    ssh::{self, SshEndpoint},
    Connector, PostgresConnector,
};
use heimdall_domain::{ErrorCode, ReadOutcome, WorkerCommand, WorkerEvent, CONTRACT_VERSION};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, watch};
use tokio::time::{timeout, Duration};
use zeroize::{Zeroize, Zeroizing};

#[tokio::main(worker_threads = 2)]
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
            Ok(WorkerCommand::TestTarget { contract_version, correlation_id, kind, endpoint, password }) => {
                let secret = Zeroizing::new(password);
                let result = if contract_version == CONTRACT_VERSION {
                    if kind == "ssh_host_key" {
                        host_key(endpoint).await.map(Some)
                    } else {
                        test_target(&kind, endpoint, &secret).await.map(|()| None)
                    }
                } else {
                    Err("O worker é de outra versão do gateway.".into())
                };
                Some(WorkerEvent::ConnectionTested {
                    contract_version: CONTRACT_VERSION,
                    correlation_id,
                    ok: result.is_ok(),
                    detail: result.as_ref().ok().cloned().flatten(),
                    error: result.err().map(|error| redact(error, &secret)),
                })
            }
            Ok(WorkerCommand::ImportCalls { contract_version, correlation_id, kind, endpoint, password, source }) => {
                let secret = Zeroizing::new(password);
                let result = match serde_json::from_value(source) {
                    Ok(source) if contract_version == CONTRACT_VERSION => {
                        heimdall_connectors::api::import::import(&kind, endpoint, &secret, source).await
                    }
                    _ => Err("Pedido de leitura inválido.".into()),
                };
                let (found, error) = match result {
                    Ok(found) => (serde_json::to_value(found).ok(), None),
                    Err(error) => (None, Some(redact(error, &secret))),
                };
                Some(WorkerEvent::CallsImported { contract_version: CONTRACT_VERSION, correlation_id, found, error })
            }
            Ok(WorkerCommand::RunCommand { contract_version, correlation_id, attempt_id, kind, endpoint, password, command, deadline_epoch, sqlite_root, schema }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let secret = Zeroizing::new(password);
                        let job = heimdall_connectors::command::CommandJob {
                            kind, endpoint, secret: secret.clone(), command, deadline_epoch, schema,
                            sqlite_root: sqlite_root.map(|(root, db)| (root.into(), db.into())),
                        };
                        if heimdall_connectors::batch::is_batch(&job.command) {
                            // Rows leave as they are answered, so a lost worker loses only the last ones.
                            let (row_tx, mut row_rx) = mpsc::channel(8);
                            let sending = tokio::spawn(heimdall_connectors::batch::run(job, cancel_rx, row_tx));
                            let (mut sequence, mut row_count) = (0u32, 0u64);
                            while let Some(rows) = row_rx.recv().await {
                                for batch in command_batches(rows) {
                                    sequence += 1;
                                    row_count += batch.len() as u64;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows: batch }).await.is_err() { return; }
                                }
                            }
                            let outcome = if sending.await.is_ok() && row_count > 0 { ReadOutcome::Completed } else { ReadOutcome::OutcomeUnknown };
                            let _ = tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                            return;
                        }
                        // A failed command still completes: the agent reads the error as its result.
                        let (rows, outcome) = match heimdall_connectors::command::run(job, cancel_rx).await {
                            Ok(rows) => (rows, ReadOutcome::Completed),
                            Err(heimdall_connectors::command::CommandError::Cancelled) => (Vec::new(), ReadOutcome::CancelledLocal),
                            Err(heimdall_connectors::command::CommandError::CancelledConfirmed) => (Vec::new(), ReadOutcome::CancelledConfirmed),
                            Err(heimdall_connectors::command::CommandError::Failed(error)) => (vec![serde_json::json!({ "error": redact(error, &secret) })], ReadOutcome::Completed),
                        };
                        let mut row_count = 0u64;
                        for (index, batch) in command_batches(rows).into_iter().enumerate() {
                            let sequence = index as u32 + 1;
                            row_count += batch.len() as u64;
                            if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows: batch }).await.is_err() { break; }
                        }
                        let _ = tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteRead { contract_version, correlation_id, attempt_id, host, port, database, username, password, template, parameters, deadline_epoch, result_policy, ssl_mode }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    let job = ReadJob { host, port, database, username, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch, ssl_mode };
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
            Ok(WorkerCommand::ExecuteSqlServer { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<SqlServerEndpoint>(endpoint).ok().zip(serde_json::from_value::<SqlServerTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = SqlServerJob { endpoint, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = sql_server::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteMySql { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<MySqlEndpoint>(endpoint).ok().zip(serde_json::from_value::<MySqlTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = MySqlJob { endpoint, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = mysql::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteOracle { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<OracleEndpoint>(endpoint).ok().zip(serde_json::from_value::<OracleTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = OracleJob { endpoint, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = oracle::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteCassandra { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<CassandraEndpoint>(endpoint).ok().zip(serde_json::from_value::<CassandraTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = CassandraJob { endpoint, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = cassandra::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteDynamoDb { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<DynamoEndpoint>(endpoint).ok().zip(serde_json::from_value::<DynamoTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = DynamoJob { endpoint, secret: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = dynamodb::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteGraphQl { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<GraphQlEndpoint>(endpoint).ok().zip(serde_json::from_value::<GraphQlTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = GraphQlJob { endpoint, bearer: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = graphql::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteSoap { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<SoapEndpoint>(endpoint).ok().zip(serde_json::from_value::<SoapTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = SoapJob { endpoint, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = soap::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteGrpc { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<GrpcEndpoint>(endpoint).ok().zip(serde_json::from_value::<GrpcTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = GrpcJob { endpoint, bearer: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = grpc::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteS3 { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<S3Endpoint>(endpoint).ok().zip(serde_json::from_value::<S3Template>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = S3Job { endpoint, secret: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = s3::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteSftp { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<SftpEndpoint>(endpoint).ok().zip(serde_json::from_value::<SftpTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = SftpJob { endpoint, private_key: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = sftp::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteSqs { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, idempotency_key, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<SqsEndpoint>(endpoint).ok().zip(serde_json::from_value::<SqsTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = SqsJob { endpoint, secret: Zeroizing::new(password), template, parameters, idempotency_key, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = sqs::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteRabbitMq { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<RabbitEndpoint>(endpoint).ok().zip(serde_json::from_value::<RabbitTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = RabbitJob { endpoint, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = rabbitmq::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteKafka { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, idempotency_key, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<KafkaEndpoint>(endpoint).ok().zip(serde_json::from_value::<KafkaTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = KafkaJob { endpoint, password: Zeroizing::new(password), template, parameters, idempotency_key, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = kafka::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteSqlite { contract_version, correlation_id, attempt_id, endpoint, allowed_root, protected_db, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<SqliteEndpoint>(endpoint).ok().zip(serde_json::from_value::<SqliteTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = SqliteJob { endpoint, allowed_root: allowed_root.into(), protected_db: protected_db.into(), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = sqlite::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteMongo { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<MongoEndpoint>(endpoint).ok().zip(serde_json::from_value::<MongoTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = MongoJob { endpoint, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = mongo::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteKeyValue { contract_version, correlation_id, attempt_id, protocol, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<KeyValueEndpoint>(endpoint).ok().zip(serde_json::from_value::<KeyValueTemplate>(template).ok()).zip(match protocol.as_str() { "redis" => Some(Protocol::Redis), "memcached" => Some(Protocol::Memcached), _ => None });
                        let (outcome, row_count) = if let Some(((endpoint, template), protocol)) = parsed {
                            let job = KeyValueJob { protocol, endpoint, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = key_value::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteElasticsearch { contract_version, correlation_id, attempt_id, endpoint, password, template, parameters, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let finish_tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<ElasticsearchEndpoint>(endpoint).ok().zip(serde_json::from_value::<ElasticsearchTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, template)) = parsed {
                            let job = ElasticsearchJob { endpoint, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch };
                            let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<serde_json::Value>>(1);
                            let forward = tokio::spawn(async move {
                                let mut sequence = 0u32;
                                while let Some(rows) = batch_rx.recv().await {
                                    sequence += 1;
                                    if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence, rows }).await.is_err() { break; }
                                }
                            });
                            let result = elasticsearch::execute(job, cancel_rx, batch_tx).await;
                            let _ = forward.await;
                            match result { Ok(count) => (ReadOutcome::Completed, count as u64), Err(value) => (value, 0) }
                        } else { (ReadOutcome::Failed, 0) };
                        let _ = finish_tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::ExecuteHttp { contract_version, correlation_id, attempt_id, endpoint, bearer, template, parameters, idempotency_key, result_policy, deadline_epoch }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(WorkerEvent::ReadStarted { contract_version: CONTRACT_VERSION, correlation_id, attempt_id }).await;
                        let parsed = serde_json::from_value::<HttpEndpoint>(endpoint).ok().zip(serde_json::from_value::<HttpTemplate>(template).ok());
                        let (outcome, row) = if let Some((endpoint, mut template)) = parsed {
                            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
                            if deadline_epoch <= now {
                                (ReadOutcome::Failed, None)
                            } else {
                                template.timeout_ms = template.timeout_ms.min(((deadline_epoch - now) as u64) * 1000);
                                let job = HttpJob { endpoint, template, parameters, bearer: Zeroizing::new(bearer), idempotency_key, result_policy };
                                match http::execute(job, cancel_rx).await {
                                    Ok(result) => (ReadOutcome::Completed, Some(result.safe_row)),
                                    Err(HttpFailure::OutcomeUnknown) => (ReadOutcome::OutcomeUnknown, None),
                                    Err(HttpFailure::CancelledLocal) => (ReadOutcome::CancelledLocal, None),
                                    Err(HttpFailure::ConfirmedWithoutResult) => (ReadOutcome::ConfirmedWithoutResult, None),
                                    Err(HttpFailure::Rejected | HttpFailure::Failed) => (ReadOutcome::Failed, None),
                                }
                            }
                        } else { (ReadOutcome::Failed, None) };
                        let mut row_count = 0;
                        if let Some(row) = row {
                            if tx.send(WorkerEvent::ReadBatch { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, sequence: 1, rows: vec![row] }).await.is_ok() { row_count = 1; }
                        }
                        let _ = tx.send(WorkerEvent::ReadFinished { contract_version: CONTRACT_VERSION, correlation_id, attempt_id, outcome, row_count }).await;
                    });
                    None
                }
            }
            Ok(WorkerCommand::SimulateRead { contract_version, correlation_id, attempt_id, host, port, database, username, password, template, parameters, deadline_epoch, result_policy, ssl_mode }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    let job = ReadJob { host, port, database, username, password: Zeroizing::new(password), template, parameters, result_policy, deadline_epoch, ssl_mode };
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
            Ok(WorkerCommand::SimulateHttp { contract_version, correlation_id, attempt_id, endpoint, bearer, template, parameters, deadline_epoch, result_policy }) => {
                if contract_version != CONTRACT_VERSION || active.is_some() {
                    Some(WorkerEvent::Rejected { contract_version: CONTRACT_VERSION, correlation_id, code: ErrorCode::InvalidRequest })
                } else {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    active = Some((attempt_id, cancel_tx));
                    let tx = events_tx.clone();
                    tokio::spawn(async move {
                        let parsed = serde_json::from_value::<HttpEndpoint>(endpoint).ok().zip(serde_json::from_value::<HttpTemplate>(template).ok());
                        let (outcome, row_count) = if let Some((endpoint, mut template)) = parsed {
                            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
                            if deadline_epoch <= now { (ReadOutcome::Failed, 0) } else {
                                template.timeout_ms = template.timeout_ms.min(((deadline_epoch-now) as u64)*1000);
                                let job = HttpJob { endpoint, template, parameters, bearer: Zeroizing::new(bearer), idempotency_key: format!("simulation-{attempt_id}"), result_policy };
                                match http::execute(job, cancel_rx).await {
                                    Ok(_) => (ReadOutcome::Completed, 1),
                                    Err(HttpFailure::OutcomeUnknown) => (ReadOutcome::OutcomeUnknown, 0),
                                    Err(HttpFailure::CancelledLocal) => (ReadOutcome::CancelledLocal, 0),
                                    Err(HttpFailure::ConfirmedWithoutResult) => (ReadOutcome::ConfirmedWithoutResult, 0),
                                    Err(HttpFailure::Rejected | HttpFailure::Failed) => (ReadOutcome::Failed, 0),
                                }
                            }
                        } else { (ReadOutcome::Failed, 0) };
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

/// Splits rows into batches the gateway accepts; a row too large for one batch is replaced
/// by a note saying so.
fn command_batches(rows: Vec<serde_json::Value>) -> Vec<Vec<serde_json::Value>> {
    use heimdall_domain::inspector::{MAX_BATCH_BYTES, MAX_RESULT_BYTES};
    let mut batches = Vec::new();
    let mut batch = Vec::new();
    let mut size = 2usize;
    let mut total = 2usize;
    for row in rows {
        let mut bytes = serde_json::to_vec(&row)
            .map(|b| b.len())
            .unwrap_or(usize::MAX);
        let row = if bytes + 2 > MAX_BATCH_BYTES {
            let note = serde_json::json!({ "error": "Linha grande demais para o resultado; selecione menos colunas." });
            bytes = 80;
            note
        } else {
            row
        };
        // Room for each batch's brackets and the notice below.
        if total + bytes + 1 > MAX_RESULT_BYTES - 4096 {
            batches.push(std::mem::take(&mut batch));
            batch.push(
                serde_json::json!({ "error": "Resultado cortado em 16 MB; limite a consulta." }),
            );
            break;
        }
        if size + bytes + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
            batches.push(std::mem::take(&mut batch));
            size = 2;
        }
        size += bytes + 1;
        total += bytes + 1;
        batch.push(row);
    }
    if !batch.is_empty() {
        batches.push(batch);
    }
    batches
}

async fn write_event(stdout: &mut io::Stdout, event: &WorkerEvent) -> io::Result<()> {
    stdout
        .write_all(&serde_json::to_vec(event).map_err(io::Error::other)?)
        .await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await
}

#[derive(serde::Deserialize)]
struct PgTarget {
    host: String,
    port: u16,
    database: String,
    username: String,
    #[serde(default)]
    ssl_mode: Option<String>,
}

/// The key an SSH server presents, read before there is a connection to test.
async fn host_key(endpoint: serde_json::Value) -> Result<String, String> {
    #[derive(serde::Deserialize)]
    struct Server {
        host: String,
        port: u16,
    }
    let server: Server =
        serde_json::from_value(endpoint).map_err(|_| "Endereço inválido.".to_owned())?;
    tokio::task::spawn_blocking(move || {
        heimdall_connectors::ssh::host_key(&server.host, server.port)
    })
    .await
    .map_err(|error| error.to_string())?
}

/// Reaches the destination once with the given endpoint and secret. Connectors that report
/// their own failure return its text; the others only say that the destination did not answer.
async fn test_target(
    kind: &str,
    endpoint: serde_json::Value,
    secret: &Zeroizing<String>,
) -> Result<(), String> {
    fn parse<T: serde::de::DeserializeOwned>(
        endpoint: serde_json::Value,
        valid: fn(&T) -> bool,
    ) -> Result<T, String> {
        let endpoint: T = serde_json::from_value(endpoint)
            .map_err(|error| format!("Campos da conexão inválidos: {error}"))?;
        if valid(&endpoint) {
            Ok(endpoint)
        } else {
            Err("Campos da conexão inválidos.".into())
        }
    }
    fn answered(ok: bool) -> Result<(), String> {
        if ok {
            Ok(())
        } else {
            Err("O destino recusou a conexão ou não respondeu.".into())
        }
    }
    let owned = || Zeroizing::new(secret.to_string());
    match kind {
        "postgres" => {
            test_postgres(
                parse(endpoint, |e: &PgTarget| {
                    heimdall_connectors::valid_host(&e.host) && e.port != 0
                })?,
                secret,
            )
            .await
        }
        "sql_server" => {
            sql_server::test_connection(&parse(endpoint, SqlServerEndpoint::valid)?, secret).await
        }
        "mysql" | "mariadb" => {
            mysql::test_connection(&parse(endpoint, MySqlEndpoint::valid)?, secret).await
        }
        "oracle" => oracle::test_connection(parse(endpoint, OracleEndpoint::valid)?, owned()).await,
        "cassandra" => answered(
            cassandra::test_connection(parse(endpoint, CassandraEndpoint::valid)?, owned()).await,
        ),
        "dynamodb" => answered(
            dynamodb::test_connection(parse(endpoint, DynamoEndpoint::valid)?, owned()).await,
        ),
        "s3" | "minio" => {
            answered(s3::test_connection(parse(endpoint, S3Endpoint::valid)?, owned()).await)
        }
        "sftp" => {
            let (endpoint, secret) = (parse(endpoint, SftpEndpoint::valid)?, owned());
            tokio::task::spawn_blocking(move || sftp::test_connection(&endpoint, &secret))
                .await
                .map_err(|error| error.to_string())?
        }
        "ssh" => {
            let (endpoint, secret) = (parse(endpoint, SshEndpoint::valid)?, owned());
            tokio::task::spawn_blocking(move || ssh::test_connection(&endpoint, &secret))
                .await
                .map_err(|error| error.to_string())?
        }
        "sqs" => {
            answered(sqs::test_connection(parse(endpoint, SqsEndpoint::valid)?, owned()).await)
        }
        "rabbitmq" => answered(
            rabbitmq::test_connection(parse(endpoint, RabbitEndpoint::valid)?, owned()).await,
        ),
        "kafka" => {
            answered(kafka::test_connection(parse(endpoint, KafkaEndpoint::valid)?, owned()).await)
        }
        // MongoDB, Redis, Memcached, Elasticsearch, OpenSearch, HTTP, GraphQL, SOAP and gRPC.
        _ => heimdall_connectors::command::probe(kind, endpoint, owned())
            .await
            .unwrap_or_else(|| Err("Este tipo de conexão ainda não tem teste.".into())),
    }
}

/// Drivers echo what they were given; never send the secret back, and keep the text short.
fn redact(error: String, secret: &str) -> String {
    // ponytail: a 1–3 character secret would garble ordinary words and is worthless anyway.
    let error = if secret.chars().count() < 4 {
        error
    } else {
        error.replace(secret, "•••")
    };
    error.chars().take(600).collect()
}

async fn test_postgres(target: PgTarget, password: &str) -> Result<(), String> {
    let mut config = tokio_postgres::Config::new();
    config
        .host(&target.host)
        .port(target.port)
        .user(&target.username)
        .password(password)
        .connect_timeout(Duration::from_secs(5));
    // Empty: the server's default (the login's own database); commands may name another.
    if !target.database.is_empty() {
        config.dbname(&target.database);
    }
    let client = timeout(
        Duration::from_secs(8),
        heimdall_connectors::pg_connect(&mut config, target.ssl_mode.as_deref()),
    )
    .await
    .map_err(|_| {
        format!(
            "Tempo esgotado ao conectar em {}:{}.",
            target.host, target.port
        )
    })?
    .map_err(pg_error)?;
    timeout(Duration::from_secs(5), client.simple_query("SELECT 1"))
        .await
        .map_err(|_| "Tempo esgotado em SELECT 1.".to_string())?
        .map(|_| ())
        .map_err(pg_error)
}

/// tokio-postgres prints only "db error"; the server's message lives in the source.
fn pg_error(error: tokio_postgres::Error) -> String {
    match std::error::Error::source(&error) {
        Some(source) => format!("{error}: {source}"),
        None => error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn errors_never_echo_the_secret() {
        let said = super::redact(
            "Login failed: password 'Segredo123' rejected".into(),
            "Segredo123",
        );
        assert!(!said.contains("Segredo123"));
        assert_eq!(
            super::redact("Campos inválidos".into(), "x"),
            "Campos inválidos"
        );
        assert_eq!(super::redact("a".repeat(900), "zzzz").len(), 600);
    }
}

//! Separate worker process. It accepts only framed commands from the gateway.
use sentry_connectors::{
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
    Connector, PostgresConnector,
};
use sentry_domain::{ErrorCode, ReadOutcome, WorkerCommand, WorkerEvent, CONTRACT_VERSION};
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
            Ok(WorkerCommand::TestSqlServer { contract_version, correlation_id, endpoint, password }) => {
                let password = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<SqlServerEndpoint>(endpoint) {
                        if let Ok(mut client) = sql_server::connect(&endpoint, &password).await {
                            match client.simple_query("SELECT 1").await {
                                Ok(stream) => stream.into_row().await.is_ok_and(|row| row.is_some()),
                                Err(_) => false,
                            }
                        } else { false }
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestMySql { contract_version, correlation_id, endpoint, password }) => {
                let password = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<MySqlEndpoint>(endpoint) {
                        mysql::test_connection(&endpoint, &password).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestOracle { contract_version, correlation_id, endpoint, password }) => {
                let password = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<OracleEndpoint>(endpoint) {
                        oracle::test_connection(endpoint, password).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestCassandra { contract_version, correlation_id, endpoint, password }) => {
                let password = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<CassandraEndpoint>(endpoint) {
                        cassandra::test_connection(endpoint, password).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestDynamoDb { contract_version, correlation_id, endpoint, password }) => {
                let password = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<DynamoEndpoint>(endpoint) {
                        dynamodb::test_connection(endpoint, password).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestS3 { contract_version, correlation_id, endpoint, password }) => {
                let secret = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<S3Endpoint>(endpoint) {
                        s3::test_connection(endpoint, secret).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestSftp { contract_version, correlation_id, endpoint, password }) => {
                let private_key = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<SftpEndpoint>(endpoint) {
                        sftp::test_connection(endpoint, private_key).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestSqs { contract_version, correlation_id, endpoint, password }) => {
                let secret = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<SqsEndpoint>(endpoint) {
                        sqs::test_connection(endpoint, secret).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestRabbitMq { contract_version, correlation_id, endpoint, password }) => {
                let password = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<RabbitEndpoint>(endpoint) {
                        rabbitmq::test_connection(endpoint, password).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestKafka { contract_version, correlation_id, endpoint }) => {
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<KafkaEndpoint>(endpoint) {
                        kafka::test_connection(endpoint).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
            }
            Ok(WorkerCommand::TestGraphQl { contract_version, correlation_id, endpoint, password }) => {
                let bearer = Zeroizing::new(password);
                let ok = if contract_version == CONTRACT_VERSION {
                    if let Ok(endpoint) = serde_json::from_value::<GraphQlEndpoint>(endpoint) {
                        graphql::test_connection(endpoint, bearer).await
                    } else { false }
                } else { false };
                Some(WorkerEvent::ConnectionTested { contract_version: CONTRACT_VERSION, correlation_id, ok })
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
            Ok(WorkerCommand::ExecuteKafka { contract_version, correlation_id, attempt_id, endpoint, template, parameters, idempotency_key, result_policy, deadline_epoch }) => {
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
                            let job = KafkaJob { endpoint, template, parameters, idempotency_key, result_policy, deadline_epoch };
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

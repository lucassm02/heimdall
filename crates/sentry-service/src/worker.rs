use sentry_domain::{
    inspector::ResultPolicy, ReadOutcome, WorkerCommand, WorkerEvent, CONTRACT_VERSION,
};
use serde_json::Value;
use std::{io, path::Path};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::mpsc,
    time::{timeout, Duration},
};
use uuid::Uuid;
use zeroize::{Zeroize, Zeroizing};

use crate::store::PgEndpoint;
use crate::{
    execution::{JobTarget, ReservedJob},
    store::Store,
};
use sentry_connectors::cassandra::CassandraEndpoint;
use sentry_connectors::dynamodb::DynamoEndpoint;
use sentry_connectors::graphql::GraphQlEndpoint;
use sentry_connectors::http::HttpEndpoint;
use sentry_connectors::kafka::KafkaEndpoint;
use sentry_connectors::mysql::MySqlEndpoint;
use sentry_connectors::oracle::OracleEndpoint;
use sentry_connectors::rabbitmq::RabbitEndpoint;
use sentry_connectors::s3::S3Endpoint;
use sentry_connectors::sftp::SftpEndpoint;
use sentry_connectors::sql_server::SqlServerEndpoint;
use sentry_connectors::sqs::SqsEndpoint;
use std::sync::Arc;

pub struct WorkerProcess {
    child: Child,
    #[cfg(windows)]
    _job: crate::winsec::WorkerJob,
    _stdin: ChildStdin,
    _stdout: Option<BufReader<ChildStdout>>,
}

/// One isolated worker process owns one PostgreSQL connection at a time.
pub async fn run_read(binary: &Path, store: Arc<Store>, job: ReservedJob) -> io::Result<()> {
    // librdkafka reserves thread stacks and buffers in virtual address space even
    // when its resident set is small. Keep the larger ceiling specific to Kafka.
    let address_space_mib = if matches!(&job.target, JobTarget::Kafka { .. }) {
        1024
    } else {
        512
    };
    let mut worker = WorkerProcess::start_with_address_space(binary, address_space_mib).await?;
    let mut stdout = worker
        ._stdout
        .take()
        .ok_or_else(|| io::Error::other("worker stdout unavailable"))?;
    let (line_tx, mut line_rx) = mpsc::channel::<io::Result<String>>(2);
    tokio::spawn(async move {
        loop {
            let line = read_limited_line(&mut stdout).await;
            let done = line.as_ref().map_or(true, String::is_empty);
            if line_tx.send(line).await.is_err() || done {
                break;
            }
        }
    });
    let mut command = match &job.target {
        JobTarget::Postgres { endpoint, template } => WorkerCommand::ExecuteRead {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            host: endpoint.host.clone(),
            port: endpoint.port,
            database: endpoint.database.clone(),
            username: endpoint.username.clone(),
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Http { endpoint, template } => WorkerCommand::ExecuteHttp {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            bearer: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            idempotency_key: job.idempotency_key.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::SqlServer { endpoint, template } => WorkerCommand::ExecuteSqlServer {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::MySql { endpoint, template } => WorkerCommand::ExecuteMySql {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Oracle { endpoint, template } => WorkerCommand::ExecuteOracle {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Cassandra { endpoint, template } => WorkerCommand::ExecuteCassandra {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::DynamoDb { endpoint, template } => WorkerCommand::ExecuteDynamoDb {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::GraphQl { endpoint, template } => WorkerCommand::ExecuteGraphQl {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Soap { endpoint, template } => WorkerCommand::ExecuteSoap {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Grpc { endpoint, template } => WorkerCommand::ExecuteGrpc {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::S3 { endpoint, template } => WorkerCommand::ExecuteS3 {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Sftp { endpoint, template } => WorkerCommand::ExecuteSftp {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Sqs { endpoint, template } => WorkerCommand::ExecuteSqs {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            idempotency_key: job.idempotency_key.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::RabbitMq { endpoint, template } => WorkerCommand::ExecuteRabbitMq {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Kafka { endpoint, template } => WorkerCommand::ExecuteKafka {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            idempotency_key: job.idempotency_key.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Sqlite {
            endpoint,
            template,
            allowed_root,
            protected_db,
        } => WorkerCommand::ExecuteSqlite {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            allowed_root: allowed_root.to_string_lossy().into_owned(),
            protected_db: protected_db.to_string_lossy().into_owned(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Mongo { endpoint, template } => WorkerCommand::ExecuteMongo {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::KeyValue {
            protocol,
            endpoint,
            template,
        } => WorkerCommand::ExecuteKeyValue {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            protocol: if *protocol == sentry_connectors::key_value::Protocol::Redis {
                "redis"
            } else {
                "memcached"
            }
            .into(),
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
        JobTarget::Elasticsearch { endpoint, template } => WorkerCommand::ExecuteElasticsearch {
            contract_version: CONTRACT_VERSION,
            correlation_id: job.correlation_id,
            attempt_id: job.attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: job.password.to_string(),
            template: serde_json::to_value(template).map_err(io::Error::other)?,
            parameters: job.parameters.clone(),
            result_policy: job.result_policy.clone(),
            deadline_epoch: job.deadline_epoch,
        },
    };
    let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
    match &mut command {
        WorkerCommand::ExecuteRead { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteHttp { bearer, .. } => bearer.zeroize(),
        WorkerCommand::ExecuteSqlServer { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteMySql { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteOracle { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteCassandra { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteDynamoDb { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteGraphQl { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteSoap { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteGrpc { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteS3 { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteSftp { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteSqs { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteRabbitMq { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteMongo { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteKeyValue { password, .. } => password.zeroize(),
        WorkerCommand::ExecuteElasticsearch { password, .. } => password.zeroize(),
        _ => {}
    }
    if !store
        .mark_dispatched(&job.request_id, job.attempt_id)
        .map_err(io::Error::other)?
    {
        return Err(io::Error::other("attempt is suspended or no longer active"));
    }
    worker._stdin.write_all(&wire).await?;
    worker._stdin.write_all(b"\n").await?;
    worker._stdin.flush().await?;
    let target_started = std::time::Instant::now();
    let now_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let watchdog = tokio::time::sleep(Duration::from_secs(
        job.deadline_epoch.saturating_sub(now_epoch).max(0) as u64 + 2,
    ));
    tokio::pin!(watchdog);
    let mut interval = tokio::time::interval(Duration::from_millis(250));
    let mut ticks = 0_u32;
    let mut cancel_sent = false;
    loop {
        tokio::select! {
            _ = &mut watchdog => return Err(io::Error::other("worker exceeded the durable deadline")),
            read = line_rx.recv() => {
                let line = read.ok_or_else(|| io::Error::other("worker output closed"))??;
                if line.is_empty() { return Err(io::Error::other("worker closed before outcome")); }
                let event: WorkerEvent = serde_json::from_str(&line).map_err(io::Error::other)?;
                match event {
                    WorkerEvent::ReadStarted { contract_version, correlation_id, attempt_id }
                        if contract_version == CONTRACT_VERSION && correlation_id == job.correlation_id && attempt_id == job.attempt_id => {
                        // The durable dispatch marker was written before the command reached this worker.
                    }
                    WorkerEvent::ReadBatch { contract_version, correlation_id, attempt_id, sequence, rows }
                        if contract_version == CONTRACT_VERSION && correlation_id == job.correlation_id && attempt_id == job.attempt_id => {
                        if !store.append_safe_batch(&job.request_id, job.attempt_id, sequence, rows).map_err(io::Error::other)? {
                            return Err(io::Error::other("attempt batch rejected"));
                        }
                        if sequence == 1 {
                            crate::metrics::observe(crate::metrics::Metric::FirstSafeRow,target_started.elapsed());
                        }
                    }
                    WorkerEvent::ReadFinished { contract_version, correlation_id, attempt_id, outcome, row_count }
                        if contract_version == CONTRACT_VERSION && correlation_id == job.correlation_id && attempt_id == job.attempt_id => {
                        if !store.finish_attempt(&job.request_id,job.attempt_id,outcome,row_count).map_err(io::Error::other)? {
                            return Err(io::Error::other("attempt completion rejected"));
                        }
                        crate::metrics::observe(crate::metrics::Metric::Target,target_started.elapsed());
                        return Ok(());
                    }
                    _ => return Err(io::Error::other("worker event invalid")),
                }
            }
            _ = interval.tick() => {
                ticks += 1;
                if ticks.is_multiple_of(20) && !store.renew_lease(&job.request_id,job.attempt_id).map_err(io::Error::other)? {
                    return Err(io::Error::other("lease lost"));
                }
                if !cancel_sent && store.cancellation_pending(&job.request_id,job.attempt_id).map_err(io::Error::other)? {
                    let cancel = WorkerCommand::Cancel { contract_version: CONTRACT_VERSION, correlation_id: job.correlation_id, attempt_id: job.attempt_id };
                    worker._stdin.write_all(&serde_json::to_vec(&cancel).map_err(io::Error::other)?).await?;
                    worker._stdin.write_all(b"\n").await?;
                    worker._stdin.flush().await?;
                    cancel_sent = true;
                }
            }
        }
    }
}

impl WorkerProcess {
    pub async fn start(binary: &Path) -> io::Result<Self> {
        Self::start_with_address_space(binary, 512).await
    }

    async fn start_with_address_space(binary: &Path, address_space_mib: u64) -> io::Result<Self> {
        let mut command = Command::new(binary);
        command
            .kill_on_drop(true)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::inherit());
        #[cfg(unix)]
        unsafe {
            command.pre_exec(move || {
                let cpu = libc::rlimit {
                    rlim_cur: 30,
                    rlim_max: 31,
                };
                let memory = libc::rlimit {
                    rlim_cur: address_space_mib * 1024 * 1024,
                    rlim_max: address_space_mib * 1024 * 1024,
                };
                if libc::setrlimit(libc::RLIMIT_CPU, &cpu) != 0
                    || libc::setrlimit(libc::RLIMIT_AS, &memory) != 0
                {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command.spawn()?;
        // The worker only waits for its first command here, so it is confined before any work.
        #[cfg(windows)]
        let job = {
            let handle = child
                .raw_handle()
                .ok_or_else(|| io::Error::other("worker handle unavailable"))?;
            unsafe { crate::winsec::confine(handle as _, address_space_mib)? }
        };
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("worker stdin unavailable"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("worker stdout unavailable"))?;
        let mut stdout = BufReader::new(stdout);
        let correlation_id = Uuid::new_v4();
        let ping = serde_json::to_vec(&WorkerCommand::Ping {
            contract_version: CONTRACT_VERSION,
            correlation_id,
        })
        .map_err(io::Error::other)?;
        stdin.write_all(&ping).await?;
        stdin.write_all(b"\n").await?;
        stdin.flush().await?;
        let line = timeout(Duration::from_secs(5), read_limited_line(&mut stdout))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "worker handshake timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::Pong {
                contract_version,
                correlation_id: received,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => {}
            _ => return Err(io::Error::other("worker handshake failed")),
        }
        Ok(Self {
            child,
            #[cfg(windows)]
            _job: job,
            _stdin: stdin,
            _stdout: Some(stdout),
        })
    }

    pub fn is_alive(&mut self) -> io::Result<bool> {
        Ok(self.child.try_wait()?.is_none())
    }

    pub async fn test_connection(
        &mut self,
        endpoint: PgEndpoint,
        password: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestConnection {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            host: endpoint.host,
            port: endpoint.port,
            database: endpoint.database,
            username: endpoint.username,
            password: password.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestConnection { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "worker test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("worker test response invalid")),
        }
    }

    pub async fn test_sql_server(
        &mut self,
        endpoint: SqlServerEndpoint,
        password: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestSqlServer {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: password.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestSqlServer { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "SQL Server test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("SQL Server test response invalid")),
        }
    }

    pub async fn test_mysql(
        &mut self,
        endpoint: MySqlEndpoint,
        password: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestMySql {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: password.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestMySql { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "MySQL test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("MySQL test response invalid")),
        }
    }

    pub async fn test_oracle(
        &mut self,
        endpoint: OracleEndpoint,
        password: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestOracle {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: password.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestOracle { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Oracle test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("Oracle test response invalid")),
        }
    }

    pub async fn test_cassandra(
        &mut self,
        endpoint: CassandraEndpoint,
        password: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestCassandra {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: password.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestCassandra { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Cassandra test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("Cassandra test response invalid")),
        }
    }

    pub async fn test_dynamodb(
        &mut self,
        endpoint: DynamoEndpoint,
        password: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestDynamoDb {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: password.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestDynamoDb { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "DynamoDB test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("DynamoDB test response invalid")),
        }
    }

    pub async fn test_s3(
        &mut self,
        endpoint: S3Endpoint,
        secret: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestS3 {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: secret.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestS3 { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "S3 test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("S3 test response invalid")),
        }
    }

    pub async fn test_sftp(
        &mut self,
        endpoint: SftpEndpoint,
        private_key: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestSftp {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: private_key.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestSftp { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "SFTP test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("SFTP test response invalid")),
        }
    }

    pub async fn test_sqs(
        &mut self,
        endpoint: SqsEndpoint,
        secret: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestSqs {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: secret.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestSqs { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "SQS test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("SQS test response invalid")),
        }
    }

    pub async fn test_rabbitmq(
        &mut self,
        endpoint: RabbitEndpoint,
        password: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestRabbitMq {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: password.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestRabbitMq { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "RabbitMQ test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("RabbitMQ test response invalid")),
        }
    }

    pub async fn test_kafka(&mut self, endpoint: KafkaEndpoint) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let command = WorkerCommand::TestKafka {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
        };
        let wire = serde_json::to_vec(&command).map_err(io::Error::other)?;
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Kafka test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("Kafka test response invalid")),
        }
    }

    pub async fn test_graphql(
        &mut self,
        endpoint: GraphQlEndpoint,
        bearer: Zeroizing<String>,
    ) -> io::Result<bool> {
        let correlation_id = Uuid::new_v4();
        let mut command = WorkerCommand::TestGraphQl {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            password: bearer.to_string(),
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::TestGraphQl { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(15),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "GraphQL test timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::ConnectionTested {
                contract_version,
                correlation_id: received,
                ok,
            }) if contract_version == CONTRACT_VERSION && received == correlation_id => Ok(ok),
            _ => Err(io::Error::other("GraphQL test response invalid")),
        }
    }

    pub async fn simulate_read(
        &mut self,
        endpoint: PgEndpoint,
        password: Zeroizing<String>,
        template: Value,
        parameters: Value,
        result_policy: ResultPolicy,
        deadline_epoch: i64,
    ) -> io::Result<(ReadOutcome, u64)> {
        let correlation_id = Uuid::new_v4();
        let attempt_id = Uuid::new_v4();
        let mut command = WorkerCommand::SimulateRead {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            attempt_id,
            host: endpoint.host,
            port: endpoint.port,
            database: endpoint.database,
            username: endpoint.username,
            password: password.to_string(),
            template,
            parameters,
            result_policy,
            deadline_epoch,
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::SimulateRead { password, .. } = &mut command {
            password.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(20),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "simulation timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::SimulationFinished {
                contract_version,
                correlation_id: received,
                attempt_id: received_attempt,
                outcome,
                row_count,
            }) if contract_version == CONTRACT_VERSION
                && received == correlation_id
                && received_attempt == attempt_id =>
            {
                Ok((outcome, row_count))
            }
            _ => Err(io::Error::other("simulation response invalid")),
        }
    }

    pub async fn simulate_http(
        &mut self,
        endpoint: HttpEndpoint,
        bearer: Zeroizing<String>,
        template: Value,
        parameters: Value,
        result_policy: ResultPolicy,
        deadline_epoch: i64,
    ) -> io::Result<(ReadOutcome, u64)> {
        let correlation_id = Uuid::new_v4();
        let attempt_id = Uuid::new_v4();
        let mut command = WorkerCommand::SimulateHttp {
            contract_version: CONTRACT_VERSION,
            correlation_id,
            attempt_id,
            endpoint: serde_json::to_value(endpoint).map_err(io::Error::other)?,
            bearer: bearer.to_string(),
            template,
            parameters,
            result_policy,
            deadline_epoch,
        };
        let wire = Zeroizing::new(serde_json::to_vec(&command).map_err(io::Error::other)?);
        if let WorkerCommand::SimulateHttp { bearer, .. } = &mut command {
            bearer.zeroize();
        }
        self._stdin.write_all(&wire).await?;
        self._stdin.write_all(b"\n").await?;
        self._stdin.flush().await?;
        let line = timeout(
            Duration::from_secs(20),
            read_limited_line(
                self._stdout
                    .as_mut()
                    .ok_or_else(|| io::Error::other("worker stdout unavailable"))?,
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "simulation timed out"))??;
        match serde_json::from_str::<WorkerEvent>(&line) {
            Ok(WorkerEvent::SimulationFinished {
                contract_version,
                correlation_id: received,
                attempt_id: received_attempt,
                outcome,
                row_count,
            }) if contract_version == CONTRACT_VERSION
                && received == correlation_id
                && received_attempt == attempt_id =>
            {
                Ok((outcome, row_count))
            }
            _ => Err(io::Error::other("simulation response invalid")),
        }
    }
}

async fn read_limited_line(reader: &mut (impl AsyncBufRead + Unpin)) -> io::Result<String> {
    const MAX_WIRE_LINE: usize = 128 * 1024;
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            break;
        }
        let take = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |index| index + 1);
        if line.len() + take > MAX_WIRE_LINE {
            return Err(io::Error::other("worker frame too large"));
        }
        let done = available[take - 1] == b'\n';
        line.extend_from_slice(&available[..take]);
        reader.consume(take);
        if done {
            break;
        }
    }
    String::from_utf8(line).map_err(io::Error::other)
}

use sentry_domain::{WorkerCommand, WorkerEvent, CONTRACT_VERSION};
use std::{io, path::Path};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{timeout, Duration},
};
use uuid::Uuid;
use zeroize::{Zeroize, Zeroizing};

use crate::store::PgEndpoint;

pub struct WorkerProcess {
    child: Child,
    _stdin: ChildStdin,
    _stdout: BufReader<ChildStdout>,
}

impl WorkerProcess {
    pub async fn start(binary: &Path) -> io::Result<Self> {
        let mut child = Command::new(binary)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::inherit())
            .spawn()?;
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
        let mut line = String::new();
        timeout(Duration::from_secs(5), stdout.read_line(&mut line))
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
            _stdin: stdin,
            _stdout: stdout,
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
        let mut line = String::new();
        timeout(Duration::from_secs(15), self._stdout.read_line(&mut line))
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
}

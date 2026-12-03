use sentry_domain::{WorkerCommand, WorkerEvent, CONTRACT_VERSION};
use std::{io, path::Path};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{timeout, Duration},
};
use uuid::Uuid;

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
}

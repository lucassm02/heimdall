//! Pinned-host-key SFTP reads for one approved path below a remote root.
use heimdall_domain::inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES};
use heimdall_domain::ReadOutcome;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use ssh2::{HashType, Session, Sftp};
use std::{
    io::Read,
    net::{SocketAddr, TcpStream, ToSocketAddrs},
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{mpsc, watch},
    time::{timeout_at, Instant},
};
use zeroize::Zeroizing;

const MAX_OBJECT_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SftpEndpoint {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub root: String,
    pub host_key_sha256: String,
    /// `password` or `key` (an unencrypted private key in PEM or OpenSSH format);
    /// absent means `key`, as connections made before the option.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
}

impl SftpEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && !self.username.is_empty()
            && self.username.len() <= 64
            && self
                .username
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            && self.root.starts_with('/')
            && self.root.len() <= 1024
            && self.root != "/"
            && safe_segments(&self.root[1..])
            && self.host_key_sha256.len() == 64
            && self
                .host_key_sha256
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            && matches!(self.auth.as_deref(), None | Some("password" | "key"))
    }

    /// The first address the host resolves to. The pinned host key still has to match.
    fn address(&self) -> Option<SocketAddr> {
        (self.host.as_str(), self.port)
            .to_socket_addrs()
            .ok()?
            .next()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SftpTemplate {
    pub path: String,
    pub max_object_bytes: u32,
    pub timeout_ms: u64,
}

impl SftpTemplate {
    pub fn valid(&self) -> bool {
        self.path.len() <= 1024
            && safe_segments(&self.path)
            && (1..=MAX_OBJECT_BYTES as u32).contains(&self.max_object_bytes)
            && (100..=30_000).contains(&self.timeout_ms)
    }

    pub fn accepts(&self, parameters: &Value) -> bool {
        parameters
            .as_object()
            .is_some_and(serde_json::Map::is_empty)
    }

    pub fn field_names(&self) -> Vec<String> {
        vec!["content".into(), "path".into(), "size_bytes".into()]
    }
}

fn safe_segments(value: &str) -> bool {
    !value.is_empty()
        && !value
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        && !value.bytes().any(|c| c < 0x20 || c == 0x7f || c == b'\\')
}

pub(crate) fn connect(
    endpoint: &SftpEndpoint,
    private_key: &str,
    timeout_ms: u64,
) -> Result<(Session, Sftp), ReadOutcome> {
    if !endpoint.valid() || private_key.is_empty() || private_key.len() > 4096 {
        return Err(ReadOutcome::Failed);
    }
    let address = endpoint.address().ok_or(ReadOutcome::Failed)?;
    let duration = Duration::from_millis(timeout_ms.min(5000));
    let tcp = TcpStream::connect_timeout(&address, duration).map_err(|_| ReadOutcome::Failed)?;
    tcp.set_read_timeout(Some(Duration::from_millis(timeout_ms)))
        .map_err(|_| ReadOutcome::Failed)?;
    tcp.set_write_timeout(Some(Duration::from_millis(timeout_ms)))
        .map_err(|_| ReadOutcome::Failed)?;
    let mut session = Session::new().map_err(|_| ReadOutcome::Failed)?;
    session.set_tcp_stream(tcp);
    session.set_timeout(timeout_ms as u32);
    session.handshake().map_err(|_| ReadOutcome::Failed)?;
    let hash = session
        .host_key_hash(HashType::Sha256)
        .ok_or(ReadOutcome::Failed)?;
    let actual = hash
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    if actual != endpoint.host_key_sha256 {
        return Err(ReadOutcome::Failed);
    }
    let signed_in = if endpoint.auth.as_deref() == Some("password") {
        session.userauth_password(&endpoint.username, private_key)
    } else {
        session.userauth_pubkey_memory(&endpoint.username, None, private_key, None)
    };
    signed_in.map_err(|_| ReadOutcome::Failed)?;
    if !session.authenticated() {
        return Err(ReadOutcome::Failed);
    }
    let sftp = session.sftp().map_err(|_| ReadOutcome::Failed)?;
    Ok((session, sftp))
}

fn read_object(
    endpoint: SftpEndpoint,
    private_key: Zeroizing<String>,
    template: SftpTemplate,
    cancel: watch::Receiver<bool>,
) -> Result<Vec<u8>, ReadOutcome> {
    let deadline = std::time::Instant::now() + Duration::from_millis(template.timeout_ms);
    let (_session, sftp) = connect(&endpoint, &private_key, template.timeout_ms)?;
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    if std::time::Instant::now() >= deadline {
        return Err(ReadOutcome::Failed);
    }
    let root = sftp
        .realpath(Path::new(&endpoint.root))
        .map_err(|_| ReadOutcome::Failed)?;
    let full = Path::new(&endpoint.root).join(&template.path);
    let resolved = sftp.realpath(&full).map_err(|_| ReadOutcome::Failed)?;
    if !resolved.starts_with(&root) || resolved == root {
        return Err(ReadOutcome::Failed);
    }
    let mut file = sftp.open(&resolved).map_err(|_| ReadOutcome::Failed)?;
    let limit = template.max_object_bytes as usize;
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        if *cancel.borrow() {
            return Err(ReadOutcome::CancelledLocal);
        }
        if std::time::Instant::now() >= deadline {
            return Err(ReadOutcome::Failed);
        }
        let count = file.read(&mut chunk).map_err(|_| ReadOutcome::Failed)?;
        if count == 0 {
            break;
        }
        if bytes.len().saturating_add(count) > limit {
            return Err(ReadOutcome::Failed);
        }
        bytes.extend_from_slice(&chunk[..count]);
    }
    Ok(bytes)
}

pub async fn test_connection(endpoint: SftpEndpoint, private_key: Zeroizing<String>) -> bool {
    tokio::task::spawn_blocking(move || {
        let Ok((_session, sftp)) = connect(&endpoint, &private_key, 5000) else {
            return false;
        };
        sftp.realpath(Path::new(&endpoint.root)).is_ok()
    })
    .await
    .is_ok_and(|ok| ok)
}

pub struct SftpJob {
    pub endpoint: SftpEndpoint,
    pub private_key: Zeroizing<String>,
    pub template: SftpTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

pub async fn execute(
    job: SftpJob,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.endpoint.valid()
        || !job.template.valid()
        || !job.template.accepts(&job.parameters)
        || !job.result_policy.valid()
    {
        return Err(ReadOutcome::Failed);
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if now >= job.deadline_epoch {
        return Err(ReadOutcome::Failed);
    }
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let cutoff = Instant::now()
        + Duration::from_millis(job.template.timeout_ms)
            .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let path = job.template.path.clone();
    let template = job.template.clone();
    let read_cancel = cancel.clone();
    let read = tokio::task::spawn_blocking(move || {
        read_object(job.endpoint, job.private_key, template, read_cancel)
    });
    let bytes = tokio::select! {
        result = timeout_at(cutoff, read) => result.map_err(|_| ReadOutcome::Failed)?.map_err(|_| ReadOutcome::Failed)??,
        _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
    };
    let content = std::str::from_utf8(&bytes).map_err(|_| ReadOutcome::Failed)?;
    if content.len() > MAX_CELL_BYTES {
        return Err(ReadOutcome::Failed);
    }
    let row = json!({"content":content,"path":path,"size_bytes":bytes.len()});
    let safe = job
        .result_policy
        .inspect(&row, &job.template.field_names(), &Default::default())
        .map_err(|_| ReadOutcome::Failed)?;
    if serde_json::to_vec(&safe)
        .map_err(|_| ReadOutcome::Failed)?
        .len()
        + 2
        > MAX_BATCH_BYTES
    {
        return Err(ReadOutcome::Failed);
    }
    timeout_at(cutoff, batches.send(vec![safe]))
        .await
        .map_err(|_| ReadOutcome::Failed)?
        .map_err(|_| ReadOutcome::Failed)?;
    Ok(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use heimdall_domain::inspector::{FieldAction, FieldRule};

    fn fixture() -> (SftpEndpoint, Zeroizing<String>) {
        let endpoint = SftpEndpoint {
            auth: None,
            host: "127.0.0.1".into(),
            port: std::env::var("HEIMDALL_TEST_SFTP_PORT")
                .unwrap()
                .parse()
                .unwrap(),
            username: std::env::var("HEIMDALL_TEST_SFTP_USERNAME").unwrap(),
            root: std::env::var("HEIMDALL_TEST_SFTP_ROOT").unwrap(),
            host_key_sha256: std::env::var("HEIMDALL_TEST_SFTP_HOST_KEY_SHA256").unwrap(),
        };
        let key =
            std::fs::read_to_string(std::env::var("HEIMDALL_TEST_SFTP_PRIVATE_KEY_FILE").unwrap())
                .unwrap();
        (endpoint, Zeroizing::new(key))
    }

    fn deadline() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + 15
    }

    #[test]
    fn fixed_relative_path_and_host_pin_are_required() {
        let endpoint = SftpEndpoint {
            auth: None,
            host: "127.0.0.1".into(),
            port: 19022,
            username: "heimdalltest".into(),
            root: "/srv/heimdall".into(),
            host_key_sha256: "a".repeat(64),
        };
        assert!(endpoint.valid());
        let mut template = SftpTemplate {
            path: "reports/one.txt".into(),
            max_object_bytes: 64,
            timeout_ms: 5000,
        };
        assert!(template.valid());
        assert!(template.accepts(&json!({})));
        assert!(!template.accepts(&json!({"path":"secret"})));
        template.path = "reports/../secret".into();
        assert!(!template.valid());
        template.path = "reports/one.txt".into();
        template.max_object_bytes = MAX_OBJECT_BYTES as u32 + 1;
        assert!(!template.valid());
    }

    #[tokio::test]
    #[ignore = "requires the local sshd SFTP fixture and HEIMDALL_TEST_SFTP_* variables"]
    async fn real_sftp_pins_host_inspects_and_rejects_escapes() {
        let (endpoint, key) = fixture();
        assert!(test_connection(endpoint.clone(), key.clone()).await);
        let mut wrong_host = endpoint.clone();
        wrong_host.host_key_sha256 = "0".repeat(64);
        assert!(!test_connection(wrong_host, key.clone()).await);
        assert!(!test_connection(endpoint.clone(), Zeroizing::new("bad-key".into())).await);
        let policy = ResultPolicy {
            fields: vec![
                FieldRule {
                    path: vec!["content".into()],
                    action: FieldAction::Mask,
                },
                FieldRule {
                    path: vec!["path".into()],
                    action: FieldAction::Allow,
                },
                FieldRule {
                    path: vec!["size_bytes".into()],
                    action: FieldAction::Allow,
                },
            ],
        };
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let (batch_tx, mut batch_rx) = mpsc::channel(1);
        assert_eq!(
            execute(
                SftpJob {
                    endpoint: endpoint.clone(),
                    private_key: key.clone(),
                    template: SftpTemplate {
                        path: "reports/one.txt".into(),
                        max_object_bytes: 64,
                        timeout_ms: 5000,
                    },
                    parameters: json!({}),
                    result_policy: policy,
                    deadline_epoch: deadline(),
                },
                cancel_rx,
                batch_tx,
            )
            .await,
            Ok(1)
        );
        let row = batch_rx.recv().await.unwrap().remove(0);
        assert_ne!(row["content"], "private fixture");
        assert_eq!(row["size_bytes"], 15);
        for (path, max_object_bytes) in [("reports/one.txt", 4), ("reports/escape.txt", 64)] {
            let (_cancel_tx, cancel_rx) = watch::channel(false);
            let (batch_tx, _batch_rx) = mpsc::channel(1);
            assert_eq!(
                execute(
                    SftpJob {
                        endpoint: endpoint.clone(),
                        private_key: key.clone(),
                        template: SftpTemplate {
                            path: path.into(),
                            max_object_bytes,
                            timeout_ms: 5000,
                        },
                        parameters: json!({}),
                        result_policy: ResultPolicy::default(),
                        deadline_epoch: deadline(),
                    },
                    cancel_rx,
                    batch_tx,
                )
                .await,
                Err(ReadOutcome::Failed)
            );
        }
        let (cancel_tx, cancel_rx) = watch::channel(true);
        let _ = cancel_tx;
        let (batch_tx, _batch_rx) = mpsc::channel(1);
        assert_eq!(
            execute(
                SftpJob {
                    endpoint,
                    private_key: key,
                    template: SftpTemplate {
                        path: "reports/one.txt".into(),
                        max_object_bytes: 64,
                        timeout_ms: 5000,
                    },
                    parameters: json!({}),
                    result_policy: ResultPolicy::default(),
                    deadline_epoch: deadline(),
                },
                cancel_rx,
                batch_tx,
            )
            .await,
            Err(ReadOutcome::CancelledLocal)
        );
    }
}

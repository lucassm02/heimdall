//! Small, bounded read subset of Redis RESP and Memcached text protocol.
use heimdall_domain::{
    inspector::{ResultPolicy, MAX_BATCH_BYTES, MAX_CELL_BYTES, MAX_RESULT_BYTES},
    ReadOutcome,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    collections::BTreeSet,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    sync::{mpsc, watch},
    time::timeout,
};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    Redis,
    Memcached,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyValueEndpoint {
    pub host: String,
    pub port: u16,
    /// Redis only: the ACL user (Redis 6+); absent means the `default` user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Redis only: the logical database (`SELECT n`); absent means 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<u16>,
    /// TLS mode (`require` or `verify`); absent means plain text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<String>,
}

impl KeyValueEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && self.username.as_deref().is_none_or(|user| {
                !user.is_empty() && user.len() <= 128 && !user.chars().any(char::is_whitespace)
            })
            && self.database.is_none_or(|db| db <= 1024)
            && crate::valid_tls(&self.tls)
    }

    /// `AUTH [user] password` then `SELECT n`, as RESP commands, for whatever is set.
    pub(crate) fn redis_login(&self, password: &str) -> Vec<Vec<String>> {
        let mut commands = Vec::new();
        if !password.is_empty() {
            let mut auth = vec!["AUTH".to_owned()];
            auth.extend(self.username.clone());
            auth.push(password.to_owned());
            commands.push(auth);
        }
        if let Some(database) = self.database.filter(|db| *db != 0) {
            commands.push(vec!["SELECT".into(), database.to_string()]);
        }
        commands
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyValueTemplate {
    pub command: String,
    pub key_prefix: String,
    pub max_keys: u8,
    pub max_value_bytes: usize,
    pub timeout_ms: u64,
}

fn key_part(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 100
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':' | b'.'))
}

impl KeyValueTemplate {
    pub fn valid(&self, protocol: Protocol) -> bool {
        matches!(self.command.as_str(), "get" | "mget")
            && (protocol == Protocol::Redis || self.command == "get")
            && key_part(&self.key_prefix)
            && self.key_prefix.len() <= 100
            && (1..=16).contains(&self.max_keys)
            && (1..=MAX_CELL_BYTES.min(16_384)).contains(&self.max_value_bytes)
            && (100..=10_000).contains(&self.timeout_ms)
    }

    pub fn keys(&self, input: &Value, protocol: Protocol) -> Option<Vec<String>> {
        if !self.valid(protocol) {
            return None;
        }
        let object = input.as_object()?;
        if object.len() != 1 {
            return None;
        }
        let raw = object.get("keys")?.as_array()?;
        if raw.is_empty()
            || raw.len() > self.max_keys as usize
            || (self.command == "get" && protocol == Protocol::Redis && raw.len() != 1)
        {
            return None;
        }
        let mut keys = Vec::new();
        for item in raw {
            let suffix = item.as_str()?;
            if !key_part(suffix) {
                return None;
            }
            let key = format!("{}{}", self.key_prefix, suffix);
            if key.len() > 250 {
                return None;
            }
            keys.push(key);
        }
        if keys.iter().collect::<BTreeSet<_>>().len() != keys.len() {
            return None;
        }
        Some(keys)
    }
}

pub struct KeyValueJob {
    pub protocol: Protocol,
    pub endpoint: KeyValueEndpoint,
    pub password: Zeroizing<String>,
    pub template: KeyValueTemplate,
    pub parameters: Value,
    pub result_policy: ResultPolicy,
    pub deadline_epoch: i64,
}

fn resp_command(parts: &[&str]) -> Vec<u8> {
    let mut result = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        result.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        result.extend_from_slice(part.as_bytes());
        result.extend_from_slice(b"\r\n");
    }
    result
}

async fn line(reader: &mut BufReader<crate::Stream>, cap: usize) -> Result<String, ReadOutcome> {
    let mut bytes = Vec::new();
    loop {
        if bytes.len() >= cap {
            return Err(ReadOutcome::Failed);
        }
        let byte = reader.read_u8().await.map_err(|_| ReadOutcome::Failed)?;
        bytes.push(byte);
        if byte == b'\n' {
            break;
        }
    }
    if !bytes.ends_with(b"\r\n") {
        return Err(ReadOutcome::Failed);
    }
    bytes.truncate(bytes.len() - 2);
    String::from_utf8(bytes).map_err(|_| ReadOutcome::Failed)
}

async fn bulk(
    reader: &mut BufReader<crate::Stream>,
    max: usize,
) -> Result<Option<String>, ReadOutcome> {
    let header = line(reader, 32).await?;
    let size: i64 = header
        .strip_prefix('$')
        .ok_or(ReadOutcome::Failed)?
        .parse()
        .map_err(|_| ReadOutcome::Failed)?;
    if size == -1 {
        return Ok(None);
    }
    if size < 0 || size as usize > max {
        return Err(ReadOutcome::Failed);
    }
    let mut bytes = vec![0; size as usize + 2];
    reader
        .read_exact(&mut bytes)
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    if !bytes.ends_with(b"\r\n") {
        return Err(ReadOutcome::Failed);
    }
    bytes.truncate(size as usize);
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| ReadOutcome::Failed)
}

async fn redis_read(
    endpoint: &KeyValueEndpoint,
    reader: &mut BufReader<crate::Stream>,
    keys: &[String],
    template: &KeyValueTemplate,
    password: &str,
) -> Result<Vec<Option<String>>, ReadOutcome> {
    if password.is_empty() || password.len() > 4096 {
        return Err(ReadOutcome::Failed);
    }
    for command in endpoint.redis_login(password) {
        let parts: Vec<&str> = command.iter().map(String::as_str).collect();
        reader
            .get_mut()
            .write_all(&resp_command(&parts))
            .await
            .map_err(|_| ReadOutcome::Failed)?;
        if line(reader, 64).await? != "+OK" {
            return Err(ReadOutcome::Failed);
        }
    }
    let mut parts = vec![if template.command == "get" {
        "GET"
    } else {
        "MGET"
    }];
    parts.extend(keys.iter().map(String::as_str));
    reader
        .get_mut()
        .write_all(&resp_command(&parts))
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    if template.command == "get" {
        return Ok(vec![bulk(reader, template.max_value_bytes).await?]);
    }
    let header = line(reader, 32).await?;
    let count: usize = header
        .strip_prefix('*')
        .ok_or(ReadOutcome::Failed)?
        .parse()
        .map_err(|_| ReadOutcome::Failed)?;
    if count != keys.len() {
        return Err(ReadOutcome::Failed);
    }
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        values.push(bulk(reader, template.max_value_bytes).await?);
    }
    Ok(values)
}

async fn memcached_read(
    reader: &mut BufReader<crate::Stream>,
    keys: &[String],
    max: usize,
) -> Result<Vec<Option<String>>, ReadOutcome> {
    let mut command = format!("get {}", keys.join(" "));
    command.push_str("\r\n");
    reader
        .get_mut()
        .write_all(command.as_bytes())
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    let mut values = vec![None; keys.len()];
    loop {
        let header = line(reader, 512).await?;
        if header == "END" {
            return Ok(values);
        }
        let pieces: Vec<&str> = header.split(' ').collect();
        if pieces.len() != 4 || pieces[0] != "VALUE" || pieces[2] != "0" {
            return Err(ReadOutcome::Failed);
        }
        let position = keys
            .iter()
            .position(|key| key == pieces[1])
            .ok_or(ReadOutcome::Failed)?;
        if values[position].is_some() {
            return Err(ReadOutcome::Failed);
        }
        let size: usize = pieces[3].parse().map_err(|_| ReadOutcome::Failed)?;
        if size > max {
            return Err(ReadOutcome::Failed);
        }
        let mut bytes = vec![0; size + 2];
        reader
            .read_exact(&mut bytes)
            .await
            .map_err(|_| ReadOutcome::Failed)?;
        if !bytes.ends_with(b"\r\n") {
            return Err(ReadOutcome::Failed);
        }
        bytes.truncate(size);
        values[position] = Some(String::from_utf8(bytes).map_err(|_| ReadOutcome::Failed)?);
    }
}

async fn read(job: &KeyValueJob, keys: &[String]) -> Result<Vec<Value>, ReadOutcome> {
    let endpoint = &job.endpoint;
    let stream = crate::open(&endpoint.host, endpoint.port, endpoint.tls.as_deref(), &[])
        .await
        .map_err(|_| ReadOutcome::Failed)?;
    let mut reader = BufReader::new(stream);
    let values = match job.protocol {
        Protocol::Redis => {
            redis_read(
                &job.endpoint,
                &mut reader,
                keys,
                &job.template,
                &job.password,
            )
            .await?
        }
        Protocol::Memcached => {
            memcached_read(&mut reader, keys, job.template.max_value_bytes).await?
        }
    };
    if values.len() != keys.len() {
        return Err(ReadOutcome::Failed);
    }
    let mut safe = Vec::new();
    for (key, value) in keys.iter().zip(values) {
        let mut row = Map::new();
        row.insert("key".into(), Value::String(key.clone()));
        row.insert(
            "value".into(),
            value.map(Value::String).unwrap_or(Value::Null),
        );
        safe.push(
            job.result_policy
                .inspect(
                    &Value::Object(row),
                    &["key".into(), "value".into()],
                    &Default::default(),
                )
                .map_err(|_| ReadOutcome::Failed)?,
        );
    }
    Ok(safe)
}

pub async fn execute(
    job: KeyValueJob,
    mut cancel: watch::Receiver<bool>,
    batches: mpsc::Sender<Vec<Value>>,
) -> Result<usize, ReadOutcome> {
    if !job.endpoint.valid() || !job.result_policy.valid() {
        return Err(ReadOutcome::Failed);
    }
    let keys = job
        .template
        .keys(&job.parameters, job.protocol)
        .ok_or(ReadOutcome::Failed)?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ReadOutcome::Failed)?
        .as_secs() as i64;
    if job.deadline_epoch <= now {
        return Err(ReadOutcome::Failed);
    }
    let duration = Duration::from_millis(job.template.timeout_ms)
        .min(Duration::from_secs((job.deadline_epoch - now) as u64));
    let safe = tokio::select! {
        biased;
        _ = cancel.changed() => return Err(ReadOutcome::CancelledLocal),
        result = timeout(duration, read(&job, &keys)) => result.map_err(|_| ReadOutcome::Failed)??,
    };
    if *cancel.borrow() {
        return Err(ReadOutcome::CancelledLocal);
    }
    let mut batch = Vec::new();
    let mut batch_bytes = 2usize;
    let mut total_bytes = 2usize;
    let count = safe.len();
    for row in safe {
        let row_bytes = serde_json::to_vec(&row)
            .map_err(|_| ReadOutcome::Failed)?
            .len();
        if row_bytes + 2 > MAX_BATCH_BYTES || total_bytes + row_bytes + 1 > MAX_RESULT_BYTES {
            return Err(ReadOutcome::Failed);
        }
        if batch_bytes + row_bytes + 1 > MAX_BATCH_BYTES && !batch.is_empty() {
            batches
                .send(std::mem::take(&mut batch))
                .await
                .map_err(|_| ReadOutcome::Failed)?;
            batch_bytes = 2;
        }
        batch_bytes += row_bytes + 1;
        total_bytes += row_bytes + 1;
        batch.push(row);
    }
    if !batch.is_empty() {
        batches.send(batch).await.map_err(|_| ReadOutcome::Failed)?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_undeclared_commands_keys_and_volume() {
        let mut template = KeyValueTemplate {
            command: "mget".into(),
            key_prefix: "orders:".into(),
            max_keys: 2,
            max_value_bytes: 1024,
            timeout_ms: 1000,
        };
        assert_eq!(
            template.keys(&serde_json::json!({"keys":["7","8"]}), Protocol::Redis),
            Some(vec!["orders:7".into(), "orders:8".into()])
        );
        assert!(template
            .keys(&serde_json::json!({"keys":["7","8","9"]}), Protocol::Redis)
            .is_none());
        assert!(template
            .keys(&serde_json::json!({"keys":["7 bad"]}), Protocol::Redis)
            .is_none());
        assert!(!template.valid(Protocol::Memcached));
        template.command = "get".into();
        assert!(template.valid(Protocol::Memcached));
        template.max_value_bytes = MAX_CELL_BYTES + 1;
        assert!(!template.valid(Protocol::Memcached));
        template.command = "eval".into();
        assert!(!template.valid(Protocol::Redis));
    }

    #[tokio::test]
    async fn slow_endpoint_times_out_without_delivering_a_row() {
        for protocol in [Protocol::Redis, Protocol::Memcached] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (_socket, _) = listener.accept().await.unwrap();
                tokio::time::sleep(Duration::from_millis(300)).await;
            });
            let job = KeyValueJob {
                protocol,
                endpoint: KeyValueEndpoint {
                    username: None,
                    tls: None,
                    database: None,
                    host: "127.0.0.1".into(),
                    port,
                },
                password: Zeroizing::new("test".into()),
                template: KeyValueTemplate {
                    command: "get".into(),
                    key_prefix: "orders:".into(),
                    max_keys: 1,
                    max_value_bytes: 100,
                    timeout_ms: 100,
                },
                parameters: serde_json::json!({"keys":["7"]}),
                result_policy: ResultPolicy::default(),
                deadline_epoch: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64
                    + 5,
            };
            let (_cancel_tx, cancel) = watch::channel(false);
            let (batches, mut receiver) = mpsc::channel(1);
            assert_eq!(
                execute(job, cancel, batches).await,
                Err(ReadOutcome::Failed)
            );
            assert!(receiver.recv().await.is_none());
            server.abort();
        }
    }

    #[tokio::test]
    #[ignore = "requires Redis and Memcached with HEIMDALL_TEST_REDIS_PORT and HEIMDALL_TEST_MEMCACHED_PORT"]
    async fn real_key_value_services_enforce_limits_and_local_cancel() {
        let redis_port: u16 = std::env::var("HEIMDALL_TEST_REDIS_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let memcached_port: u16 = std::env::var("HEIMDALL_TEST_MEMCACHED_PORT")
            .unwrap()
            .parse()
            .unwrap();
        for (protocol, port, password, command) in [
            (Protocol::Redis, redis_port, "HeimdallRedis2026", "mget"),
            (Protocol::Memcached, memcached_port, "", "get"),
        ] {
            let template = KeyValueTemplate {
                command: command.into(),
                key_prefix: "orders:".into(),
                max_keys: 2,
                max_value_bytes: 1024,
                timeout_ms: 1000,
            };
            let make_job = |template: KeyValueTemplate, keys: Value, password: &str| KeyValueJob {
                protocol,
                endpoint: KeyValueEndpoint {
                    username: None,
                    tls: None,
                    database: None,
                    host: "127.0.0.1".into(),
                    port,
                },
                password: Zeroizing::new(password.into()),
                template,
                parameters: keys,
                result_policy: ResultPolicy::default(),
                deadline_epoch: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64
                    + 5,
            };
            let (_cancel_tx, cancel) = watch::channel(false);
            let (sender, mut receiver) = mpsc::channel(1);
            assert_eq!(
                execute(
                    make_job(
                        template.clone(),
                        serde_json::json!({"keys":["7","8"]}),
                        password
                    ),
                    cancel,
                    sender
                )
                .await,
                Ok(2)
            );
            assert_eq!(
                receiver.recv().await.unwrap(),
                vec![
                    serde_json::json!({"key":"orders:7","value":"open"}),
                    serde_json::json!({"key":"orders:8","value":"paid"})
                ]
            );
            let (_cancel_tx, cancel) = watch::channel(false);
            let (sender, _receiver) = mpsc::channel(1);
            assert_eq!(
                execute(
                    make_job(
                        template.clone(),
                        serde_json::json!({"keys":["wide"]}),
                        password
                    ),
                    cancel,
                    sender
                )
                .await,
                Err(ReadOutcome::Failed)
            );
            let (cancel_tx, cancel) = watch::channel(false);
            cancel_tx.send(true).unwrap();
            let (sender, _receiver) = mpsc::channel(1);
            assert_eq!(
                execute(
                    make_job(
                        template.clone(),
                        serde_json::json!({"keys":["7"]}),
                        password
                    ),
                    cancel,
                    sender
                )
                .await,
                Err(ReadOutcome::CancelledLocal)
            );
            let (_cancel_tx, cancel) = watch::channel(false);
            let (sender, _receiver) = mpsc::channel(1);
            let mut closed = make_job(
                template.clone(),
                serde_json::json!({"keys":["7"]}),
                password,
            );
            closed.endpoint.port = 1;
            assert_eq!(
                execute(closed, cancel, sender).await,
                Err(ReadOutcome::Failed)
            );
            if protocol == Protocol::Redis {
                let (_cancel_tx, cancel) = watch::channel(false);
                let (sender, _receiver) = mpsc::channel(1);
                assert_eq!(
                    execute(
                        make_job(template, serde_json::json!({"keys":["7"]}), "wrong"),
                        cancel,
                        sender
                    )
                    .await,
                    Err(ReadOutcome::Failed)
                );
            }
        }
    }
}

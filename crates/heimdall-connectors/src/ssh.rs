//! SSH: signs in with a pinned host key and runs one shell command per request. SFTP signs in
//! here too.
use base64::{engine::general_purpose::STANDARD_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use ssh2::{HashType, HostKeyType, KeyboardInteractivePrompt, Prompt, Session};
use std::{
    io::{ErrorKind, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    time::{Duration, Instant},
};
use tokio::sync::watch;

/// Output kept from one command, both streams together.
const MAX_OUTPUT: usize = 8 * 1024 * 1024;
/// Output per result row, so a long one pages instead of being cut.
const CHUNK: usize = 8 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SshEndpoint {
    pub host: String,
    pub port: u16,
    pub username: String,
    /// `SHA256:…` as OpenSSH shows it, or the same digest in hex.
    pub host_key_sha256: String,
    /// `password` or `key` (an unencrypted private key in PEM or OpenSSH format).
    pub auth: String,
}

impl SshEndpoint {
    pub fn valid(&self) -> bool {
        crate::valid_host(&self.host)
            && self.port != 0
            && valid_user(&self.username)
            && fingerprint(&self.host_key_sha256).is_some()
            && matches!(self.auth.as_str(), "password" | "key")
    }

    fn open(&self, secret: &str, timeout: Duration) -> Result<Session, String> {
        open(
            &self.host,
            self.port,
            &self.username,
            &self.host_key_sha256,
            self.auth == "password",
            secret,
            timeout,
        )
    }
}

/// Domain accounts carry `\`, `@` or `.`.
pub(crate) fn valid_user(name: &str) -> bool {
    !name.is_empty() && name.len() <= 64 && name.bytes().all(|c| c.is_ascii_graphic())
}

/// The digest behind `SHA256:base64` or 64 hex digits.
pub(crate) fn fingerprint(text: &str) -> Option<[u8; 32]> {
    let text = text.trim();
    if let Some(encoded) = text.strip_prefix("SHA256:") {
        return STANDARD_NO_PAD
            .decode(encoded.trim_end_matches('='))
            .ok()?
            .try_into()
            .ok();
    }
    if text.len() != 64 || !text.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0; 32];
    for (at, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[at * 2..at * 2 + 2], 16).ok()?;
    }
    Some(out)
}

fn handshake(host: &str, port: u16, timeout: Duration) -> Result<Session, String> {
    let addresses = (host, port)
        .to_socket_addrs()
        .map_err(|_| format!("Endereço não encontrado: {host}."))?;
    let connect = timeout.min(Duration::from_secs(5));
    let mut last = "nenhum endereço".to_owned();
    let tcp = addresses
        .take(4)
        .find_map(|address| {
            TcpStream::connect_timeout(&address, connect)
                .map_err(|error| last = error.to_string())
                .ok()
        })
        .ok_or_else(|| format!("Sem conexão com {host}:{port}: {last}."))?;
    let mut session = Session::new().map_err(|error| error.to_string())?;
    session.set_tcp_stream(tcp);
    session.set_timeout(timeout.as_millis().clamp(1000, 30_000) as u32);
    session
        .handshake()
        .map_err(|error| format!("O servidor não completou o início do SSH: {error}."))?;
    Ok(session)
}

/// The key the server presented, as OpenSSH writes it.
fn presented(session: &Session) -> Option<(Vec<u8>, String)> {
    let digest = session.host_key_hash(HashType::Sha256)?.to_vec();
    let kind = match session.host_key()?.1 {
        HostKeyType::Rsa => "RSA",
        HostKeyType::Dss => "DSA",
        HostKeyType::Ecdsa256 | HostKeyType::Ecdsa384 | HostKeyType::Ecdsa521 => "ECDSA",
        HostKeyType::Ed25519 => "ED25519",
        HostKeyType::Unknown => "?",
    };
    let shown = format!("{kind} SHA256:{}", STANDARD_NO_PAD.encode(&digest));
    Some((digest, shown))
}

/// Asks a server for its key without signing in, for the operator to compare and pin.
pub fn host_key(host: &str, port: u16) -> Result<String, String> {
    if !crate::valid_host(host) || port == 0 {
        return Err("Endereço inválido.".into());
    }
    let session = handshake(host, port, Duration::from_secs(5))?;
    presented(&session)
        .map(|(_, shown)| shown)
        .ok_or_else(|| "O servidor não mostrou a chave.".into())
}

/// Answers every hidden question with the password, as servers behind PAM ask for it.
struct Password<'a>(&'a str);

impl KeyboardInteractivePrompt for Password<'_> {
    fn prompt<'a>(&mut self, _: &str, _: &str, prompts: &[Prompt<'a>]) -> Vec<String> {
        prompts
            .iter()
            .map(|prompt| {
                if prompt.echo {
                    String::new()
                } else {
                    self.0.to_owned()
                }
            })
            .collect()
    }
}

/// Connects, checks the host key and only then signs in.
pub(crate) fn open(
    host: &str,
    port: u16,
    username: &str,
    host_key: &str,
    password: bool,
    secret: &str,
    timeout: Duration,
) -> Result<Session, String> {
    let expected = fingerprint(host_key).ok_or("Impressão digital da chave inválida.")?;
    let session = handshake(host, port, timeout)?;
    let (digest, shown) = presented(&session).ok_or("O servidor não mostrou a chave.")?;
    if digest != expected {
        return Err(format!(
            "A chave do servidor não é a cadastrada; nada foi enviado. Recebida: {shown}."
        ));
    }
    let signed_in = if password {
        session
            .userauth_password(username, secret)
            .or_else(|error| {
                let interactive = session
                    .auth_methods(username)
                    .is_ok_and(|methods| methods.contains("keyboard-interactive"));
                if interactive {
                    session.userauth_keyboard_interactive(username, &mut Password(secret))
                } else {
                    Err(error)
                }
            })
    } else {
        session.userauth_pubkey_memory(username, None, secret, None)
    };
    if signed_in.is_err() || !session.authenticated() {
        return Err(format!(
            "O servidor recusou o acesso de {username} com {}.",
            if password { "esta senha" } else { "esta chave" }
        ));
    }
    Ok(session)
}

pub fn test_connection(endpoint: &SshEndpoint, secret: &str) -> Result<(), String> {
    endpoint.open(secret, Duration::from_secs(10)).map(|_| ())
}

/// Stops, on the server, every process that inherited this very connection. The fixed script
/// touches nothing else; where there is no `/proc`, or the command changed user, it finds nothing.
const STOP: &str = r#"sh -c 'for f in $(grep -lF -- "SSH_CONNECTION=$SSH_CONNECTION" /proc/[0-9]*/environ); do n=${f#/proc/}; n=${n%/environ}; [ "$n" = $$ ] || [ "$n" = $PPID ] || kill -TERM "$n"; done 2>/dev/null'"#;

pub(crate) enum Ending {
    Rows(Vec<Value>),
    /// Cancelled; `true` when the server reported that the command ended.
    Cancelled(bool),
}

/// Runs `command` in the login's shell, without a terminal. Blocking.
pub(crate) fn exec(
    endpoint: &SshEndpoint,
    secret: &str,
    command: &str,
    stdin: &[u8],
    time: Duration,
    cancel: &watch::Receiver<bool>,
) -> Result<Ending, String> {
    if !endpoint.valid() {
        return Err("Conexão inválida.".into());
    }
    // Leaves time to stop the command and hand over what it printed.
    let deadline = Instant::now() + time.saturating_sub(Duration::from_secs(5));
    let session = endpoint.open(secret, time)?;
    let run = |error: ssh2::Error| format!("O servidor não executou o comando: {error}.");
    let mut channel = session.channel_session().map_err(run)?;
    channel.exec(command).map_err(run)?;
    // One thread moves the three streams; waiting on a single one could block the command.
    session.set_blocking(false);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let (mut sent, mut closed_input) = (0, false);
    let mut buffer = vec![0; 32 * 1024];
    let mut note = None;
    loop {
        let mut moved = false;
        if sent < stdin.len() {
            match channel.write(&stdin[sent..]) {
                Ok(count) => {
                    sent += count;
                    moved = count > 0;
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {}
                // The command closed its input: it does not want the rest.
                Err(_) => sent = stdin.len(),
            }
        } else if !closed_input {
            closed_input = channel.send_eof().is_ok();
        }
        let mut lost = false;
        for (stream, kept) in [(0, &mut out), (1, &mut err)] {
            match channel.stream(stream).read(&mut buffer) {
                Ok(count) => {
                    kept.extend_from_slice(&buffer[..count]);
                    moved |= count > 0;
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {}
                Err(_) => lost = true,
            }
        }
        if *cancel.borrow() {
            return Ok(Ending::Cancelled(stop(&session, &mut channel)));
        }
        if lost {
            note = Some("A conexão caiu antes de o comando terminar.".to_owned());
            break;
        }
        if out.len() + err.len() > MAX_OUTPUT {
            note = Some(stopped(
                "A saída passou de 8 MB",
                stop(&session, &mut channel),
            ));
            break;
        }
        if Instant::now() >= deadline {
            note = Some(stopped("Tempo esgotado", stop(&session, &mut channel)));
            break;
        }
        if !moved {
            if channel.eof() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let mut last = Map::new();
    if note.is_none() {
        session.set_blocking(true);
        session.set_timeout(5000);
        // A command that leaves something in the background keeps the channel open.
        let _ = channel.close();
        let _ = channel.wait_close();
        match channel.exit_signal().ok().and_then(|end| end.exit_signal) {
            Some(signal) => last.insert("exit_signal".into(), json!(signal)),
            None => last.insert("exit_code".into(), json!(channel.exit_status().ok())),
        };
    }
    if let Some(note) = note {
        last.insert("exit_code".into(), Value::Null);
        last.insert("note".into(), json!(note));
    }
    Ok(Ending::Rows(rows(last, &out, &err)))
}

fn stopped(why: &str, confirmed: bool) -> String {
    if confirmed {
        format!("{why}; o comando foi interrompido no servidor.")
    } else {
        format!("{why}; o comando pode ainda estar rodando no servidor.")
    }
}

/// Kills what the command started and waits for the server to say it ended.
fn stop(session: &Session, channel: &mut ssh2::Channel) -> bool {
    session.set_blocking(true);
    session.set_timeout(3000);
    let asked = session.channel_session().and_then(|mut killer| {
        killer.exec(STOP)?;
        killer.wait_eof()
    });
    if asked.is_err() {
        return false;
    }
    session.set_blocking(false);
    let until = Instant::now() + Duration::from_secs(2);
    let mut rest = [0; 8192];
    while Instant::now() < until {
        let _ = channel.read(&mut rest);
        let _ = channel.stderr().read(&mut rest);
        if channel.eof() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

/// The first row says how it ended and carries the start of the output; long output goes on in
/// the next rows, cut at line ends.
fn rows(mut first: Map<String, Value>, out: &[u8], err: &[u8]) -> Vec<Value> {
    let mut out = chunks(out).into_iter();
    let mut err = chunks(err).into_iter();
    first.insert("stdout".into(), json!(out.next().unwrap_or_default()));
    first.insert("stderr".into(), json!(err.next().unwrap_or_default()));
    let mut rows = vec![Value::Object(first)];
    rows.extend(out.map(|text| json!({ "stdout": text })));
    rows.extend(err.map(|text| json!({ "stderr": text })));
    rows
}

fn chunks(bytes: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(bytes);
    let mut rest = text.as_ref();
    let mut out = Vec::new();
    while rest.len() > CHUNK {
        let mut cut = CHUNK;
        while !rest.is_char_boundary(cut) {
            cut -= 1;
        }
        let cut = rest[..cut].rfind('\n').map_or(cut, |line| line + 1);
        out.push(rest[..cut].to_owned());
        rest = &rest[cut..];
    }
    if !rest.is_empty() {
        out.push(rest.to_owned());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprints_come_in_both_forms_and_long_output_splits_at_lines() {
        let hex = "ab".repeat(32);
        let shown = format!("SHA256:{}", STANDARD_NO_PAD.encode([0xab; 32]));
        assert_eq!(fingerprint(&hex), Some([0xab; 32]));
        assert_eq!(fingerprint(&shown), Some([0xab; 32]));
        for bad in ["", "SHA256:", "SHA256:abcd", "MD5:aa", &"zz".repeat(32)] {
            assert_eq!(fingerprint(bad), None, "{bad}");
        }
        let text = "é line\n".repeat(3000);
        let parts = chunks(text.as_bytes());
        assert!(parts.len() > 2 && parts.iter().all(|part| part.len() <= CHUNK));
        assert!(parts.iter().all(|part| part.ends_with('\n')));
        assert_eq!(parts.concat(), text);
        assert_eq!(
            chunks("á".repeat(CHUNK).as_bytes()).concat().len(),
            CHUNK * 2
        );
    }

    /// Needs the server of `scripts/sftp_fixture.sh`.
    #[test]
    #[ignore = "requires the pinned OpenSSH fixture"]
    fn real_ssh_runs_stops_and_checks_the_host() {
        let var = |name: &str| std::env::var(format!("HEIMDALL_TEST_SFTP_{name}")).unwrap();
        let key = std::fs::read_to_string(var("PRIVATE_KEY_FILE")).unwrap();
        let port: u16 = var("PORT").parse().unwrap();
        let shown = host_key("127.0.0.1", port).unwrap();
        let pinned = shown.split(' ').nth(1).unwrap().to_owned();
        assert_eq!(fingerprint(&pinned), fingerprint(&var("HOST_KEY_SHA256")));
        let endpoint = SshEndpoint {
            host: "127.0.0.1".into(),
            port,
            username: var("USERNAME"),
            host_key_sha256: pinned,
            auth: "key".into(),
        };
        test_connection(&endpoint, &key).unwrap();
        let (cancel, idle) = watch::channel(false);
        let run = |command: &str, stdin: &[u8], seconds: u64| match exec(
            &endpoint,
            &key,
            command,
            stdin,
            Duration::from_secs(seconds),
            &idle,
        )
        .unwrap()
        {
            Ending::Rows(rows) => rows,
            Ending::Cancelled(_) => panic!("not cancelled"),
        };
        assert_eq!(
            run("printf hi; printf no >&2; exit 3", b"", 20),
            [json!({"exit_code": 3, "stdout": "hi", "stderr": "no"})]
        );
        // Large input and output on both streams at once must not lock.
        let big = "0123456789abcde\n".repeat(60_000);
        let rows = run("tee /dev/stderr", big.as_bytes(), 60);
        for stream in ["stdout", "stderr"] {
            let all: String = rows.iter().filter_map(|row| row[stream].as_str()).collect();
            assert_eq!(all, big, "{stream}");
        }
        assert_eq!(run("kill -9 $$", b"", 20)[0]["exit_signal"], "KILL");
        // Something left in the background does not hold the answer.
        assert_eq!(
            run("sleep 30 >/dev/null 2>&1 & echo ok", b"", 20)[0]["stdout"],
            "ok\n"
        );
        let running = |mark: &str| {
            run(&format!("pgrep -fc '[s]leep {mark}'"), b"", 20)[0]["stdout"] != json!("0\n")
        };
        let late = run("echo start; sleep 61.7 | cat", b"", 7);
        assert_eq!(late[0]["stdout"], "start\n");
        assert!(late[0]["note"]
            .as_str()
            .unwrap()
            .contains("foi interrompido"));
        assert!(!running("61.7"));
        let (other, stop_key) = (endpoint.clone(), key.clone());
        let canceller = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1500));
            cancel.send(true).unwrap();
        });
        let (_quiet, listening) = watch::channel(false);
        let ended = exec(
            &other,
            &stop_key,
            "sleep 62.7; echo never",
            b"",
            Duration::from_secs(60),
            &idle,
        )
        .unwrap();
        canceller.join().unwrap();
        assert!(matches!(ended, Ending::Cancelled(true)));
        let left = exec(
            &endpoint,
            &key,
            "pgrep -fc '[s]leep 62.7'",
            b"",
            Duration::from_secs(20),
            &listening,
        );
        assert!(matches!(left, Ok(Ending::Rows(rows)) if rows[0]["stdout"] == "0\n"));
        let mut wrong = endpoint.clone();
        wrong.host_key_sha256 = "ab".repeat(32);
        assert!(test_connection(&wrong, &key)
            .unwrap_err()
            .contains("Recebida"));
        wrong = endpoint.clone();
        wrong.auth = "password".into();
        assert!(test_connection(&wrong, "nope")
            .unwrap_err()
            .contains("recusou"));
    }
}

//! Connector contract and verified destination implementations.
pub mod api;
pub mod batch;
pub mod cassandra;
pub mod command;
pub mod dynamodb;
pub mod elasticsearch;
pub mod graphql;
pub mod grpc;
pub mod http;
pub mod kafka;
pub mod key_value;
pub mod mongo;
pub mod mysql;
pub mod oracle;
pub mod postgres;
pub mod rabbitmq;
pub mod s3;
pub mod sftp;
pub mod soap;
pub mod sql_server;
pub mod sqlite;
pub mod sqs;
pub mod ssh;
use heimdall_domain::ReadOutcome;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, watch};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorCapabilities {
    pub kind: String,
    pub reads: bool,
    pub writes: bool,
    pub streaming: bool,
    pub cancellation: bool,
}

pub trait Connector {
    fn capabilities(&self) -> ConnectorCapabilities;
    fn execute_read(
        &self,
        job: postgres::ReadJob,
        cancel: watch::Receiver<bool>,
        batches: mpsc::Sender<Vec<Value>>,
    ) -> impl std::future::Future<Output = Result<usize, ReadOutcome>> + Send;
}

pub struct PostgresConnector;

impl Connector for PostgresConnector {
    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            kind: "postgres".into(),
            reads: true,
            writes: false,
            streaming: true,
            cancellation: true,
        }
    }

    fn execute_read(
        &self,
        job: postgres::ReadJob,
        cancel: watch::Receiver<bool>,
        batches: mpsc::Sender<Vec<Value>>,
    ) -> impl std::future::Future<Output = Result<usize, ReadOutcome>> + Send {
        postgres::execute(job, cancel, batches)
    }
}

/// Host name or IP literal the operator chose for a destination.
pub fn valid_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_' | b':'))
}

/// The URL scheme for connectors with an optional `https` switch.
pub(crate) fn scheme(https: Option<bool>) -> &'static str {
    if https == Some(true) {
        "https"
    } else {
        "http"
    }
}

/// Brackets an IPv6 literal so it can precede `:port`.
pub fn bracket(host: &str) -> std::borrow::Cow<'_, str> {
    if host.contains(':') {
        format!("[{host}]").into()
    } else {
        host.into()
    }
}

/// PostgreSQL SSL modes, as libpq names them.
pub const PG_SSL_MODES: [&str; 4] = ["disable", "prefer", "require", "verify-full"];

/// Connects to PostgreSQL in the endpoint's SSL mode and drives the connection in the
/// background. `prefer` and `require` encrypt without checking the certificate (`prefer`
/// falls back to plain text); `verify-full` checks the chain against the system's trusted
/// roots and the host name. No mode (older connections) means `disable`.
pub async fn pg_connect(
    config: &mut tokio_postgres::Config,
    ssl_mode: Option<&str>,
) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    use tokio_postgres::config::SslMode;
    let (mode, verify) = match ssl_mode {
        Some("prefer") => (SslMode::Prefer, false),
        Some("require") => (SslMode::Require, false),
        Some("verify-full") => (SslMode::Require, true),
        _ => (SslMode::Disable, false),
    };
    if mode == SslMode::Disable {
        let (client, connection) = config.connect(tokio_postgres::NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        return Ok(client);
    }
    config.ssl_mode(mode);
    let tls = tokio_postgres_rustls::MakeRustlsConnect::new(tls_config(verify));
    let (client, connection) = config.connect(tls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

/// Sends PostgreSQL's cancel request over the same kind of link the session used.
pub async fn pg_cancel(
    token: &tokio_postgres::CancelToken,
    ssl_mode: Option<&str>,
) -> Result<(), tokio_postgres::Error> {
    match ssl_mode {
        Some("prefer" | "require" | "verify-full") => {
            let tls = tokio_postgres_rustls::MakeRustlsConnect::new(tls_config(
                ssl_mode == Some("verify-full"),
            ));
            token.cancel_query(tls).await
        }
        _ => token.cancel_query(tokio_postgres::NoTls).await,
    }
}

pub(crate) fn tls_config(verify: bool) -> rustls::ClientConfig {
    use std::sync::Arc;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS versions");
    if verify {
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        builder.with_root_certificates(roots).with_no_client_auth()
    } else {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AnyCertificate(provider)))
            .with_no_client_auth()
    }
}

/// TLS for the other connectors: `require` encrypts without checking the certificate,
/// `verify` checks it against the system's trusted roots and the host name.
/// No mode means plain text.
pub const TLS_MODES: [&str; 2] = ["require", "verify"];

pub(crate) fn valid_tls(mode: &Option<String>) -> bool {
    mode.as_deref().is_none_or(|mode| TLS_MODES.contains(&mode))
}

pub(crate) trait Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Io for T {}
/// A TCP connection, encrypted or not.
pub(crate) type Stream = Box<dyn Io>;

/// Opens a TCP connection, wrapped in TLS when the mode asks for it.
/// `alpn` names the protocols to offer in the handshake (gRPC needs `h2`).
pub(crate) async fn open(
    host: &str,
    port: u16,
    tls: Option<&str>,
    alpn: &[&[u8]],
) -> std::io::Result<Stream> {
    let tcp = tokio::net::TcpStream::connect((host, port)).await?;
    let Some(verify) = tls.map(|mode| mode == "verify") else {
        return Ok(Box::new(tcp));
    };
    let name =
        rustls::pki_types::ServerName::try_from(host.to_owned()).map_err(std::io::Error::other)?;
    let mut config = tls_config(verify);
    config.alpn_protocols = alpn.iter().map(|name| name.to_vec()).collect();
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
    Ok(Box::new(connector.connect(name, tcp).await?))
}

/// `prefer` and `require`: the channel is encrypted but the certificate is not checked,
/// exactly like libpq. Without a trusted certificate the handshake signature proves
/// nothing either, so it is not checked; that also accepts old X.509 v1 certificates,
/// which rustls cannot parse.
#[derive(Debug)]
struct AnyCertificate(std::sync::Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &[rustls::pki_types::CertificateDer<'_>],
        _: &rustls::pki_types::ServerName<'_>,
        _: &[u8],
        _: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn any_named_or_ip_host_is_accepted_but_not_junk() {
        for host in ["db.example.com", "10.0.0.5", "::1", "sql-01_prod"] {
            assert!(super::valid_host(host), "{host}");
        }
        for host in ["", "a b", "x;y", "host/path", "user@host"] {
            assert!(!super::valid_host(host), "{host}");
        }
        assert_eq!(super::bracket("::1"), "[::1]");
        assert_eq!(super::bracket("db.example.com"), "db.example.com");
        let endpoint = |encryption: &str| crate::sql_server::SqlServerEndpoint {
            host: "sql.example.com".into(),
            port: 1433,
            database: "erp".into(),
            username: "reader".into(),
            encryption: Some(encryption.into()),
            trust_server_certificate: Some(false),
            read_only: true,
        };
        assert!(endpoint("strict").valid());
        assert!(!endpoint("maybe").valid());
    }

    /// `HEIMDALL_TEST_PG_TLS`: host:port:database:user:password of a server with ssl=on and a
    /// self-signed certificate; `HEIMDALL_TEST_PG_PLAIN` the same for one without TLS.
    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_PG_TLS and HEIMDALL_TEST_PG_PLAIN"]
    async fn postgres_ssl_modes() {
        async fn encrypted(target: &str, mode: &str) -> Result<bool, tokio_postgres::Error> {
            let parts: Vec<&str> = target.split(':').collect();
            let mut config = tokio_postgres::Config::new();
            config
                .host(parts[0])
                .port(parts[1].parse().unwrap())
                .dbname(parts[2])
                .user(parts[3])
                .password(parts[4]);
            let client = crate::pg_connect(&mut config, Some(mode)).await?;
            let row = client
                .query_one("SELECT coalesce((SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()), false)", &[])
                .await?;
            Ok(row.get(0))
        }
        let tls = std::env::var("HEIMDALL_TEST_PG_TLS").unwrap();
        let plain = std::env::var("HEIMDALL_TEST_PG_PLAIN").unwrap();
        assert!(encrypted(&tls, "require").await.unwrap());
        assert!(encrypted(&tls, "prefer").await.unwrap());
        assert!(!encrypted(&tls, "disable").await.unwrap());
        // A self-signed certificate fails the full check.
        assert!(encrypted(&tls, "verify-full").await.is_err());
        assert!(!encrypted(&plain, "prefer").await.unwrap());
        assert!(encrypted(&plain, "require").await.is_err());
    }

    #[tokio::test]
    #[ignore = "requires HEIMDALL_TEST_PG_URL and a real PostgreSQL server"]
    async fn real_postgres_is_available_in_ci() {
        let url = std::env::var("HEIMDALL_TEST_PG_URL").expect("set HEIMDALL_TEST_PG_URL");
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("connect to CI PostgreSQL");
        tokio::spawn(async move {
            connection.await.expect("PostgreSQL connection");
        });
        let row = client.query_one("SELECT 1", &[]).await.unwrap();
        assert_eq!(row.get::<_, i32>(0), 1);
    }
}

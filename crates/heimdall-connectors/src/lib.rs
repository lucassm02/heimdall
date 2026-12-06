//! Connector contract and verified destination implementations.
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

/// Brackets an IPv6 literal so it can precede `:port`.
pub fn bracket(host: &str) -> std::borrow::Cow<'_, str> {
    if host.contains(':') {
        format!("[{host}]").into()
    } else {
        host.into()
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

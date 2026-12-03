//! Connector contract and verified destination implementations.
pub mod cassandra;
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
use sentry_domain::ReadOutcome;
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

#[cfg(test)]
mod tests {
    #[tokio::test]
    #[ignore = "requires SENTRY_TEST_PG_URL and a real PostgreSQL server"]
    async fn real_postgres_is_available_in_ci() {
        let url = std::env::var("SENTRY_TEST_PG_URL").expect("set SENTRY_TEST_PG_URL");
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

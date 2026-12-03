//! Connector capability descriptors. Execution and cancellation arrive in spec 03.
use serde::{Deserialize, Serialize};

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

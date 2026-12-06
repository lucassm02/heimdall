//! Real PostgreSQL fixture used only by the smoke suite.
use futures_util::TryStreamExt;
use std::error::Error;
use tokio_postgres::NoTls;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let action = args.next().ok_or("expected seed or active")?;
    let url = args.next().ok_or("expected PostgreSQL URL")?;
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    match action.as_str() {
        "seed" => {
            client.batch_execute("\
                DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='heimdall_reader') THEN \
                    CREATE ROLE heimdall_reader LOGIN PASSWORD 'heimdall_reader_test'; END IF; END $$; \
                ALTER ROLE heimdall_reader PASSWORD 'heimdall_reader_test'; \
                CREATE TABLE IF NOT EXISTS heimdall_test_orders(id bigint PRIMARY KEY, status text NOT NULL, customer_id bigint NOT NULL); \
                TRUNCATE heimdall_test_orders; \
                INSERT INTO heimdall_test_orders VALUES (1,'open',7),(2,'closed',8); \
                CREATE TABLE IF NOT EXISTS heimdall_sensitive_rows(id bigint PRIMARY KEY, public_name text, secret text, payload jsonb, huge_text text); \
                TRUNCATE heimdall_sensitive_rows; \
                INSERT INTO heimdall_sensitive_rows VALUES (1,'visible','SENTINEL_TOP', '{\"safe\":\"allowed\",\"secret\":\"SENTINEL_NESTED\",\"unexpected\":\"SENTINEL_UNEXPECTED\"}', repeat('SENTINEL_LARGE', 6000)); \
                CREATE TABLE IF NOT EXISTS heimdall_bulk_rows(id bigint PRIMARY KEY, status text NOT NULL); \
                TRUNCATE heimdall_bulk_rows; \
                CREATE TABLE IF NOT EXISTS heimdall_status_totals(id bigint PRIMARY KEY, status text NOT NULL, customer_id bigint NOT NULL); \
                TRUNCATE heimdall_status_totals; \
                INSERT INTO heimdall_status_totals SELECT value,CASE WHEN value<=500 THEN 'open' ELSE 'closed' END,9000+value FROM generate_series(1,1000) AS value; \
                INSERT INTO heimdall_status_totals VALUES (1001,'rare',99999); \
                CREATE OR REPLACE FUNCTION heimdall_slow_id(value bigint) RETURNS bigint LANGUAGE plpgsql AS $$ \
                    BEGIN PERFORM pg_sleep(15); RETURN value; END $$; \
                CREATE OR REPLACE VIEW heimdall_slow_orders AS SELECT heimdall_slow_id(id) AS id,status,customer_id FROM heimdall_test_orders; \
                CREATE OR REPLACE FUNCTION heimdall_error_secret() RETURNS text LANGUAGE plpgsql AS $$ \
                    BEGIN RAISE EXCEPTION 'SENTINEL_ERROR'; END $$; \
                CREATE OR REPLACE VIEW heimdall_error_rows AS SELECT heimdall_error_secret() AS secret; \
                GRANT USAGE ON SCHEMA public TO heimdall_reader; \
                GRANT SELECT ON heimdall_test_orders,heimdall_slow_orders,heimdall_sensitive_rows,heimdall_bulk_rows,heimdall_error_rows,heimdall_status_totals TO heimdall_reader; \
                GRANT EXECUTE ON FUNCTION heimdall_slow_id(bigint),heimdall_error_secret() TO heimdall_reader;") .await?;
            let bulk_rows: i64 = std::env::var("HEIMDALL_TEST_BULK_ROWS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(10_000);
            if !(1..=10_000_000).contains(&bulk_rows) {
                return Err("invalid HEIMDALL_TEST_BULK_ROWS".into());
            }
            client.execute("INSERT INTO heimdall_bulk_rows SELECT value,'ok' FROM generate_series(1::bigint,$1) AS value", &[&bulk_rows]).await?;
            let mut reader: tokio_postgres::Config = url.parse()?;
            reader
                .user("heimdall_reader")
                .password("heimdall_reader_test");
            let (reader, reader_connection) = reader.connect(NoTls).await?;
            tokio::spawn(async move {
                let _ = reader_connection.await;
            });
            reader
                .query_one("SELECT id FROM heimdall_test_orders WHERE id=1", &[])
                .await?;
            let write = reader
                .execute(
                    "INSERT INTO heimdall_test_orders VALUES (99,'forbidden',7)",
                    &[],
                )
                .await;
            assert!(write.as_ref().is_err_and(|error| error.code()
                == Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)));
            let exists = client
                .query_opt(
                    "SELECT 1 FROM pg_database WHERE datname='heimdall_simulation'",
                    &[],
                )
                .await?;
            if exists.is_none() {
                client
                    .batch_execute("CREATE DATABASE heimdall_simulation")
                    .await?;
            }
            client.batch_execute("DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='heimdall_sim_reader') THEN CREATE ROLE heimdall_sim_reader LOGIN PASSWORD 'heimdall_sim_reader_test'; END IF; END $$; ALTER ROLE heimdall_sim_reader PASSWORD 'heimdall_sim_reader_test'").await?;
            let mut simulation_config: tokio_postgres::Config = url.parse()?;
            simulation_config.dbname("heimdall_simulation");
            let (simulation, simulation_connection) = simulation_config.connect(NoTls).await?;
            tokio::spawn(async move {
                let _ = simulation_connection.await;
            });
            simulation.batch_execute("CREATE TABLE IF NOT EXISTS heimdall_test_orders(id bigint PRIMARY KEY, status text NOT NULL, customer_id bigint NOT NULL); TRUNCATE heimdall_test_orders; INSERT INTO heimdall_test_orders VALUES (11,'test_only',7),(12,'test_only',7),(13,'test_only',8); GRANT USAGE ON SCHEMA public TO heimdall_sim_reader; GRANT SELECT ON heimdall_test_orders TO heimdall_sim_reader").await?;
        }
        "active" => {
            let row = client.query_one("SELECT count(*) FROM pg_stat_activity WHERE application_name='heimdall_worker' AND state='active' AND query LIKE '%heimdall_slow_orders%'",&[]).await?;
            println!("{}", row.get::<_, i64>(0));
        }
        "status_totals" => {
            let rows = client.query("SELECT status,COUNT(*) FROM heimdall_status_totals GROUP BY status ORDER BY status",&[]).await?;
            for row in rows {
                println!("{}={}", row.get::<_, String>(0), row.get::<_, i64>(1));
            }
        }
        "simulation_count" => {
            let row = client
                .query_one("SELECT count(*) FROM heimdall_test_orders", &[])
                .await?;
            println!("{}", row.get::<_, i64>(0));
        }
        "bench" => {
            let limit: i64 = args.next().ok_or("expected row limit")?.parse()?;
            if !(1..=10_000_000).contains(&limit) {
                return Err("invalid benchmark row limit".into());
            }
            let mut reader: tokio_postgres::Config = url.parse()?;
            reader
                .user("heimdall_reader")
                .password("heimdall_reader_test");
            let (reader, reader_connection) = reader.connect(NoTls).await?;
            tokio::spawn(async move {
                let _ = reader_connection.await;
            });
            let started = std::time::Instant::now();
            let stream = reader
                .query_raw(
                    "SELECT id,status FROM heimdall_bulk_rows ORDER BY id LIMIT $1",
                    [&limit],
                )
                .await?;
            tokio::pin!(stream);
            let mut rows = 0u64;
            let mut bytes = 0u64;
            let mut first_ms = None;
            while let Some(row) = stream.try_next().await? {
                if first_ms.is_none() {
                    first_ms = Some(started.elapsed().as_millis());
                }
                let id: i64 = row.get(0);
                let status: &str = row.get(1);
                bytes += id.to_string().len() as u64 + status.len() as u64;
                rows += 1;
            }
            println!(
                "{}",
                serde_json::json!({"rows": rows,"bytes":bytes,"first_ms":first_ms,"total_ms":started.elapsed().as_millis()})
            );
        }
        "profile" => {
            let version: String = client.query_one("SHOW server_version", &[]).await?.get(0);
            let dataset_rows: i64 = client
                .query_one("SELECT count(*) FROM heimdall_bulk_rows", &[])
                .await?
                .get(0);
            let plan = client
                .query(
                    "EXPLAIN SELECT id,status FROM heimdall_bulk_rows ORDER BY id LIMIT 100000",
                    &[],
                )
                .await?;
            let plan: Vec<String> = plan.into_iter().map(|row| row.get(0)).collect();
            println!(
                "{}",
                serde_json::json!({"postgres_version":version,"dataset_rows":dataset_rows,"query_plan":plan,"distribution":{"status_ok":dataset_rows},"reader_pool_connections":1})
            );
        }
        _ => return Err("unsupported action".into()),
    }
    Ok(())
}

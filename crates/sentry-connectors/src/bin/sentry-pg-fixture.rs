//! Real PostgreSQL fixture used only by the smoke suite.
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
                DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='sentry_reader') THEN \
                    CREATE ROLE sentry_reader LOGIN PASSWORD 'sentry_reader_test'; END IF; END $$; \
                ALTER ROLE sentry_reader PASSWORD 'sentry_reader_test'; \
                CREATE TABLE IF NOT EXISTS sentry_test_orders(id bigint PRIMARY KEY, status text NOT NULL, customer_id bigint NOT NULL); \
                TRUNCATE sentry_test_orders; \
                INSERT INTO sentry_test_orders VALUES (1,'open',7),(2,'closed',8); \
                CREATE OR REPLACE FUNCTION sentry_slow_id(value bigint) RETURNS bigint LANGUAGE plpgsql AS $$ \
                    BEGIN PERFORM pg_sleep(15); RETURN value; END $$; \
                CREATE OR REPLACE VIEW sentry_slow_orders AS SELECT sentry_slow_id(id) AS id,status,customer_id FROM sentry_test_orders; \
                GRANT USAGE ON SCHEMA public TO sentry_reader; \
                GRANT SELECT ON sentry_test_orders,sentry_slow_orders TO sentry_reader; \
                GRANT EXECUTE ON FUNCTION sentry_slow_id(bigint) TO sentry_reader;") .await?;
            let mut reader: tokio_postgres::Config = url.parse()?;
            reader.user("sentry_reader").password("sentry_reader_test");
            let (reader, reader_connection) = reader.connect(NoTls).await?;
            tokio::spawn(async move {
                let _ = reader_connection.await;
            });
            reader
                .query_one("SELECT id FROM sentry_test_orders WHERE id=1", &[])
                .await?;
            let write = reader
                .execute(
                    "INSERT INTO sentry_test_orders VALUES (99,'forbidden',7)",
                    &[],
                )
                .await;
            assert!(write.as_ref().is_err_and(|error| error.code()
                == Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)));
        }
        "active" => {
            let row = client.query_one("SELECT count(*) FROM pg_stat_activity WHERE application_name='sentry_worker' AND state='active' AND query LIKE '%sentry_slow_orders%'",&[]).await?;
            println!("{}", row.get::<_, i64>(0));
        }
        _ => return Err("unsupported action".into()),
    }
    Ok(())
}

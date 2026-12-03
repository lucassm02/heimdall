# Sentry

AI Execution Gateway. The implementation follows the [development plan](docs/PLANO.md) and its numbered specs.

## Current increment

Spec 00 establishes a headless Rust service, a separate worker process, a versioned SQLite schema, and health endpoints. Operation execution is not exposed yet. The worker rejects execution commands until the authorization and PostgreSQL increments are implemented.

## Run locally

```sh
cargo build --workspace
cargo run -p sentry-service
curl http://127.0.0.1:8080/health/ready
```

The default data directory is `./data`, created with mode `0700`; the database file uses mode `0600`. The service refuses an existing directory or database file accessible by other users. Set `SENTRY_DATA_DIR` to use another location, `SENTRY_BIND` to change the listener, and `SENTRY_WORKER_BIN` to point at the worker executable if it is not next to the service executable. The environment configuration contract is version 1 (`SENTRY_CONFIG_VERSION=1`); unknown versions or invalid settings stop startup before the listener opens.

```sh
docker compose up --build -d sentry
docker compose --profile test up -d postgres-test
```

The SQLite volume is persistent. PostgreSQL is an external test target on host port 5433 and is never used for service metadata. Keep the test profile off production deployments.

## Verify

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace
bash scripts/smoke.sh
```

CI runs the separately marked connector connectivity test against PostgreSQL 16. To run it locally, start the Compose test profile and set `SENTRY_TEST_PG_URL=postgres://sentry_test:sentry_test@127.0.0.1:5433/sentry_test`, then run `cargo test -p sentry-connectors -- --ignored`.

# Heimdall 1.0 operator guide (release candidate)

This guide describes the self-hosted release candidate. The exact image digest, installer checksums and publication decision must be recorded in the [release record](../implementation/13.md) before a 1.0 release is declared.

## Clean install

Use a host with Docker Compose and a local persistent volume. The PostgreSQL pilot requires the destination to be reachable from the worker's own loopback network namespace. Keep the vault key outside the application volume and out of source control. Generate 32 random bytes once:

```sh
umask 077
openssl rand -base64 32 > heimdall-master-key.b64
export HEIMDALL_MASTER_KEY_B64="$(cat heimdall-master-key.b64)"
docker compose build heimdall
docker compose run --rm heimdall bootstrap
docker compose up -d heimdall
curl --fail http://127.0.0.1:47821/health/ready
```

Store the bootstrap token in the operator's credential manager. The service refuses to start without an admin identity or with a different vault key. The Compose file exposes port 47821 on loopback and persists `/var/lib/heimdall`; the host must supply a durable volume and its own TLS reverse proxy if remote console access is required. The worker binary ships alongside the service binary and receives only scoped, approved jobs.

To repeat the complete PostgreSQL pilot on a clean Linux machine, install the Rust toolchain specified by `rust-toolchain.toml`, Node 24, Docker Compose, Python 3 and curl, then run the checked-in local fixture and smoke suite from the repository root:

```sh
docker compose --profile test up -d postgres-test
cargo build --workspace --locked
HEIMDALL_TEST_PG_URL='postgres://heimdall_test:heimdall_test@127.0.0.1:5433/heimdall_test' bash scripts/smoke.sh
```

The smoke script creates a fresh private data directory, seeds PostgreSQL, issues operator and agent identities, authorizes a versioned read, inspects results, and checks restart and revocation. It also exercises online backup and restore. This is a native host test because the production Compose service has a separate loopback namespace; a PostgreSQL container on the Compose network is not addressable as `127.0.0.1` from its worker. Place a production destination in the worker's loopback namespace or use the native service package for the current connector subset.

## Backup while the service is running

`heimdall-service backup <new-snapshot.db>` uses SQLite's online backup API in 100-page steps and verifies the completed snapshot with `integrity_check`. It refuses to overwrite an existing path and removes a partial snapshot on failure. The snapshot contains encrypted secrets, policies, audit history, requests and queue state. Keep it private and copy it to separate storage. **Back up the vault key through an independent secret-management channel**; it is not in the SQLite snapshot.

For a Compose deployment, first create a snapshot inside the persistent volume, then copy it to private backup storage and remove the volume copy:

```sh
docker compose exec -T heimdall heimdall-service backup /var/lib/heimdall/operator-snapshot.db
install -d -m 0700 backups
docker cp "$(docker compose ps -q heimdall):/var/lib/heimdall/operator-snapshot.db" backups/operator-snapshot.db
docker compose exec -T heimdall rm /var/lib/heimdall/operator-snapshot.db
sha256sum backups/operator-snapshot.db > backups/operator-snapshot.db.sha256
```

Avoid copying `heimdall.db` directly while WAL is active. Verify a snapshot before retaining it by running `PRAGMA integrity_check` against the copied file. Protect snapshots as carefully as the vault key, even though individual connection secrets are encrypted.

## Restore and controlled resume

Restore to an empty, private directory with the **same** separately recovered vault key. Stop any service that could use that destination directory. Never overwrite a live database:

```sh
export HEIMDALL_MASTER_KEY_B64="$(cat /secure/off-volume/heimdall-master-key.b64)"
heimdall-service restore /secure/backups/operator-snapshot.db /srv/heimdall-restored
HEIMDALL_DATA_DIR=/srv/heimdall-restored heimdall-service
```

Restore verifies snapshot integrity, copies it into a new mode-0700 directory as a mode-0600 SQLite file, applies supported migrations and checks the vault key. Dispatch is suspended in the restored database before startup. Every lease from the old instance is marked `outcome_unknown` and audited; queued `ready` jobs stay queued. Review `ready_jobs` and `uncertain_jobs` printed by the command. Reconcile each uncertain request through the admin API after checking the destination's actual effect. Do not blindly retry publish, acknowledgement, offset commit or other external writes. Resume only after reviewing policies, grants, audit history, destination reachability and the queue:

```sh
curl --fail -H "Authorization: Bearer $ADMIN_TOKEN" http://127.0.0.1:47821/v1/control/dispatch
curl --fail -X POST -H "Authorization: Bearer $ADMIN_TOKEN" http://127.0.0.1:47821/v1/control/dispatch/resume
```

The service refuses a newer schema. Test upgrades with a copy of the candidate database and a separate key before replacing a production binary.

## Monitoring and limits

Use `/health/live`, `/health/ready` and the authenticated `/v1/control/metrics` endpoint. Watch `sqlite_commit`, SQLite write wait, WAL bytes, process RSS, worker failures, uncertain outcomes and destination latency. The gateway admits two dispatcher slots and keeps a durable suspension switch. If policy or a connection is revoked, new output is unavailable. A client disconnect or timeout does not prove that an external effect was cancelled.

Each connector has a [capability sheet](../connectors) with its supported scope, versioned fixture and limits. Kafka is certified only for a local unauthenticated single-partition topic; RabbitMQ and SQS use distinct confirmation semantics. Hosted AWS S3 and SQS still require scoped-account conformance evidence. The browser console and Tauri desktop use the same API; desktop bundles and remote access require their own platform and signing checks before publication.

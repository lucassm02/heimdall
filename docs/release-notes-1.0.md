Heimdall 1.0 is the first stable release and the first one under the Heimdall name (formerly Sentry). Installers are unsigned; Windows may show a SmartScreen warning.

## What Heimdall is

A gateway between AI agents and your systems. Agents such as Claude Code and Codex write the queries and commands they need. Heimdall holds each one for your approval, runs it with credentials the agent never sees, records it, and lets you cancel it. See the [README](https://github.com/lucassm02/heimdall#readme) for a walkthrough.

## Highlights

- **Free-form commands on 23 connection kinds.** PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, SQLite, Cassandra, MongoDB, Redis, Memcached, DynamoDB, Elasticsearch, OpenSearch, HTTP, GraphQL, SOAP, gRPC, S3, MinIO, SFTP, Kafka, RabbitMQ and SQS. Agents can read and write.
- **Approval queue with exact rules.** Approve, deny, *Always allow* or *Always block*. Rules match one exact command, and they are listed in each connection's *Commands* tab, where you can also register them ahead of time.
- **Control after approval.** Allowed commands appear in the history, and anything running can be cancelled. *Pause all runs* stops everything.
- **Encrypted vault and variables.** Passwords and named variables stay in the vault. Agents refer to variables by name only.
- **Console in English, Portuguese or Spanish.** English by default; change it under *Settings → Language*.
- **Desktop app for Windows and Linux.** Tray notifications for pending approvals, a password-protected console, and an optional network mode with an IP allowlist.
- **MCP and REST.** Works with Claude Code, Codex, Claude Desktop, Cursor and others. Opt-in WSL compatibility registers Heimdall inside WSL with one click.

## Upgrading from Sentry 0.x

- Your data is kept. The service renames `sentry.db` on first start, and the desktop app moves its data folder from the old app id.
- Register the MCP server again as `heimdall`; the tools are now `heimdall_*`.
- Rename any `SENTRY_*` environment variable to `HEIMDALL_*`.
- On Windows, Heimdall installs as a separate app. Uninstall Sentry after Heimdall's first launch.

## Known limitations

- Hosted AWS S3 and SQS have not been certified against real accounts. MinIO and local SQS fixtures pass.
- The Kafka subset is local, unauthenticated and single-partition. RabbitMQ acknowledgements are channel-scoped.
- No container image or service archive is published for 1.0. Docker Compose builds from source.

## Verify

Compare the files with `SHA256SUMS`.

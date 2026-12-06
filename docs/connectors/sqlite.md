# SQLite connector sheet

Version tested: Heimdall workspace `0.1.0`, `rusqlite` 0.32 with bundled SQLite, on 2026-12-03.

| Capability | Available subset |
| --- | --- |
| Destination | One existing regular file under `HEIMDALL_SQLITE_ALLOWED_ROOT`, outside Heimdall's private data directory |
| Authentication | Local filesystem permissions; no connection password |
| Operations | Parameterized, bounded read of one declared table and named columns; typed equality filters |
| Result | Streamed batches of native integer, real, text and boolean values through the shared inspector and encrypted result pages |
| Limits | 10,000 rows, 20 fields, 16 parameters, 30-second template timeout, shared 64 KiB batch and result limits |
| Cancellation | SQLite progress handler interrupts the local statement; no remote cancellation claim |
| Retry | Reads can be reconciled after an unknown worker outcome; writes are unsupported |

The connector opens the file read-only, enables `query_only`, and installs an authorizer permitting only `SELECT`, declared reads from the `main` table, and the internal `length` guard. It rejects `ATTACH`, views that read undeclared objects, SQLite system tables, sidecars, path aliases, hard links to the private database, and recognizable copies of its schema. The worker repeats path validation before execution. Keep the allowed directory separate from Heimdall's data directory and grant the worker filesystem access only to intended files. An operator-controlled change to a file or its schema between registration and execution can still make a read fail; use a stable, restricted directory.

## Local conformance

`bash scripts/verify.sh` runs SQLite unit tests and an API smoke flow. The smoke test creates an external database with three synthetic orders, registers a typed read, grants an agent and applies a policy, then checks inspected result pages. It also tries to register a symlink, hard link, backup copy and direct path to Heimdall's private database; each must be rejected before dispatch. Unit tests cover native types, unexpected type, oversize text, sidecars and `ATTACH` refusal. The worker has no SQLite write capability, so simulation and connection probing return an explicit unsupported-capability response.

# External connector example

This package implements `sentry-connector-sdk` without importing the supervisor or worker. Run `cargo test -p sentry-connector-echo`. The example accepts the exact `local_echo` endpoint and an `echo` read operation with a bounded `message` parameter.

Run `SENTRY_ECHO_TOKEN=<test-secret> cargo run -p sentry-connector-echo` to expose a loopback HTTP adapter on port 18083. It publishes the SDK manifest at `/manifest` and a bearer-protected `GET /echo?message=...`. Register this adapter in Sentry as an HTTP connection with a matching operation template, grant and policy. The repository's `scripts/smoke.sh` exercises that complete path, including refused credentials, rejected write templates, result inspection and revocation. The adapter is a fixture, not a native plugin connection kind.

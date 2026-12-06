# External connector example

This package implements `heimdall-connector-sdk` without importing the supervisor or worker. Run `cargo test -p heimdall-connector-echo`. The example accepts the exact `local_echo` endpoint and an `echo` read operation with a bounded `message` parameter.

Run `HEIMDALL_ECHO_TOKEN=<test-secret> cargo run -p heimdall-connector-echo` to expose a loopback HTTP adapter on port 18083. It publishes the SDK manifest at `/manifest` and a bearer-protected `GET /echo?message=...`. Register this adapter in Heimdall as an HTTP connection with a matching operation template, grant and policy. The repository's `scripts/smoke.sh` exercises that complete path, including refused credentials, rejected write templates, result inspection and revocation. The adapter is a fixture, not a native plugin connection kind.

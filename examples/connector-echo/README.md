# External connector example

This package implements `sentry-connector-sdk` without importing the supervisor or worker. Run `cargo test -p sentry-connector-echo`. The example accepts the exact `local_echo` endpoint and an `echo` read operation with a bounded `message` parameter. It is a conformance fixture, not a gateway connection kind.

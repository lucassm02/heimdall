# Connector SDK contract v1

The Rust crate [`heimdall-connector-sdk`](../../crates/heimdall-connector-sdk) defines the public connector lifecycle. Its version is independent of the REST and worker protocols. Connector implementations depend on this crate and declare a `ConnectorManifest` before accepting work. The [echo example](../../examples/connector-echo) is a separate workspace package; neither the Heimdall service nor worker imports it.

## Manifest

A manifest declares a lowercase identifier, service label, authentication modes and one or more concrete operations. Each operation names its effect (`read`, `external_write`, `consume`, `acknowledge`), cancellation guarantee (`confirmed`, `local_only`, `unavailable`), pagination (`none`, `cursor`, `offset`, `stream`), observed consistency (`strong`, `eventual`, `service_defined`) and hard row, byte and duration ceilings. Unknown fields, unsupported contract versions, duplicate operation names and excessive limits are rejected. The maximum per operation is 10,000 rows, 16 MiB and 300 seconds. An operation absent from the manifest is refused before `execute` runs.

```json
{
  "contract_version": 1,
  "kind": "local_echo",
  "service": "SDK conformance example",
  "authentication": ["none"],
  "operations": [{
    "name": "echo",
    "effect": "read",
    "cancellation": "local_only",
    "pagination": "none",
    "consistency": "strong",
    "max_rows": 1,
    "max_bytes": 1024,
    "max_duration_ms": 5000
  }]
}
```

The manifest is a capability claim, not authorization. The supervisor must still bind a request to an exact destination, versioned operation, policy decision, identity and session. A connector cannot grant itself a broader scope by declaring a capability.

## Lifecycle and limits

`run_conformance` validates the manifest and request, then invokes `Connector::execute` with a credential that is zeroed on drop, typed JSON parameters, attempt and correlation IDs, an absolute deadline, a cancellation receiver and a `BatchSink`. The sink accepts only nonempty object rows, at most 64 KiB per batch, and tracks cumulative row and byte limits. It stops local delivery on cancellation or deadline. The connector returns an `ExecutionSummary` with the actual outcome, rows and serialized bytes; the test kit compares it with the observed batches. A mismatch fails conformance. The kit itself enforces a deadline even if an implementation does not return.

Cancellation labels are about the destination. `confirmed` requires proof from the target; `local_only` means delivery stopped locally while remote work might continue. An HTTP timeout or dropped future alone never proves remote cancellation. An `external_write` must use a destination idempotency mechanism and report uncertainty when an effect may have happened without a safe result.

## Test kit

Run `cargo test -p heimdall-connector-echo` to execute the independent example. Its test covers a permitted read, an undeclared operation rejected before execution, an excessive row budget, an oversized value and local cancellation. Connectors targeting real services must also run the repository's [conformance suite](../PLANO.md#su%C3%ADte-de-conformidade-de-conectores) with a service fixture, wrong or revoked credential, failure after dispatch, response inspection and any native pagination or consistency caveats. Attach that evidence to the connector's capability sheet.

The SDK is an in-process Rust contract and conformance kit. A separately deployed connector can expose its bounded operations over HTTP and use Heimdall's existing HTTP connection kind. The echo example does this on loopback: Heimdall stores a bearer credential, pins the destination and GET operation, applies identity grants and policy, runs the worker, inspects the response and revokes subsequent result access. The example is not a native connection kind or a dynamic plugin loader. Its `/manifest` endpoint is informational; an administrator must still register matching operations and limits in Heimdall.

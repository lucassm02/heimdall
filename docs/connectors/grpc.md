# gRPC connector sheet

This sheet is about structured operations. For domain names, TLS, the other ways to sign in and the list of calls, see [API connections and their calls](api-calls.md).

Version tested: Heimdall workspace `0.1.0` on 2026-12-03 with Tonic `0.14.9`, Prost `0.14.6`, grpcio `1.76.0` and protobuf `6.33.1`. The supported contract is the versioned unary `heimdall.orders.v1.OrderService/ListOrders` schema in [orders.proto](../../fixtures/grpc/orders.proto). A new protobuf schema requires a separately reviewed connector version.

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit IP and port over HTTP/2 without TLS |
| Authentication | Optional Bearer token in gRPC metadata, encrypted in the vault |
| Operation | Declared read-only unary `ListOrders` with typed `customer_id` and literal `limit` |
| Result | Repeated `Order` messages with projected `status` and/or `paid`; inspected before delivery |
| Bounds | At most 1,000 rows, 10-second timeout, 1 MiB decoded protobuf message cap and shared inspected result limits |
| Error handling | gRPC status errors fail; deadline, unavailable transport and cancellation after dispatch become `outcome_unknown` |
| Retry | Reconciliation refuses to repeat an uncertain gRPC call |
| Consistency | Each RPC is independent; no snapshot consistency is promised |

The worker accepts only the versioned service and method path, builds the protobuf request itself and projects only declared fields. The remote method's side effects cannot be proven from the name or schema, so operators must approve only independently verified read-only implementations. The server must enforce the requested row limit. TLS and remote endpoints require a later trusted transport or an authenticated local tunnel.

## Local conformance

Install [requirements.txt](../../fixtures/grpc/requirements.txt) and start `HEIMDALL_TEST_GRPC_PORT=18086 python fixtures/grpc/server.py`. The direct ignored Rust test checks grpcio interoperability, Bearer authentication, typed rows, masking, remote errors, oversized cells, timeout classification and pre-start cancellation. Set `HEIMDALL_TEST_GRPC_PORT=18086` and run `bash scripts/smoke.sh` after building; the API smoke covers operation rejection, grants, policy, paging, revocation and uncertain-outcome reconciliation. The dedicated `grpc` CI job repeats direct and API tests.

Streaming RPCs, arbitrary protobuf schemas, reflection, TLS trust and remote service discovery are outside this subset. Connection probing and segregated simulation are unsupported.

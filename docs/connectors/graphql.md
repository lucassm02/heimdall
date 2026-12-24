# GraphQL connector sheet

This sheet is about structured operations. For domain names, TLS, the other ways to sign in and the list of calls, see [API connections and their calls](api-calls.md).

Version tested: Heimdall workspace `0.1.0` on 2026-12-03 with the `graphql` npm package `17.1.0` fixture over HTTP. The supported subset is a declared, generated GraphQL `query` with scalar arguments and scalar projected fields. The connector does not accept a user supplied GraphQL document.

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit IP, port and literal path over HTTP |
| Authentication | Optional Bearer token stored encrypted in the vault |
| Operation | One root field returning a list of objects; typed `Int`, `String` and `Boolean` arguments; exact scalar projection |
| Bounds | At most 16 arguments, 20 fields and 1,000 rows; literal limit argument; 10-second timeout; 1 MiB response cap and shared inspected result limits |
| Rejection | Mutation, subscription, introspection names, free-form documents, extra fields, GraphQL errors, wrong scalar types and oversized cells fail closed |
| Cancellation | Stops the local request and delivery; remote resolver cancellation is not guaranteed |
| Consistency | Each execution is a separate server query; no snapshot or cross-request consistency is promised |

The generated operation is selected by the declared root field and projection. A remote schema could still attach side effects or expensive work to a `query` resolver; the gateway cannot prove resolver semantics or server cost. The remote service must enforce the requested `limit`. For a remote service, use an authenticated local tunnel; this subset connects only to loopback HTTP.

## Local conformance

Run `npm ci` in `fixtures/graphql`, then `HEIMDALL_TEST_GRAPHQL_PORT=18084 node fixtures/graphql/server.js`. The direct ignored Rust test checks bearer authentication, bounded rows, masking, resolver errors, oversized cells and cancellation. Set `HEIMDALL_TEST_GRAPHQL_PORT=18084` and run `bash scripts/smoke.sh` after building the workspace; the API smoke checks connection probing, operation rejection, grant and policy authorization, result paging and revocation. The dedicated `graphql` CI job repeats the direct test and API smoke against the fixture. Segregated simulation is unsupported.

TLS trust, remote endpoints, schema drift, production resolver cost and federation are outside this local subset and remain pending.

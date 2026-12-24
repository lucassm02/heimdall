# API connections and their calls

Applies to HTTP, GraphQL, SOAP and gRPC connections since 1.1. The sheets of each kind ([HTTP](sql-server-http.md), [GraphQL](graphql.md), [SOAP](soap.md), [gRPC](grpc.md)) describe the older structured operations, which keep their own limits.

## Address and sign-in

An address is a name or an IP, with or without TLS. Each connection has one way of signing its requests; the secret stays in the vault and the agent never sees it.

| Sign-in | HTTP, GraphQL | SOAP | gRPC |
| --- | --- | --- | --- |
| None, API key in a header, Bearer, user and password (Basic) | yes | yes | yes, as metadata |
| API key in the address (`?name=key`) | yes | yes | no |
| OAuth 2.0 client credentials | yes | yes | yes |
| AWS Signature Version 4 | yes | no | no |
| WS-Security UsernameToken, plain or digest | no | yes | no |

- The secret goes only to the registered address (and, for OAuth 2.0, to the token address). Redirects are answered as they are and never followed.
- An agent cannot send a header Heimdall fills in; it gets an explanation instead.
- If the answer repeats the secret or the access token, plain or encoded, it is replaced before anything is stored.
- An OAuth token is requested for each run. Sign-in that needs a browser, client certificates and signed JWTs are not supported.

## The list of calls

`Read calls` fills the list from the API or its documentation. Nothing is saved until the operator chooses the calls, and every one starts asking for approval.

| Kind | Read from |
| --- | --- |
| HTTP | OpenAPI 3 and Swagger 2 (JSON or YAML, by address, page or file), a Postman v2 collection, a `curl` command, or lines such as `GET /orders/{id} # Read one order` |
| GraphQL | Introspection of the API, its JSON in a file, or a pasted operation. Schema files (SDL) are not read |
| SOAP | WSDL 1.1 with its XSD files, SOAP 1.1 and 1.2 |
| gRPC | Server reflection (v1 or v1alpha) or `.proto` files. Unary methods only |

What cannot be used, such as file uploads and streams, is left out and named in a note.

| Permission | Effect |
| --- | --- |
| Ask | Each use waits for the operator |
| Always allow | Runs with any values |
| Allow within limits | Runs only when every limited value is present and inside its limit; otherwise it asks |
| Block | Refused, by name or written by hand |

A permission belongs to the call and applies to every agent that can use the connection. `Calls outside this list` decides whether a request written by hand asks or is refused. An exact command rule is checked before a call that is allowed, and never overrides a blocked one.

Reading the documentation again shows which calls are new, changed or gone. A changed call that was allowed goes back to asking; a blocked one stays blocked.

## What the agent sends

`heimdall_list_calls` finds a call and shows its parameters. `heimdall_run_command` then takes `{"call": "getOrder", "params": {"id": 7}}`, and Heimdall writes the request, the GraphQL document, the SOAP envelope or the protobuf message. A missing or invalid value answers `code: "call_not_accepted"` with the reason and records nothing. The operator sees the call, the values and the request that is really sent.

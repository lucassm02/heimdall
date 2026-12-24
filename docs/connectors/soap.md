# SOAP connector sheet

This sheet is about structured operations. For domain names, TLS, the other ways to sign in and the list of calls, see [API connections and their calls](api-calls.md).

Version tested: Heimdall workspace `0.1.0` on 2026-12-03 with the local Python SOAP 1.1 fixture. This subset sends a generated document/literal HTTP POST for one declared action and operation, then reads a declared list response. It does not accept a WSDL, arbitrary XML, user-supplied SOAP headers or an unbounded method call.

| Capability | Supported subset |
| --- | --- |
| Destination | Explicit IP, port and literal path over HTTP |
| Authentication | Optional Basic username/password stored encrypted |
| Request | Declared `effect: read`; SOAP 1.1 envelope and `SOAPAction`; `urn:` namespace/action; typed scalar parameters; literal row limit |
| Response | One SOAP Body with `<OperationResponse>` and repeated `<item>` elements in the declared namespace; exact scalar fields |
| Bounds | At most 16 parameters, 20 fields and 1,000 rows; 10-second timeout; 1 MiB response cap; 10,000 XML nodes; shared inspected result limits |
| Rejection | DTD, Fault, extra elements, unexpected namespace, wrong scalar types, oversized cells and HTTP errors fail closed |
| Cancellation | Before sending, cancels locally; after sending, marks the outcome unknown because the remote service may continue processing |
| Consistency | Each invocation is independent; no snapshot consistency is promised |

The SOAP parser disables DTD and caps document nodes. The worker disables proxies and redirects. This subset accepts only operations explicitly declared as read-only. A SOAP action may still have side effects regardless of its name; the gateway cannot infer the server implementation. The risk report flags this limitation, and operators must approve only actions independently known to be read-only. Network uncertainty is recorded as `outcome_unknown`, and an operator cannot retry that call through reconciliation. The remote service must enforce the requested limit. For remote services, use an authenticated local tunnel.

## Local conformance

Start `HEIMDALL_TEST_SOAP_PORT=18085 python3 scripts/soap_fixture.py`. The direct ignored Rust test checks Basic authentication, typed rows, masking, SOAP Fault rejection, oversized cells and pre-start cancellation. Set `HEIMDALL_TEST_SOAP_PORT=18085` and run `bash scripts/smoke.sh` after building; the API smoke checks unsafe-template rejection, grants, policy, inspected paging and revocation. The dedicated `soap` CI job repeats the direct test and API smoke.

WSDL discovery, SOAP 1.2, WS-Security, TLS trust, remote endpoints and non-list response shapes are outside this subset and remain pending. Connection probing and segregated simulation are unsupported.

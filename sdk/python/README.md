# Python reference client

Python 3.11+ and the standard library are sufficient. Add this directory to `PYTHONPATH` or copy `heimdall_client.py` into your application. The REST and MCP clients expose the same agent methods. The server API is described by [OpenAPI v1](../../docs/contracts/rest-v1.openapi.json) and the [MCP contract](../../docs/contracts/mcp-2025-11-25.md).

```python
from heimdall_client import HeimdallClient, HeimdallMCPClient

client = HeimdallClient("http://127.0.0.1:47821", agent_token, timeout=10)
# Replace HeimdallClient with HeimdallMCPClient to use the same operation over MCP.
request = client.submit_request({
    "session_id": session_id,
    "connection_id": connection_id,
    "operation_id": operation_id,
    "revision": 1,
    "parameters": {"customer_id": 7},
    "purpose": "approved support lookup",
    "idempotency_key": "support-case-123",
    "deadline_epoch": deadline_epoch,
})
request_id = request["id"]
print(request["state"])  # May be awaiting_approval; store the ID now.

# A later process can recreate the client and recover the same state and events.
client = HeimdallClient("http://127.0.0.1:47821", agent_token)
state = client.get_request(request_id)
events = client.get_events(request_id)
if state["state"] == "completed":
    page = client.get_result_page(request_id, tokenizer="cl100k_base", max_tokens=1000)
    print(page["rows"], page["coverage"])
    if page["next_cursor"]:
        next_page = client.get_result_page(request_id, cursor=page["next_cursor"],
                                           tokenizer="cl100k_base", max_tokens=1000)
```

`HeimdallError.code` reports generic REST or tool error codes; `status` is present for HTTP errors. HTTP 409 means a conflicting idempotency payload, 400 means invalid input or cursor, 413 means a result page cannot fit, and 503 means temporarily unavailable. An HTTP timeout does not cancel the operation; reconnect using the durable request ID. `cancel_request` only records the intent, so check `get_request` for the eventual outcome. An operator approves or denies through the authenticated REST endpoints, outside the agent client.

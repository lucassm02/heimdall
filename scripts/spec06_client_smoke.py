#!/usr/bin/env python3
"""Cross-channel contract checks against the running smoke service."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk" / "python"))
from sentry_client import SentryClient, SentryError, SentryMCPClient  # noqa: E402

BASE = "http://127.0.0.1:18080"


def pending(agent_token: str, approver_token: str, request_id: str, body: str) -> None:
    rest = SentryClient(BASE, agent_token)
    mcp = SentryMCPClient(BASE, agent_token)
    assert [tool["name"] for tool in mcp.list_tools()] == [
        "sentry_list_connections", "sentry_run_command", "sentry_list_operations", "sentry_open_session",
        "sentry_submit_request", "sentry_get_request", "sentry_get_events",
        "sentry_get_result_page", "sentry_cancel_request",
    ]
    try:
        mcp._request("/mcp", "POST", {"jsonrpc": "2.0", "id": 99,
                                      "method": "tools/list", "params": {}},
                     {"MCP-Protocol-Version": "2024-11-05"})
    except SentryError as error:
        assert error.status == 400 and error.code == "unsupported protocol version"
    else:
        raise AssertionError("unsupported MCP version accepted")
    payload = json.loads(body)
    assert rest.submit_request(payload)["id"] == request_id
    assert mcp.submit_request(payload)["id"] == request_id
    assert rest.get_request(request_id)["state"] == "awaiting_approval"
    assert mcp.get_request(request_id)["state"] == "awaiting_approval"
    rest_events = rest.get_events(request_id)
    assert rest_events == mcp.get_events(request_id)
    assert rest_events and all(event["id"] for event in rest_events)
    # A new MCP connection can recover the durable state without the original HTTP connection.
    assert SentryMCPClient(BASE, agent_token).get_request(request_id)["id"] == request_id
    try:
        SentryMCPClient(BASE, approver_token).submit_request(payload)
    except SentryError as error:
        assert error.code in {"forbidden", "not_found"}
    else:
        raise AssertionError("operator used an agent submission")


def result(agent_token: str, approver_token: str, request_id: str) -> None:
    rest = SentryClient(BASE, agent_token)
    mcp = SentryMCPClient(BASE, agent_token)
    assert rest.get_request(request_id)["state"] == "completed"
    assert mcp.get_request(request_id)["id"] == request_id
    assert rest.get_events(request_id) == mcp.get_events(request_id)
    rest_page = rest.get_result_page(request_id, limit=1, tokenizer="cl100k_base")
    mcp_page = mcp.get_result_page(request_id, limit=1, tokenizer="cl100k_base")
    assert rest_page["rows"] == mcp_page["rows"]
    assert rest_page["coverage"] == mcp_page["coverage"]
    assert rest_page["transform"] == mcp_page["transform"]
    assert rest_page["next_cursor"] and mcp_page["next_cursor"]
    assert rest.get_result_page(request_id, cursor=rest_page["next_cursor"])["rows"]
    # The operator has its own grant, but cannot reuse the agent's cursor.
    other = SentryMCPClient(BASE, approver_token)
    assert other.get_result_page(request_id, limit=1)["rows"] == rest_page["rows"]
    try:
        other.get_result_page(request_id, cursor=rest_page["next_cursor"])
    except SentryError as error:
        assert error.code == "invalid_request"
    else:
        raise AssertionError("cursor crossed identities")
    assert SentryMCPClient(BASE, agent_token).get_result_page(request_id)["rows"]


if __name__ == "__main__":
    mode, *args = sys.argv[1:]
    if mode == "pending":
        pending(*args)
    elif mode == "result":
        result(*args)
    else:
        raise SystemExit("expected pending or result")

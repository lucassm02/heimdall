"""Dependency-free reference client for Heimdall REST v1 and MCP 2025-11-25."""

from __future__ import annotations

import json
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

CONTRACT_VERSION = 2
MCP_PROTOCOL_VERSION = "2025-11-25"


class HeimdallError(Exception):
    def __init__(self, code: str, status: int | None = None):
        super().__init__(code)
        self.code = code
        self.status = status


class _Transport:
    def __init__(self, base_url: str, token: str, timeout: float = 10.0):
        if not base_url.startswith(("http://", "https://")) or not token or timeout <= 0:
            raise ValueError("invalid client configuration")
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    def _request(self, path: str, method: str = "GET", body: Any = None,
                 headers: dict[str, str] | None = None) -> tuple[int, Any]:
        data = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        all_headers = {"Authorization": f"Bearer {self.token}",
                       "Accept": "application/json, text/event-stream"}
        if data is not None:
            all_headers["Content-Type"] = "application/json"
        all_headers.update(headers or {})
        request = Request(self.base_url + path, data=data, headers=all_headers, method=method)
        try:
            with urlopen(request, timeout=self.timeout) as response:
                raw = response.read()
                return response.status, json.loads(raw) if raw else None
        except HTTPError as error:
            try:
                payload = json.loads(error.read())
                code = payload.get("code") or payload.get("error", {}).get("message")
            except (ValueError, AttributeError):
                code = None
            raise HeimdallError(str(code or "http_error"), error.code) from error
        except (URLError, TimeoutError) as error:
            raise HeimdallError("unavailable") from error


class HeimdallClient(_Transport):
    """REST client. Recreate it after a disconnect; request IDs remain durable."""

    def submit_request(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("/v1/requests", "POST", payload)[1]

    def get_request(self, request_id: str) -> dict[str, Any]:
        return self._request(f"/v1/requests/{request_id}")[1]

    def get_events(self, request_id: str) -> list[dict[str, Any]]:
        return self._request(f"/v1/requests/{request_id}/events")[1]

    def get_result_page(self, request_id: str, **options: Any) -> dict[str, Any]:
        query = urlencode({key: value for key, value in options.items() if value is not None})
        suffix = f"?{query}" if query else ""
        return self._request(f"/v1/results/{request_id}/page{suffix}")[1]

    def cancel_request(self, request_id: str) -> bool:
        return self._request(f"/v1/requests/{request_id}/cancel", "POST")[0] == 202


class HeimdallMCPClient(_Transport):
    """Stateless MCP tools using the declared 2025-11-25 Streamable HTTP version."""

    def __init__(self, base_url: str, token: str, timeout: float = 10.0):
        super().__init__(base_url, token, timeout)
        self._next_id = 0
        initialized = self._rpc("initialize", {
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {"name": "heimdall-python", "version": "0.1.0"},
        }, with_version=False)
        if initialized.get("protocolVersion") != MCP_PROTOCOL_VERSION:
            raise HeimdallError("unsupported_protocol")
        self._request("/mcp", "POST", {
            "jsonrpc": "2.0", "method": "notifications/initialized",
        }, {"MCP-Protocol-Version": MCP_PROTOCOL_VERSION})

    def _rpc(self, method: str, params: dict[str, Any],
             with_version: bool = True) -> dict[str, Any]:
        self._next_id += 1
        headers = {"MCP-Protocol-Version": MCP_PROTOCOL_VERSION} if with_version else {}
        _, response = self._request("/mcp", "POST", {
            "jsonrpc": "2.0", "id": self._next_id,
            "method": method, "params": params,
        }, headers)
        if response.get("id") != self._next_id:
            raise HeimdallError("invalid_response")
        if "error" in response:
            raise HeimdallError(response["error"].get("message", "protocol_error"))
        return response["result"]

    def list_tools(self) -> list[dict[str, Any]]:
        return self._rpc("tools/list", {})["tools"]

    def _tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        result = self._rpc("tools/call", {"name": name, "arguments": arguments})
        data = json.loads(result["content"][0]["text"])
        if result.get("isError"):
            raise HeimdallError(data["code"])
        return data

    def submit_request(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._tool("heimdall_submit_request", payload)

    def get_request(self, request_id: str) -> dict[str, Any]:
        return self._tool("heimdall_get_request", {"request_id": request_id})

    def get_events(self, request_id: str) -> list[dict[str, Any]]:
        return self._tool("heimdall_get_events", {"request_id": request_id})["events"]

    def get_result_page(self, request_id: str, **options: Any) -> dict[str, Any]:
        return self._tool("heimdall_get_result_page", {"request_id": request_id, **options})

    def cancel_request(self, request_id: str) -> bool:
        return self._tool("heimdall_cancel_request", {"request_id": request_id})["accepted"]

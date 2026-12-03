"""Strict local model stub for metadata-only advisory smoke tests."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/v1/analyze":
            self.send_error(404)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 4096:
                raise ValueError("invalid request size")
            metadata = json.loads(self.rfile.read(length))
            expected = {
                "contract_version", "connector_kind", "deterministic_level",
                "capacity", "scope", "effect", "reason_codes",
            }
            if set(metadata) != expected or metadata["contract_version"] != 1:
                raise ValueError("unexpected metadata")
            if metadata["connector_kind"] != "postgres":
                raise ValueError("unexpected connector")
            response = json.dumps({
                "level": "high",
                "confidence": 0.75,
                "reason_codes": ["fixture_disagreement"],
            }).encode()
        except (ValueError, TypeError, KeyError, json.JSONDecodeError):
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def log_message(self, format_string, *args):
        return


if __name__ == "__main__":
    port = int(os.environ.get("SENTRY_TEST_RISK_ADVISOR_PORT", "18087"))
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()

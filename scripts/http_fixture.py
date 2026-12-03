"""Controlled loopback REST target for the HTTP connector smoke suite."""

import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    writes = 0
    leak_hits = 0

    def log_message(self, _format, *_args):
        pass

    def reply(self, status, data, headers=None):
        payload = json.dumps(data, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        try:
            self.wfile.write(payload)
        except BrokenPipeError:
            pass

    def authorized(self):
        return self.headers.get("Authorization") == f"Bearer {os.environ.get('HTTP_FIXTURE_SECRET', 'http-smoke-secret')}"

    def do_GET(self):
        if self.path == "/metrics":
            return self.reply(200, {"writes": self.writes, "leak_hits": self.leak_hits})
        if self.path == "/leak":
            Handler.leak_hits += 1
            return self.reply(200, {"status": "leaked"})
        if not self.authorized():
            return self.reply(403, {"status": "forbidden"})
        if self.path.startswith("/api/orders?id="):
            return self.reply(200, {"status": "open"})
        if self.path == "/api/redirect":
            return self.reply(302, {"status": "redirect"}, {"Location": "http://127.0.0.1:18081/leak"})
        return self.reply(404, {"status": "missing"})

    def do_POST(self):
        if not self.authorized():
            return self.reply(403, {"status": "forbidden"})
        size = int(self.headers.get("Content-Length", "0"))
        if size > 4096:
            return self.reply(413, {"status": "too_large"})
        body = json.loads(self.rfile.read(size))
        if self.path not in ("/api/orders", "/api/slow") or not isinstance(body.get("id"), int):
            return self.reply(400, {"status": "bad_request"})
        Handler.writes += 1
        if self.path == "/api/slow":
            time.sleep(1.2)
        return self.reply(200, {"status": "written"})


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", int(os.environ.get("HTTP_FIXTURE_PORT", "18081"))), Handler).serve_forever()

#!/usr/bin/env bash
set -euo pipefail

python3 - <<'PY'
import os
import socket
import time

def connect(port):
    for attempt in range(30):
        try:
            return socket.create_connection(("127.0.0.1", port), timeout=2)
        except OSError:
            time.sleep(.2)
    raise RuntimeError(f"fixture port {port} unavailable")

def resp(*parts):
    return b"*%d\r\n" % len(parts) + b"".join(b"$%d\r\n" % len(part) + part + b"\r\n" for part in parts)

redis_port = int(os.environ["HEIMDALL_TEST_REDIS_PORT"])
with connect(redis_port) as sock:
    sock.sendall(resp(b"AUTH", b"HeimdallRedis2026"))
    auth = sock.recv(128)
    if auth.startswith(b"-ERR AUTH"):
        sock.sendall(resp(b"CONFIG", b"SET", b"requirepass", b"HeimdallRedis2026"))
        assert sock.recv(128).startswith(b"+OK")
        sock.sendall(resp(b"AUTH", b"HeimdallRedis2026"))
        auth = sock.recv(128)
    assert auth.startswith(b"+OK")
    for key, value in ((b"orders:7", b"open"), (b"orders:8", b"paid"), (b"orders:wide", b"x" * 20000)):
        sock.sendall(resp(b"SET", key, value))
        assert sock.recv(128).startswith(b"+OK")

memcached_port = int(os.environ["HEIMDALL_TEST_MEMCACHED_PORT"])
with connect(memcached_port) as sock:
    for key, value in (("orders:7", b"open"), ("orders:8", b"paid"), ("orders:wide", b"x" * 20000)):
        sock.sendall(f"set {key} 0 0 {len(value)}\r\n".encode() + value + b"\r\n")
        assert sock.recv(128).startswith(b"STORED")
print("Key-value conformance fixtures ready")
PY

#!/usr/bin/env bash
set -euo pipefail

python3 - <<'PY'
import json
import os
import time
from urllib.request import Request, urlopen

port = int(os.environ["HEIMDALL_TEST_ELASTICSEARCH_PORT"])
root = f"http://127.0.0.1:{port}"
def call(method, path, body=None):
    data = None if body is None else body.encode()
    req = Request(root + path, data=data, method=method, headers={"Content-Type":"application/json"})
    with urlopen(req, timeout=10) as response:
        return json.load(response)

for attempt in range(60):
    try:
        call("GET", "/_cluster/health")
        break
    except Exception:
        time.sleep(.5)
else:
    raise RuntimeError("Elasticsearch did not become healthy")

try:
    call("DELETE", "/orders-test")
except Exception:
    pass
call("PUT", "/orders-test", json.dumps({"mappings":{"properties":{"customer_id":{"type":"long"},"status":{"type":"keyword","ignore_above":1024},"paid":{"type":"boolean"}}}}))
records = [
    {"customer_id":7,"status":"open","paid":False},
    {"customer_id":7,"status":"paid","paid":True},
    {"customer_id":8,"status":"open","paid":False},
    {"customer_id":99,"status":"x" * 100000,"paid":False},
]
bulk = "".join(json.dumps({"index":{"_index":"orders-test"}}) + "\n" + json.dumps(record) + "\n" for record in records)
req = Request(root + "/_bulk?refresh=true", data=bulk.encode(), method="POST", headers={"Content-Type":"application/x-ndjson"})
with urlopen(req, timeout=10) as response:
    result = json.load(response)
assert not result["errors"]
print("Elasticsearch conformance fixture ready")
PY

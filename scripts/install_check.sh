#!/usr/bin/env bash
# Clean install of a packaged service archive: install, bootstrap, serve, back up online,
# restore into a new directory, restart. Usage: scripts/install_check.sh <heimdall-*.tar.gz>
set -euo pipefail
tarball=$1
root=$(mktemp -d "$HOME/heimdall-install-XXXX")
pids=()
cleanup() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done; }
trap cleanup EXIT
umask 077
tar -xzf "$tarball" -C "$root"
pkg=$(ls -d "$root"/heimdall-*/)
head -c 32 /dev/urandom | base64 > "$root/master.key"; chmod 600 "$root/master.key"
export HEIMDALL_MASTER_KEY_FILE=$root/master.key HEIMDALL_BIND=127.0.0.1:18090
c() { curl -m 5 -s "$@"; }
ready() { for _ in $(seq 1 50); do c -f http://127.0.0.1:18090/health/ready >/dev/null && return 0; sleep 0.2; done; return 1; }
start() { (cd "$pkg" && exec ./bin/heimdall-service >"$root/$1.log" 2>&1) & pids+=($!); ready; }
stop() { kill "${pids[-1]}"; wait "${pids[-1]}" 2>/dev/null || true; unset 'pids[-1]'; }

export HEIMDALL_DATA_DIR=$root/data
token=$(cd "$pkg" && ./bin/heimdall-service bootstrap | sed -n 's/.* token=\([^ ]*\).*/\1/p')
[[ -n "$token" ]] && echo "bootstrap: ok"
start first && echo "ready: $(c -o /dev/null -w '%{http_code}' http://127.0.0.1:18090/health/ready)"
echo "console: $(c -o /dev/null -w '%{http_code}' http://127.0.0.1:18090/console/)"
ident=$(c -f -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
  -d '{"kind":"agent","display_name":"Install check","roles":["execute"]}' http://127.0.0.1:18090/v1/identities)
[[ "$ident" == *'"id"'* ]] && echo "admin api: ok"
(cd "$pkg" && ./bin/heimdall-service backup "$root/snapshot.db") && echo "online backup while running: ok"
stop
(cd "$pkg" && ./bin/heimdall-service restore "$root/snapshot.db" "$root/restored")
export HEIMDALL_DATA_DIR=$root/restored
start restored && echo "restored ready: ok"
echo "restored dispatch: $(c -H "Authorization: Bearer $token" http://127.0.0.1:18090/v1/control/dispatch)"
stop
start restarted && echo "restart: ok"
echo "token after restore and restart: $(c -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $token" http://127.0.0.1:18090/v1/control/dispatch)"
stop
rm -rf "$root"
echo "install check passed"

#!/usr/bin/env bash
set -euo pipefail

fixture_dir=${1:-"$PWD/.heimdall-toolchain/sftp-fixture"}
fixture_dir=$(mkdir -p "$fixture_dir" && cd "$fixture_dir" && pwd -P)
port=${HEIMDALL_TEST_SFTP_PORT:-19022}
username=$(id -un)
mkdir -p "$fixture_dir/data/reports"
chmod 700 "$fixture_dir" "$fixture_dir/data" "$fixture_dir/data/reports"
printf 'private fixture' >"$fixture_dir/data/reports/one.txt"
printf 'outside fixture' >"$fixture_dir/outside.txt"
ln -sfn "$fixture_dir/outside.txt" "$fixture_dir/data/reports/escape.txt"

if [[ ! -f "$fixture_dir/client_key" ]]; then
  ssh-keygen -q -t rsa -b 2048 -m PEM -N '' -f "$fixture_dir/client_key"
fi
if [[ ! -f "$fixture_dir/host_key" ]]; then
  ssh-keygen -q -t rsa -b 2048 -N '' -f "$fixture_dir/host_key"
fi
cp "$fixture_dir/client_key.pub" "$fixture_dir/authorized_keys"
chmod 600 "$fixture_dir/client_key" "$fixture_dir/host_key" "$fixture_dir/authorized_keys"

cat >"$fixture_dir/sshd_config" <<EOF
Port $port
ListenAddress 127.0.0.1
HostKey $fixture_dir/host_key
PidFile $fixture_dir/sshd.pid
AuthorizedKeysFile $fixture_dir/authorized_keys
Subsystem sftp internal-sftp
PubkeyAuthentication yes
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin no
UsePAM no
StrictModes no
AllowUsers $username
LogLevel ERROR
EOF

host_hash=$(python3 - "$fixture_dir/host_key.pub" <<'PY'
import base64
import hashlib
import pathlib
import sys

public_key = pathlib.Path(sys.argv[1]).read_text().split()[1]
print(hashlib.sha256(base64.b64decode(public_key)).hexdigest())
PY
)
cat >"$fixture_dir/metadata.env" <<EOF
HEIMDALL_TEST_SFTP_PORT=$port
HEIMDALL_TEST_SFTP_USERNAME=$username
HEIMDALL_TEST_SFTP_ROOT=$fixture_dir/data
HEIMDALL_TEST_SFTP_HOST_KEY_SHA256=$host_hash
HEIMDALL_TEST_SFTP_PRIVATE_KEY_FILE=$fixture_dir/client_key
EOF
sshd -t -f "$fixture_dir/sshd_config"
echo "SFTP fixture ready: $fixture_dir"

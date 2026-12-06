#!/usr/bin/env bash
set -euo pipefail

[[ $# -eq 2 ]] || { echo 'usage: scripts/package_service.sh <version> <output-directory>' >&2; exit 2; }
version=$1
output_dir=$2
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[a-z0-9.]+)?$ ]] || { echo 'invalid version' >&2; exit 2; }
python3 - "$version" <<'PY'
import json, sys, tomllib
expected = sys.argv[1]
versions = {
    'workspace': tomllib.load(open('Cargo.toml', 'rb'))['workspace']['package']['version'],
    'console': json.load(open('console/package.json'))['version'],
    'desktop': json.load(open('console/src-tauri/tauri.conf.json'))['version'],
    'desktop_crate': tomllib.load(open('console/src-tauri/Cargo.toml', 'rb'))['package']['version'],
}
if any(value != expected for value in versions.values()):
    raise SystemExit(f'version mismatch: {versions}')
PY
build_dir="${CARGO_TARGET_DIR:-$PWD/target}/release"
[[ -x "$build_dir/heimdall-service" && -x "$build_dir/heimdall-worker" && -f console/dist/index.html ]] || {
  echo 'build release binaries and browser assets before packaging' >&2; exit 2;
}
umask 077
mkdir -p "$output_dir"
output_dir=$(realpath "$output_dir")
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
package="heimdall-$version-linux-$(uname -m)"
mkdir -p "$stage/$package/bin" "$stage/$package/console/dist" "$stage/$package/docs"
cp "$build_dir/heimdall-service" "$build_dir/heimdall-worker" "$stage/$package/bin/"
cp -a console/dist/. "$stage/$package/console/dist/"  # the service default, relative to the package root
cp README.md LICENSE "$stage/$package/"
cp docs/operations/operator-guide.md "$stage/$package/docs/operator-guide.md"
cp docs/connectors/*.md "$stage/$package/docs/"
tar --sort=name --mtime='@0' --owner=0 --group=0 --numeric-owner -C "$stage" -czf "$output_dir/$package.tar.gz" "$package"
sha256sum "$output_dir/$package.tar.gz" > "$output_dir/$package.tar.gz.sha256"
echo "$output_dir/$package.tar.gz"

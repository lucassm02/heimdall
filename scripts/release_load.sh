#!/usr/bin/env bash
set -euo pipefail

# Sanitized, reproducible load samples for the release gate. The raw SQL URL is
# accepted through the environment and is never written to the result bundle.
[[ -n "${HEIMDALL_TEST_PG_URL:-}" ]] || { echo 'HEIMDALL_TEST_PG_URL is required' >&2; exit 2; }
[[ $# -eq 1 ]] || { echo 'usage: scripts/release_load.sh <private-output-directory>' >&2; exit 2; }
umask 077
output_dir=$1
mkdir -p "$output_dir"
output_dir=$(realpath "$output_dir")
repetitions=${HEIMDALL_LOAD_REPETITIONS:-3}
[[ "$repetitions" =~ ^[0-9]+$ && "$repetitions" -ge 1 ]] || { echo 'invalid HEIMDALL_LOAD_REPETITIONS' >&2; exit 2; }
profile=${HEIMDALL_BUILD_PROFILE:-debug}
build_dir="${CARGO_TARGET_DIR:-$PWD/target}/$profile"
cargo build --workspace --locked $([[ "$profile" == release ]] && echo --release)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

python3 - "$output_dir/metadata.json" <<'PY'
import json, os, platform, subprocess, sys
mem_kib = 0
for line in open('/proc/meminfo'):
    if line.startswith('MemTotal:'):
        mem_kib = int(line.split()[1]); break
cpu_model = ''
for line in open('/proc/cpuinfo'):
    if line.startswith('model name'):
        cpu_model = line.split(':', 1)[1].strip(); break
def command(*args):
    return subprocess.check_output(args, text=True).strip()
data = {
    'commit': command('git', 'rev-parse', 'HEAD'),
    'rustc': command('rustc', '--version'),
    'architecture': platform.machine(),
    'kernel': platform.release(),
    'logical_cpus': os.cpu_count(),
    'cpu_model': cpu_model,
    'memory_kib': mem_kib,
    'network': 'loopback',
    'gateway_dispatch_slots': 2,
    'gateway_max_result_bytes': 16777216,
    'output_rows_per_request': 100000,
    'repetitions_per_mode_and_scale': int(os.environ.get('HEIMDALL_LOAD_REPETITIONS', '3')),
    'modes': ['minimal_projection', 'masked_status'],
}
with open(sys.argv[1], 'w') as file:
    json.dump(data, file, indent=2, sort_keys=True)
PY
: > "$output_dir/raw.jsonl"

for dataset_rows in 100000 1000000 10000000; do
  seeded=0
  for mode in minimal_projection masked_status; do
    status_action=allow
    if [[ "$mode" == masked_status ]]; then status_action=mask; fi
    for ((run=1; run<=repetitions; run++)); do
      echo "load: dataset=$dataset_rows mode=$mode run=$run/$repetitions" >&2
      if ! HEIMDALL_TEST_BULK_ROWS="$dataset_rows" \
          HEIMDALL_TEST_BULK_OUTPUT_ROWS=100000 \
          HEIMDALL_SKIP_PG_SEED="$seeded" \
          HEIMDALL_BENCH_STATUS_ACTION="$status_action" \
          HEIMDALL_TEST_WAIT_LOOPS=300 \
          bash scripts/smoke.sh >"$scratch/smoke.log" 2>&1; then
        echo "smoke failed for dataset=$dataset_rows mode=$mode run=$run; local log: $scratch/smoke.log" >&2
        trap - EXIT
        exit 1
      fi
      seeded=1
      "$build_dir/heimdall-pg-fixture" profile "$HEIMDALL_TEST_PG_URL" >"$scratch/profile.json"
      "$build_dir/heimdall-pg-fixture" bench "$HEIMDALL_TEST_PG_URL" 100000 >"$scratch/direct.json"
      python3 - "$output_dir/raw.jsonl" "$dataset_rows" "$mode" "$run" "$scratch/smoke.log" "$scratch/profile.json" "$scratch/direct.json" <<'PY'
import json, re, sys
output, dataset, mode, run, log_path, profile_path, direct_path = sys.argv[1:]
log = open(log_path).read()
line = next((line for line in log.splitlines() if line.startswith('inspection benchmark: ')), None)
if line is None: raise SystemExit('missing gateway benchmark result')
metrics = {key: int(value) for key, value in re.findall(r'(\w+)=(\d+)', line)}
profile = json.load(open(profile_path))
assert profile['dataset_rows'] == int(dataset)
record = {
    'dataset_rows': int(dataset), 'mode': mode, 'run': int(run),
    'gateway': metrics, 'direct': json.load(open(direct_path)),
    'postgres': profile,
}
with open(output, 'a') as file: file.write(json.dumps(record, sort_keys=True) + '\n')
PY
    done
  done
done

python3 - "$output_dir/raw.jsonl" "$output_dir/summary.json" <<'PY'
import json, math, sys
rows = [json.loads(line) for line in open(sys.argv[1])]
def percentile(values, percent):
    values = sorted(values)
    index = (len(values) - 1) * percent / 100
    lo, hi = math.floor(index), math.ceil(index)
    return round(values[lo] + (values[hi] - values[lo]) * (index - lo), 2)
summary = {}
for dataset in (100000, 1000000, 10000000):
    for mode in ('minimal_projection', 'masked_status'):
        group = [row for row in rows if row['dataset_rows'] == dataset and row['mode'] == mode]
        total = [row['gateway']['execution_ms'] for row in group]
        first = [row['gateway']['first_safe_ms'] for row in group]
        delivery = [row['gateway']['delivery_ms'] for row in group]
        direct = [row['direct']['total_ms'] for row in group]
        summary[f'{dataset}:{mode}'] = {
            'samples': len(group),
            'gateway_first_safe_ms': {f'p{p}': percentile(first, p) for p in (50, 95, 99)},
            'gateway_total_ms': {f'p{p}': percentile(total, p) for p in (50, 95, 99)},
            'gateway_delivery_ms': {f'p{p}': percentile(delivery, p) for p in (50, 95, 99)},
            'direct_total_ms': {f'p{p}': percentile(direct, p) for p in (50, 95, 99)},
            'gateway_peak_service_rss_kib': max(row['gateway']['peak_service_rss_kib'] for row in group),
            'gateway_peak_worker_rss_kib': max(row['gateway']['peak_worker_rss_kib'] for row in group),
            'gateway_mean_rows_per_second': round(sum(row['gateway']['rows'] * 1000 / row['gateway']['execution_ms'] for row in group) / len(group), 2),
        }
with open(sys.argv[2], 'w') as file: json.dump(summary, file, indent=2, sort_keys=True)
PY
echo "sanitized load results: $output_dir" >&2

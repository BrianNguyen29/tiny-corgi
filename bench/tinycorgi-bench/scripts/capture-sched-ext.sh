#!/usr/bin/env bash
# Capture a paired benchmark arm with an operator-selected kernel scheduler already active.
set -euo pipefail
umask 077
cli=$(realpath -- "${1:?path to tinycorgi}")
out=${2:?new evidence directory}
expected=${3:?disabled or the expected scheduler ops name}
shift 3
[[ ${1:-} == -- ]] || { printf 'expected -- before benchmark command\n' >&2; exit 64; }
shift
[[ $# -gt 0 ]] || { printf 'expected benchmark command\n' >&2; exit 64; }
mkdir -- "$out"
"$cli" doctor --json > "$out/before.json"
check_mode() {
    python3 - "$1" "$expected" <<'PY'
import json, sys

info, expected = sys.argv[1:]
with open(info) as file:
    controls = (json.load(file).get('cgroup') or {}).get('latency_controls') or {}
state, ops = controls.get('sched_ext_state'), controls.get('sched_ext_ops')
if expected == 'disabled':
    sys.exit(0 if state == 'disabled' else 1)
sys.exit(0 if state == 'enabled' and ops == expected else 1)
PY
}
if ! check_mode "$out/before.json"; then
    printf '%s\n' '{"status":"INCOMPLETE","reason":"requested sched_ext state/ops were not confirmed"}' > "$out/status.json"
    exit 0
fi
printf '%s\0' "$@" > "$out/argv.nul"
status=0
"$@" > "$out/stdout.log" 2> "$out/stderr.log" || status=$?
"$cli" doctor --json > "$out/after.json"
if ! check_mode "$out/after.json"; then
    printf '%s\n' '{"status":"INCOMPLETE","reason":"sched_ext state/ops changed during the run"}' > "$out/status.json"
else
    printf '{"status":"RECORDED","benchmark_exit":%d}\n' "$status" > "$out/status.json"
fi
exit "$status"

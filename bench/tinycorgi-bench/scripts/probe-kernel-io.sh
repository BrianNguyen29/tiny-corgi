#!/usr/bin/env bash
# Compare matched peer I/O weights or latency targets on a delegated Linux user manager.
set -euo pipefail
umask 077
cli=$(realpath -- "${1:?path to tinycorgi}")
mkdir -- "${2:?new output/work directory on the test device}"
cd -- "$2"
work=$PWD
repo=${TINYCORGI_IO_REPO:-}
if [[ -n "$repo" ]]; then
    repo=$(realpath "$repo")
    git -C "$repo" rev-parse HEAD > fixture-revision
    test -z "$(git -C "$repo" status --porcelain)"
    test -f "$repo/.git/index"
    test "$(stat -c %d "$work")" = "$(stat -c %d "$repo")"
fi
export TINYCORGI_IO_REPO="$repo"
background=${TINYCORGI_IO_BACKGROUND:-cargo}
if [[ "$background" != cargo && ( "$background" != fio || -z "$repo" ) ]]; then
    printf '%s\n' 'TINYCORGI_IO_BACKGROUND must be cargo, or fio with TINYCORGI_IO_REPO' >&2
    exit 64
fi
export TINYCORGI_IO_BACKGROUND="$background"
if [[ "$background" == fio ]] && ! command -v fio >/dev/null; then
    printf '%s\n' '{"status":"INCOMPLETE","reason":"fio is unavailable"}' > report.json
    exit 0
fi
latency_ms=${TINYCORGI_IO_LATENCY_MS:-}
if [[ -n "$latency_ms" && ! "$latency_ms" =~ ^[1-9][0-9]{0,3}$ ]]; then
    printf 'TINYCORGI_IO_LATENCY_MS must be between 1 and 9999\n' >&2
    exit 64
fi
treatment_weight=${TINYCORGI_IO_TREATMENT_WEIGHT:-1000}
if [[ ! "$treatment_weight" =~ ^[1-9][0-9]{0,4}$ ]] || (( treatment_weight > 10000 )); then
    printf '%s\n' 'TINYCORGI_IO_TREATMENT_WEIGHT must be between 1 and 10000' >&2
    exit 64
fi
load_writes=${TINYCORGI_IO_LOAD_WRITES:-160}
if [[ ! "$load_writes" =~ ^[1-9][0-9]{0,3}$ ]]; then
    printf '%s\n' 'TINYCORGI_IO_LOAD_WRITES must be between 1 and 9999' >&2
    exit 64
fi
"$cli" doctor --json > host.json
controller=$(python3 - "$latency_ms" <<'PY'
import json, sys
from pathlib import Path
info = json.loads(Path('host.json').read_text()).get('cgroup') or {}
controls = info.get('latency_controls') or {}
required = 'io_latency_exposed' if sys.argv[1] else 'io_weight_exposed'
device = controls.get('workspace_queue_device')
if device and controls.get(required) and controls.get('io_stat_readable'):
    cost = Path('/sys/fs/cgroup/io.cost.qos')
    try:
        cost_row = next((line for line in cost.read_text().splitlines() if line.startswith(device + ' ')), None)
    except OSError:
        cost_row = None
    Path('device.json').write_text(json.dumps(dict(workspace_device=controls['workspace_block_device'],
                                                  queue_device=device,
                                                  queue_scheduler=controls['workspace_queue_scheduler'],
                                                  io_cost_qos=cost_row)))
    print(device)
PY
)
if [[ -z "$controller" ]]; then
    printf '%s\n' '{"status":"INCOMPLETE","reason":"missing requested delegated I/O control, readable io.stat or workspace block device"}' > report.json
    exit 0
fi
suffix=$(basename "$(mktemp -d "$work/units.XXXXXX")" | tr '.' '_')
slice="tinycorgi_io_${suffix}.slice"
probe="${slice%.slice}_probe.scope"
load="${slice%.slice}_load.scope"
unit_dir="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}/systemd/user"
mkdir -p -- "$unit_dir"
slice_file="$unit_dir/$slice"
(set -o noclobber; printf '[Slice]\nIOAccounting=yes\n' > "$slice_file")
cleanup() {
    systemctl --user stop "$probe" "$load" "$slice" >/dev/null 2>&1 || true
    rm -f -- "$slice_file"
    systemctl --user daemon-reload >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Each writer uses a private file and an identical fixed count of writes/fsyncs in every arm.
python_tool="$work/io_fixture.py"
cat > "$python_tool" <<'PY'
import json
import os
import subprocess
import sys
import time
from pathlib import Path

role = sys.argv[1]
background = os.environ['TINYCORGI_IO_BACKGROUND']
if role == 'sample':
    parent, device, probe, load = sys.argv[2:]
    while True:
        scopes = {}
        for scope in (probe, load):
            try:
                root = Path(parent) / scope
                all_stats = (root / 'io.stat').read_text().splitlines()
                stat = next((line for line in all_stats if line.split()[0] == device), None)
                fields = dict(stat=stat, all_device_rows=all_stats)
                for name in ('weight', 'latency'):
                    path = root / ('io.' + name)
                    if path.exists():
                        fields[name] = path.read_text().strip()
                pressure = root / 'io.pressure'
                if pressure.is_file():
                    fields['pressure_us'] = {
                        row.split()[0]: int(row.rsplit('total=', 1)[1])
                        for row in pressure.read_text().splitlines()
                    }
                scopes[scope] = fields
            except FileNotFoundError:
                scopes[scope] = None
        disk = next((row.split()[3:] for row in Path('/proc/diskstats').read_text().splitlines()
                     if ':'.join(row.split()[:2]) == device), [])
        print(json.dumps(dict(ns=time.monotonic_ns(), scopes=scopes,
                              disk_inflight=int(disk[8]) if len(disk) >= 11 else None,
                              disk_busy_ms=int(disk[9]) if len(disk) >= 11 else None,
                              disk_weighted_ms=int(disk[10]) if len(disk) >= 11 else None)), flush=True)
        if (Path.cwd() / 'done').exists():
            break
        time.sleep(0.025 if background == 'fio' else 0.1)
    sys.exit(0)

barrier = Path.cwd() / ('release-load' if background == 'fio' and role == 'load' else 'release')
(Path.cwd() / ('ready-' + role)).touch()
start = time.monotonic()
while not barrier.exists():
    if time.monotonic() - start > (30 if background == 'fio' else 10):
        sys.exit('peer failed to become ready')
    time.sleep(0.01)
repo = os.environ['TINYCORGI_IO_REPO']
started = time.monotonic_ns()
samples = []
block = 0
if repo:
    if role == 'probe':
        with open(Path(repo) / '.git/index', 'rb') as index:
            for _ in range(160):
                # Evict only the campaign checkout's index before timing Git.
                os.posix_fadvise(index.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                before = time.monotonic_ns()
                subprocess.run(['git', '-C', repo, '--no-optional-locks', 'status', '--porcelain',
                                '--untracked-files=no'], check=True, stdout=subprocess.DEVNULL)
                samples.append((before, time.monotonic_ns()))
    elif background == 'fio':
        subprocess.run(['fio', '--name=queue-load', '--filename=load.data', '--size=128m',
                        '--rw=randwrite', '--bs=128k', '--direct=1', '--ioengine=libaio', '--iodepth=32',
                        '--io_size=2g', '--output-format=json', '--output=fio.json'], check=True)
        samples.append((started, time.monotonic_ns()))
    else:
        subprocess.run(['cargo', '+1.100.0', 'build', '--offline', '--locked', '-p', 'tinycorgi', '-j', '4'],
                       check=True, cwd=repo, stdout=sys.stderr, env={**os.environ,
                           'CARGO_TARGET_DIR': str(Path.cwd() / 'target'), 'CARGO_INCREMENTAL': '0',
                           'CARGO_PROFILE_DEV_DEBUG': '0'})
        samples.append((started, time.monotonic_ns()))
else:
    count, block = (160, 4096) if role == 'probe' else (int(sys.argv[2]), 1024**2)
    payload = bytes(block)
    with open(role + '.data', 'wb', buffering=0) as output:
        for _ in range(count):
            before = time.monotonic_ns()
            if output.write(payload) != len(payload):
                sys.exit('short write')
            os.fsync(output.fileno())
            samples.append((before, time.monotonic_ns()))
finished = time.monotonic_ns()
print(json.dumps(dict(started_ns=started, finished_ns=finished, block_bytes=block, samples_ns=samples,
                      latencies_ns=[end - start for start, end in samples])))
# Keep counters readable long enough for the parent to capture the final device row.
time.sleep(0.4)
PY

systemctl --user daemon-reload
systemctl --user start "$slice"
parent="/sys/fs/cgroup$(systemctl --user show --property=ControlGroup --value "$slice")"
control_file=io.weight
if [[ -n "$latency_ms" ]]; then control_file=io.latency; fi
if [[ ! -r "$parent/io.stat" || ! -r "$parent/$control_file" ]]; then
    printf '%s\n' '{"status":"INCOMPLETE","reason":"I/O controller unavailable at the dedicated slice"}' > report.json
    exit 0
fi
command_timeout=35
sampler_timeout=45
if [[ -n "$repo" ]]; then command_timeout=240; sampler_timeout=255; fi
for pair in 1 2 3 4; do
    order=(control treatment)
    if (( pair % 2 == 0 )); then order=(treatment control); fi
    if [[ -n "$repo" ]]; then
        if (( pair % 2 == 0 )); then order+=(idle); else order=(idle "${order[@]}"); fi
    fi
    for policy in "${order[@]}"; do
        probe_properties=(-p IOWeight=100)
        if [[ "$policy" == treatment ]]; then
            if [[ -n "$latency_ms" ]]; then
                probe_properties+=(-p "IODeviceLatencyTargetSec=/dev/block/$controller ${latency_ms}ms")
            else
                probe_properties=(-p "IOWeight=$treatment_weight")
            fi
        fi
        arm="$work/pair-$pair-$policy"
        mkdir "$arm"
        (
            cd "$arm"
            timeout "$sampler_timeout" python3 -u "$python_tool" sample "$parent" "$controller" "$probe" "$load" > io-stat.jsonl &
            sampler_pid=$!
            timeout "$command_timeout" systemd-run --user --scope --quiet --unit="$probe" --slice="$slice" "${probe_properties[@]}" python3 "$python_tool" probe > probe.json 2> probe.stderr &
            probe_pid=$!
            if [[ "$policy" != idle ]]; then
                if [[ "$background" == fio ]]; then fallocate -l 128M load.data; fi
                timeout "$command_timeout" systemd-run --user --scope --quiet --unit="$load" --slice="$slice" -p IOWeight=100 python3 "$python_tool" load "$load_writes" > load.json 2> load.stderr &
                load_pid=$!
            else
                touch ready-load
            fi
            for (( attempt=0; attempt<100; attempt++ )); do
                [[ -f ready-probe && -f ready-load ]] && break
                sleep 0.05
            done
            if [[ -f ready-probe && -f ready-load ]]; then
                if [[ "$background" == fio && "$policy" != idle ]]; then
                    touch release-load
                    for (( attempt=0; attempt<1000; attempt++ )); do
                        # Wait for the same 256 MiB of device writes before timing Git in each arm.
                        if awk -v dev="$controller" '$1 == dev { for (i=2; i<=NF; i++) if ($i ~ /^wbytes=/ && substr($i, 8)+0 >= 268435456) found=1 } END { exit !found }' "$parent/$load/io.stat" 2>/dev/null; then
                            touch release
                            break
                        fi
                        sleep 0.02
                    done
                else
                    touch release
                fi
            fi
            probe_status=0
            load_status=0
            wait "$probe_pid" || probe_status=$?
            if [[ "$policy" != idle ]]; then wait "$load_pid" || load_status=$?; fi
            touch ./done
            wait "$sampler_pid"
            printf '%s %s\n' "$probe_status" "$load_status" > statuses
            systemctl --user stop "$probe" "$load" >/dev/null 2>&1 || true
            rm -f -- probe.data load.data
            if [[ -n "$repo" ]]; then
                test ! -d "$parent/$load"
                rm -rf -- "$arm/target"
            fi
        )
    done
done
python3 - "$controller" "$probe" "$load" "$latency_ms" "$treatment_weight" "$repo" "$background" <<'PY'
import json, math, sys
from pathlib import Path

device, probe_scope, load_scope, latency_ms, treatment_weight, repo, background = sys.argv[1:]


def p95(samples):
    ordered = sorted(samples)
    return ordered[math.ceil(0.95 * (len(ordered) - 1))]


arms = {}
for path in sorted(Path.cwd().glob('pair-*')):
    _, number, policy = path.name.split('-')
    pair = int(number)
    weight = int(treatment_weight) if policy == 'treatment' and not latency_ms else 100
    target = 1000 * int(latency_ms) if policy == 'treatment' and latency_ms else None
    data = dict(pair=pair, policy=policy, probe_weight=weight, probe_latency_target_us=target, eligible=False)
    arms[(pair, policy)] = data
    try:
        if (path / 'statuses').read_text().split() != ['0', '0']:
            raise ValueError('peer workload failed')
        probe = json.loads((path / 'probe.json').read_text())
        if len(probe['latencies_ns']) != 160:
            raise ValueError('incomplete foreground samples')
        stats = [json.loads(line) for line in (path / 'io-stat.jsonl').read_text().splitlines()]
        roles = [(probe_scope, weight, 'probe')]
        if policy != 'idle':
            roles.append((load_scope, 100, 'load'))
        for role, expected, label in roles:
            rows = [sample['scopes'][role] for sample in stats
                    if sample['scopes'][role] and sample['scopes'][role]['stat']]
            counters = [dict(field.split('=') for field in row['stat'].split()[1:]) for row in rows]
            fields = ('rbytes', 'wbytes') if repo and role == probe_scope else ('wbytes',)
            if not any(sum(int(c.get(field, 0)) for field in fields) > 0 for c in counters):
                raise ValueError('no I/O for the peer recorded on the workspace queue')
            for field in ('rbytes', 'wbytes'):
                data[f'{label}_queue_{field}'] = max(int(counter.get(field, 0)) for counter in counters)
            if not any(row.get('weight') == f'default {expected}' for row in rows):
                raise ValueError('requested weight not verified')
            if role == probe_scope and target is not None:
                targets = [entry.split() for row in rows for entry in row.get('latency', '').splitlines()]
                if not any(entry and entry[0] == device and f'target={target}' in entry[1:] for entry in targets):
                    raise ValueError('requested latency target not verified')
        data['p95_ns'] = p95(probe['latencies_ns'])
        if policy == 'idle':
            data['eligible'] = True
            continue
        load = json.loads((path / 'load.json').read_text())
        if not load['latencies_ns']:
            raise ValueError('incomplete background samples')
        lo = max(probe['started_ns'], load['started_ns'])
        hi = min(probe['finished_ns'], load['finished_ns'])
        if lo >= hi:
            raise ValueError('no simultaneous peer activity')
        overlap_samples = [end - start for start, end in probe['samples_ns'] if lo <= start <= end <= hi]
        load_duration_ns = load['finished_ns'] - load['started_ns']
        data.update(overlap_ns=hi - lo, overlap_samples=len(overlap_samples), load_duration_ns=load_duration_ns,
                    load_bytes=(data['load_queue_rbytes'] + data['load_queue_wbytes'] if repo else
                                len(load['latencies_ns']) * load['block_bytes']),
                    makespan_ns=max(probe['finished_ns'], load['finished_ns'])
                    - min(probe['started_ns'], load['started_ns']))
        window = [row for row in stats if lo <= row['ns'] <= hi]
        disk = [row for row in window if row['disk_weighted_ms'] is not None]
        if len(disk) >= 2 and disk[-1]['ns'] > disk[0]['ns']:
            disk_elapsed_ms = (disk[-1]['ns'] - disk[0]['ns']) / 1e6
            data['overlap_mean_queue_depth'] = (disk[-1]['disk_weighted_ms'] - disk[0]['disk_weighted_ms']) / disk_elapsed_ms
            data['overlap_disk_busy_fraction'] = (disk[-1]['disk_busy_ms'] - disk[0]['disk_busy_ms']) / disk_elapsed_ms
        background_rows = [(row['ns'], row['scopes'][load_scope]) for row in window
                           if row['scopes'][load_scope] and row['scopes'][load_scope]['stat']]
        if len(background_rows) >= 2 and background_rows[-1][0] > background_rows[0][0]:
            (first_ns, first), (last_ns, last) = background_rows[0], background_rows[-1]
            elapsed_ns = last_ns - first_ns
            first_io, last_io = (dict(field.split('=') for field in row['stat'].split()[1:])
                                 for row in (first, last))
            delta = sum(int(last_io.get(field, 0)) - int(first_io.get(field, 0)) for field in ('rbytes', 'wbytes'))
            data['overlap_background_bytes_per_sec'] = delta * 1e9 / elapsed_ns
            if 'pressure_us' in first and 'pressure_us' in last:
                stalled = last['pressure_us']['some'] - first['pressure_us']['some']
                data['overlap_background_io_some_fraction'] = stalled * 1000 / elapsed_ns
        if len(overlap_samples) < 100:
            raise ValueError('fewer than 100 foreground samples wholly inside peer overlap')
        if repo and background == 'fio':
            fio = json.loads((path / 'fio.json').read_text())['jobs'][0]
            data['fio_depth_32_or_more_pct'] = fio['iodepth_level']['32'] + fio['iodepth_level']['>=64']
            if (data.get('overlap_background_bytes_per_sec', 0) <= 0 or
                    data['fio_depth_32_or_more_pct'] < 50):
                raise ValueError('fio overlap lacks throughput or the requested I/O depth')
            if policy == 'control' and (data.get('overlap_mean_queue_depth', 0) < 16 or
                                        data.get('overlap_disk_busy_fraction', 0) < 0.80):
                raise ValueError('control did not demonstrate sustained activity on the device queue')
        data.update(eligible=True, overlap_p95_ns=p95(overlap_samples))
    except (OSError, ValueError, KeyError) as error:
        data['reason'] = str(error)
pairs = []
for pair in range(1, 5):
    base = arms.get((pair, 'control'))
    treatment = arms.get((pair, 'treatment'))
    idle = arms.get((pair, 'idle'))
    if (base and treatment and base['eligible'] and treatment['eligible']
            and (not repo or (idle and idle['eligible']))):
        pairs.append(dict(pair=pair, p95=treatment['p95_ns'] / base['p95_ns'],
                          control_vs_idle_p95=base['overlap_p95_ns'] / idle['p95_ns'] if idle else None,
                          treatment_vs_idle_p95=treatment['overlap_p95_ns'] / idle['p95_ns'] if idle else None,
                          overlap_p95=treatment['overlap_p95_ns'] / base['overlap_p95_ns'],
                          background_duration=treatment['load_duration_ns'] / base['load_duration_ns'],
                          treatment_overlap_p95_ns=treatment['overlap_p95_ns'],
                          makespan=treatment['makespan_ns'] / base['makespan_ns']))
devices = json.loads(Path('device.json').read_text())
status = 'MEASURED' if len(pairs) == 4 else 'INCOMPLETE'
if repo and status == 'MEASURED':
    status = 'PASS' if all(pair['treatment_vs_idle_p95'] <= 1.10
                           and pair['background_duration'] <= 1.05 for pair in pairs) else 'FAIL'
report = dict(status=status, **devices, workload=f'git_status_with_{background}' if repo else 'fsync',
              control='latency' if latency_ms else 'weight', arms=list(arms.values()), pairs=pairs)
Path('report.json').write_text(json.dumps(report, indent=2) + '\n')
PY

#!/usr/bin/env bash
set -euo pipefail
umask 077
out=${1:?new artifact directory}
mkdir -- "$out"
out=$(realpath -- "$out")
project="$out/fixture"
mkdir -- "$project"
unset MAKEFLAGS MFLAGS CARGO_MAKEFLAGS CARGO_BUILD_JOBS RUSTC_WORKSPACE_WRAPPER
TC_JOBSERVER_PROBE_CARGO=$(command -v cargo)
export TC_JOBSERVER_PROBE_CARGO
export RUSTC_WRAPPER="$project/wrapper.py"
python3 - "$project" <<'PY'
import sys
from pathlib import Path

root = Path(sys.argv[1])
for group in ('a', 'b'):
    repo = root / group
    (repo / 'src').mkdir(parents=True)
    (repo / 'src/lib.rs').write_text('pub fn root() {}\n')
    dependencies = []
    for index in range(10):
        name = f'leaf_{group}{index}'
        leaf = repo / name
        (leaf / 'src').mkdir(parents=True)
        (leaf / 'src/lib.rs').write_text('pub fn leaf() {}\n')
        (leaf / 'Cargo.toml').write_text(f'[package]\nname="{name}"\nversion="0.0.0"\nedition="2024"\n')
        dependencies.append(f'{name} = {{ path = "{name}" }}')
    (repo / 'Cargo.toml').write_text(f'[workspace]\n[package]\nname="root_{group}"\nversion="0.0.0"\nedition="2024"\n[dependencies]\n' + '\n'.join(dependencies) + '\n')
PY
printf '%s\n' '#!/usr/bin/env python3' 'import os, subprocess, sys, time' 'cmd = sys.argv[1:]' 'name = cmd[cmd.index("--crate-name") + 1] if "--crate-name" in cmd else ""' 'if name.startswith("leaf_"):' '    with open(os.environ["TC_JOBSERVER_EVENTS"], "a") as out: print(time.monotonic_ns(), "start", name, file=out)' '    time.sleep(0.35)' '    try:' '        sys.exit(subprocess.call(cmd, close_fds=False))' '    finally:' '        with open(os.environ["TC_JOBSERVER_EVENTS"], "a") as out: print(time.monotonic_ns(), "end", name, file=out)' 'os.execv(cmd[0], cmd)' >"$RUSTC_WRAPPER"
chmod +x "$RUSTC_WRAPPER"
python3 - "$project/Makefile" <<'PY'
import sys
from pathlib import Path
Path(sys.argv[1]).write_text('''all: foreground cargo_a cargo_b
.PHONY: all foreground cargo_a cargo_b
foreground:
	timeout 60 sh -c 'until [ "$$(wc -l < "$$TC_JOBSERVER_EVENTS")" -ge 2 ]; do sleep 0.1; done; sleep 1'
	python3 -c 'import time; print(time.monotonic_ns(), "foreground_exited", "foreground")' >> "$$TC_JOBSERVER_EVENTS"
cargo_a:
	+cd a && "$$TC_JOBSERVER_PROBE_CARGO" +1.100.0 check --offline $$TC_JOBSERVER_JOB_FLAGS --target-dir "$$TC_JOBSERVER_TARGET-a"
cargo_b:
	+cd b && "$$TC_JOBSERVER_PROBE_CARGO" +1.100.0 check --offline $$TC_JOBSERVER_JOB_FLAGS --target-dir "$$TC_JOBSERVER_TARGET-b"
''')
PY
for mode in implicit explicit_j1 env_j1 cancelled restarted; do
    export TC_JOBSERVER_TARGET="$project/$mode"
    export TC_JOBSERVER_EVENTS="$out/r4-jobserver-$mode.events"
    : > "$TC_JOBSERVER_EVENTS"
    export TC_JOBSERVER_JOB_FLAGS=''
    unset CARGO_BUILD_JOBS
    case "$mode" in
        explicit_j1) export TC_JOBSERVER_JOB_FLAGS='-j1' ;;
        env_j1) export CARGO_BUILD_JOBS=1 ;;
    esac
    if [[ "$mode" == cancelled ]]; then
        python3 - "$project" "$out" <<'PY'
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

project, out = map(Path, sys.argv[1:])
events = Path(os.environ['TC_JOBSERVER_EVENTS'])


def live_members(group):
    result = []
    for stat in Path('/proc').glob('[0-9]*/stat'):
        try:
            fields = stat.read_text().rsplit(')', 1)[1].split()
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        if int(fields[2]) == group and fields[0] not in ('Z', 'X'):
            result.append(int(stat.parent.name))
    return result


with (out / 'r4-jobserver-cancelled.log').open('w') as log:
    process = subprocess.Popen(['make', '-C', project, '-j3'], stdout=log, stderr=log, start_new_session=True)
    deadline = time.monotonic() + 60
    try:
        while time.monotonic() < deadline and process.poll() is None:
            if any(' start leaf_' in line for line in events.read_text().splitlines()):
                break
            time.sleep(0.05)
        else:
            raise RuntimeError('no compiler observed before the cancellation deadline')
        before = live_members(process.pid)
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=4)
        deadline = time.monotonic() + 2
        while live_members(process.pid) and time.monotonic() < deadline:
            time.sleep(0.05)
        after = live_members(process.pid)
        (out / 'cancel.json').write_text(json.dumps(dict(before=before, after=after, make_exit=process.returncode)))
        if process.returncode == 0 or after:
            raise RuntimeError('cancelled jobserver left live processes or did not report cancellation')
    finally:
        if live_members(process.pid):
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        process.wait(timeout=4)
PY
        continue
    fi
    make -C "$project" -j3 >"$out/r4-jobserver-$mode.log" 2>&1
    python3 - "$TC_JOBSERVER_EVENTS" <<'PY'
import collections, pathlib, sys
path = pathlib.Path(sys.argv[1])
active = set()
max_active = collections.Counter()
phase = 'foreground_running'
for _, event, name in sorted((int(ns), event, name) for ns, event, name in (line.split() for line in path.read_text().splitlines())):
    if event == 'foreground_exited':
        phase = 'foreground_exited'
    elif event == 'start':
        active.add(name)
    elif event == 'end':
        active.remove(name)
    max_active[phase] = max(max_active[phase], len(active))
print(path.name, dict(max_active), 'active_at_finish', len(active))
assert not active
assert max_active['foreground_running'] <= 2
assert max_active['foreground_exited'] <= 3
assert max_active['foreground_exited'] > 0
PY
done

#!/usr/bin/env python3
"""Test a shared memory limit with three real TinyCorgi leases on a disposable CI VM."""
import argparse
from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time

ROOT = Path('/sys/fs/cgroup')
SOURCE = '''import json, os, sys, time
from pathlib import Path

role = sys.argv[1]
root = Path.cwd()
lease = os.environ['TINYCORGI_LEASE']
relative = Path('/proc/self/cgroup').read_text().split('0::', 1)[1].strip()
assert os.environ['TINYCORGI_SLICE'] in relative and lease in relative
scope = Path('/sys/fs/cgroup') / relative.lstrip('/')
shared = next(path for path in scope.parents if path.name == os.environ['TINYCORGI_SLICE'])
shared_limit = (shared / 'memory.max').read_text().strip()
assert shared_limit == os.environ['TC_TEST_EXPECTED_SLICE_LIMIT'], (relative, shared_limit)
(root / (role + '.ready')).write_text(json.dumps({
    'lease': lease, 'peak_limit': (scope / 'memory.max').read_text().strip()}))

if role == 'victim':
    Path('/proc/self/oom_score_adj').write_text('1000')
    while not (root / 'release-victim').exists():
        time.sleep(.03)

slabs = []
size = 4 * 1024 * 1024
for _ in range(132 if role == 'victim' else 71):
    slab = bytearray(size)
    for offset in range(0, size, 4096):
        slab[offset] = 1
    slabs.append(slab)
    if role == 'victim':
        if len(slabs) % 16 == 0:
            (root / 'victim.progress').write_text(str(len(slabs)))
        time.sleep(.08)

if role != 'victim':
    (root / (role + '.resident')).touch()
    while not (root / 'finish-background').exists():
        time.sleep(.04)
else:
    time.sleep(.3)
assert sum(slab[0] for slab in slabs) == len(slabs)
'''


def command(*args, timeout=12, **kwargs):
    return subprocess.run(args, check=True, timeout=timeout, text=True, capture_output=True, **kwargs).stdout


def sample():
    mem = next(line for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemAvailable:'))
    pressure = {line.split()[0]: float(line.split()[1].split('=')[1])
                for line in Path('/proc/pressure/memory').read_text().splitlines()}
    return {'available_mb': int(mem.split()[1]) // 1024, **pressure}


def fixture(binary, work, stack, host_oom):
    unit = f'tinycorgi_ev056_{os.getpid()}.slice'
    env = {k: v for k, v in os.environ.items() if not k.startswith('TINYCORGI_')}
    sock, database = work / 'sock', work / 'history.db'
    conf = work / 'host.toml'
    conf.write_text('[host]\nmemory_reserve_mb=256\nunknown_job_mb=512\ndefault_max_workers=1\n'
                    '[policy]\ndefault_deadline_sec=100\nkill_grace_sec=1\non_daemon_unavailable="fail"\n')
    xdg = work / 'xdg/tinycorgi'
    xdg.mkdir(parents=True)
    (xdg / 'config.toml').write_text(conf.read_text())
    env.update(TINYCORGI_SOCKET=str(sock), TINYCORGI_DB=str(database), TINYCORGI_SLICE=unit,
               TINYCORGI_DISABLE_AUTOSTART='1', XDG_CONFIG_HOME=str(xdg.parent), RUST_LOG='warn')
    env['TC_TEST_EXPECTED_SLICE_LIMIT'] = 'max' if host_oom else str(1024 * 1024 * 1024)
    command('systemctl', '--user', 'start', unit)
    stack.callback(subprocess.run, ['systemctl', '--user', 'stop', unit], timeout=8, check=False)
    max_setting = 'infinity' if host_oom else '1024M'
    high_setting = 'infinity' if host_oom else '1010M'
    command('systemctl', '--user', 'set-property', '--runtime', unit,
            f'MemoryMax={max_setting}', f'MemoryHigh={high_setting}', 'MemorySwapMax=0')
    slice_path = ROOT / command('systemctl', '--user', 'show', '-p', 'ControlGroup', '--value', unit).strip().lstrip('/')
    print(command('systemctl', '--user', 'show', '-p', 'ControlGroup', '-p', 'MemoryMax',
                  '-p', 'EffectiveMemoryMax', '-p', 'MemoryHigh', unit), flush=True)
    limits = {key: (slice_path / key).read_text().strip()
              for key in ('memory.max', 'memory.high', 'memory.swap.max')}
    print(limits, flush=True)
    if limits != {'memory.max': env['TC_TEST_EXPECTED_SLICE_LIMIT'],
                  'memory.high': 'max' if host_oom else str(1010 * 1024 * 1024), 'memory.swap.max': '0'}:
        raise RuntimeError('systemd did not apply the shared pressure fixture limits')
    stack.callback(subprocess.run, ['systemctl', '--user', 'set-property', '--runtime', unit,
                                   'MemoryMax=infinity', 'MemoryHigh=infinity', 'MemorySwapMax=infinity'], timeout=8, check=False)
    for name in ('victim', 'background'):
        (work / f'{name}.py').write_text(SOURCE)
    command('git', 'init', '-q', str(work))
    daemon = subprocess.Popen([binary, 'daemon', '--config', conf], env=env, cwd=work, stdout=subprocess.DEVNULL)

    def stop(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)

    stack.callback(stop, daemon)

    def wait_for(predicate, timeout):
        deadline = time.monotonic() + timeout
        while not predicate():
            if time.monotonic() >= deadline or daemon.poll() is not None:
                raise RuntimeError('fixture timed out before reaching the expected phase')
            time.sleep(.05)

    def launch(role):
        filename = 'victim.py' if role == 'victim' else 'background.py'
        subprocess_env = env | {'TINYCORGI_SESSION': f'ev056-{role}'}
        process = subprocess.Popen([binary, 'run', '--max-workers', '1', '--', '/usr/bin/python3', filename, role],
                                   cwd=work, env=subprocess_env, stdout=subprocess.DEVNULL)
        stack.callback(stop, process)
        return process

    def diagnoses():
        with closing(sqlite3.connect(database)) as sql:
            return [json.loads(row[0]) for row in sql.execute('SELECT payload_json FROM job_diagnostics ORDER BY rowid')]

    def events():
        return {key: int(value) for key, value in (line.split() for line in (slice_path / 'memory.events').read_text().splitlines())}

    wait_for(sock.is_socket, 20)
    start_marker = work / 'release-victim'
    start_marker.touch()
    for _ in range(3):
        assert launch('victim').wait(timeout=40) == 0
    baseline = diagnoses()
    assert len(baseline) == 3 and all(job['classification'] == 'Passed' for job in baseline)
    baseline_limit = json.loads((work / 'victim.ready').read_text())['peak_limit']
    start_marker.unlink()
    (work / 'victim.ready').unlink()
    before = events()
    peers = [launch(role) for role in ('bg1', 'bg2')]
    wait_for(lambda: all((work / (role + '.resident')).exists() for role in ('bg1', 'bg2')), 30)
    victim = launch('victim')
    wait_for((work / 'victim.ready').is_file, 20)
    receipts = [json.loads((work / f'{role}.ready').read_text()) for role in ('bg1', 'bg2', 'victim')]
    active = json.loads(command(binary, 'status', '--socket', sock, '--json', env=env))['running']
    assert {job['lease_id'] for job in active} == {receipt['lease'] for receipt in receipts}
    balloon = None
    if host_oom:
        def ancestor_caps():
            for path in (slice_path, *slice_path.parents):
                limit = path / 'memory.max'
                if limit.exists():
                    assert limit.read_text().strip() == 'max', path

        ancestor_caps()
        (work / 'victim.progress').unlink(missing_ok=True)
        assert Path('/proc/swaps').read_text().count('\n') == 1, 'disable swap on the disposable VM'
        ballast_script = '''import mmap, time
from pathlib import Path
slabs = []
ballast_deadline = time.monotonic() + 25
for _ in range(2400):
    if time.monotonic() >= ballast_deadline:
        break
    available = next(line for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemAvailable:'))
    available_kib = int(available.split()[1])
    if available_kib < 435 * 1024 and not Path('ballast-ready').exists():
        Path('ballast-ready').touch()
        while not Path('victim.progress').exists() and time.monotonic() < ballast_deadline:
            time.sleep(.03)
    if available_kib < 160 * 1024:
        break
    slab = mmap.mmap(-1, 8 * 1024 * 1024, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
    for offset in range(0, len(slab), 4096):
        slab[offset] = 1
    slabs.append(slab)
deadline = time.monotonic() + 55
while time.monotonic() < deadline:
    time.sleep(.1)
'''
        ballast_path = work / 'ballast.py'
        ballast_path.write_text(ballast_script)
        balloon = subprocess.Popen(['/usr/bin/python3', ballast_path], cwd=work, env=env)
        stack.callback(stop, balloon)
        wait_for((work / 'ballast-ready').is_file, 35)
    start_marker.touch()
    samples = []
    deadline = time.monotonic() + 65
    while victim.poll() is None and time.monotonic() < deadline:
        samples.append(sample())
        time.sleep(.25)
    after = events()
    if balloon is not None:
        balloon_running = balloon.poll() is None
        stop(balloon)
        print({'balloon_survived_until_victim_exit': balloon_running}, flush=True)
        kernel_log = command('sudo', '-n', 'dmesg', '--color=never')
        context = [line for line in kernel_log.splitlines()
                   if 'oom-kill:' in line and receipts[-1]['lease'] in line]
        for line in context:
            print(line, flush=True)
        global_oom = any('CONSTRAINT_NONE' in line and receipts[-1]['lease'] in line for line in context)
    else:
        global_oom = False
    assert victim.poll() is not None and all(peer.poll() is None for peer in peers), {
        'victim': victim.poll(), 'peers': [peer.poll() for peer in peers], 'events': after,
        'receipts': receipts, 'memory_current': (slice_path / 'memory.current').read_text().strip(),
        'victim_slabs': (work / 'victim.progress').read_text().strip(),
    }
    diagnosis = next(job for job in diagnoses() if job['job_id'] == receipts[-1]['lease'])
    evidence = {row['kind']: row for row in diagnosis['evidence']}
    host = evidence.get('HostPressureAtFailure', {})
    ratio = evidence.get('HistoricalComparison', {}).get('ratio_to_p90')
    confirmed_high = bool((host.get('psi_memory_some_avg10') or 0) >= 10
                          or (host.get('psi_memory_full_avg10') or 0) >= 3
                          or (host.get('mem_available_mb') or 999999) <= 256)
    result = {'kernel': os.uname().release, 'baseline_passes': len(baseline), 'coexisting_leases': len(active),
              'victim_exit': victim.returncode, 'outcome': diagnosis['classification'], 'ratio_to_p90': ratio,
              'w1': all(job['execution']['allocated_workers'] == 1 and job['fingerprint'] == diagnosis['fingerprint']
                        for job in (*baseline, diagnosis)),
              'inherited_cap_mib': None if host_oom else 1024, 'global_kernel_oom': global_oom,
              'victim_last_baseline_limit': baseline_limit,
              'victim_limit': receipts[-1]['peak_limit'], 'ancestor_event_delta': {k: after[k] - before[k] for k in after},
              'kernel_victim_oom': evidence.get('CgroupOomKill', {}).get('count', 0), 'host_at_report': host,
              'host_sample_peaks': {key: max(row[key] for row in samples) for key in ('some', 'full')},
              'host_sample_min_available_mb': min(row['available_mb'] for row in samples),
              'host_high_at_report': confirmed_high, 'agent_response_measured': False}
    result['aggregate_pressure_pass'] = (result['outcome'] == 'OomKilled.EnvironmentalPressure' and result['w1']
                                         and result['victim_exit'] == 137 and result['kernel_victim_oom'] > 0
                                         and (host.get('concurrent_managed_jobs') or 0) >= 3
                                         and ratio is not None and ratio < 1.5 and confirmed_high)
    result['host_oom_pass'] = result['aggregate_pressure_pass'] and global_oom
    print(json.dumps(result, indent=2), flush=True)
    (work / 'finish-background').touch()
    assert all(peer.wait(timeout=10) == 0 for peer in peers)
    if host_oom:
        assert result['host_oom_pass']
    else:
        assert (result['outcome'] == 'OomKilled.EnvironmentalPressure' and result['w1']
                and result['kernel_victim_oom'] > 0 and result['victim_exit'] == 137
                and result['ancestor_event_delta']['oom'] > 0 and ratio is not None and ratio < 1.5)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('binary', type=Path)
    parser.add_argument('--host-oom', action='store_true')
    args = parser.parse_args()
    if (os.environ.get('GITHUB_ACTIONS'), os.environ.get('RUNNER_ENVIRONMENT')) != ('true', 'github-hosted'):
        raise SystemExit('This workload requires a disposable GitHub-hosted Linux VM')
    with tempfile.TemporaryDirectory(prefix='tc-env.') as directory, ExitStack() as stack:
        fixture(args.binary.resolve(strict=True), Path(directory), stack, args.host_oom)


if __name__ == '__main__':
    main()

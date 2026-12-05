#!/usr/bin/env python3
"""Record a shared-limit control or a host-pressure trial on a disposable Linux VM."""
import argparse
from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import threading
import time
import tomllib

ROOT = Path('/sys/fs/cgroup')
VM_MARKER = Path('/etc/tinycorgi-ev057-disposable')
CONF = '''[host]
# Keep roughly one fifth of the 3.5 GiB guest available for the OS and clients.
memory_reserve_mb = 768
unknown_job_mb = 512
default_max_workers = 1
[pressure]
linux_psi_memory_some_high = 10.0
linux_psi_memory_full_high = 3.0
[policy]
default_deadline_sec = 140
kill_grace_sec = 1
on_daemon_unavailable = "fail"
'''
SOURCE = '''import json, mmap, os, sys, time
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
receipt = {'lease': lease, 'pid': os.getpid(), 'scope': str(scope),
           'peak_limit': (scope / 'memory.max').read_text().strip()}
marker = root / (role + '.ready')
pending = marker.with_suffix('.pending')
pending.write_text(json.dumps(receipt))
pending.replace(marker)

if role == 'victim':
    Path('/proc/self/oom_score_adj').write_text('1000')
    while not (root / 'release-victim').exists():
        time.sleep(.03)

slabs = []
size = 4 * 1024 * 1024
for _ in range(132 if role == 'victim' else 71):
    slab = mmap.mmap(-1, size, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
    slab[0] = 1
    slab.madvise(getattr(mmap, 'MADV_POPULATE_WRITE', 23))
    slabs.append(slab)
    if role == 'victim' and len(slabs) % 16 == 0:
        (root / 'victim.progress').write_text(str(len(slabs)))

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


def high_pressure(host, cfg):
    thresholds = cfg['pressure']
    some = host.get('psi_memory_some_avg10')
    full = host.get('psi_memory_full_avg10')
    available = host.get('mem_available_mb')
    return ((some is not None and some >= thresholds['linux_psi_memory_some_high'])
            or (full is not None and full >= thresholds['linux_psi_memory_full_high'])
            or (available is not None and available < cfg['host']['memory_reserve_mb']))


def kernel_oom_for_victim(line, victim):
    return ('oom-kill:constraint=CONSTRAINT_NONE,' in line
            and f'task_memcg={victim["scope"].removeprefix(str(ROOT))},' in line
            and f',pid={victim["pid"]},' in line)


def timeline(file):
    lock = threading.Lock()

    def record(event, **fields):
        with lock:
            entry = json.dumps({'event': event, 'monotonic_ns': time.monotonic_ns(), **fields})
            print(entry, file=file, flush=True)
            print(entry, flush=True)
            if event != 'host_sample':
                os.fsync(file.fileno())
    return record


def fixture(binary, work, stack, host_oom, record):
    unit = f'tinycorgi_ev057_{os.getpid()}.slice'
    env = {k: v for k, v in os.environ.items() if not k.startswith('TINYCORGI_')}
    sock, database = work / 'sock', work / 'history.db'
    conf = work / 'host.toml'
    conf.write_text(CONF)
    cfg = tomllib.loads(CONF)
    record('configuration', host_oom=host_oom, config=cfg, kernel=os.uname().release,
           boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip())
    xdg = work / 'xdg/tinycorgi'
    xdg.mkdir(parents=True)
    (xdg / 'config.toml').write_text(conf.read_text())
    env.update(TINYCORGI_SOCKET=str(sock), TINYCORGI_DB=str(database), TINYCORGI_SLICE=unit,
               TINYCORGI_DISABLE_AUTOSTART='1', XDG_CONFIG_HOME=str(xdg.parent), RUST_LOG='info')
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
    command('git', '-C', work, 'add', 'victim.py')
    daemon_log = stack.enter_context((work / 'daemon.log').open('w'))
    daemon = subprocess.Popen([binary, 'daemon', '--config', conf], env=env, cwd=work,
                              stdout=daemon_log, stderr=daemon_log)

    def stop(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)

    stack.callback(stop, daemon)

    def wait_for(phase, predicate, timeout):
        deadline = time.monotonic() + timeout
        while not predicate():
            if time.monotonic() >= deadline or daemon.poll() is not None:
                raise RuntimeError(f'fixture timed out during {phase}; daemon exit={daemon.poll()}')
            time.sleep(.05)

    def launch(role):
        filename = 'victim.py' if role == 'victim' else 'background.py'
        subprocess_env = env | {'TINYCORGI_SESSION': f'ev057-{role}'}
        process = subprocess.Popen([binary, 'run', '--max-workers', '1', '--', '/usr/bin/python3', filename, role],
                                   cwd=work, env=subprocess_env, stdout=subprocess.DEVNULL)
        stack.callback(stop, process)
        return process

    def diagnoses():
        with closing(sqlite3.connect(database)) as sql:
            return [json.loads(row[0]) for row in sql.execute('SELECT payload_json FROM job_diagnostics ORDER BY rowid')]

    def events():
        return {key: int(value) for key, value in (line.split() for line in (slice_path / 'memory.events').read_text().splitlines())}

    wait_for('daemon startup', sock.is_socket, 25)
    record('daemon_ready')
    start_marker = work / 'release-victim'
    start_marker.touch()
    baseline_receipts = []
    for attempt in range(1, 4):
        assert launch('victim').wait(timeout=45) == 0
        receipt = json.loads((work / 'victim.ready').read_text())
        baseline_receipts.append(receipt)
        record('baseline_pass', attempt=attempt, receipt=receipt, sample=sample())
    baseline = diagnoses()
    (work / 'baseline.json').write_text(json.dumps(baseline, indent=2))
    assert len(baseline) == 3 and all(job['classification'] == 'Passed' for job in baseline)
    start_marker.unlink()
    (work / 'victim.ready').unlink()
    before = events()
    peers = [launch(role) for role in ('bg1', 'bg2')]
    wait_for('background residency', lambda: all((work / (role + '.resident')).exists() for role in ('bg1', 'bg2')), 50)
    victim = launch('victim')
    wait_for('victim scope', (work / 'victim.ready').is_file, 25)
    receipts = [json.loads((work / f'{role}.ready').read_text()) for role in ('bg1', 'bg2', 'victim')]
    active = json.loads(command(binary, 'status', '--socket', sock, '--json', env=env))['running']
    assert {job['lease_id'] for job in active} == {receipt['lease'] for receipt in receipts}
    record('three_leases_active', leases=active, receipts=receipts)
    victim_receipt = receipts[-1]
    balloon = None
    kernel_lines = []
    collector = None
    if host_oom:
        def ancestor_caps():
            for path in (slice_path, *slice_path.parents):
                limit = path / 'memory.max'
                if limit.exists():
                    assert limit.read_text().strip() == 'max', path

        ancestor_caps()
        initial_kernel_log = command('sudo', '-n', 'dmesg', '--color=never')
        monitor = subprocess.Popen(['sudo', '-n', 'dmesg', '--follow-new', '--color=never'],
                                   text=True, stdout=subprocess.PIPE)
        stack.callback(stop, monitor)

        def stream_kernel():
            with monitor.stdout as lines:
                for line in lines:
                    if 'oom-kill:' in line:
                        kernel_lines.append(line.strip())
                        record('kernel_oom', line=line.strip())

        collector = threading.Thread(target=stream_kernel, daemon=True)
        collector.start()
        (work / 'victim.progress').unlink(missing_ok=True)
        assert Path('/proc/swaps').read_text().count('\n') == 1, 'disable swap on the disposable VM'
        ballast_script = '''import mmap, time
from pathlib import Path
slabs = []
ballast_deadline = time.monotonic() + 40
for _ in range(2400):
    if time.monotonic() >= ballast_deadline:
        break
    available = next(line for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemAvailable:'))
    available_kib = int(available.split()[1])
    if available_kib < 225 * 1024:
        Path('ballast-ready').touch()
        break
    slab = mmap.mmap(-1, 8 * 1024 * 1024, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
    slab.madvise(getattr(mmap, 'MADV_POPULATE_WRITE', 23))
    slabs.append(slab)
deadline = time.monotonic() + 55
while time.monotonic() < deadline:
    time.sleep(.1)
'''
        ballast_path = work / 'ballast.py'
        ballast_path.write_text(ballast_script)
        balloon = subprocess.Popen(['/usr/bin/python3', ballast_path], cwd=work, env=env)
        stack.callback(stop, balloon)
        deadline = time.monotonic() + 45
        while not (work / 'ballast-ready').is_file():
            record('host_sample', phase='ballast', **sample())
            if balloon.poll() is not None or victim.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError('pressure trigger missing before workload release')
            time.sleep(.5)
        time.sleep(2)
    record('victim_released', **sample())
    start_marker.touch()
    samples = []
    deadline = time.monotonic() + 65
    while victim.poll() is None and time.monotonic() < deadline:
        current = sample()
        scope = Path(victim_receipt['scope'])
        try:
            current['victim_memory_events_local'] = dict(line.split() for line in
                                                         (scope / 'memory.events.local').read_text().splitlines())
        except FileNotFoundError:
            current['victim_memory_events_local'] = None
        samples.append(current)
        record('host_sample', phase='victim', **current)
        time.sleep(.25)
    after = events()
    record('victim_finished', exit=victim.poll(), peer_exits=[peer.poll() for peer in peers], **sample())
    if balloon is not None:
        balloon_running = balloon.poll() is None
        stop(balloon)
        record('ballast_stopped', was_alive=balloon_running)
        kernel_log = command('sudo', '-n', 'dmesg', '--color=never')
        previous = set(initial_kernel_log.splitlines())
        fresh = [line for line in kernel_log.splitlines()
                 if line not in previous and kernel_oom_for_victim(line, victim_receipt)]
        for line in fresh:
            record('kernel_victim_match', line=line)
        global_oom = bool(fresh or any(kernel_oom_for_victim(line, victim_receipt) for line in kernel_lines))
        stop(monitor)
        collector.join(timeout=2)
    else:
        global_oom = False
    assert victim.poll() is not None and all(peer.poll() is None for peer in peers), {
        'victim': victim.poll(), 'peers': [peer.poll() for peer in peers], 'events': after,
        'receipts': receipts, 'memory_current': (slice_path / 'memory.current').read_text().strip(),
        'victim_slabs': (work / 'victim.progress').read_text().strip() if (work / 'victim.progress').exists() else None,
    }
    deadline = time.monotonic() + 15
    while True:
        recorded = diagnoses()
        diagnosis = next((job for job in recorded if job['job_id'] == victim_receipt['lease']), None)
        if diagnosis is not None:
            break
        if time.monotonic() >= deadline or daemon.poll() is not None:
            try:
                snapshot = json.loads(command(binary, 'status', '--socket', sock, '--json', env=env, timeout=3))
            except (subprocess.SubprocessError, ValueError):
                snapshot = None
            record('victim_diagnosis_missing', daemon_exit=daemon.poll(), snapshot=snapshot,
                   recorded_leases=[job['job_id'] for job in recorded])
            raise RuntimeError(f'no stored diagnosis for {victim_receipt["lease"]}')
        time.sleep(.15)
    evidence = {row['kind']: row for row in diagnosis['evidence']}
    host = evidence.get('HostPressureAtFailure', {})
    ratio = evidence.get('HistoricalComparison', {}).get('ratio_to_p90')
    confirmed_high = high_pressure(host, cfg)
    (work / 'victim-diagnosis.json').write_text(json.dumps(diagnosis, indent=2))
    result = {'kernel': os.uname().release, 'baseline_passes': len(baseline), 'coexisting_leases': len(active),
              'victim_exit': victim.returncode, 'outcome': diagnosis['classification'], 'ratio_to_p90': ratio,
              'w1': all(job['execution']['allocated_workers'] == 1 and job['fingerprint'] == diagnosis['fingerprint']
                        for job in (*baseline, diagnosis)),
              'inherited_cap_mib': None if host_oom else 1024, 'global_kernel_oom': global_oom,
              'victim_baseline_limits': [entry['peak_limit'] for entry in baseline_receipts],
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
    record('result', **result)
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
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    hosted = (os.environ.get('GITHUB_ACTIONS'), os.environ.get('RUNNER_ENVIRONMENT')) == ('true', 'github-hosted')
    if not hosted:
        hypervisor = subprocess.run(['systemd-detect-virt', '--vm'], text=True,
                                    capture_output=True, timeout=10).stdout.strip()
        if hypervisor not in {'qemu', 'kvm', 'microsoft'} or not VM_MARKER.is_file() or VM_MARKER.stat().st_uid != 0:
            raise SystemExit('This workload requires a disposable provisioned Linux VM')
    out = args.out.resolve()
    out.mkdir(mode=0o700)
    with (out / 'timeline.jsonl').open('w') as stream, ExitStack() as stack:
        record = timeline(stream)
        try:
            fixture(args.binary.resolve(strict=True), out, stack, args.host_oom, record)
        except BaseException as error:
            record('fixture_interrupted', exception=type(error).__name__, detail=str(error))
            raise


if __name__ == '__main__':
    main()

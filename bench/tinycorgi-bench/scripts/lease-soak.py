#!/usr/bin/env python3
"""Run isolated Linux lease/restart cycles, optionally crossing a previous binary."""
import argparse
import bench_limits
import hashlib
import json
import math
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import time

fixture = runpy.run_path(str(Path(__file__).with_name('resource-fixtures.py')))
require = fixture['require']


def daemon_usage(pid):
    fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    return {'cpu_ticks': int(fields[11]) + int(fields[12]),
            'rss_kib': int(fields[21]) * os.sysconf('SC_PAGE_SIZE') // 1024,
            'fds': len(list(Path(f'/proc/{pid}/fd').iterdir()))}


def exercise(root, args):
    env = fixture['isolated_env'](root)
    shared = bench_limits.shared_slice()
    if shared is not None:
        env['TINYCORGI_SLICE'] = shared
    config = root / 'host.toml'
    config.write_text(fixture['HOST_CONFIG'])
    start = time.monotonic()
    samples = []
    leases = set()
    history = None
    cycles = 0

    def cli(binary, *command):
        return subprocess.check_output([binary, *command], cwd=root, env=env, text=True, timeout=35)

    def phase(server, clients, repeat):
        nonlocal history, cycles
        with bench_limits.bounded_log(args.out / 'daemon.log') as log:
            daemon = subprocess.Popen([server, 'daemon', '--config', config], cwd=root,
                                      env=env, stdout=log.fileno(), stderr=log.fileno())
            try:
                until = time.monotonic() + 10
                while not (root / 'ipc').is_socket():
                    require(daemon.poll() is None and time.monotonic() < until, 'daemon startup failed')
                    time.sleep(0.05)
                before = daemon_usage(daemon.pid)
                time.sleep(1)
                after = daemon_usage(daemon.pid)
                while True:
                    for client in clients:
                        bench_limits.check_host()
                        require(cycles < 50000, 'cycle limit reached')
                        if history:
                            diagnosis = json.loads(cli(client, 'explain', history, '--json'))
                            require(diagnosis['job_id'] == history, 'history lost after restart')
                        lease = cli(client, 'run', '--no-autostart', '--config', config, '--lock',
                                    'host:soak', '--', sys.executable, '-c',
                                    'import os; print(os.environ["TINYCORGI_LEASE"])').strip()
                        require(lease.startswith('tc_') and lease not in leases, 'missing or reused lease')
                        leases.add(lease)
                        tick = time.monotonic_ns()
                        status = json.loads(cli(client, 'status', '--json'))
                        samples.append((time.monotonic_ns()-tick)/1e6)
                        require(not any(status[k] for k in ('running', 'queued', 'locks')), 'residual work')
                        diagnosis = json.loads(cli(client, 'explain', lease, '--json'))
                        require(diagnosis['classification'] == 'Passed' and diagnosis['job_id'] == lease,
                                'diagnosis mismatch')
                        text = cli(client, 'explain', lease)
                        require(lease in text and 'Passed' in text, 'text diagnosis mismatch')
                        history = lease
                        cycles += 1
                        row = dict(cycle=cycles, pid=daemon.pid, client=client.name, server=server.name,
                                   elapsed_s=time.monotonic()-start, lease=lease, status_ms=samples[-1],
                                   idle_ticks=after['cpu_ticks']-before['cpu_ticks'], **daemon_usage(daemon.pid))
                        with (args.out / 'cycles.jsonl').open('a') as stream:
                            print(json.dumps(row), file=stream)
                    if not repeat or time.monotonic()-start >= args.seconds or cycles % 100 == 0:
                        break
                    time.sleep(min(5, max(0, args.seconds-(time.monotonic()-start))))
            finally:
                daemon.terminate()
                try:
                    require(daemon.wait(timeout=10) == 0, 'daemon shutdown failed')
                except subprocess.TimeoutExpired:
                    daemon.kill()
                    daemon.wait()
                    raise

    bench_limits.guard_slice(env['TINYCORGI_SLICE'])
    try:
        if args.previous:
            phase(args.previous, [args.previous, args.binary], False)
            phase(args.binary, [args.previous, args.binary], False)
            phase(args.previous, [args.previous], False)
        while True:
            phase(args.binary, [args.binary], True)
            if time.monotonic()-start >= args.seconds:
                break
    finally:
        bench_limits.stop_drained_slice(env['TINYCORGI_SLICE'])
    return dict(cycles=cycles, elapsed_s=time.monotonic()-start, clock_ticks_per_sec=os.sysconf('SC_CLK_TCK'),
                status_cli_p95_ms=sorted(samples)[math.ceil(len(samples)*0.95)-1],
                previous_binary_checked=bool(args.previous), requested_seconds=args.seconds)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--seconds', type=int, default=0)
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    if not 0 <= args.seconds <= 172800:
        parser.error('duration must be 0 to 172800 seconds (48 hours)')
    args.binary = args.binary.resolve(strict=True)
    if args.previous:
        args.previous = args.previous.resolve(strict=True)
    bench_limits.guard_harness()
    bench_limits.check_host()
    with args.binary.open('rb') as binary:
        digest = hashlib.file_digest(binary, 'sha256').hexdigest()
    args.out.mkdir(mode=0o700)
    (args.out / 'start.json').write_text(json.dumps(dict(binary_sha256=digest,
        requested_seconds=args.seconds, guarded=bench_limits.guarded())) + '\n')
    with tempfile.TemporaryDirectory(dir='/dev/shm', prefix='soak') as root:
        result = exercise(Path(root), args)
    with args.binary.open('rb') as binary:
        require(hashlib.file_digest(binary, 'sha256').hexdigest() == digest, 'binary changed')
    result = {**result, 'binary_sha256': digest, 'guarded': bench_limits.guarded()}
    (args.out / 'summary.json').write_text(json.dumps(result, indent=2)+'\n')
    print(json.dumps(result))


if __name__ == '__main__':
    main()

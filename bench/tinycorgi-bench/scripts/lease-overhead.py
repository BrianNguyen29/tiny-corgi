#!/usr/bin/env python3
"""Measure paired direct and managed Linux sleep commands using an isolated daemon."""
import argparse
import json
import runpy
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

import bench_limits

fixture = runpy.run_path(str(Path(__file__).with_name('resource-fixtures.py')))
require = fixture['require']
MILESTONES = ('request_ms', 'grant_ms', 'workload_started_ms', 'workload_exited_ms',
              'cleanup_finished_ms', 'client_finished_ms')


def measure(args, root, env, config):
    leases = set()
    results = []
    for index in range(args.rounds):
        for duration in (10, 50, 100, 500, 1000, 5000):
            bench_limits.check_host()
            path = args.out / f'{index}-{duration}.json'
            command = ['sleep', str(duration / 1000)]
            commands = {'direct': command,
                        'managed': [args.binary, 'run', '--no-autostart', '--config', config, '--', *command]}
            pair = {}
            for arm in (reversed(commands) if index % 2 else commands):
                start = time.monotonic_ns()
                subprocess.run(commands[arm],
                               env=dict(env, TINYCORGI_BENCH_JOB_TRACE=str(path)),
                               cwd=root, check=True, timeout=15, capture_output=True)
                pair[arm] = (time.monotonic_ns() - start) / 1e6
            try:
                trace = json.loads(path.read_text())
            except (OSError, TypeError, ValueError) as error:
                raise RuntimeError(f'invalid job trace {path}: {error}') from error
            lease = trace['lease_id']
            require(lease.startswith('tc_') and lease not in leases and trace['exit_code'] == 0,
                    'missing, failed or reused lease')
            leases.add(lease)
            times = [trace[key] for key in MILESTONES]
            require(all(type(t) is int and t >= 0 for t in times) and times == sorted(times),
                    'incomplete or non-monotonic trace')
            results.append({'round': index + 1, 'sleep_ms': duration, 'wall_ms': pair,
                            'trace': trace, 'overhead_ms': pair['managed'] - pair['direct']})
    try:
        completed = subprocess.run([args.binary, 'status', '--json'], env=env, cwd=root,
                                   check=True, timeout=15, capture_output=True)
        status = json.loads(completed.stdout)
    except (OSError, subprocess.SubprocessError, TypeError, ValueError) as error:
        raise RuntimeError(f'status check failed: {error}') from error
    require(not any(status[key] for key in ('queued', 'running', 'locks')), 'residual work')
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--out', required=True, type=Path)
    parser.add_argument('--rounds', type=int, choices=range(1, 11), default=3)
    args = parser.parse_args()
    bench_limits.guard_harness()
    bench_limits.check_host()
    args.binary = args.binary.resolve(strict=True)
    args.out = args.out.resolve()
    args.out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(dir='/dev/shm') as tmp:
        root = Path(tmp)
        env = fixture['isolated_env'](root)
        config = root / 'host.toml'
        config.write_text(fixture['HOST_CONFIG'])
        shared = bench_limits.shared_slice()
        if shared is not None:
            env['TINYCORGI_SLICE'] = shared
        name = env['TINYCORGI_SLICE']
        bench_limits.guard_slice(name)
        try:
            with bench_limits.bounded_log(args.out / 'daemon.log') as log:
                daemon = subprocess.Popen([args.binary, 'daemon', '--config', config], cwd=root,
                                          env=env, stdout=log.fileno(), stderr=log.fileno())
                try:
                    deadline = time.monotonic() + 5
                    while not (root / 'ipc').is_socket():
                        require(daemon.poll() is None and time.monotonic() < deadline,
                                'startup failed')
                        time.sleep(.05)
                    pairs = measure(args, root, env, config)
                finally:
                    daemon.terminate()
                    try:
                        require(daemon.wait(timeout=10) == 0, 'daemon shutdown failed')
                    except subprocess.TimeoutExpired:
                        daemon.kill()
                        daemon.wait()
                        raise
        finally:
            bench_limits.stop_drained_slice(name)
    medians = {ms: statistics.median(row['overhead_ms'] for row in pairs if row['sleep_ms'] == ms)
               for ms in sorted({row['sleep_ms'] for row in pairs})}
    report = {'pairs': pairs, 'median_overhead_ms': medians,
              'guarded': bench_limits.guarded()}
    (args.out / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(medians))


if __name__ == '__main__':
    main()

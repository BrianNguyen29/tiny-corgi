#!/usr/bin/env python3
"""Confirm G2 passthrough on WSL2 with three-arm end-to-end and exec measurements."""

import argparse
import hashlib
import json
import math
import os
import platform
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import suppress
from itertools import permutations
from pathlib import Path

RUNNERS = ('cargo', 'npm', 'uv', 'make')
ORDERS = tuple(permutations(('direct_a', 'direct_b', 'shim')))
REPEATS = 120
LIMIT_MS = 10


def pressure():
    return {kind: (Path('/proc/pressure') / kind).read_text(encoding='ascii')
            for kind in ('cpu', 'io', 'memory')}


def timed_run(command, env, cwd, timing=None):
    pass_fds = (timing.fileno(),) if timing is not None else ()
    start = time.perf_counter_ns()
    with subprocess.Popen(command, env=env, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          start_new_session=True, pass_fds=pass_fds) as child:
        try:
            stdout, stderr = child.communicate(timeout=30)
        except subprocess.TimeoutExpired:
            with suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGKILL)
            child.communicate()
            raise
    elapsed = (time.perf_counter_ns() - start) / 1e6
    if timing is not None:
        timing.seek(0)
        if child.returncode != 0:
            raise RuntimeError(f'exec control failed with exit {child.returncode}: {stderr.decode(errors="replace")}')
        interval, stop = map(int, timing.read().split())
        if not 0 <= stop < interval:
            raise ValueError('invalid exec timing')
        return (child.returncode, stdout, stderr), interval / 1e6, stop / 1e6
    return (child.returncode, stdout, stderr), elapsed, 0.0


def measure(mode, tracer, program, shim, runner_env, cwd):
    arms = {
        'direct_a': (program, runner_env),
        'direct_b': (program, runner_env),
        'shim': (shim, {**runner_env, 'PATH': f'{shim.parent}:{runner_env["PATH"]}'}),
    }
    before = pressure()
    rows = []
    expected = None
    for index in range(REPEATS):
        order = ORDERS[index % len(ORDERS)]
        samples, stops = {}, 0.0
        for arm in order:
            binary, env = arms[arm]
            if mode == 'exec':
                with tempfile.TemporaryFile() as timing:
                    launch = 'shim' if arm == 'shim' else 'direct'
                    output, elapsed, stop = timed_run(
                        [tracer, str(timing.fileno()), launch, program, binary, '--version'], env, cwd, timing)
                stops += stop
            else:
                output, elapsed, _ = timed_run([binary, '--version'], env, cwd)
            if output[0] != 0 or (expected is not None and expected != output):
                raise RuntimeError(f'{mode} parity mismatch for {program.name}, arm {arm}, sample {index + 1}')
            expected = output
            samples[arm] = elapsed
        row = {'order': order, 'elapsed_ms': samples}
        if mode == 'exec':
            row['shim_stop_handling_ms'] = stops
        rows.append(row)
    if expected is None or not expected[1].splitlines():
        raise RuntimeError(f'{program.name} produced no version output')
    return {'rows': rows, 'psi_before': before, 'psi_after': pressure()}, expected


def percentiles(samples):
    return {'p50_ms': statistics.median(samples),
            'p95_ms': sorted(samples)[math.ceil(0.95 * (len(samples) - 1))]}


def summarize(phase):
    rows = [row['elapsed_ms'] for row in phase['rows']]
    return {
        'direct_a': percentiles([row['direct_a'] for row in rows]),
        'direct_b': percentiles([row['direct_b'] for row in rows]),
        'shim': percentiles([row['shim'] for row in rows]),
        'direct_b_minus_a': percentiles([row['direct_b'] - row['direct_a'] for row in rows]),
        'shim_minus_a': percentiles([row['shim'] - row['direct_a'] for row in rows]),
        'first_pair_shim_minus_a_ms': rows[0]['shim'] - rows[0]['direct_a'],
    }


def score(end_to_end, exec_timing):
    end_delta = end_to_end['shim_minus_a']
    if end_to_end['direct_b_minus_a']['p95_ms'] < LIMIT_MS:
        passed = max(end_delta.values()) < LIMIT_MS
        return {'method': 'end_to_end', 'status': 'PASS' if passed else 'FAIL'}
    if exec_timing['direct_b_minus_a']['p95_ms'] >= LIMIT_MS:
        return {'method': 'exec', 'status': 'INCOMPLETE'}
    passed = max(end_delta['p50_ms'], exec_timing['shim_minus_a']['p95_ms']) < LIMIT_MS
    return {'method': 'exec', 'status': 'PASS' if passed else 'FAIL'}


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def write_json(path, payload):
    with path.open('x', encoding='utf-8') as stream:
        json.dump(payload, stream, indent=2)
        stream.write('\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cli', type=Path)
    parser.add_argument('exec_control', type=Path)
    parser.add_argument('out', type=Path)
    parser.add_argument('--source-ref', required=True)
    parser.add_argument('--binary-sha256', required=True)
    args = parser.parse_args()
    if sys.platform != 'linux' or 'microsoft' not in platform.release().lower():
        parser.error('this campaign requires WSL2')
    if not re.fullmatch(r'[0-9a-f]{40}', args.source_ref):
        parser.error('--source-ref must be a full Git SHA')
    cli = args.cli.resolve(strict=True)
    binary_sha256 = digest(cli)
    if binary_sha256 != args.binary_sha256:
        parser.error('release binary digest does not match the registered candidate')
    tracer = args.exec_control.resolve(strict=True)
    out = args.out.resolve()
    out.mkdir(parents=True)
    shims = out / 'shims'
    env = {**os.environ, 'XDG_CONFIG_HOME': str(out / 'config'),
           'TINYCORGI_SOCKET': str(out / 'unused.sock'), 'TINYCORGI_DISABLE_AUTOSTART': '1',
           'RUSTUP_TOOLCHAIN': '1.100.0'}
    for key in ('TINYCORGI_LEASE', 'TINYCORGI_WORKERS', 'TINYCORGI_SHIM_DEPTH'):
        env.pop(key, None)
    subprocess.run([cli, 'shim', 'install', '--dir', shims], env=env, check=True)
    write_json(out / 'provenance.json', {
        'source_ref': args.source_ref, 'binary_sha256': binary_sha256,
        'exec_control_sha256': digest(tracer), 'os': platform.platform(),
        'samples_per_phase': REPEATS, 'orders': ORDERS, 'limit_ms': LIMIT_MS,
        'cpu_affinity': sorted(os.sched_getaffinity(0)),
    })
    results = {}
    for runner in RUNNERS:
        found = shutil.which(runner, path=env['PATH'])
        if found is None:
            parser.error(f'missing runner {runner}')
        raw_path = Path(found).absolute()
        program = raw_path.parent.resolve(strict=True) / raw_path.name
        runner_env = {**env, 'PATH': f'{program.parent}:{env["PATH"]}'}
        try:
            full, full_output = measure('end_to_end', tracer, program, shims / runner, runner_env, out)
            write_json(out / f'{runner}-end-to-end.json', full)
            exec_data, exec_output = measure('exec', tracer, program, shims / runner, runner_env, out)
            write_json(out / f'{runner}-exec.json', exec_data)
            if full_output != exec_output:
                raise RuntimeError(f'output differs between end-to-end and exec measurements for {runner}')
            end_to_end, exec_timing = summarize(full), summarize(exec_data)
            results[runner] = {
                'path': str(program), 'runner_sha256': digest(program),
                'version': full_output[1].decode().splitlines()[0],
                'end_to_end': end_to_end, 'exec': exec_timing,
                **score(end_to_end, exec_timing),
            }
        except (OSError, subprocess.TimeoutExpired, RuntimeError, ValueError) as error:
            results[runner] = {'status': 'INCOMPLETE', 'error': str(error)}
        print(json.dumps({'runner': runner, **results[runner]}), flush=True)
    write_json(out / 'report.json', results)
    return int(any(row['status'] != 'PASS' for row in results.values()))


if __name__ == '__main__':
    raise SystemExit(main())

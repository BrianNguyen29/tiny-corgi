#!/usr/bin/env python3
"""Compare direct and shim invocations using an operator-provided, pinned case matrix."""

import argparse
import hashlib
import json
import math
import os
import platform
import statistics
import subprocess
import time
from itertools import permutations
from pathlib import Path


def run(argv, cwd, env, timeout):
    start = time.perf_counter_ns()
    output = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, timeout=timeout, check=False)
    return output, (time.perf_counter_ns() - start) / 1_000_000


def percentile_95(values):
    ordered = sorted(values)
    return ordered[math.ceil((len(ordered) - 1) * 0.95)]


def describe_case(case, root, shims, socket, timeout, launcher=None):
    cwd = (root / case['cwd']).resolve(strict=True)
    runner_path = root / case['runner_path']
    real = runner_path.parent.resolve(strict=True) / runner_path.name
    if not real.is_file():
        raise ValueError(f'runner is unavailable: {real}')
    suffix = '.exe' if os.name == 'nt' else ''
    shim = (shims / (case['runner'] + suffix)).absolute()
    output = {'case': case['name'], 'ecosystem': case['ecosystem'], 'mode': case['mode']}
    env = os.environ.copy()
    env.pop('TINYCORGI_LEASE', None)
    env.pop('TINYCORGI_SHIM_DEPTH', None)
    env['TINYCORGI_SOCKET'] = str(socket)
    env['TINYCORGI_DISABLE_AUTOSTART'] = '1'
    env['PATH'] = os.pathsep.join((str(real.parent), env.get('PATH', '')))
    if case['mode'] == 'nested':
        env['TINYCORGI_LEASE'] = 'tc_transparency_fixture'
    samples = case.get('pairs', 1)
    if not 1 <= samples <= 1000:
        raise ValueError('pairs must be between 1 and 1000')
    delta = []
    launch_delta = []
    shim_minus_launch = []
    direct_args = [str(real), *case['args']]
    arms: dict[str, tuple[str | list[str], dict[str, str]]] = {'direct': (direct_args, env),
            'shim': ([str(shim), *case['args']],
                     {**env, 'PATH': os.pathsep.join((str(shims), env['PATH']))})}
    if launcher and case['args'] == ['--version'] and samples >= 6:
        if real.suffix.lower() in {'.cmd', '.bat'}:
            shell = Path(os.environ['SYSTEMROOT']) / 'System32' / 'cmd.exe'
            if any(character in str(real) for character in '%!^&|<>"\r\n'):
                raise ValueError('batch path is ambiguous for the launcher control')
            command = f'"{shell}" /d /v:off /s /c ""{real}" --version"'
            arms['direct'] = (command, env)
            launch_program = shell
        else:
            command = subprocess.list2cmdline(direct_args)
            launch_program = real
        arms['launcher'] = ([str(launcher), str(launch_program), command], env)
    orders = tuple(permutations(arms))
    for index in range(samples):
        order = orders[index % len(orders)]
        measured = {}
        for arm in order:
            argv, current_env = arms[arm]
            measured[arm] = run(argv, cwd, current_env, timeout)
        direct, direct_elapsed = measured['direct']
        wrapped, shim_elapsed = measured['shim']
        status_ok = direct.returncode == wrapped.returncode == case['exit_code']
        stdout_ok = direct.stdout == wrapped.stdout
        stderr_ok = direct.stderr == wrapped.stderr
        if not (status_ok and stdout_ok and stderr_ok):
            output.update(status='FAIL', pair=index + 1, direct_code=direct.returncode,
                          shim_code=wrapped.returncode, stdout_match=stdout_ok, stderr_match=stderr_ok)
            for label, execution in [('direct', direct), ('shim', wrapped)]:
                output[label + '_stdout_sha256'] = hashlib.sha256(execution.stdout).hexdigest()
                output[label + '_stderr_sha256'] = hashlib.sha256(execution.stderr).hexdigest()
            return output
        delta.append(shim_elapsed - direct_elapsed)
        if 'launcher' in measured:
            launched, launched_elapsed = measured['launcher']
            if (launched.returncode, launched.stdout, launched.stderr) != (direct.returncode, direct.stdout, direct.stderr):
                output.update(status='INCOMPLETE', pair=index + 1,
                              reason='launcher control output or exit code differs from direct')
                return output
            launch_delta.append(launched_elapsed - direct_elapsed)
            shim_minus_launch.append(shim_elapsed - launched_elapsed)
    if launch_delta:
        output['launcher_control'] = {
            label: {'p50_ms': statistics.median(values), 'p95_ms': percentile_95(values), 'samples_ms': values}
            for label, values in [('launcher_minus_direct', launch_delta), ('shim_minus_launcher', shim_minus_launch)]
        }
    p50 = statistics.median(delta)
    p95 = percentile_95(delta)
    status = 'PASS' if samples == 1 or (p50 < 10 and p95 < 10) else 'FAIL'
    output.update(status=status, p50_overhead_ms=p50, p95_overhead_ms=p95, pairs=samples,
                  first_pair_overhead_ms=delta[0], paired_overhead_ms=delta)
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest', type=Path)
    parser.add_argument('--shims', required=True, type=Path)
    parser.add_argument('--missing-socket', required=True, type=Path)
    parser.add_argument('--out', required=True, type=Path)
    parser.add_argument('--timeout', type=float, default=120)
    parser.add_argument('--windows-launcher', type=Path, help='optional paired CreateProcessW control for --version')
    args = parser.parse_args()
    if args.windows_launcher:
        if os.name != 'nt' or not args.windows_launcher.is_file():
            parser.error('--windows-launcher requires an existing native Windows executable')
        args.windows_launcher = args.windows_launcher.resolve()
    if args.missing_socket.exists():
        parser.error('--missing-socket must point to an unused endpoint')
    try:
        cases = json.loads(args.manifest.read_text(encoding='utf-8'))
        if not isinstance(cases, list) or not cases:
            raise ValueError('manifest must be a nonempty array of cases')
        for case in cases:
            if not isinstance(case, dict) or not {'name', 'cwd', 'runner_path', 'runner', 'mode', 'args', 'exit_code', 'ecosystem'} <= case.keys():
                raise ValueError('case is missing a required field')
            if case['mode'] not in {'passthrough', 'nested'}:
                raise ValueError("case mode must be 'passthrough' or 'nested'")
    except (OSError, ValueError) as error:
        parser.error(f'invalid manifest: {error}')
    results = []
    for case in cases:
        try:
            results.append(describe_case(case, args.manifest.resolve().parent, args.shims.resolve(),
                                         args.missing_socket.absolute(), args.timeout, args.windows_launcher))
        except (OSError, subprocess.TimeoutExpired, ValueError) as error:
            results.append({'case': case['name'], 'status': 'INCOMPLETE', 'reason': str(error)})
    ecosystems = sorted({case['ecosystem'] for case in cases})
    statuses = {result['status'] for result in results}
    complete = len(cases) >= 20 and set(ecosystems) == {'rust', 'python', 'typescript', 'go'}
    status = 'FAIL' if 'FAIL' in statuses else 'PASS' if complete and statuses == {'PASS'} else 'INCOMPLETE'
    with args.out.open('x', encoding='utf-8') as stream:
        json.dump({'command_parity_status': status, 'os': platform.platform(), 'ecosystems': ecosystems,
                   'command_parity': results}, stream, indent=2)
        stream.write('\n')
    print(f'{status}: {len(cases)} command parity cases on {len(ecosystems)} ecosystems')
    return 1 if status == 'FAIL' else 0


if __name__ == '__main__':
    raise SystemExit(main())

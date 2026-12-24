#!/usr/bin/env python3
"""Compare direct and shim invocations using an operator-provided, pinned case matrix.

The default scope is a complete compatibility matrix: at least 20 unique cases
covering rust, python, typescript and go, with matching behavior and paired shim
overhead below the preregistered 10 ms p50/p95 limits. ``--scope windows-launch``
instead requires the four distinct registered Windows runners at exactly 100
pairs each plus passing launcher controls, while still reporting
``full_matrix_status`` as ``INCOMPLETE``. ``--scope g2`` uses the same four-
runner/100-pair criteria for the preregistered G2 commands. Report sections keep
behavior parity, shim overhead, active scope completeness, full-matrix status
and the optional Windows launcher microbenchmark separate. Incomplete evidence
fails closed with exit status 3 and a threshold breach, launcher mismatch or
behavior mismatch exits 1.
"""

import argparse
import hashlib
import json
import math
import os
import platform
import statistics
import subprocess
import time
from collections import Counter
from itertools import permutations
from pathlib import Path

REQUIRED_CASES = 20
REQUIRED_ECOSYSTEMS = ('go', 'python', 'rust', 'typescript')
REQUIRED_RUNNERS = ('cargo', 'make', 'npm', 'uv')
REQUIRED_PAIRS = 100
SCOPES = ('full', 'windows-launch', 'g2')
OVERHEAD_LIMIT_MS = 10.0
LAUNCHER_MIN_PAIRS = 6
EXIT_PASS = 0
EXIT_FAIL = 1
EXIT_INCOMPLETE = 3


def run(argv, cwd, env, timeout):
    start = time.perf_counter_ns()
    output = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, timeout=timeout, check=False)
    return output, (time.perf_counter_ns() - start) / 1_000_000


def percentile_95(values):
    ordered = sorted(values)
    return ordered[math.ceil((len(ordered) - 1) * 0.95)]


def summarize(values):
    return {
        'p50_ms': statistics.median(values),
        'p95_ms': percentile_95(values),
        'pairs': len(values),
        'samples_ms': values,
    }


def batch_launch(real, args):
    """Return (cmd.exe, command line) for a Windows batch runner."""
    shell = Path(os.environ['SYSTEMROOT']) / 'System32' / 'cmd.exe'
    if any(character in str(real) for character in '%!^&|<>"\r\n'):
        raise ValueError('batch path is ambiguous for the launcher control')
    if args != ['--version']:
        raise ValueError('batch launch control only supports --version')
    return shell, f'"{shell}" /d /v:off /s /c ""{real}" --version"'


def direct_arm(real, args, batch, env):
    if batch:
        shell, command = batch_launch(real, args)
        # cmd.exe /c receives the whole command line in one string.
        return (command, env), shell
    return ([str(real), *args], env), real


def describe_case(case, root, shims, socket, timeout, launcher=None):
    cwd = (root / case['cwd']).resolve(strict=True)
    runner_path = root / case['runner_path']
    real = runner_path.parent.resolve(strict=True) / runner_path.name
    if not real.is_file():
        raise ValueError(f'runner is unavailable: {real}')
    suffix = '.exe' if os.name == 'nt' else ''
    shim = (shims / (case['runner'] + suffix)).absolute()
    result = {
        'case': case['name'],
        'ecosystem': case['ecosystem'],
        'runner': case['runner'],
        'mode': case['mode'],
    }
    env = os.environ.copy()
    if case['mode'] == 'nested':
        if not all(env.get(key) for key in ('TINYCORGI_LEASE', 'TINYCORGI_LEASE_OWNER_PID', 'TINYCORGI_LEASE_OWNER_START')):
            raise ValueError('nested measurements require running the verifier under tinycorgi run')
        env.pop('TINYCORGI_WORKERS', None)
    else:
        for key in ('TINYCORGI_LEASE', 'TINYCORGI_LEASE_OWNER_PID', 'TINYCORGI_LEASE_OWNER_START', 'TINYCORGI_WORKERS'):
            env.pop(key, None)
    env.pop('TINYCORGI_SHIM_DEPTH', None)
    env['TINYCORGI_SOCKET'] = str(socket)
    env['TINYCORGI_DISABLE_AUTOSTART'] = '1'
    env['PATH'] = os.pathsep.join((str(real.parent), env.get('PATH', '')))

    samples = case.get('pairs', 1)
    if isinstance(samples, bool) or not isinstance(samples, int) or not 1 <= samples <= 1000:
        raise ValueError('pairs must be between 1 and 1000')
    shim_env = {**env, 'PATH': os.pathsep.join((str(shims), env['PATH']))}

    # Launcher microbenchmark eligibility is decided before the parity phase so
    # the two measurements stay independent and separately reported.
    launcher_batch = bool(
        launcher and case['args'] == ['--version']
        and real.suffix.lower() in {'.cmd', '.bat'}
    )
    direct, launch_program = direct_arm(real, case['args'], launcher_batch, env)
    arms = {
        'direct': direct,
        'shim': ([str(shim), *case['args']], shim_env),
    }
    orders = tuple(permutations(arms))
    delta = []
    behavior = {'pairs': samples}
    for index in range(samples):
        order = orders[index % len(orders)]
        measured = {}
        for arm in order:
            argv, current_env = arms[arm]
            measured[arm] = run(argv, cwd, current_env, timeout)
        direct_output, direct_elapsed = measured['direct']
        wrapped, shim_elapsed = measured['shim']
        status_ok = direct_output.returncode == wrapped.returncode == case['exit_code']
        stdout_ok = direct_output.stdout == wrapped.stdout
        stderr_ok = direct_output.stderr == wrapped.stderr
        if not (status_ok and stdout_ok and stderr_ok):
            behavior.update(
                status='FAIL', pair=index + 1,
                direct_code=direct_output.returncode, shim_code=wrapped.returncode,
                stdout_match=stdout_ok, stderr_match=stderr_ok,
            )
            for label, execution in [('direct', direct_output), ('shim', wrapped)]:
                result[label + '_stdout_sha256'] = hashlib.sha256(execution.stdout).hexdigest()
                result[label + '_stderr_sha256'] = hashlib.sha256(execution.stderr).hexdigest()
            result.update(
                status='FAIL', behavior=behavior,
                overhead={'status': 'INCOMPLETE',
                          'reason': 'overhead not measured after behavior mismatch'},
                pair=index + 1,
                direct_code=direct_output.returncode,
                shim_code=wrapped.returncode,
                stdout_match=stdout_ok,
                stderr_match=stderr_ok,
            )
            return result
        delta.append(shim_elapsed - direct_elapsed)

    behavior.update(status='PASS', pairs_checked=samples)
    p50 = statistics.median(delta)
    p95 = percentile_95(delta)
    passed = p50 < OVERHEAD_LIMIT_MS and p95 < OVERHEAD_LIMIT_MS
    overhead = {
        'status': 'PASS' if passed else 'FAIL',
        'limit_ms': OVERHEAD_LIMIT_MS,
        'metric': 'paired shim-minus-direct p50 and p95',
        'p50_ms': p50,
        'p95_ms': p95,
        'pairs': samples,
        'samples_ms': delta,
    }
    result.update(
        status='PASS' if passed else 'FAIL',
        behavior=behavior,
        overhead=overhead,
        p50_overhead_ms=p50,
        p95_overhead_ms=p95,
        pairs=samples,
        first_pair_overhead_ms=delta[0],
        paired_overhead_ms=delta,
    )

    if launcher and case['args'] == ['--version']:
        if samples < LAUNCHER_MIN_PAIRS:
            result['launcher_control'] = {
                'status': 'INCOMPLETE',
                'reason': f'launcher microbenchmark requires at least {LAUNCHER_MIN_PAIRS} pairs',
            }
            return result
        if launcher_batch:
            launch_command = direct[0]
        else:
            launch_command = subprocess.list2cmdline([str(real), *case['args']])
        launcher_arms = {
            'direct': direct,
            'launcher': ([str(launcher), str(launch_program), launch_command], env),
        }
        launcher_orders = tuple(permutations(launcher_arms))
        launch_delta = []
        launcher_behavior = {'pairs': samples}
        for index in range(samples):
            order = launcher_orders[index % len(launcher_orders)]
            measured = {}
            for arm in order:
                argv, current_env = launcher_arms[arm]
                measured[arm] = run(argv, cwd, current_env, timeout)
            direct_output, direct_elapsed = measured['direct']
            launched, launched_elapsed = measured['launcher']
            if (launched.returncode, launched.stdout, launched.stderr) != (
                direct_output.returncode, direct_output.stdout, direct_output.stderr
            ):
                launcher_behavior.update(status='FAIL', pair=index + 1,
                                         reason='launcher control output or exit code differs from direct')
                result['launcher_control'] = {
                    'status': 'FAIL',
                    'behavior': launcher_behavior,
                    'overhead': {'status': 'INCOMPLETE',
                                 'reason': 'launcher overhead not measured after behavior mismatch'},
                }
                result['status'] = 'FAIL'
                return result
            launch_delta.append(launched_elapsed - direct_elapsed)
        launcher_behavior.update(status='PASS', pairs_checked=samples)
        launcher_p50 = statistics.median(launch_delta)
        launcher_p95 = percentile_95(launch_delta)
        # The launcher phase is measured independently from the shim phase, so
        # attribution combines the two paired-against-direct series by index.
        shim_minus_launcher = [shim_delta - launch_value
                               for shim_delta, launch_value in zip(delta, launch_delta)]
        result['launcher_control'] = {
            'status': 'PASS',
            'method': 'paired minimal CreateProcessW launcher vs direct on --version',
            'behavior': launcher_behavior,
            'overhead': {
                'launcher_minus_direct': summarize(launch_delta),
                'shim_minus_direct': summarize(delta),
                'shim_minus_launcher': summarize(shim_minus_launcher),
                'shim_minus_launcher_p50_ms': p50 - launcher_p50,
                'shim_minus_launcher_p95_ms': p95 - launcher_p95,
                'attribution_note': 'derived from separately paired direct baselines',
            },
            'launcher_minus_direct': summarize(launch_delta),
            'shim_minus_launcher': summarize(shim_minus_launcher),
        }
    return result


def validate_cases(cases):
    if not isinstance(cases, list) or not cases:
        raise ValueError('manifest must be a nonempty array of cases')
    required = {'name', 'cwd', 'runner_path', 'runner', 'mode', 'args', 'exit_code', 'ecosystem'}
    for case in cases:
        if not isinstance(case, dict) or not required <= case.keys():
            raise ValueError('case is missing a required field')
        if not isinstance(case['name'], str) or not case['name'].strip():
            raise ValueError('case name must be a nonempty string')
        if not isinstance(case['runner'], str) or not case['runner']:
            raise ValueError('case runner must be a nonempty string')
        if not isinstance(case['runner_path'], str) or not case['runner_path']:
            raise ValueError('case runner_path must be a nonempty string')
        if not isinstance(case['cwd'], str) or not case['cwd']:
            raise ValueError('case cwd must be a nonempty string')
        if not isinstance(case['ecosystem'], str) or not case['ecosystem']:
            raise ValueError('case ecosystem must be a nonempty string')
        if case['mode'] not in {'passthrough', 'nested'}:
            raise ValueError("case mode must be 'passthrough' or 'nested'")
        if not isinstance(case['args'], list) or not all(isinstance(arg, str) for arg in case['args']):
            raise ValueError('case args must be a list of strings')
        if isinstance(case['exit_code'], bool) or not isinstance(case['exit_code'], int):
            raise ValueError('case exit_code must be an integer')
        pairs = case.get('pairs', 1)
        if isinstance(pairs, bool) or not isinstance(pairs, int) or not 1 <= pairs <= 1000:
            raise ValueError('pairs must be between 1 and 1000')


def _duplicate_names(cases):
    counts = Counter(case['name'] for case in cases)
    return sorted(name for name, count in counts.items() if count > 1)


def _executed_count(results):
    return sum(
        result.get('behavior', {}).get('status') in {'PASS', 'FAIL'}
        for result in results
    )


def full_matrix_assessment(cases, results):
    ecosystems = sorted({case['ecosystem'] for case in cases})
    missing_ecosystems = sorted(set(REQUIRED_ECOSYSTEMS) - set(ecosystems))
    duplicates = _duplicate_names(cases)
    executed_cases = _executed_count(results)
    executed = len(results) == len(cases) and executed_cases == len(cases)
    complete = (
        len(cases) >= REQUIRED_CASES
        and not duplicates
        and not missing_ecosystems
        and executed
    )
    return {
        'status': 'COMPLETE' if complete else 'INCOMPLETE',
        'cases': len(cases),
        'unique_cases': len({case['name'] for case in cases}),
        'required_cases': REQUIRED_CASES,
        'executed_cases': executed_cases,
        'duplicate_case_names': duplicates,
        'ecosystems': ecosystems,
        'required_ecosystems': sorted(REQUIRED_ECOSYSTEMS),
        'missing_ecosystems': missing_ecosystems,
    }


def scoped_assessment(scope, cases, results, launcher_status, launcher_requested):
    runner_counts = Counter(case['runner'] for case in cases)
    required_runners = sorted(REQUIRED_RUNNERS)
    duplicates = _duplicate_names(cases)
    duplicate_runners = sorted(name for name, count in runner_counts.items() if count > 1)
    missing_runners = sorted(set(required_runners) - set(runner_counts))
    unexpected_runners = sorted(set(runner_counts) - set(required_runners))
    pairs_mismatch = [case['name'] for case in cases
                      if case.get('pairs', 1) != REQUIRED_PAIRS]
    args_mismatch = [case['name'] for case in cases if case['args'] != ['--version']]
    executed_cases = _executed_count(results)
    executed = len(results) == len(cases) and executed_cases == len(cases)
    launcher_required = scope == 'windows-launch' or (
        scope == 'g2' and launcher_requested
    )
    launcher_available = not launcher_required or launcher_status in {'PASS', 'FAIL'}
    complete = (
        len(cases) == len(required_runners)
        and not duplicates
        and not duplicate_runners
        and not missing_runners
        and not unexpected_runners
        and not pairs_mismatch
        and not args_mismatch
        and executed
        and launcher_available
    )
    return {
        'scope': scope,
        'status': 'COMPLETE' if complete else 'INCOMPLETE',
        'cases': len(cases),
        'unique_cases': len({case['name'] for case in cases}),
        'required_cases': len(required_runners),
        'executed_cases': executed_cases,
        'duplicate_case_names': duplicates,
        'runners': {name: runner_counts[name] for name in sorted(runner_counts)},
        'required_runners': required_runners,
        'missing_runners': missing_runners,
        'duplicate_runners': duplicate_runners,
        'unexpected_runners': unexpected_runners,
        'required_pairs': REQUIRED_PAIRS,
        'pairs_mismatch_cases': pairs_mismatch,
        'args_mismatch_cases': args_mismatch,
        'launcher_required': launcher_required,
        'launcher_status': launcher_status,
    }


def overall_status(completeness, behavior_status, overhead_status, launcher_status,
                   case_statuses, launcher_required=False):
    if 'FAIL' in {behavior_status, overhead_status, launcher_status}:
        return 'FAIL'
    if completeness['status'] != 'COMPLETE':
        return 'INCOMPLETE'
    if behavior_status != 'PASS' or overhead_status != 'PASS':
        return 'INCOMPLETE'
    if launcher_required and launcher_status != 'PASS':
        return 'INCOMPLETE'
    if launcher_status not in {'PASS', 'NOT_REQUESTED'}:
        return 'INCOMPLETE'
    if any(status != 'PASS' for status in case_statuses):
        return 'INCOMPLETE'
    return 'PASS'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest', type=Path)
    parser.add_argument('--shims', required=True, type=Path)
    parser.add_argument('--missing-socket', required=True, type=Path)
    parser.add_argument('--out', required=True, type=Path)
    parser.add_argument('--timeout', type=float, default=120)
    parser.add_argument('--scope', choices=SCOPES, default='full',
                        help='active completeness contract (default: full)')
    parser.add_argument('--windows-launcher', type=Path, help='optional paired CreateProcessW microbenchmark for --version')
    args = parser.parse_args()
    if args.windows_launcher:
        if os.name != 'nt' or not args.windows_launcher.is_file():
            parser.error('--windows-launcher requires an existing native Windows executable')
        args.windows_launcher = args.windows_launcher.resolve()
    if args.missing_socket.exists():
        parser.error('--missing-socket must point to an unused endpoint')
    try:
        cases = json.loads(args.manifest.read_text(encoding='utf-8-sig'))
        validate_cases(cases)
    except (OSError, ValueError) as error:
        parser.error(f'invalid manifest: {error}')
    results = []
    for case in cases:
        try:
            results.append(describe_case(case, args.manifest.resolve().parent, args.shims.resolve(),
                                         args.missing_socket.absolute(), args.timeout, args.windows_launcher))
        except (OSError, subprocess.TimeoutExpired, ValueError) as error:
            results.append({
                'case': case['name'], 'ecosystem': case['ecosystem'], 'runner': case['runner'],
                'mode': case['mode'], 'status': 'INCOMPLETE',
                'behavior': {'status': 'INCOMPLETE', 'reason': str(error)},
                'overhead': {'status': 'INCOMPLETE', 'reason': str(error)},
                'reason': str(error),
            })
    ecosystems = sorted({case['ecosystem'] for case in cases})
    behavior_statuses = [result.get('behavior', {}).get('status', 'INCOMPLETE') for result in results]
    if 'FAIL' in behavior_statuses:
        behavior_status = 'FAIL'
    elif behavior_statuses and all(status == 'PASS' for status in behavior_statuses):
        behavior_status = 'PASS'
    else:
        behavior_status = 'INCOMPLETE'
    overhead_statuses = [result.get('overhead', {}).get('status', 'INCOMPLETE') for result in results]
    if 'FAIL' in overhead_statuses:
        overhead_status = 'FAIL'
    elif overhead_statuses and all(status == 'PASS' for status in overhead_statuses):
        overhead_status = 'PASS'
    else:
        overhead_status = 'INCOMPLETE'

    if args.windows_launcher:
        eligible = [case for case in cases if case['args'] == ['--version']]
        controls = []
        missing_controls = []
        for case, result in zip(cases, results):
            if case['args'] != ['--version']:
                continue
            control = result.get('launcher_control')
            if control is None:
                missing_controls.append(case['name'])
            else:
                controls.append({'case': case['name'], **control})
        control_statuses = [control.get('status', 'INCOMPLETE') for control in controls]
        if 'FAIL' in control_statuses:
            launcher_status = 'FAIL'
        elif not eligible or missing_controls or 'INCOMPLETE' in control_statuses:
            launcher_status = 'INCOMPLETE'
        else:
            launcher_status = 'PASS'
        launcher_microbenchmark = {
            'status': launcher_status,
            'eligible_cases': len(eligible),
            'measured_cases': len(controls),
            'missing_cases': missing_controls,
            'cases': controls,
        }
    else:
        launcher_status = 'NOT_REQUESTED'
        launcher_microbenchmark = {'status': 'NOT_REQUESTED', 'eligible_cases': 0,
                                   'measured_cases': 0, 'missing_cases': [], 'cases': []}

    full_matrix = full_matrix_assessment(cases, results)
    if args.scope == 'full':
        completeness = full_matrix
    else:
        completeness = scoped_assessment(
            args.scope, cases, results, launcher_status, bool(args.windows_launcher))
    complete = completeness['status'] == 'COMPLETE'
    launcher_required = args.scope == 'windows-launch'
    case_statuses = [result['status'] for result in results]
    status = overall_status(completeness, behavior_status, overhead_status,
                            launcher_status, case_statuses, launcher_required)
    report = {
        'schema_version': 3,
        'scope': args.scope,
        'command_parity_status': status,
        'behavior_status': behavior_status,
        'overhead_status': overhead_status,
        'overhead_limit_ms': OVERHEAD_LIMIT_MS,
        'full_matrix_status': full_matrix['status'],
        'completeness': completeness,
        'full_matrix': full_matrix,
        'launcher_microbenchmark': launcher_microbenchmark,
        'os': platform.platform(),
        'ecosystems': ecosystems,
        'command_parity': results,
    }
    with args.out.open('x', encoding='utf-8') as stream:
        json.dump(report, stream, indent=2)
        stream.write('\n')
    print(
        f'{status}: scope={args.scope} {len(cases)} command parity cases on '
        f'{len(ecosystems)} ecosystems (complete={complete}, '
        f'full_matrix={full_matrix["status"]}, behavior={behavior_status}, '
        f'overhead={overhead_status}, launcher={launcher_status})'
    )
    if status == 'FAIL':
        return EXIT_FAIL
    if status == 'INCOMPLETE':
        return EXIT_INCOMPLETE
    return EXIT_PASS


if __name__ == '__main__':
    raise SystemExit(main())

#!/usr/bin/env python3
"""Guarded, exploratory local comparison. W6/W7 use lease-contention.py --lost-client."""
import argparse
import importlib.util
import json
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import tomllib
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import bench_limits
import competitive_score

module = importlib.util.spec_from_file_location('low_core', Path(__file__).with_name('low-core.py'))
if module is None or module.loader is None:
    raise RuntimeError('cannot load low-core.py')
low = importlib.util.module_from_spec(module)
sys.modules[module.name] = low
module.loader.exec_module(low)

BASELINES = ('one_slot', 'preset', 'direct', 'static_j2', 'two_slot', 'managed')
SLOTS = {'one_slot': 'preset_one_slot', 'two_slot': 'preset_two_slot',
         'static_j2': 'preset_two_slot', 'coreslot': 'direct'}
INTERACTIVE = {
    'true': ['/bin/true'],
    'git-status': ['git', '--no-optional-locks', 'status', '--porcelain'],
    'cargo-metadata': ['cargo', 'metadata', '--offline', '--no-deps', '--format-version', '1'],
}
# Fail closed before exec if Coreslot did not admit this command under our guard.
MARKER = '''set -eu
read -r group < /proc/self/cgroup
case "$group" in */"$1"/*) ;; *) exit 125 ;; esac
test -n "${CORESLOT_HOLD:-}" && test -z "${CORESLOT_UNBUDGETED+x}" || exit 125
printf '%s\\n' "$CORESLOT_HOLD" > "$2"
shift 2
exec "$@"
'''


class GuardProbe(low.Probe):
    peak_bytes = None

    def _sample_host(self):
        super()._sample_host()
        try:
            current = int((self.group / 'memory.current').read_text())
        except (ValueError, OSError):
            return
        self.peak_bytes = max(self.peak_bytes or 0, current)


def oom_count(group):
    events = dict(line.split() for line in (group / 'memory.events').read_text().splitlines())
    return int(events['oom_kill'])


def fixture_for(args):
    if args.scenario == 'W4':
        return {'work_ms': 0, 'crates': [{'name': name, 'cwd': str(args.out)}
                                         for name in ('short-a', 'short-b')]}
    if args.scenario == 'W8':
        return low.workspace_fixture(args.out)
    fixture = low.write_fixture(args.out, 1, args.iterations, mixed=args.scenario == 'W2',
                                mixed_go=args.scenario == 'W3')
    if args.scenario in ('W9', 'W10'):
        fixture.update(arrival_ms=args.arrival_ms or 250, interactive=args.scenario == 'W10')
    if args.scenario == 'W10':
        fixture['interactive_command'] = getattr(args, 'interactive_command', None) or 'true'
    if args.scenario == 'W9' and getattr(args, 'trace_grants', False):
        fixture['trace_grants'] = True
    if args.scenario == 'W11':
        fixture.update(source_change=True, changed_iterations=args.iterations * 2)
    if args.scenario == 'W12':
        fixture.update(bursts=8, pause_ms=250)
        for crate in fixture['crates']:
            path = next((Path(crate['cwd']) / 'tests').glob('*.rs'))
            path.write_text(path.read_text().splitlines()[0] + '''
#[test]
fn bursts() {
    for _ in 0..8 {
        burn(1);
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
}
''')
        fixture['digest'] = low.fixture_digest(Path(fixture['root']))
    if args.scenario == 'W5':
        for crate in fixture['crates']:
            path = next((Path(crate['cwd']) / 'tests').glob('*.rs'))
            path.write_text(path.read_text().splitlines()[0] + '''
#[test]
fn late_peak() {
    for _ in 0..5 { burn(1); }
    let mut pages = vec![0u8; 96 * 1024 * 1024];
    for byte in pages.iter_mut().step_by(4096) { *byte = 1; }
    std::thread::sleep(std::time::Duration::from_millis(250));
    std::hint::black_box(pages);
}
''')
        fixture['digest'] = low.fixture_digest(Path(fixture['root']))
    return fixture


def build_spec(name, ctx, coreslot, scratch, cold):
    if name == 'static_j2':
        ctx = replace(ctx, workers=2)
    spec = low.arm_spec(SLOTS.get(name, name), ctx)
    spec['name'] = name
    state = ctx.out / f'coreslot-{ctx.round_index}' if name == 'coreslot' else None
    if state is not None:
        state.mkdir(mode=0o700)
    for index, job in enumerate(spec['jobs']):
        if index and ctx.fixture.get('arrival_ms'):
            job['arrival_ms'] = ctx.fixture['arrival_ms']
        interactive = index == 1 and ctx.fixture.get('interactive')
        if ctx.fixture.get('short') or interactive:
            kind = ctx.fixture['interactive_command'] if interactive else 'true'
            if kind == 'git-status':
                job['cwd'] = str(ctx.out / 'probe' / 'repo')
                job['env'] = {k: v for k, v in job['env'].items() if not k.startswith('GIT_')}
            command = [str(ctx.binary), '--version'] if kind == 'cli-version' else INTERACTIVE[kind]
            job['argv'] = low.managed_argv(ctx, command) if name == 'managed' else command
            if interactive and name == 'managed':
                split = job['argv'].index('--')
                job['argv'][split:split] = ['--priority', 'interactive']
        if cold:
            job['env']['CARGO_TARGET_DIR'] = str(scratch / str(index))
            job['prime_env'] = {'CARGO_TARGET_DIR': str(scratch / f'prime-{index}')}
        if state is not None:
            job['env']['CORESLOT_STATE_DIR'] = str(state)
            job['argv'] = [str(coreslot), 'run', '--restart=no', '--mem', '128M',
                           '--label', f'job{index}', '--', '/bin/sh', '-c', MARKER,
                           'verify', low.shared_slice_name(), str(state / f'hold-{index}'),
                           *job['argv']]
    return spec


def grant_inputs(path, arm):
    """Match the second measured W9 grant, excluding warmup leases."""
    jobs = {job['index']: job['trace'] for job in arm['jobs']}
    first, second = jobs[0]['lease_id'], jobs[1]['lease_id']
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 8 * 1024 * 1024:
        raise ValueError('missing or oversized scheduler trace')
    steps = 0
    ended = False
    result = None
    with path.open('rb') as stream:
        header = json.loads(stream.readline(65537))
        if header['record'] != 'header' or header['schema_version'] != 1:
            raise ValueError('unsupported scheduler trace')
        reserve = header['config']['policy'].get('adaptive_cpu_reserve')
        while line := stream.readline(65537):
            if ended or len(line) > 65536:
                raise ValueError('invalid scheduler record')
            record = json.loads(line)
            if record['record'] == 'end' and record['steps'] == steps:
                ended = True
                continue
            if record['record'] != 'step' or steps >= 10000:
                raise ValueError('incomplete scheduler trace')
            steps += 1
            for decision in record['decisions']:
                grant = decision.get('Grant')
                if not grant or grant['lease_id'] != second:
                    continue
                if result is not None or grant['workers'] != jobs[1]['allocated_workers']:
                    raise ValueError('inconsistent measured grant')
                running = record['state']['running'].get(first)
                cpu = running.get('cpu_millicores') if running is not None else None
                if cpu is not None and (type(cpu) is not int or not 0 <= cpu < 2**32):
                    raise ValueError('invalid running CPU sample')
                result = dict(adaptive_cpu_reserve=reserve, first_running=running is not None,
                              first_cpu_millicores=cpu, workers=grant['workers'],
                              degraded_mode=grant['degraded_mode'])
    if not ended or result is None:
        raise ValueError('missing scheduler footer or measured grant')
    return dict(result, sha256=low._digest(path))


def verify_coreslot(binary, spec, arm):
    env = spec['jobs'][0]['env']
    state = Path(env['CORESLOT_STATE_DIR'])
    result = subprocess.run([binary, 'status', '--json'], env=env, timeout=5,
                            capture_output=True, text=True)
    (state / 'status.json').write_text(result.stdout)
    if result.returncode:
        return False
    status = json.loads(result.stdout)
    holds = []
    for job in arm['jobs']:
        marker = state / f"hold-{job['index']}"
        job['hold'] = marker.read_text().strip() if marker.is_file() else None
        holds.append(job['hold'])
    return (len(set(holds)) == low.JOB_COUNT and all(holds)
            and status.get('state_dir') == str(state) and status.get('degraded', True) is None
            and status.get('holds') == [] and status.get('tickets') == [])


def matching_history(database, arm):
    """Count measured leases with a prior usable seed of the same fingerprint."""
    seeds = low.job_lease_ids(arm.get('prime'))
    measured = low.job_lease_ids(arm['jobs'])
    if len(seeds) != low.JOB_COUNT or len(measured) != low.JOB_COUNT:
        return 0
    with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        rows = db.execute("""
            SELECT id, lease_id, fingerprint_key FROM run_history
            WHERE outcome_class = 'Passed' AND peak_mb > 0
            ORDER BY id LIMIT ?
        """, (len(seeds) + len(measured) + 1,)).fetchall()
    if len(rows) != len(seeds) + len(measured):
        return 0
    prior = rows[:len(seeds)]
    timed = rows[len(seeds):]
    if ({lease for _, lease, _ in prior} != set(seeds)
            or {lease for _, lease, _ in timed} != set(measured)):
        return 0
    fingerprints = {key for _, _, key in prior if key}
    return sum(key in fingerprints for _, _, key in timed)


def measure(name, ctx, args):
    if ctx.fixture.get('source_change'):
        # Establish the same pre-edit build for every arm, including the seed.
        for crate in ctx.fixture['crates']:
            (Path(crate['cwd']) / 'src' / 'lib.rs').write_text(
                low.fixed_source(ctx.fixture['iterations']), encoding='utf-8')
        warmup = ctx.out / "warmups" / f"round-{ctx.round_index}" / name
        low.run_warmup(warmup, ctx.fixture, ctx.workers, ctx.env, 90)
    settle = low.wait_for_quiet(args.settle_secs)
    bench_limits.check_host()
    if not settle['settled']:
        raise low.HarnessError('host did not settle')
    group = ctx.probe.group
    before = oom_count(group)
    with tempfile.TemporaryDirectory(dir=ctx.out) as scratch:
        spec = build_spec(name, ctx, args.coreslot, Path(scratch), args.scenario == 'W1')
        arm = low.execute_arm(name, ctx, spec=spec)
    arm['settle'] = settle
    arm['oom_kills'] = oom_count(group) - before
    arm['sampled_parent_peak_bytes'] = ctx.probe.peak_bytes
    arm['timeouts'] = sum(job['timeout'] for job in arm['jobs'])
    state = arm.get('slice') or {}
    # low-core checks sibling scopes. Direct commands also inherit the harness scope.
    scope = Path('/sys/fs/cgroup') / low.current_cgroup_path().lstrip('/')
    remaining = set((scope / 'cgroup.procs').read_text().split()) - {str(os.getpid())}
    arm['scope_residual_pids'] = sorted(remaining)
    arm['residual'] = bool(remaining or state.get('error')) or state.get('drained') is not True
    arm['verified'] = not arm['error'] and not arm.get('fail_open')
    if arm['verified'] and name == 'managed':
        arm['verified'] = not low.managed_problems(arm)
        if arm['verified'] and ctx.fixture.get('trace_grants'):
            source = ctx.out / 'daemon' / f'round-{ctx.round_index}' / 'scheduler.jsonl'
            path = source.rename(ctx.out / f'round-{ctx.round_index}-scheduler.jsonl')
            try:
                arm['grant_inputs'] = grant_inputs(path, arm)
            except (AttributeError, KeyError, TypeError, RecursionError, ValueError) as error:
                raise low.HarnessError(f'invalid scheduler trace: {error}') from error
    if arm['verified'] and name == 'managed' and ctx.fixture['history'] != 'cold':
        database = ctx.out / 'daemon' / f'round-{ctx.round_index}' / 'history.db'
        arm['jobs_with_prior_history'] = matching_history(database, arm)
        if arm['jobs_with_prior_history'] != low.JOB_COUNT:
            arm['verified'] = False
            arm['error'] = 'missing successful positive-peak history for measured jobs'
    if arm['verified'] and name == 'coreslot':
        arm['verified'] = verify_coreslot(args.coreslot, spec, arm)
    if args.scenario in ('W9', 'W10') and arm['verified']:
        jobs = {job['index']: job for job in arm['jobs']}
        if len(jobs) != 2 or jobs[0]['finished_ms'] <= jobs[1]['arrival_ms']:
            arm['verified'] = False
            arm['error'] = 'first job finished before second arrival; increase --iterations'
    for job in arm['jobs']:
        interactive = args.scenario == 'W10' and job['index'] == 1
        if interactive:
            arm['interactive_latency_ms'] = job['finished_ms'] - job['arrival_ms']
        if args.scenario != 'W4' and not interactive and (
                not job['tests']['passed'] or job['tests']['failed']):
            arm['verified'] = False
        trace = job.get('trace') or {}
        job['queue_ms'] = None
        request = trace.get('request_us')
        grant = trace.get('grant_us')
        if type(request) is int and type(grant) is int and 0 <= request <= grant < 2**64:
            job['queue_ms'] = (grant - request) / 1000
    raw = ctx.out / f'round-{ctx.round_index}-{name}.jsonl'
    with raw.open('x') as stream:
        for tick in arm.pop('ticks', []):
            print(json.dumps(tick), file=stream)
    arm.update(ticks_file=raw.name, ticks_sha256=low._digest(raw))
    arm['probe']['samples'] = arm['probe'].get('successful', 0)
    if arm['probe'].get('errors'):
        arm['verified'] = False
    return arm


ORDER = 'mirrored-aa-v1'
POLICIES = ('known_test_pair_max_mb', 'adaptive_cpu_reserve', 'monitor_host_pressure',
            'cold_cargo_pair_max_mb', 'interactive_probe')


def comparison_order(index, arms, scheme):
    if scheme == 'rotate':
        return low.order_for_round(index, arms)
    if scheme != ORDER:
        raise ValueError('unknown comparison order')
    # Rotate the controls as a single block. Each second round mirrors its partner.
    blocks = [arms[:2], *[[arm] for arm in arms[2:]]]
    order = [arm for block in low.order_for_round(index // 2, blocks) for arm in block]
    return order[::-1] if index % 2 else order


def policy_settings(config, expected):
    if config.is_symlink() or not config.is_file() or config.stat().st_size > 1024 * 1024:
        raise ValueError('expected a regular host config up to 1 MiB')
    policy = tomllib.loads(config.read_text(encoding='utf-8')).get('policy', {})
    if not isinstance(policy, dict):
        raise ValueError('invalid host policy')
    enabled = {key: policy[key] for key in POLICIES if key in policy and policy[key] is not False}
    if expected and set(enabled) != (set() if expected == 'baseline' else {expected}):
        raise low.HarnessError(f'expected {expected}, found {sorted(enabled)}')
    return enabled


def verify_startup(report, managed):
    mode = report['daemon_start']
    startup = managed['daemon_startup']
    checks = startup['status_checks']
    socket, elapsed = startup['socket_ms'], startup['startup_ms']
    if (mode not in ('socket', 'ready') or report['fixture']['daemon_start'] != mode
            or type(checks) is not int or checks < 0 or (checks > 0) != (mode == 'ready')
            or (mode == 'ready' and report['policies'].get('monitor_host_pressure') is not True)
            or type(socket) not in (int, float) or type(elapsed) not in (int, float)
            or not 0 <= socket <= elapsed < float('inf')):
        raise ValueError('inconsistent daemon startup evidence')


def control_diagnostics(entries):
    results = []
    for entry in entries:
        row = entry['arms']
        if not all(key in row for key in ('preset', 'one_slot')):
            continue
        values = {'round': entry['round'], 'first': next(
            key for key in entry['order'] if key in ('preset', 'one_slot'))}
        for metric in ('p95_ms', 'service_p95_ms', 'lateness_p95_ms'):
            pair = [row[name]['probe'].get(metric) for name in ('preset', 'one_slot')]
            values[metric] = None if None in pair else round(pair[0] - pair[1], 6)
        results.append(values)
    return results


def execute(args, report):
    report['history'] = args.history
    report['auto_workers'] = args.auto_workers
    out = args.out
    shared = low.shared_slice_name()
    parent = low.shared_parent_group(shared)
    if not shared or not parent:
        raise low.HarnessError('missing guarded parent')
    group = Path('/sys/fs/cgroup') / parent.lstrip('/')
    report['host'] = low.host_snapshot()
    config = low.write_host_config(out, args.config, low.read_meminfo())
    report['policies'] = policy_settings(config, args.isolate_policy)
    report['daemon_start'] = args.daemon_start
    report['order_scheme'] = ORDER
    if args.daemon_start == 'ready' and not report['policies'].get('monitor_host_pressure'):
        raise low.HarnessError('ready requires monitor_host_pressure=true')
    workers, slots, profile = low.preset_settings(low.read_preset(args.binary, config))
    report.update(profile=profile, config_sha256=low._digest(config), guard=shared)
    if slots != 1:
        raise low.HarnessError('preset and one_slot must have identical caps for A/A')
    fixture = fixture_for(args)
    fixture.update(history=args.history, auto_workers=args.auto_workers, rebuild=False,
                   short=args.scenario == 'W4', daemon_start=args.daemon_start)
    report['fixture'] = fixture
    env = {k: v for k, v in low.base_env().items() if not k.startswith('CORESLOT_')}
    env.update(low.private_paths(out), GOPROXY='off', GOTOOLCHAIN='local', GOWORK='off',
               CARGO_NET_OFFLINE='true', CARGO_PROFILE_TEST_DEBUG='0', CARGO_INCREMENTAL='0')
    repo, scratch = low.make_probe_inputs(out, 100, mode='git')
    if args.scenario not in ('W1', 'W4', 'W11'):
        report['warmup'] = low.run_warmup(out, fixture, workers, env, 90)
    for index in range(args.rounds):
        order = comparison_order(index, report['arms'], ORDER)
        row = {'round': index + 1, 'order': order, 'arms': {}}
        report['rounds'].append(row)
        for name in order:
            probe = GuardProbe(repo, scratch, args.interval_ms / 1000, low.base_env(), mode='git')
            probe.group = group
            ctx = low.ArmContext(args.binary, out, index + 1, workers, slots, fixture, env, probe, 60)
            arm = measure(name, ctx, args)
            row['arms'][name] = arm
            low.write_report(out, report)
            probe_problems = competitive_score.probe_quality_problems(
                arm.get('probe'), competitive_score.MIN_SAMPLES)
            if (not arm['verified'] or arm['residual'] or arm['oom_kills']
                    or arm['success_count'] != low.JOB_COUNT or arm['timeouts']
                    or probe_problems):
                detail = f": {'; '.join(probe_problems)}" if probe_problems else ''
                raise low.HarnessError(
                    f'{name} failed safety or execution checks{detail}')
            bench_limits.check_host()
        if args.scenario == 'W4':
            direct = row['arms']['direct']['makespan_ms']
            row['pair_overhead_ms'] = {name: arm['makespan_ms'] - direct
                                       for name, arm in row['arms'].items()}


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ('binary', 'config', 'out', 'coreslot'):
        parser.add_argument('--' + flag, type=lambda p: Path(p).resolve(), required=flag != 'coreslot')
    parser.add_argument('--scenario', choices=['W1', 'W2', 'W3', 'W4', 'W5', 'W8',
                                               'W9', 'W10', 'W11', 'W12'], required=True)
    parser.add_argument('--rounds', type=int, default=1)
    parser.add_argument('--arrival-ms', type=int, help='W9/W10 second job delay in ms (default 250)')
    parser.add_argument('--interactive-command', choices=[*INTERACTIVE, 'cli-version'],
                        help='W10 foreground workload (default true)')
    parser.add_argument('--trace-grants', action='store_true',
                        help='W9 record scheduler inputs at the second measured grant')
    parser.add_argument('--iterations', type=int, default=200000000)
    parser.add_argument('--interval-ms', type=int, default=100)
    parser.add_argument('--settle-secs', type=int, default=3,
                        help='maximum time to wait for quiet memory and swap between arms')
    parser.add_argument('--history', choices=['cold', 'warm', 'restart'], default='cold',
                        help='prime managed history before timing, optionally restarting the daemon')
    parser.add_argument('--auto-workers', action='store_true', help='let managed choose workers')
    parser.add_argument('--daemon-start', choices=['socket', 'ready'], default='socket',
                        help='ready waits for a non-throttled pressure sample before timing')
    parser.add_argument('--isolate-policy', choices=['baseline', *POLICIES],
                        help='require exactly this experimental policy in the host config')
    return parser


def replay(out):
    """Recompute paired scores from an archived report and its raw probe files."""
    try:
        if not (out / 'report.json').is_file():
            raise ValueError('missing comparison report')
        with (out / 'report.json').open('rb') as stream:
            raw = stream.read(16 * 1024 * 1024 + 1)
        if len(raw) > 16 * 1024 * 1024:
            raise ValueError('report exceeds 16 MiB')
        report = json.loads(raw)
        arms = report['arms']
        count = report['requested_rounds']
        if (type(count) is not int or not 1 <= count <= 20
                or arms not in (list(BASELINES), [*BASELINES, 'coreslot'])
                or not isinstance(report['rounds'], list)
                or len(report['rounds']) != count):
            raise ValueError('invalid comparison plan or missing rounds')
        rows = []
        if report.get('order_scheme') == ORDER:
            config = out / 'host.toml'
            settings = policy_settings(config, None)
            if settings != report['policies'] or low._digest(config) != report['config_sha256']:
                raise ValueError('inconsistent host policy')
        for index, entry in enumerate(report['rounds'], 1):
            row = entry['arms']
            if (entry['round'] != index or set(row) != set(arms)
                    or entry['order'] != comparison_order(index - 1, arms, report.get('order_scheme', 'rotate'))):
                raise ValueError(f'incomplete round {index}')
            if report.get('order_scheme') == ORDER:
                verify_startup(report, row['managed'])
            for name, arm in row.items():
                filename = f'round-{index}-{name}.jsonl'
                path = out / filename
                if (arm['ticks_file'] != filename or path.is_symlink() or not path.is_file()
                        or path.stat().st_size > 8 * 1024 * 1024):
                    raise ValueError(f'invalid tick file {filename}')
                if arm['probe']['samples'] != arm['probe']['successful']:
                    raise ValueError(f'inconsistent probe count in {filename}')
                if report.get('order_scheme') == ORDER and not {
                        'service_p95_ms', 'lateness_p95_ms'}.issubset(arm['probe']):
                    raise ValueError(f'missing probe components in {filename}')
                if (arm['job_count'] != low.JOB_COUNT or len(arm['jobs']) != low.JOB_COUNT
                        or arm['makespan_ms'] != arm['elapsed_ms']
                        or arm['fail_open'] is not False or arm['slice']['drained'] is not True
                        or arm['slice'].get('error') or arm['scope_residual_pids']
                        or any(job['exit'] != 0 or job['timeout'] for job in arm['jobs'])):
                    raise ValueError(f'invalid jobs in {filename}')
                if report['scenario'] in ('W9', 'W10'):
                    delay = report['fixture']['arrival_ms']
                    jobs = {job['index']: job for job in arm['jobs']}
                    if (type(delay) is not int or not 1 <= delay <= 10000
                            or set(jobs) != {0, 1} or jobs[0]['arrival_ms'] != 0
                            or jobs[1]['arrival_ms'] != delay or jobs[0]['finished_ms'] <= delay):
                        raise ValueError(f'inconsistent job arrival in {filename}')
                    if report['scenario'] == 'W10':
                        kind = report['fixture'].get('interactive_command', 'true')
                        argv = jobs[1]['argv']
                        if name == 'managed':
                            split = argv.index('--')
                            if argv[split-2:split] != ['--priority', 'interactive']:
                                raise ValueError(f'missing interactive priority in {filename}')
                            argv = argv[split+1:]
                        elif name == 'coreslot':
                            argv = argv[argv.index('verify')+3:]
                        binary = row['managed']['jobs'][1]['argv'][0]
                        expected = [binary, '--version'] if kind == 'cli-version' else INTERACTIVE[kind]
                        if (argv != expected
                                or arm['interactive_latency_ms'] != jobs[1]['finished_ms'] - delay):
                            raise ValueError(f'inconsistent interactive job in {filename}')
            if low.managed_problems(row['managed']):
                raise ValueError(f'invalid managed leases in round {index}')
            if report.get('fixture', {}).get('trace_grants') or 'grant_inputs' in row['managed']:
                path = out / f'round-{index}-scheduler.jsonl'
                if (report['scenario'] != 'W9' or not report['fixture'].get('trace_grants')
                        or grant_inputs(path, row['managed']) != row['managed']['grant_inputs']):
                    raise ValueError(f'inconsistent scheduler trace in round {index}')
            rows.append(row)
        checks = low.verify_raw_ticks(out, report)
        if not checks['ok'] or checks != report['raw_checks']:
            raise ValueError('raw tick verification failed')
        score = competitive_score.score(rows, arms, count)
        if score != report['score'] or score['status'] != report['status']:
            raise ValueError('recorded score differs from replay')
        diagnostics = control_diagnostics(report['rounds'])
        if report.get('order_scheme') == ORDER:
            if diagnostics != report['aa_delta_ms']:
                raise ValueError('inconsistent control diagnostics')
            if competitive_score.observations(rows, arms) != report['observations']:
                raise ValueError('inconsistent comparison observations')
        result = {'status': score['status'], 'reasons': score['reasons'], 'aa_delta_ms': diagnostics,
                  'raw_checks': checks, 'comparisons': score['comparisons']}
        if report['scenario'] == 'W4':
            pairs = competitive_score.short_pairs(rows, arms, count)
            if pairs != report['short_pairs']:
                raise ValueError('recorded short pairs differ from replay')
            result['short_pairs'] = pairs
        if (out / 'guard-failure.json').exists():
            with (out / 'guard-failure.json').open('rb') as stream:
                failure = json.loads(stream.read(65536))
            if (failure.get('stage') != 'child' or failure.get('cleanup_errors')
                    or score['status'] != 'INCOMPLETE' or failure.get('exit_code') != 3):
                raise ValueError('supervisor failure')
        json.dumps(result, allow_nan=False)
        return result
    except (OSError, AttributeError, KeyError, TypeError, ValueError, OverflowError,
            RecursionError, MemoryError) as error:
        return {'status': 'INCOMPLETE', 'reasons': [str(error)[:512]]}


def main():
    if sys.argv[1:2] == ['--replay']:
        parser = argparse.ArgumentParser(description='Recheck an archived comparison offline')
        parser.add_argument('--replay', type=Path, required=True)
        result = replay(parser.parse_args().replay)
        print(json.dumps(result, allow_nan=False))
        return 0 if result['status'] == 'COMPLETE' else 3
    parser = build_parser()
    args = parser.parse_args()
    if args.interactive_command and args.scenario != 'W10':
        parser.error('--interactive-command requires W10')
    if args.trace_grants and args.scenario != 'W9':
        parser.error('--trace-grants requires W9')
    if args.out.exists() or not 1 <= args.rounds <= 20 or not 25 <= args.interval_ms <= 1000:
        parser.error('use a new --out, 1..20 rounds and a 25..1000 ms interval')
    if args.arrival_ms is not None and (
            args.scenario not in ('W9', 'W10') or not 1 <= args.arrival_ms <= 10000):
        parser.error('--arrival-ms requires W9 or W10 and 1..10000 ms')
    if not 1 <= args.iterations <= 200000000:
        parser.error('iterations outside 1..200000000')
    if not 1 <= args.settle_secs <= 600:
        parser.error('--settle-secs outside 1..600')
    for path in (args.binary, args.config, args.coreslot):
        if path and not path.is_file():
            parser.error(f'missing input {path}')
    os.environ['TC_BENCH_GUARD'] = '1'
    bench_limits.guard_harness()
    signal.signal(signal.SIGTERM, low._terminate_on_signal)
    args.out.mkdir(mode=0o700, parents=True)
    report = {'status': 'INCOMPLETE', 'scenario': args.scenario, 'rounds': [], 'reasons': [],
              'arms': list(BASELINES), 'interval_ms': args.interval_ms, 'requested_rounds': args.rounds,
              'binary_sha256': low._digest(args.binary), 'settle_secs': args.settle_secs,
              'excluded': {'leasehold': 'fixed slice outside guard',
                           'slicewise': 'fallback outside guard not isolated'}}
    if args.coreslot:
        report['arms'].append('coreslot')
        report['coreslot_sha256'] = low._digest(args.coreslot)
    else:
        report['excluded']['coreslot'] = 'binary not supplied'
    try:
        execute(args, report)
    except (OSError, RuntimeError, ValueError, sqlite3.Error, subprocess.SubprocessError) as error:
        report['reasons'].append(str(error))
    report['raw_checks'] = low.verify_raw_ticks(args.out, report)
    report['reasons'].extend(report['raw_checks']['problems'])
    rows = [row['arms'] for row in report['rounds']]
    if args.scenario == 'W4' and not report['reasons']:
        report['short_pairs'] = competitive_score.short_pairs(rows, report['arms'], args.rounds)
    report['observations'] = competitive_score.observations(rows, report['arms'])
    report['aa_delta_ms'] = control_diagnostics(report['rounds'])
    report['score'] = competitive_score.score(rows, report['arms'], args.rounds)
    report['reasons'].extend(report['score']['reasons'])
    if not report['reasons']:
        report['status'] = 'COMPLETE'
    low.write_report(args.out, report)
    print(report['status'], report['reasons'][:3])
    return 0 if report['status'] == 'COMPLETE' else 3


if __name__ == '__main__':
    raise SystemExit(main())

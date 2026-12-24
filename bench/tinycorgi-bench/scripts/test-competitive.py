#!/usr/bin/env python3
"""Check arm isolation, measured commands and fail-closed admission evidence."""
import contextlib
import copy
import io
import json
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import competitive as bench


class ComparisonTests(unittest.TestCase):
    captured_seed: dict

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.args = SimpleNamespace(out=self.out, scenario='W1', iterations=100)
        fixture = bench.fixture_for(self.args)
        fixture.update(history='cold', auto_workers=False)
        self.ctx = bench.low.ArmContext(Path('/test'), self.out, 1, 1, 1, fixture, {}, None, 5)
        self.captured_seed = {}

    def spec(self, name, cold=False):
        with patch.object(bench.low, 'shared_slice_name', return_value='test.slice'):
            return bench.build_spec(name, self.ctx, '/coreslot', self.out, cold)

    def test_mirrored_controls_rotate_together_and_swap_first(self):
        for arms in (list(bench.BASELINES), [*bench.BASELINES, 'coreslot']):
            orders = [bench.comparison_order(i, arms, bench.ORDER) for i in range(12)]
            for first, second in zip(orders[::2], orders[1::2]):
                self.assertCountEqual(first, arms)
                self.assertEqual(first, second[::-1])
                self.assertEqual(first.index('one_slot') + 1, first.index('preset'))
            self.assertEqual({order[0] for order in orders}, set(arms))
        with self.assertRaises(ValueError):
            bench.comparison_order(0, arms, 'unknown')

    def test_policy_isolation(self):
        path = self.out / 'host.toml'
        path.write_text('[policy]\nmonitor_host_pressure=false\n')
        self.assertEqual(bench.policy_settings(path, 'baseline'), {})
        path.write_text('[policy]\nadaptive_cpu_reserve=1\nmonitor_host_pressure=true\n')
        with self.assertRaises(bench.low.HarnessError):
            bench.policy_settings(path, 'adaptive_cpu_reserve')
        self.assertEqual(bench.policy_settings(path, None)['adaptive_cpu_reserve'], 1)

    def test_pressure_checks_private_socket_and_requires_explicit_false(self):
        sock = self.out / 'sock'
        def reply(value):
            return Mock(stdout=json.dumps({'pressure_throttled': value}))
        with patch.object(subprocess, 'run', side_effect=[reply(True)] * 6 + [reply(False)]) as run, \
                patch.object(bench.low.time, 'sleep') as sleep:
            self.assertEqual(bench.low.wait_for_pressure(
                self.ctx, sock, bench.low.time.monotonic() + 2), 7)
            self.assertEqual(run.call_args.args[0][-2:], ['--socket', str(sock)])
            self.assertEqual([call.args[0] for call in sleep.call_args_list],
                             [0.05, 0.1, 0.2, 0.4, 0.5, 0.5])
        for value in (None, 0, 'false'):
            with patch.object(subprocess, 'run', return_value=reply(value)):
                with self.assertRaises(bench.low.HarnessError):
                    bench.low.wait_for_pressure(self.ctx, sock, bench.low.time.monotonic() + 2)
        with self.assertRaisesRegex(bench.low.HarnessError, 'timed out'):
            bench.low.wait_for_pressure(self.ctx, sock, 0)

    def test_replay_checks_raw_files_and_scores_even_for_short_runs(self):
        arms = list(bench.BASELINES)
        row = {}
        tick = dict(due=1, start=1, end=1.004, response_ms=4, lateness_ms=0,
                    duration_ms=4, ok=True, error=None, mode='git', stages_ms={'git': 4})
        for name in arms:
            path = self.out / f'round-1-{name}.jsonl'
            path.write_text(json.dumps(tick) + '\n')
            probe = bench.low.summarize_ticks([tick], 1)
            probe['samples'] = probe['successful']
            row[name] = dict(ticks_file=path.name, ticks_sha256=bench.low._digest(path),
                             probe=probe, job_count=2, success_count=2, makespan_ms=6,
                             oom_kills=0, timeouts=0, verified=True, residual=False,
                             elapsed_ms=6, fail_open=False, scope_residual_pids=[],
                             daemon={'exit': 0}, slice={'shared': True, 'drained': True},
                             jobs=[dict(exit=0, timeout=False, trace={'lease_id': f'tc_{i}'})
                                   for i in range(2)])
        entry = dict(round=1, arms=row, order=bench.low.order_for_round(0, arms))
        report = dict(arms=arms, requested_rounds=1, rounds=[entry],
                      status='INCOMPLETE', scenario='W4',
                      score=bench.competitive_score.score([row], arms, 1),
                      short_pairs=bench.competitive_score.short_pairs([row], arms, 1))
        report['raw_checks'] = bench.low.verify_raw_ticks(self.out, report)
        archive = self.out / 'report.json'
        archive.write_text(json.dumps(report))
        self.assertEqual(bench.replay(self.out)['raw_checks']['checked'], len(arms))
        report.update(order_scheme=bench.ORDER, daemon_start='ready',
                      fixture={'daemon_start': 'ready'}, policies={'monitor_host_pressure': True},
                      aa_delta_ms=bench.control_diagnostics([entry]))
        startup = dict(socket_ms=5, startup_ms=70, status_checks=2)
        row['managed']['daemon_startup'] = startup
        config = self.out / 'host.toml'
        config.write_text('[policy]\nmonitor_host_pressure=true\n')
        report['config_sha256'] = bench.low._digest(config)
        report['observations'] = bench.competitive_score.observations([row], arms)
        archive.write_text(json.dumps(report))
        self.assertEqual(bench.replay(self.out)['aa_delta_ms'][0]['service_p95_ms'], 0)
        config.write_text('[policy]\nmonitor_host_pressure=false\n')
        self.assertIn('host policy', bench.replay(self.out)['reasons'][0])
        config.write_text('[policy]\nmonitor_host_pressure=true\n')
        for key in ('service_p95_ms', 'lateness_p95_ms'):
            row['preset']['probe'][key] += 1
            report['aa_delta_ms'] = bench.control_diagnostics([entry])
            archive.write_text(json.dumps(report))
            self.assertIn('raw tick', bench.replay(self.out)['reasons'][0])
            row['preset']['probe'][key] -= 1
        report['aa_delta_ms'] = bench.control_diagnostics([entry])
        startup['status_checks'] = 0
        archive.write_text(json.dumps(report))
        self.assertIn('startup', bench.replay(self.out)['reasons'][0])
        startup['status_checks'] = 2
        late = copy.deepcopy(report)
        late['scenario'] = 'W9'
        late['fixture']['arrival_ms'] = 3
        for arm in late['rounds'][0]['arms'].values():
            arm['jobs'][0].update(index=0, arrival_ms=0, finished_ms=5)
            arm['jobs'][1].update(index=1, arrival_ms=3)
        archive.write_text(json.dumps(late))
        self.assertEqual(bench.replay(self.out)['raw_checks']['checked'], len(arms))
        interactive = copy.deepcopy(late)
        interactive['scenario'] = 'W10'
        interactive['fixture']['interactive_command'] = 'git-status'
        for arm in interactive['rounds'][0]['arms'].values():
            arm['jobs'][1].update(argv=bench.INTERACTIVE['git-status'], finished_ms=6)
            arm['interactive_latency_ms'] = 3
        interactive['rounds'][0]['arms']['managed']['jobs'][1]['argv'] = [
            '/test', 'run', '--priority', 'interactive', '--', *bench.INTERACTIVE['git-status']]
        interactive['observations'] = bench.competitive_score.observations(
            [interactive['rounds'][0]['arms']], arms)
        archive.write_text(json.dumps(interactive))
        self.assertEqual(bench.replay(self.out)['raw_checks']['checked'], len(arms))
        interactive['rounds'][0]['arms']['direct']['jobs'][1]['argv'] = ['/bin/true']
        archive.write_text(json.dumps(interactive))
        self.assertIn('interactive job', bench.replay(self.out)['reasons'][0])
        for delay in (2, 5, 10001, True):
            late['fixture']['arrival_ms'] = delay
            archive.write_text(json.dumps(late))
            self.assertIn('job arrival', bench.replay(self.out)['reasons'][0])
        report['score']['status'] = 'COMPLETE'
        archive.write_text(json.dumps(report))
        self.assertIn('recorded score', bench.replay(self.out)['reasons'][0])
        path.write_text('{}')
        self.assertIn('raw tick', bench.replay(self.out)['reasons'][0])

    def test_flags_caps_and_cold_targets(self):
        for name, cap, workers in [('direct', 2, None), ('static_j2', 2, 2), ('one_slot', 1, 1),
                                   ('two_slot', 2, 1), ('preset', 1, 1), ('managed', 2, 1)]:
            spec = self.spec(name, cold=True)
            self.assertEqual((spec['cap'], spec['workers']), (cap, workers))
            self.assertEqual(len({job['env']['CARGO_TARGET_DIR'] for job in spec['jobs']}), 2)
            for job in spec['jobs']:
                if workers:
                    self.assertEqual(job['argv'][job['argv'].index('-j') + 1], str(workers))
                else:
                    self.assertNotIn('-j', job['argv'])
        self.assertEqual(self.spec('one_slot')['jobs'], self.spec('preset')['jobs'])

    def test_short_command_preserves_tinycorgi_wrapper(self):
        self.ctx.fixture['short'] = True
        self.assertEqual(self.spec('direct')['jobs'][0]['argv'], ['/bin/true'])
        argv = self.spec('managed')['jobs'][0]['argv']
        self.assertEqual(argv[-2:], ['--', '/bin/true'])
        self.assertIn('--no-autostart', argv)

    def test_scenario_commands_and_late_allocation(self):
        for scenario, second in [('W2', 'pytest'), ('W3', 'go'), ('W5', 'cargo'), ('W8', 'cargo')]:
            args = SimpleNamespace(out=self.out / scenario, scenario=scenario, iterations=100)
            fixture = bench.fixture_for(args)
            commands = bench.low.job_commands(fixture, 1)
            self.assertEqual([command['argv'][0] for command in commands], ['cargo', second])
            if scenario == 'W5':
                for command in commands:
                    source = next((Path(command['cwd']) / 'tests').glob('*.rs')).read_text()
                    self.assertLess(source.index('burn(1)'), source.index('96 * 1024 * 1024'))
            if scenario == 'W2':
                self.assertEqual(second, 'pytest')
                pytest = commands[1]
                self.assertEqual(pytest['argv'][-1], 'test_checksum.py')
                self.assertNotIn('scripts/test_audit_docs.py', pytest['argv'])
                self.assertTrue((Path(pytest['cwd']) / 'test_checksum.py').is_file())
                self.assertTrue(Path(pytest['cwd']).is_relative_to(Path(fixture['root'])))
                source = (Path(pytest['cwd']) / 'test_checksum.py').read_text()
                self.assertIn('assert state ==', source)
            if scenario == 'W8':
                self.assertIn('protocol_contracts', commands[0]['argv'])
                self.assertIn('adapter_contracts', commands[1]['argv'])

    def test_marker_rejects_no_hold_unbudgeted_or_wrong_group(self):
        marker = self.out / 'marker'
        script = bench.MARKER.replace('/proc/self/cgroup', str(self.out / 'group'))
        (self.out / 'group').write_text('0::/test.slice/child.scope\n')
        for group, env, code in [('test.slice', {}, 125), ('other.slice', {'CORESLOT_HOLD': 'a'}, 125),
                                 ('test.slice', {'CORESLOT_HOLD': 'a', 'CORESLOT_UNBUDGETED': ''}, 125),
                                 ('test.slice', {'CORESLOT_HOLD': 'a'}, 0)]:
            result = subprocess.run(['/bin/sh', '-c', script, 'verify', group, marker, '/bin/true'],
                                    env=env, timeout=3)
            self.assertEqual(result.returncode, code)
            self.assertEqual(marker.exists(), code == 0)

    def test_requires_distinct_holds_and_healthy_empty_state(self):
        spec = self.spec('coreslot')
        state = self.out / 'coreslot-1'
        arm = {'jobs': [{'index': 0}, {'index': 1}]}
        status = {'state_dir': str(state), 'holds': [], 'tickets': [], 'degraded': None}
        with patch.object(subprocess, 'run') as run:
            run.return_value.returncode = 0
            run.return_value.stdout = json.dumps(status)
            for holds, expected in [([], False), (['a', 'a'], False), (['a', 'b'], True)]:
                for index, hold in enumerate(holds):
                    (state / f'hold-{index}').write_text(hold)
                self.assertEqual(bench.verify_coreslot('binary', spec, arm), expected)
            for changes in [{'degraded': 'error'}, {'holds': ['a']}, {'tickets': ['b']},
                            {'state_dir': '/other'}]:
                run.return_value.stdout = json.dumps(status | changes)
                self.assertFalse(bench.verify_coreslot('binary', spec, arm))

    def test_measured_grant_uses_running_sample_and_requires_complete_trace(self):
        arm = {'jobs': [dict(index=i, trace=dict(lease_id=f'tc_{i}', allocated_workers=1))
                        for i in range(2)]}
        path = self.out / 'grant.jsonl'
        first = {'cpu_millicores': 920}
        grant = dict(lease_id='tc_1', workers=1, degraded_mode=False)
        header = dict(record='header', schema_version=1, config={'policy': {'adaptive_cpu_reserve': 0}})
        step = dict(record='step', state={'running': {'tc_0': first}},
                    decisions=[{'Grant': grant}])
        end = dict(record='end', steps=1)

        def write(*records):
            path.write_text(''.join(json.dumps(row) + '\n' for row in records))

        write(header, step, end)
        self.assertEqual(bench.grant_inputs(path, arm)['first_cpu_millicores'], 920)
        first.clear()
        write(header, step, end)
        self.assertIsNone(bench.grant_inputs(path, arm)['first_cpu_millicores'])
        for records in [(step,), (step, step, end), (step, dict(record='truncated')),
                        (step, dict(record='end', steps=2)), (step, end, step)]:
            write(header, *records)
            with self.assertRaises(ValueError):
                bench.grant_inputs(path, arm)
        grant['lease_id'] = 'tc_seed'
        write(header, step, end)
        with self.assertRaises(ValueError):
            bench.grant_inputs(path, arm)

    def test_foreground_commands_match_across_arms(self):
        for kind, command in {**bench.INTERACTIVE, 'cli-version': ['/test', '--version']}.items():
            self.ctx = bench.replace(self.ctx, out=self.out / kind)
            self.ctx.out.mkdir()
            self.ctx.fixture.update(interactive=True, interactive_command=kind, arrival_ms=250)
            for name in (*bench.BASELINES, 'coreslot'):
                job = self.spec(name)['jobs'][1]
                self.assertEqual(job['argv'][-len(command):], command)
                self.assertEqual('--priority' in job['argv'], name == 'managed')
                if kind == 'git-status':
                    self.assertEqual(Path(job['cwd']), self.ctx.out / 'probe' / 'repo')

    def test_pending_arrival_bounds_process_wait(self):
        spec = dict(cap=2, jobs=[{}, {'arrival_ms': 250}])
        process = Mock()
        process.poll.return_value = None
        job = dict(process=process, started=0, stdout=Mock(), stderr=Mock())
        with patch.object(bench.low, '_spawn', return_value=job), \
                patch.object(bench.low.time, 'monotonic', side_effect=[0, 0, 0, .24, .24, .245]), \
                patch.object(bench.low, 'terminate_process'), \
                patch.object(bench.low, 'wait_for_job', side_effect=InterruptedError) as wait, \
                self.assertRaises(InterruptedError):
            bench.low.launch_jobs(spec, self.out, 5)
        self.assertIn(wait.call_args.args[1], (5, 6))

    def test_dynamic_fixtures_keep_same_arrivals_across_arms(self):
        for scenario in ('W9', 'W10', 'W11', 'W12'):
            with self.subTest(scenario=scenario):
                directory = self.out / scenario
                args = SimpleNamespace(out=directory, scenario=scenario, iterations=99, arrival_ms=None)
                fixture = bench.fixture_for(args)
                fixture.update(auto_workers=True, history='warm')
                ctx = bench.low.ArmContext(Path('/tc'), directory, 1, 2, 1,
                                           fixture, {}, None, 5)
                for name in ('direct', 'managed'):
                    spec = bench.build_spec(name, ctx, None, directory, False)
                    second = spec['jobs'][1]
                    if scenario in ('W9', 'W10'):
                        self.assertEqual(second['arrival_ms'], 250)
                        self.assertNotIn('arrival_ms', spec['jobs'][0])
                    if scenario == 'W10':
                        self.assertEqual(second['argv'][-1], '/bin/true')
                        self.assertEqual('--priority' in second['argv'], name == 'managed')
                    elif scenario == 'W11':
                        self.assertEqual(fixture['changed_iterations'], 198)
                    elif scenario == 'W12':
                        source = Path(second['cwd']) / 'tests/beta.rs'
                        self.assertIn('for _ in 0..8', source.read_text())

    def test_late_arrival_reaches_both_control_and_managed_jobs(self):
        args = bench.build_parser().parse_args([
            '--binary', '/tc', '--out', str(self.out / 'late'), '--config', '/host.toml',
            '--scenario', 'W9', '--arrival-ms', '4500'])
        fixture = bench.fixture_for(args)
        fixture.update(auto_workers=True, history='warm')
        ctx = bench.low.ArmContext(args.binary, args.out, 1, 2, 1, fixture, {}, None, 5)
        for name in ('direct', 'managed'):
            jobs = bench.build_spec(name, ctx, None, args.out, False)['jobs']
            self.assertEqual(jobs[1]['arrival_ms'], 4500)
            self.assertNotIn('arrival_ms', jobs[0])

    def test_history_and_auto_workers_flags_parse_with_defaults(self):
        parser = bench.build_parser()
        base = ['--binary', str(self.out / 'binary'), '--config', str(self.out / 'config'),
                '--out', str(self.out / 'out'), '--scenario', 'W4']
        args = parser.parse_args(base)
        self.assertEqual(args.history, 'cold')
        self.assertEqual(args.daemon_start, 'socket')
        self.assertIsNone(args.isolate_policy)
        self.assertEqual(args.settle_secs, 3)
        self.assertEqual(parser.parse_args(base + ['--settle-secs', '30']).settle_secs, 30)
        self.assertFalse(args.auto_workers)
        for mode in ('cold', 'warm', 'restart'):
            args = parser.parse_args(base + ['--history', mode, '--auto-workers'])
            self.assertEqual(args.history, mode)
            self.assertTrue(args.auto_workers)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parser.parse_args(base + ['--history', 'invalid'])

    def test_execute_records_modes_and_passes_them_to_fixture(self):
        args = SimpleNamespace(out=self.out / 'run', config=None, binary=self.out / 'binary',
                               scenario='W4', rounds=1, interval_ms=100, iterations=100,
                               daemon_start='ready', isolate_policy='monitor_host_pressure',
                               history='restart', auto_workers=True, coreslot=None)
        args.out.mkdir()
        host_config = self.out / 'host.toml'
        host_config.write_text('[policy]\nmonitor_host_pressure=true\n')
        report = {}
        with patch.object(bench.low, 'shared_slice_name', return_value='test.slice'), \
                patch.object(bench.low, 'shared_parent_group',
                             return_value='/user.slice/test.slice'), \
                patch.object(bench.low, 'host_snapshot', return_value={}), \
                patch.object(bench.low, 'read_meminfo', return_value={}), \
                patch.object(bench.low, 'write_host_config', return_value=host_config), \
                patch.object(bench.low, 'read_preset', return_value={}), \
                patch.object(bench.low, 'preset_settings', return_value=(2, 1, {})), \
                patch.object(bench.low, 'make_probe_inputs',
                             side_effect=bench.low.HarnessError('stop after fixture')), \
                self.assertRaises(bench.low.HarnessError):
            run_execute = bench.execute
            run_execute(args, report)
        self.assertEqual(report['history'], 'restart')
        self.assertTrue(report['auto_workers'])
        self.assertEqual(report['fixture']['history'], 'restart')
        self.assertEqual(report['fixture']['daemon_start'], 'ready')
        self.assertTrue(report['fixture']['auto_workers'])

    def test_execute_stops_on_probe_sampling_failure(self):
        args = SimpleNamespace(out=self.out / 'sampling', config=None,
                               binary=self.out / 'binary', scenario='W4', rounds=1,
                               interval_ms=100, iterations=100, daemon_start='socket',
                               isolate_policy=None, history='cold', auto_workers=False,
                               coreslot=None, settle_secs=1)
        args.out.mkdir()
        host_config = self.out / 'host.toml'
        host_config.write_text('[policy]\nmonitor_host_pressure=true\n')
        report = {'rounds': [], 'arms': [*bench.BASELINES, 'coreslot']}
        arm = {'verified': True, 'residual': False, 'oom_kills': 0,
               'success_count': 2, 'timeouts': 0,
               'probe': {'samples': 30, 'scheduled': 49, 'missed': 19,
                         'p95_ms': 1.0, 'p99_ms': 1.0}}
        with patch.object(bench.low, 'shared_slice_name', return_value='test.slice'), \
                patch.object(bench.low, 'shared_parent_group',
                             return_value='/user.slice/test.slice'), \
                patch.object(bench.low, 'host_snapshot', return_value={}), \
                patch.object(bench.low, 'read_meminfo', return_value={}), \
                patch.object(bench.low, 'write_host_config', return_value=host_config), \
                patch.object(bench.low, 'read_preset', return_value={}), \
                patch.object(bench.low, 'preset_settings', return_value=(2, 1, {})), \
                patch.object(bench.low, 'make_probe_inputs', return_value=(None, self.out)), \
                patch.object(bench.low, 'run_warmup', return_value={}), \
                patch.object(bench.low, 'write_report') as write, \
                patch.object(bench, 'measure', return_value=arm), \
                patch.object(bench, 'fixture_for', return_value={'crates': []}):
            with self.assertRaisesRegex(bench.low.HarnessError,
                                        'insufficient_samples: 30 < 40'):
                bench.execute(args, report)
        self.assertTrue(write.called)

    def test_auto_workers_spec_and_isolated_prime_targets(self):
        self.ctx.fixture.update(history='restart', auto_workers=True)
        spec = self.spec('managed', cold=True)
        measured = [job['env']['CARGO_TARGET_DIR'] for job in spec['jobs']]
        primes = [job['prime_env']['CARGO_TARGET_DIR'] for job in spec['jobs']]
        self.assertEqual(len(set(measured + primes)), 4)
        self.assertTrue(set(measured).isdisjoint(primes))
        for job in spec['jobs']:
            self.assertNotIn('--max-workers', job['argv'])
            self.assertNotIn('-j', job['argv'])
            self.assertFalse(any(arg.startswith('--test-threads=') for arg in job['argv']))
            self.assertEqual(job['argv'][-2:], ['cargo', 'test'])
        plain = self.spec('managed', cold=False)
        for job in plain['jobs']:
            self.assertNotIn('CARGO_TARGET_DIR', job['env'])
            self.assertNotIn('prime_env', job)
            self.assertNotIn('--max-workers', job['argv'])
            self.assertNotIn('-j', job['argv'])

    def prime_jobs(self, leases=('tc_seed_0', 'tc_seed_1'), stderr=''):
        return [{'index': index, 'exit': 0, 'timeout': False,
                 'stderr_tail': stderr, 'trace': {'lease_id': lease}}
                for index, lease in enumerate(leases)]

    def test_prior_history_requires_matching_successful_seeds_before_measurement(self):
        database = self.out / 'history.db'
        arm = {'prime': self.prime_jobs(), 'jobs': self.prime_jobs(('tc_a', 'tc_b'))}
        with self.assertRaises(sqlite3.OperationalError):
            bench.matching_history(database, arm)
        self.assertFalse(database.exists())
        with contextlib.closing(sqlite3.connect(database, isolation_level=None)) as db:
            db.execute('CREATE TABLE run_history (id INTEGER PRIMARY KEY, lease_id, '
                       'fingerprint_key, peak_mb, outcome_class)')
            db.executemany("INSERT INTO run_history VALUES (?, ?, ?, 1, 'Passed')",
                           [(1, 'tc_seed_0', 'a'), (2, 'tc_seed_1', 'b'),
                            (3, 'tc_a', 'a'), (4, 'tc_b', 'b')])
            self.assertEqual(bench.matching_history(database, arm), 2)
            db.execute("UPDATE run_history SET fingerprint_key='c' WHERE id=1")
            self.assertEqual(bench.matching_history(database, arm), 1)
            db.execute("UPDATE run_history SET fingerprint_key='a', peak_mb=0 WHERE id=1")
            self.assertEqual(bench.matching_history(database, arm), 0)
            db.execute('UPDATE run_history SET id=5, peak_mb=1 WHERE id=1')
            self.assertEqual(bench.matching_history(database, arm), 0)

    def execute_managed_prime(self, spec, fixture, launched_jobs=None, stop_exits=None,
                              start_failure=None, events=None):
        context = bench.low.ArmContext(Path('/test'), self.out, 1, 2, 1, fixture, {}, None, 5)
        daemon_dir = self.out / 'daemon' / 'round-1'
        events = events if events is not None else []
        stops = list(stop_exits if stop_exits is not None else [0] * 8)
        starts = []

        def start(current):
            starts.append(current)
            events.append(('start', current.out, current.round_index))
            if start_failure is not None and len(starts) == 2:
                raise start_failure
            return {'dir': daemon_dir, 'process': object(), 'log': object()}

        def stop(daemon):
            exit_code = stops.pop(0)
            events.append(('stop', daemon['dir'], exit_code))
            return {'exit': exit_code}

        def launch(seed_spec, log_dir, timeout_s):
            events.append(('launch', log_dir))
            self.captured_seed = seed_spec
            jobs = launched_jobs if launched_jobs is not None else self.prime_jobs()
            return {'origin': 0.0, 'end': 1.0, 'jobs': jobs}

        def measure(spec_arg, context_arg):
            events.append(('measure',))
            return {'makespan_ms': 100.0}

        def cleanup(*args, **kwargs):
            events.append(('cleanup',))
            return {'error': None}

        with patch.object(bench.low, 'shared_slice_name', return_value=None), \
                patch.object(bench.low.bench_limits, 'guard_slice'), \
                patch.object(bench.low, 'start_daemon', side_effect=start), \
                patch.object(bench.low, 'stop_daemon', side_effect=stop), \
                patch.object(bench.low, 'cleanup_slice', side_effect=cleanup), \
                patch.object(bench.low, 'control_group', return_value=None), \
                patch.object(bench.low, 'slice_cpu', return_value=None), \
                patch.object(bench.low, 'launch_jobs', side_effect=launch), \
                patch.object(bench.low, 'measure', side_effect=measure):
            arm = bench.low.execute_arm('managed', context, spec=spec)
        return arm, context, events

    def short_fixture(self, history):
        args = SimpleNamespace(out=self.out, scenario='W4', iterations=100)
        fixture = bench.fixture_for(args)
        fixture.update(history=history, auto_workers=False, rebuild=False, short=True)
        return fixture

    def test_prime_copies_actual_spec_with_separate_traces_and_short_commands(self):
        fixture = self.short_fixture('warm')
        context = bench.low.ArmContext(Path('/test'), self.out, 1, 2, 1, fixture, {}, None, 5)
        spec = bench.build_spec('managed', context, '/coreslot', self.out, False)
        original = copy.deepcopy(spec)
        arm, _, events = self.execute_managed_prime(spec, fixture)
        seed = self.captured_seed
        self.assertEqual(spec, original)
        self.assertIsNot(seed, spec)
        self.assertEqual([event[0] for event in events],
                         ['start', 'launch', 'measure', 'stop', 'cleanup'])
        self.assertEqual(len(seed['jobs']), 2)
        measured_traces = [job['trace'] for job in spec['jobs']]
        seed_traces = [job['trace'] for job in seed['jobs']]
        self.assertEqual(len(set(measured_traces + seed_traces)), 4)
        for measured_job, seed_job in zip(spec['jobs'], seed['jobs'], strict=True):
            self.assertEqual(measured_job['env']['TINYCORGI_BENCH_JOB_TRACE'],
                             measured_job['trace'])
            self.assertEqual(seed_job['env']['TINYCORGI_BENCH_JOB_TRACE'], seed_job['trace'])
            self.assertTrue(seed_job['trace'].endswith('.seed'))
            self.assertEqual(seed_job['argv'], measured_job['argv'])
            self.assertEqual(seed_job['argv'][-1], '/bin/true')
            self.assertNotIn('cargo', seed_job['argv'])
        self.assertIsNone(arm.get('error'))
        self.assertEqual(len(arm['prime']), 2)

    def test_prime_w1_cold_targets_are_separate_only_when_requested(self):
        self.ctx.fixture.update(history='warm', auto_workers=True)
        spec = self.spec('managed', cold=True)
        original = copy.deepcopy(spec)
        arm, _, _ = self.execute_managed_prime(spec, self.ctx.fixture)
        seed = self.captured_seed
        measured = [job['env']['CARGO_TARGET_DIR'] for job in spec['jobs']]
        seed_targets = [job['env']['CARGO_TARGET_DIR'] for job in seed['jobs']]
        expected = [job['prime_env']['CARGO_TARGET_DIR'] for job in spec['jobs']]
        self.assertEqual(spec, original)
        self.assertEqual(seed_targets, expected)
        self.assertEqual(len(set(measured + seed_targets)), 4)
        self.assertTrue(set(measured).isdisjoint(seed_targets))
        for job in seed['jobs']:
            self.assertNotIn('prime_env', job)
        self.assertIsNone(arm.get('error'))

        self.ctx.fixture.update(history='warm', auto_workers=False)
        plain = self.spec('managed', cold=False)
        for index, job in enumerate(plain['jobs']):
            job['env']['CARGO_TARGET_DIR'] = str(self.out / f'plain-{index}')
        original_plain = copy.deepcopy(plain)
        self.execute_managed_prime(plain, self.ctx.fixture)
        seed_plain = self.captured_seed
        self.assertEqual(plain, original_plain)
        self.assertEqual([job['env']['CARGO_TARGET_DIR'] for job in seed_plain['jobs']],
                         [job['env']['CARGO_TARGET_DIR'] for job in plain['jobs']])

    def test_prime_restart_reuses_context_and_cleans_up(self):
        fixture = self.short_fixture('restart')
        context = bench.low.ArmContext(Path('/test'), self.out, 1, 2, 1, fixture, {}, None, 5)
        spec = bench.build_spec('managed', context, '/coreslot', self.out, False)
        events = []
        arm, _, _ = self.execute_managed_prime(spec, fixture, stop_exits=[0, 0], events=events)
        self.assertEqual([event[0] for event in events],
                         ['start', 'launch', 'stop', 'start', 'measure', 'stop', 'cleanup'])
        self.assertEqual(events[0][1:], events[3][1:])
        self.assertEqual(arm['daemon'], {'exit': 0})
        self.assertIsNotNone(arm['prime'])

        events = []
        arm, _, _ = self.execute_managed_prime(spec, fixture, stop_exits=[1], events=events)
        self.assertIn('restart shutdown failed', arm['error'])
        self.assertEqual([event[0] for event in events],
                         ['start', 'launch', 'stop', 'cleanup'])

        events = []
        arm, _, _ = self.execute_managed_prime(spec, fixture, stop_exits=[0],
                                               start_failure=OSError('restart failed'),
                                               events=events)
        self.assertIn('restart failed', arm['error'])
        self.assertEqual([event[0] for event in events],
                         ['start', 'launch', 'stop', 'start', 'cleanup'])

    def test_prime_rejects_fail_open_seed(self):
        fixture = self.short_fixture('warm')
        context = bench.low.ArmContext(Path('/test'), self.out, 1, 2, 1, fixture, {}, None, 5)
        spec = bench.build_spec('managed', context, '/coreslot', self.out, False)
        events = []
        arm, _, _ = self.execute_managed_prime(
            spec, fixture, launched_jobs=self.prime_jobs(stderr='warning: unmanaged fail-open'),
            events=events)
        self.assertIn('history priming failed', arm['error'])
        self.assertNotIn('measure', [event[0] for event in events])
        self.assertEqual([event[0] for event in events],
                         ['start', 'launch', 'stop', 'cleanup'])

    def measured_jobs(self, allocations, leases=('tc_m0', 'tc_m1')):
        return [
            {'index': index, 'label': f'job-{index}', 'argv': ['/bin/true'], 'exit': 0,
             'timeout': False, 'duration_ms': 1.0, 'tests': {'passed': 0, 'failed': 0},
             'stderr_tail': '',
             'trace': {'lease_id': leases[index], 'allocated_workers': allocations[index]}}
            for index in range(2)
        ]

    def test_auto_managed_requires_positive_worker_allocations(self):
        self.assertEqual(bench.low.auto_worker_allocations(self.measured_jobs([2, 3])), [2, 3])
        for bad in ([0, 2], [-1, 2], [True, 2], [None, 2], ['2', 2]):
            self.assertIsNone(bench.low.auto_worker_allocations(self.measured_jobs(bad)))
        missing = self.measured_jobs([2, 2])
        missing[0]['trace'] = None
        self.assertIsNone(bench.low.auto_worker_allocations(missing))

        probe = Mock()
        probe.ident = None
        probe.interval_s = 1.0
        probe.window.return_value = []
        probe.host_summary.return_value = {}
        fixture = {'root': str(self.out), 'work_ms': 0, 'auto_workers': True,
                   'history': 'warm', 'crates': [], 'rebuild': False}
        context = bench.low.ArmContext(Path('/test'), self.out, 1, 2, 1, fixture, {}, probe, 5)
        spec = {'name': 'managed', 'cap': 2, 'workers': None, 'jobs': []}
        for allocations, expected, valid in [([3, 3], 3, True), ([0, 3], None, False),
                                             ([True, 3], None, False)]:
            jobs = self.measured_jobs(allocations)
            with patch.object(bench.low, 'shared_slice_name', return_value=None), \
                    patch.object(bench.low, 'host_snapshot', side_effect=[{}, {}]), \
                    patch.object(bench.low, 'launch_jobs',
                                 return_value={'origin': 0.0, 'end': 1.0, 'jobs': jobs}):
                arm = bench.low.measure(spec, context)
            self.assertEqual(arm['workers'], expected)
            self.assertTrue(arm['auto_workers'])
            arm['daemon'] = {'exit': 0}
            arm['slice'] = {'error': None, 'populated': None}
            problems = bench.low.managed_problems(arm)
            self.assertEqual('managed_auto_workers_invalid' in problems, not valid, problems)
            self.assertEqual(not problems, valid, problems)

        regular = {'auto_workers': False, 'jobs': self.measured_jobs([None, None]),
                   'daemon': {'exit': 0}, 'slice': {'error': None, 'populated': None}}
        self.assertEqual(bench.low.managed_problems(regular), [])


if __name__ == '__main__':
    unittest.main()

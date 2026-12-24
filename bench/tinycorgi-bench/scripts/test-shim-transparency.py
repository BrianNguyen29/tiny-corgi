#!/usr/bin/env python3
"""Tests for fail-closed shim transparency reporting and launcher separation."""

import importlib.util
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
MODULE_PATH = SCRIPT_DIR / 'verify-shim-transparency.py'

spec = importlib.util.spec_from_file_location('verify_shim_transparency', MODULE_PATH)
if spec is None or spec.loader is None:
    raise RuntimeError(f'cannot load {MODULE_PATH}')
TRANSPARENCY = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = TRANSPARENCY
spec.loader.exec_module(TRANSPARENCY)


def make_executable(path, body):
    path.write_text(body, encoding='utf-8')
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def build_fixture(root, ecosystems, pairs=1, shim_body=None, runner_names=None):
    root = Path(root)
    shims = root / 'shims'
    shims.mkdir()
    real_dir = root / 'real'
    real_dir.mkdir()
    real_body = '#!/bin/sh\nprintf "tool 1.0\\n"\nexit 0\n'
    cases = []
    for index, ecosystem in enumerate(ecosystems):
        if runner_names is not None:
            runner = runner_names[index]
        else:
            runner = {'rust': 'cargo', 'python': 'uv', 'typescript': 'npm', 'go': 'go',
                      'make': 'make'}[ecosystem] + str(index)
        real = make_executable(real_dir / runner, real_body)
        shim = shims / runner
        if shim_body is None:
            os.link(real, shim)
        else:
            make_executable(shim, shim_body)
        cases.append({
            'name': f'{ecosystem}-{index}', 'ecosystem': ecosystem, 'runner': runner,
            'runner_path': str(real), 'cwd': '.', 'args': ['--version'],
            'mode': 'passthrough', 'pairs': pairs, 'exit_code': 0,
        })
    manifest = root / 'manifest.json'
    manifest.write_text(json.dumps(cases), encoding='utf-8')
    return manifest, shims, cases


def run_verifier(manifest, shims, root, scope='full'):
    report = Path(root) / 'report.json'
    completed = subprocess.run(
        [sys.executable, str(MODULE_PATH), str(manifest), '--shims', str(shims),
         '--missing-socket', str(Path(root) / 'unused.sock'), '--out', str(report),
         '--timeout', '30', '--scope', scope],
        capture_output=True, text=True, check=False,
    )
    return completed, json.loads(report.read_text(encoding='utf-8'))


def fake_result(returncode=0, stdout=b'tool 1.0\n', stderr=b''):
    return subprocess.CompletedProcess(['fake'], returncode, stdout, stderr)


class TransparencyCliTest(unittest.TestCase):
    def test_complete_matrix_passes_and_separates_behavior_and_overhead(self):
        with tempfile.TemporaryDirectory() as tmp:
            manifest, shims, _ = build_fixture(
                tmp, ['rust'] * 5 + ['python'] * 5 + ['typescript'] * 5 + ['go'] * 5)
            completed, report = run_verifier(manifest, shims, tmp)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertEqual(report['command_parity_status'], 'PASS')
        self.assertEqual(report['scope'], 'full')
        self.assertEqual(report['full_matrix_status'], 'COMPLETE')
        self.assertEqual(report['behavior_status'], 'PASS')
        self.assertEqual(report['overhead_status'], 'PASS')
        self.assertEqual(report['completeness']['status'], 'COMPLETE')
        self.assertEqual(report['launcher_microbenchmark']['status'], 'NOT_REQUESTED')
        for row in report['command_parity']:
            self.assertEqual(row['behavior']['status'], 'PASS')
            self.assertEqual(row['overhead']['status'], 'PASS')
            self.assertEqual(row['overhead']['limit_ms'], 10.0)

    def test_small_matrix_is_incomplete_and_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            manifest, shims, _ = build_fixture(tmp, ['rust', 'python', 'typescript', 'make'])
            completed, report = run_verifier(manifest, shims, tmp)
        self.assertEqual(completed.returncode, 3)
        self.assertEqual(report['command_parity_status'], 'INCOMPLETE')
        self.assertEqual(report['behavior_status'], 'PASS')
        self.assertEqual(report['overhead_status'], 'PASS')
        self.assertEqual(report['full_matrix_status'], 'INCOMPLETE')
        self.assertEqual(report['completeness']['status'], 'INCOMPLETE')
        self.assertEqual(report['completeness']['cases'], 4)
        self.assertIn('go', report['completeness']['missing_ecosystems'])

    def test_twenty_cases_without_go_are_incomplete(self):
        with tempfile.TemporaryDirectory() as tmp:
            manifest, shims, _ = build_fixture(
                tmp, ['rust', 'python', 'typescript', 'typescript'] * 5)
            completed, report = run_verifier(manifest, shims, tmp)
        self.assertEqual(completed.returncode, 3)
        self.assertEqual(report['command_parity_status'], 'INCOMPLETE')
        self.assertEqual(report['completeness']['status'], 'INCOMPLETE')
        self.assertEqual(report['completeness']['missing_ecosystems'], ['go'])

    def test_behavior_mismatch_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            manifest, shims, _ = build_fixture(
                tmp, ['rust', 'python', 'typescript', 'go'],
                shim_body='#!/bin/sh\nprintf "different\\n"\nexit 0\n')
            completed, report = run_verifier(manifest, shims, tmp)
        self.assertEqual(completed.returncode, 1)
        self.assertEqual(report['command_parity_status'], 'FAIL')
        self.assertEqual(report['behavior_status'], 'FAIL')
        row = report['command_parity'][0]
        self.assertEqual(row['status'], 'FAIL')
        self.assertEqual(row['behavior']['status'], 'FAIL')
        self.assertFalse(row['behavior']['stdout_match'])
        self.assertEqual(row['overhead']['status'], 'INCOMPLETE')

    def test_missing_runner_is_incomplete_and_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            manifest, shims, cases = build_fixture(tmp, ['rust'])
            cases[0]['runner_path'] = str(Path(tmp) / 'missing-runner')
            manifest.write_text(json.dumps(cases), encoding='utf-8')
            completed, report = run_verifier(manifest, shims, tmp)
        self.assertEqual(completed.returncode, 3)
        self.assertEqual(report['command_parity_status'], 'INCOMPLETE')
        self.assertEqual(report['full_matrix_status'], 'INCOMPLETE')
        self.assertEqual(report['completeness']['status'], 'INCOMPLETE')
        self.assertEqual(report['command_parity'][0]['behavior']['status'], 'INCOMPLETE')

    def test_duplicate_case_names_do_not_complete_matrix(self):
        with tempfile.TemporaryDirectory() as tmp:
            ecosystems = ['rust'] * 5 + ['python'] * 5 + ['typescript'] * 5 + ['go'] * 5
            manifest, shims, cases = build_fixture(tmp, ecosystems)
            for case in cases:
                case['name'] = 'duplicate name'
            manifest.write_text(json.dumps(cases), encoding='utf-8')
            completed, report = run_verifier(manifest, shims, tmp)
        self.assertEqual(completed.returncode, 3)
        self.assertEqual(report['command_parity_status'], 'INCOMPLETE')
        self.assertEqual(report['full_matrix_status'], 'INCOMPLETE')
        self.assertEqual(report['completeness']['duplicate_case_names'], ['duplicate name'])

    def test_windows_launch_scope_requires_launcher_controls_and_reports_full_incomplete(self):
        with tempfile.TemporaryDirectory() as tmp:
            manifest, shims, _ = build_fixture(
                tmp, ['rust', 'python', 'typescript', 'make'], pairs=100,
                runner_names=['cargo', 'uv', 'npm', 'make'])
            completed, report = run_verifier(manifest, shims, tmp, scope='windows-launch')
        self.assertEqual(completed.returncode, 3)
        self.assertEqual(report['scope'], 'windows-launch')
        self.assertEqual(report['command_parity_status'], 'INCOMPLETE')
        self.assertEqual(report['full_matrix_status'], 'INCOMPLETE')
        self.assertEqual(report['full_matrix']['status'], 'INCOMPLETE')
        self.assertEqual(report['completeness']['status'], 'INCOMPLETE')
        self.assertTrue(report['completeness']['launcher_required'])
        self.assertEqual(report['completeness']['launcher_status'], 'NOT_REQUESTED')
        self.assertEqual(report['completeness']['pairs_mismatch_cases'], [])


class TransparencyUnitTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.shims = self.root / 'shims'
        self.shims.mkdir()
        self.real = make_executable(self.root / 'tool', '#!/bin/sh\nexit 0\n')
        self.shim = self.shims / 'tool'
        os.link(self.real, self.shim)
        self.case = {
            'name': 'tool --version', 'ecosystem': 'rust', 'runner': 'tool',
            'runner_path': str(self.real), 'cwd': '.', 'args': ['--version'],
            'mode': 'passthrough', 'pairs': 1, 'exit_code': 0,
        }

    def tearDown(self):
        self.tmp.cleanup()

    def test_single_slow_pair_still_breaches_overhead_threshold(self):
        def slow_shim(argv, cwd, env, timeout):
            if argv[0] == str(self.shim):
                return fake_result(), 30.0
            return fake_result(), 1.0

        with mock.patch.object(TRANSPARENCY, 'run', side_effect=slow_shim):
            result = TRANSPARENCY.describe_case(
                self.case, self.root, self.shims, self.root / 'unused.sock', 5)
        self.assertEqual(result['behavior']['status'], 'PASS')
        self.assertEqual(result['overhead']['status'], 'FAIL')
        self.assertEqual(result['status'], 'FAIL')
        self.assertAlmostEqual(result['overhead']['p50_ms'], 29.0)
        self.assertAlmostEqual(result['overhead']['p95_ms'], 29.0)

    def test_launcher_microbenchmark_is_a_separate_phase_and_reports_attribution(self):
        launcher = make_executable(self.root / 'launch', '#!/bin/sh\nexit 0\n')
        case = {**self.case, 'pairs': 6}
        calls = []

        def timed(argv, cwd, env, timeout):
            calls.append(argv[0])
            if argv[0] == str(launcher):
                return fake_result(), 12.0
            if argv[0] == str(self.shim):
                return fake_result(), 14.0
            return fake_result(), 10.0

        with mock.patch.object(TRANSPARENCY, 'run', side_effect=timed):
            result = TRANSPARENCY.describe_case(
                case, self.root, self.shims, self.root / 'unused.sock', 5, launcher=launcher)
        self.assertEqual(result['behavior']['status'], 'PASS')
        self.assertEqual(result['overhead']['status'], 'PASS')
        self.assertEqual(result['launcher_control']['status'], 'PASS')
        self.assertAlmostEqual(
            result['launcher_control']['launcher_minus_direct']['p50_ms'], 2.0)
        self.assertAlmostEqual(
            result['launcher_control']['shim_minus_launcher']['p50_ms'], 2.0)
        first_launcher = calls.index(str(launcher))
        self.assertNotIn(str(self.shim), calls[first_launcher:])
        self.assertEqual(calls.count(str(launcher)), 6)

    def test_scoped_criteria_guard_duplicates_pairs_and_launcher(self):
        cases = [
            {'name': f'{runner} --version', 'ecosystem': 'rust', 'runner': runner,
             'runner_path': '/bin/true', 'cwd': '.', 'args': ['--version'],
             'mode': 'passthrough', 'pairs': 100, 'exit_code': 0}
            for runner in ('cargo', 'make', 'npm', 'uv')
        ]
        results = [
            {'case': case['name'], 'runner': case['runner'], 'status': 'PASS',
             'behavior': {'status': 'PASS'}, 'overhead': {'status': 'PASS'},
             'launcher_control': {'status': 'PASS'}}
            for case in cases
        ]
        full = TRANSPARENCY.full_matrix_assessment(cases, results)
        self.assertEqual(full['status'], 'INCOMPLETE')
        complete = TRANSPARENCY.scoped_assessment(
            'windows-launch', cases, results, 'PASS', True)
        self.assertEqual(complete['status'], 'COMPLETE')
        self.assertEqual(TRANSPARENCY.overall_status(
            complete, 'PASS', 'PASS', 'PASS', ['PASS'] * 4, True), 'PASS')

        missing_launcher = TRANSPARENCY.scoped_assessment(
            'windows-launch', cases, results, 'NOT_REQUESTED', False)
        self.assertEqual(missing_launcher['status'], 'INCOMPLETE')
        self.assertEqual(TRANSPARENCY.overall_status(
            missing_launcher, 'PASS', 'PASS', 'NOT_REQUESTED', ['PASS'] * 4, True),
            'INCOMPLETE')

        duplicate_runners = [dict(cases[0], name='extra')] + cases[1:]
        duplicate_runners[1] = dict(duplicate_runners[1], runner='cargo')
        duplicated = TRANSPARENCY.scoped_assessment(
            'windows-launch', duplicate_runners, results, 'PASS', True)
        self.assertEqual(duplicated['status'], 'INCOMPLETE')
        self.assertIn('cargo', duplicated['duplicate_runners'])
        self.assertIn('make', duplicated['missing_runners'])

        duplicate_names = [dict(case) for case in cases]
        duplicate_names[1]['name'] = duplicate_names[0]['name']
        self.assertEqual(TRANSPARENCY.scoped_assessment(
            'windows-launch', duplicate_names, results, 'PASS', True)['status'], 'INCOMPLETE')

        short_pairs = [dict(case, pairs=99) for case in cases]
        self.assertEqual(TRANSPARENCY.scoped_assessment(
            'windows-launch', short_pairs, results, 'PASS', True)['status'], 'INCOMPLETE')

        g2 = TRANSPARENCY.scoped_assessment('g2', cases, results, 'NOT_REQUESTED', False)
        self.assertEqual(g2['status'], 'COMPLETE')
        self.assertEqual(TRANSPARENCY.overall_status(
            g2, 'PASS', 'PASS', 'NOT_REQUESTED', ['PASS'] * 4), 'PASS')
        self.assertEqual(TRANSPARENCY.scoped_assessment(
            'g2', cases, results, 'NOT_REQUESTED', True)['status'], 'INCOMPLETE')

    def test_launcher_mismatch_fails_launcher_control_not_shim_behavior(self):
        launcher = make_executable(self.root / 'launch', '#!/bin/sh\nexit 0\n')
        case = {**self.case, 'pairs': 6}

        def mismatched(argv, cwd, env, timeout):
            if argv[0] == str(launcher):
                return fake_result(stdout=b'wrong\n'), 11.0
            if argv[0] == str(self.shim):
                return fake_result(), 11.0
            return fake_result(), 10.0

        with mock.patch.object(TRANSPARENCY, 'run', side_effect=mismatched):
            result = TRANSPARENCY.describe_case(
                case, self.root, self.shims, self.root / 'unused.sock', 5, launcher=launcher)
        self.assertEqual(result['behavior']['status'], 'PASS')
        self.assertEqual(result['overhead']['status'], 'PASS')
        self.assertEqual(result['launcher_control']['status'], 'FAIL')
        self.assertEqual(result['launcher_control']['behavior']['status'], 'FAIL')
        self.assertEqual(result['status'], 'FAIL')


if __name__ == '__main__':
    unittest.main()

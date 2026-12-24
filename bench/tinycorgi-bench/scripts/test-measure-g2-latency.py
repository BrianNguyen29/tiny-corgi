#!/usr/bin/env python3
"""Tests for scoped G2 latency report evaluation and fail-closed propagation."""

import copy
import importlib.util
import sys
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
MODULE_PATH = SCRIPT_DIR / 'measure-g2-latency.py'

spec = importlib.util.spec_from_file_location('measure_g2_latency', MODULE_PATH)
if spec is None or spec.loader is None:
    raise RuntimeError(f'cannot load {MODULE_PATH}')
G2 = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = G2
spec.loader.exec_module(G2)


def good_report(runners=('cargo', 'npm', 'uv', 'make'), pairs=100, launcher='PASS'):
    return {
        'scope': 'g2',
        'command_parity_status': 'PASS',
        'behavior_status': 'PASS',
        'overhead_status': 'PASS',
        'full_matrix_status': 'INCOMPLETE',
        'completeness': {'status': 'COMPLETE'},
        'launcher_microbenchmark': {'status': launcher},
        'command_parity': [
            {'case': f'{runner} --version', 'runner': runner, 'pairs': pairs,
             'status': 'PASS', 'behavior': {'status': 'PASS'},
             'overhead': {'status': 'PASS'}}
            for runner in runners
        ],
    }


class EvaluateReportTest(unittest.TestCase):
    def test_scoped_four_input_report_passes(self):
        result = G2.evaluate_report(good_report(), 0, launcher_requested=True)
        self.assertTrue(result['parity_and_samples_complete'])
        self.assertTrue(result['below_10ms'])
        self.assertEqual(result['full_matrix_status'], 'INCOMPLETE')

    def test_linux_g2_without_launcher_can_pass(self):
        report = good_report(launcher='NOT_REQUESTED')
        result = G2.evaluate_report(report, 0, launcher_requested=False)
        self.assertTrue(result['parity_and_samples_complete'])

    def test_partial_or_duplicate_rows_do_not_pass(self):
        partial = good_report(runners=('cargo', 'npm', 'uv'))
        self.assertFalse(G2.evaluate_report(partial, 0)['parity_and_samples_complete'])
        duplicate = good_report(runners=('cargo', 'cargo', 'uv', 'npm'))
        self.assertFalse(G2.evaluate_report(duplicate, 0)['parity_and_samples_complete'])

    def test_wrong_pair_count_does_not_pass(self):
        report = good_report(pairs=99)
        self.assertFalse(G2.evaluate_report(report, 0)['parity_and_samples_complete'])

    def test_incomplete_or_failed_verifier_does_not_pass(self):
        report = good_report()
        self.assertFalse(G2.evaluate_report(report, 3)['parity_and_samples_complete'])
        failed = copy.deepcopy(report)
        failed['command_parity_status'] = 'FAIL'
        failed['overhead_status'] = 'FAIL'
        result = G2.evaluate_report(failed, 1)
        self.assertFalse(result['parity_and_samples_complete'])
        self.assertFalse(result['below_10ms'])

    def test_missing_launcher_control_does_not_pass_when_requested(self):
        report = good_report(launcher='NOT_REQUESTED')
        self.assertFalse(G2.evaluate_report(report, 0, launcher_requested=True)[
            'parity_and_samples_complete'])

    def test_full_matrix_cannot_be_claimed_by_scoped_report(self):
        report = good_report()
        report['full_matrix_status'] = 'COMPLETE'
        self.assertFalse(G2.evaluate_report(report, 0)['parity_and_samples_complete'])


if __name__ == '__main__':
    unittest.main()

import contextlib
import io
import json
import runpy
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

SCRIPT = Path(__file__).with_name('estimator-replay.py')
REPLAY_MODULE = runpy.run_path(str(SCRIPT))
replay = REPLAY_MODULE['replay']
ReplayLimitError = REPLAY_MODULE['ReplayLimitError']
MISSING = object()
OLD_KEYS = {'runs', 'oom', 'unverified_tree', 'excluded', 'cold', 'early',
            'partial', 'mature', 'pairs', 'grant_mae_mb', 'candidate_mae_mb',
            'grant_under', 'candidate_under'}
SCHEMA = '''
CREATE TABLE run_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    lease_id TEXT NOT NULL,
    fingerprint_key TEXT NOT NULL,
    repo_id TEXT NOT NULL,
    runner TEXT NOT NULL,
    subcommand TEXT NOT NULL,
    normalized_target TEXT NOT NULL,
    session_id TEXT NOT NULL,
    allocated_workers INTEGER NOT NULL,
    peak_mb INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL,
    outcome_class TEXT NOT NULL,
    recorded_at_unix_s INTEGER NOT NULL
);
CREATE TABLE run_git_tree (
    run_id INTEGER PRIMARY KEY,
    tree_hash TEXT NOT NULL
);
CREATE TABLE job_diagnostics (
    job_id TEXT PRIMARY KEY,
    fingerprint_key TEXT NOT NULL,
    session_id TEXT NOT NULL,
    outcome_class TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    recorded_at_unix_s INTEGER NOT NULL
);
'''


def row(tree: Any = 'a', workers: Any = 1, outcome: Any = 'Passed',
        grant: Any = 1178, peak: Any = 100, runner: Any = 'cargo',
        fingerprint: Any = 'fp', queue: Any = MISSING):
    base = (runner, fingerprint, workers, tree, peak, outcome, grant)
    return base if queue is MISSING else base + (queue,)


def add_run(db, lease, runner, fingerprint, workers, tree, peak, outcome, payload):
    cursor = db.execute(
        'INSERT INTO run_history (lease_id, fingerprint_key, repo_id, runner, subcommand, '
        'normalized_target, session_id, allocated_workers, peak_mb, duration_ms, '
        'outcome_class, recorded_at_unix_s) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
        (lease, fingerprint, 'repo', runner, 'sub', 'target', 'session', workers,
         peak, 1, outcome, 1))
    if tree is not None:
        db.execute('INSERT INTO run_git_tree (run_id, tree_hash) VALUES (?, ?)',
                   (cursor.lastrowid, tree))
    if payload is not None:
        db.execute(
            'INSERT INTO job_diagnostics (job_id, fingerprint_key, session_id, '
            'outcome_class, payload_json, recorded_at_unix_s) VALUES (?,?,?,?,?,?)',
            (lease, fingerprint, 'session', outcome, payload, 1))


class ReplayTest(unittest.TestCase):
    def test_model_comparison_is_walk_forward_and_tree_scoped(self):
        rows = [row(peak=100), row(workers=2, peak=200),
                row(workers=2, tree='b', peak=300)]
        stats = replay(rows, fixed_mb=150)['cargo']
        self.assertEqual(stats['fixed_mb'], 150)
        self.assertEqual(stats['pooled_history_coverage'], 1 / 3)
        missing = [('cargo', '', 1, 'a', 120, 'Passed', 256)] * 2
        self.assertEqual(replay(missing, fixed_mb=150)['cargo']['cold'], 2)
        models = stats['models']
        self.assertEqual(models['m0_fixed']['under_rate'], 2 / 3)
        self.assertEqual(models['m0_fixed']['mae_mb'], 250 / 3)
        self.assertEqual(models['m1_runner'], models['m3_workers_mad'])
        self.assertEqual(models['m2_fingerprint']['mae_mb'], (1078 + 85 + 1466) / 3)
        self.assertEqual(stats['by_workers']['2']['history_coverage'], 0)
        self.assertNotIn('models', replay(rows)['cargo'])

    def test_walk_forward_uses_only_preceding_peaks(self):
        result = replay([row()] * 11)['cargo']
        self.assertEqual([result[key] for key in ('cold', 'early', 'partial', 'mature')], [1, 2, 7, 1])
        self.assertEqual(result['candidate_mae_mb'], (1078 * 3 + 489 * 7 + 15) / 11)
        self.assertEqual(result['grant_mae_mb'], 1078.0)
        self.assertEqual(result['grant_under'], 0)
        self.assertEqual(result['candidate_under'], 0)
        self.assertEqual(result['grant_p90_absolute_error_mb'], 1078)
        self.assertEqual(result['candidate_p90_absolute_error_mb'], 1078)
        self.assertEqual(result['grant_overreservation_mb'], 1078.0)
        self.assertEqual(result['candidate_overreservation_mb'], result['candidate_mae_mb'])
        self.assertAlmostEqual(result['grant_peak_ratio'], 100 / 1178)
        expected_ratio = (3 * 100 / 1178 + 7 * 100 / 589 + 100 / 115) / 11
        self.assertAlmostEqual(result['candidate_peak_ratio'], expected_ratio)
        self.assertTrue(set(result) >= OLD_KEYS)
        self.assertEqual(result['by_workers']['1']['pairs'], 11)

    def test_interleaved_trees_missing_metadata_and_modified_tree(self):
        rows = [row(tree='a', peak=300, grant=1000),
                row(tree='b', peak=300, grant=1000),
                row(tree=None, peak=300, grant=1000),
                row(tree='a', peak=300, grant=1000),
                row(tree='b', peak=300, grant=1000),
                row(tree=None, peak=300, grant=1000),
                row(tree='a', peak=300, grant=1000),
                row(tree='modified', peak=300, grant=1000),
                row(tree='a', peak=300, grant=1000),
                row(tree='modified', peak=300, grant=1000)]
        result = replay(rows)['cargo']
        self.assertEqual(result['runs'], 10)
        self.assertEqual(result['unverified_tree'], 2)
        self.assertEqual([result[key] for key in ('cold', 'early', 'partial', 'mature')],
                         [5, 4, 1, 0])
        self.assertEqual(result['pairs'], 10)
        self.assertAlmostEqual(result['candidate_mae_mb'], 819.1)
        self.assertAlmostEqual(result['by_workers']['1']['candidate_mae_mb'], 819.1)

    def test_stratified_one_two_three_workers(self):
        rows = []
        peaks = {1: 300, 2: 500, 3: 800}
        for _ in range(11):
            for workers in (1, 2, 3):
                rows.append(row(tree='same', workers=workers, peak=peaks[workers], grant=1000))
        result = replay(rows)['cargo']
        totals = {key: result[key] for key in ('runs', 'pairs', 'cold', 'early', 'partial', 'mature')}
        self.assertEqual(totals, {'runs': 33, 'pairs': 33, 'cold': 3, 'early': 6,
                                  'partial': 21, 'mature': 3})
        by_workers = result['by_workers']
        self.assertEqual(set(by_workers), {'1', '2', '3'})
        expected = {
            '1': (3 * 878 + 7 * 289 + 45) / 11,
            '2': (3 * 1266 + 7 * 383 + 75) / 11,
            '3': (3 * 1555 + 7 * 378 + 120) / 11,
        }
        for workers, error_sum in expected.items():
            stats = by_workers[workers]
            self.assertEqual([stats[key] for key in ('runs', 'pairs', 'cold', 'early', 'partial', 'mature')],
                             [11, 11, 1, 2, 7, 1])
            self.assertAlmostEqual(stats['candidate_mae_mb'], error_sum)
        self.assertAlmostEqual(result['candidate_mae_mb'], sum(expected.values()) / 3)

    def test_error_under_overreservation_and_peak_ratio(self):
        peaks = [1000, 1200, 500, 1500, 1178, 900, 1400, 700, 1300, 600]
        grants = [1000, 1300, 600, 1400, 1200, 1000, 1300, 800, 1200, 700]
        rows = [row(tree=f't{index}', peak=peak, grant=grant)
                for index, (peak, grant) in enumerate(zip(peaks, grants, strict=True))]
        result = replay(rows)['cargo']
        self.assertEqual(result['cold'], 10)
        self.assertEqual(result['grant_mae_mb'], 82.2)
        self.assertEqual(result['grant_p90_absolute_error_mb'], 100)
        self.assertEqual(result['grant_under'], 3)
        self.assertAlmostEqual(result['grant_under_rate'], 0.3)
        self.assertAlmostEqual(result['grant_overreservation_mb'], 52.2)
        self.assertAlmostEqual(result['grant_peak_ratio'],
                               sum(peak / grant for peak, grant in zip(peaks, grants, strict=True)) / len(peaks))
        candidate_errors = [abs(1178 - peak) for peak in peaks]
        self.assertAlmostEqual(result['candidate_mae_mb'], 287.8)
        self.assertEqual(result['candidate_p90_absolute_error_mb'], 578)
        self.assertEqual(result['candidate_under'], 4)
        self.assertAlmostEqual(result['candidate_under_rate'], 0.4)
        self.assertAlmostEqual(result['candidate_overreservation_mb'], 219.0)
        self.assertAlmostEqual(result['candidate_peak_ratio'],
                               sum(peak / 1178 for peak in peaks) / len(peaks))
        self.assertAlmostEqual(sum(candidate_errors) / len(peaks), 287.8)

    def test_queue_stats_only_when_available(self):
        rows = [row(tree='q', workers=1, queue=10),
                row(tree='q', workers=2, queue=40),
                row(tree='q', workers=1, queue=20),
                row(tree='q', workers=2, queue=None)]
        result = replay(rows)['cargo']
        self.assertEqual(result['queue_samples'], 3)
        self.assertAlmostEqual(result['queue_mean_ms'], 70 / 3)
        self.assertEqual(result['queue_p50_ms'], 20)
        self.assertEqual(result['queue_p95_ms'], 40)
        self.assertEqual(result['queue_max_ms'], 40)
        first = result['by_workers']['1']
        self.assertEqual((first['queue_samples'], first['queue_mean_ms'],
                          first['queue_p50_ms'], first['queue_p95_ms'], first['queue_max_ms']),
                         (2, 15.0, 10, 20, 20))
        second = result['by_workers']['2']
        self.assertEqual((second['queue_samples'], second['queue_mean_ms'],
                          second['queue_p50_ms'], second['queue_p95_ms'], second['queue_max_ms']),
                         (1, 40.0, 40, 40, 40))
        plain = replay([row(), row(workers=2)])['cargo']
        self.assertFalse(any(key.startswith('queue_') for key in plain))
        self.assertFalse(any(key.startswith('queue_') for key in plain['by_workers']['1']))

    def test_missing_metadata_partial_and_interrupted_rows(self):
        rows = [row(grant=None),
                row(tree=None),
                row(peak=0),
                row(outcome='Timeout'),
                row(outcome='Cancelled'),
                row(outcome='OomKilled.Unknown'),
                row(workers=0),
                row(grant=True),
                row(),
                row(runner='unknown')]
        report = replay(rows)
        result = report['cargo']
        self.assertEqual(result['runs'], 9)
        self.assertEqual(result['oom'], 1)
        self.assertEqual(result['unverified_tree'], 1)
        self.assertEqual(result['excluded'], 4)
        self.assertEqual(result['pairs'], 5)
        self.assertEqual([result[key] for key in ('cold', 'early', 'partial', 'mature')],
                         [5, 0, 0, 0])
        self.assertEqual(report['unknown']['runs'], 1)
        self.assertEqual(report['unknown']['excluded'], 1)

    def test_isolated_holdout_unchanged_and_modified_trees(self):
        rows = [row(tree='base', peak=200, grant=1000) for _ in range(10)]
        rows += [row(tree='base', peak=500, grant=1000) for _ in range(3)]
        rows += [row(tree='modified', peak=500, grant=1000)]
        result = replay(rows)['cargo']
        self.assertEqual(result['pairs'], 14)
        self.assertEqual([result[key] for key in ('cold', 'early', 'partial', 'mature')],
                         [2, 2, 7, 3])
        self.assertAlmostEqual(result['candidate_mae_mb'], 6950 / 14)

    def test_history_window_is_bounded_to_thirty(self):
        rows = [row(tree='bound', peak=1000, grant=1000) for _ in range(30)]
        rows += [row(tree='bound', peak=100, grant=1000) for _ in range(31)]
        result = replay(rows)['cargo']
        self.assertEqual(result['pairs'], 61)
        self.assertAlmostEqual(result['candidate_mae_mb'], 32994 / 61)
        self.assertAlmostEqual(result['by_workers']['1']['candidate_mae_mb'], 32994 / 61)

    def test_documented_bounds(self):
        self.assertEqual(REPLAY_MODULE['MAX_ROWS'], 50_000)
        self.assertEqual(REPLAY_MODULE['MAX_WINDOWS'], 10_000)
        self.assertEqual(REPLAY_MODULE['MAX_WORKER_BUCKETS'], 1_000)

    def test_synthetic_row_limit(self):
        rows = [row(tree='a'), row(tree='b')]
        self.assertEqual(replay(rows, max_rows=2)['cargo']['pairs'], 2)
        with self.assertRaises(ReplayLimitError) as context:
            replay(rows + [row(tree='c')], max_rows=2)
        self.assertIn('exceeds 2 rows', str(context.exception))

    def test_synthetic_window_and_worker_bucket_limits(self):
        rows = [row(tree='a', workers=1), row(tree='a', workers=1)]
        result = replay(rows, max_windows=1, max_worker_buckets=1)['cargo']
        self.assertEqual(result['pairs'], 2)
        with self.assertRaises(ReplayLimitError) as context:
            replay([row(tree='a'), row(tree='b')], max_windows=1)
        self.assertIn('history windows', str(context.exception))
        non_passed = [row(tree='a', outcome='Timeout'),
                      row(tree='b', outcome='Timeout')]
        self.assertEqual(replay(non_passed, max_windows=0)['cargo']['pairs'], 2)
        with self.assertRaises(ReplayLimitError) as context:
            replay([row(workers=1), row(workers=2)], max_worker_buckets=1)
        self.assertIn('worker buckets', str(context.exception))
        with self.assertRaises(ReplayLimitError) as context:
            replay([row(workers=1, runner='cargo'),
                    row(workers=1, runner='pytest')], max_worker_buckets=1)
        self.assertIn('worker buckets', str(context.exception))

    def test_invalid_queue_values_are_ignored(self):
        rows = [row(tree='q', queue=None),
                row(tree='q', queue=True),
                row(tree='q', queue=False),
                row(tree='q', queue=-1),
                row(tree='q', queue=-0.5),
                row(tree='q', queue=float('nan')),
                row(tree='q', queue=float('inf')),
                row(tree='q', queue='25'),
                row(tree='q', queue=0),
                row(tree='q'),
                row(tree='q', queue=12.5)]
        result = replay(rows)['cargo']
        self.assertEqual(result['pairs'], 11)
        self.assertEqual(result['queue_samples'], 2)
        self.assertAlmostEqual(result['queue_mean_ms'], 6.25)
        self.assertEqual(result['queue_p50_ms'], 0)
        self.assertEqual(result['queue_p95_ms'], 12.5)
        self.assertEqual(result['queue_max_ms'], 12.5)
        worker = result['by_workers']['1']
        self.assertEqual(worker['queue_samples'], 2)
        self.assertAlmostEqual(worker['queue_mean_ms'], 6.25)

    def parse(self, text):
        try:
            return json.loads(text)
        except json.JSONDecodeError as error:
            self.fail(f'invalid JSON output: {error}: {text!r}')

    def test_cli_read_only_fixture_and_legacy_keys(self):
        def diagnostic(**fields):
            return json.dumps({'execution': fields})
        records = [
            ('l1', 'cargo', 'fp-A', 1, 'tree-a', 120, 'Passed',
             diagnostic(reservation_mb=1178, queue_ms=10),
             ('cargo', 'fp-A', 1, 'tree-a', 120, 'Passed', 1178, 10)),
            ('l2', 'cargo', 'fp-A', 2, 'tree-a', 500, 'Passed',
             diagnostic(reservation_mb=900, queue_ms=20),
             ('cargo', 'fp-A', 2, 'tree-a', 500, 'Passed', 900, 20)),
            ('l3', 'cargo', 'fp-A', 1, 'tree-b', 130, 'Passed',
             diagnostic(reservation_mb=1000, queue_ms=30),
             ('cargo', 'fp-A', 1, 'tree-b', 130, 'Passed', 1000, 30)),
            ('l4', 'cargo', 'fp-A', 1, None, 140, 'Passed',
             diagnostic(reservation_mb=1200),
             ('cargo', 'fp-A', 1, None, 140, 'Passed', 1200, None)),
            ('l5', 'cargo', 'fp-A', 1, 'tree-a', 110, 'OomKilled.Unknown',
             diagnostic(reservation_mb=1180, queue_ms=0),
             ('cargo', 'fp-A', 1, 'tree-a', 110, 'OomKilled.Unknown', 1180, 0)),
            ('l6', 'cargo', 'fp-A', 1, 'tree-a', 150, 'Passed', '{not-json',
             ('cargo', 'fp-A', 1, 'tree-a', 150, 'Passed', None, None)),
            ('l7', 'cargo', 'fp-A', 1, 'tree-a', 200, 'Passed', None,
             ('cargo', 'fp-A', 1, 'tree-a', 200, 'Passed', None, None)),
            ('l8', 'cargo', 'fp-A', 1, 'tree-b', 250, 'Timeout',
             diagnostic(reservation_mb=1400, queue_ms=40),
             ('cargo', 'fp-A', 1, 'tree-b', 250, 'Timeout', 1400, 40)),
            ('l9', 'pytest', 'fp-B', 3, 'tree-p', 300, 'Passed',
             diagnostic(reservation_mb=1000, queue_ms=5),
             ('pytest', 'fp-B', 3, 'tree-p', 300, 'Passed', 1000, 5)),
        ]
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            database = root / 'history.db'
            db = sqlite3.connect(database)
            try:
                db.executescript(SCHEMA)
                for record in records:
                    add_run(db, *record[:8])
                db.commit()
            finally:
                db.close()
            before_bytes = database.read_bytes()
            before_files = sorted(path.name for path in root.iterdir())
            completed = subprocess.run(
                [sys.executable, '-B', str(SCRIPT), str(database)],
                capture_output=True, text=True, check=False, timeout=10)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertNotIn('Traceback', completed.stderr)
            report = self.parse(completed.stdout)
            self.assertEqual(report, replay([record[8] for record in records]))
            self.assertEqual(set(report), {'cargo', 'pytest'})
            cargo = report['cargo']
            self.assertTrue(set(cargo) >= OLD_KEYS)
            self.assertEqual(
                (cargo['runs'], cargo['pairs'], cargo['excluded'], cargo['unverified_tree'],
                 cargo['oom'], cargo['cold'], cargo['early'], cargo['queue_samples']),
                (8, 6, 2, 1, 1, 4, 2, 5))
            self.assertEqual((cargo['queue_mean_ms'], cargo['queue_p50_ms'],
                              cargo['queue_p95_ms'], cargo['queue_max_ms']),
                             (20.0, 20, 40, 40))
            self.assertEqual((report['pytest']['runs'], report['pytest']['pairs'],
                              report['pytest']['queue_samples']), (1, 1, 1))
            self.assertEqual(database.read_bytes(), before_bytes)
            self.assertEqual(sorted(path.name for path in root.iterdir()), before_files)

            empty_path = root / 'empty.db'
            empty = sqlite3.connect(empty_path)
            try:
                empty.executescript(SCHEMA)
                empty.commit()
            finally:
                empty.close()
            missing = subprocess.run(
                [sys.executable, '-B', str(SCRIPT), str(empty_path)],
                capture_output=True, text=True, check=False, timeout=10)
            self.assertEqual(missing.returncode, 3, missing.stderr)
            self.assertEqual(self.parse(missing.stdout), {})

    def test_cli_invalid_queue_values_are_ignored(self):
        def diagnostic(**fields):
            return json.dumps({'execution': fields})
        payloads = [
            diagnostic(reservation_mb=1000, queue_ms=10),
            diagnostic(reservation_mb=1000, queue_ms=True),
            diagnostic(reservation_mb=1000, queue_ms=False),
            diagnostic(reservation_mb=1000, queue_ms=-5),
            diagnostic(reservation_mb=1000, queue_ms='10'),
            diagnostic(reservation_mb=1000, queue_ms=None),
            diagnostic(reservation_mb=1000),
            diagnostic(reservation_mb=1000, queue_ms=20.5),
        ]
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            database = root / 'history.db'
            db = sqlite3.connect(database)
            try:
                db.executescript(SCHEMA)
                for index, payload in enumerate(payloads, 1):
                    add_run(db, f'l{index}', 'cargo', 'fp', 1, 'q', 100,
                            'Passed', payload)
                db.commit()
            finally:
                db.close()
            completed = subprocess.run(
                [sys.executable, '-B', str(SCRIPT), str(database)],
                capture_output=True, text=True, check=False, timeout=10)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            result = self.parse(completed.stdout)['cargo']
            self.assertEqual(result['pairs'], len(payloads))
            self.assertEqual(result['queue_samples'], 2)
            self.assertAlmostEqual(result['queue_mean_ms'], 15.25)
            self.assertEqual(result['queue_p50_ms'], 10)
            self.assertEqual(result['queue_p95_ms'], 20.5)
            self.assertEqual(result['queue_max_ms'], 20.5)

    def test_cli_overflow_is_incomplete_without_partial_stats(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            database = root / 'history.db'
            db = sqlite3.connect(database)
            try:
                db.executescript(SCHEMA)
                for index, tree in enumerate(('a', 'b'), 1):
                    add_run(db, f'l{index}', 'cargo', 'fp', index, tree, 100,
                            'Passed', json.dumps({'execution': {'reservation_mb': 1000}}))
                db.commit()
            finally:
                db.close()
            for kwargs, expected_reason in (
                ({'max_rows': 1}, 'exceeds 1 rows'),
                ({'max_windows': 1}, 'exceeds 1 distinct history windows'),
                ({'max_worker_buckets': 1}, 'exceeds 1 distinct worker buckets'),
            ):
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout):
                    code = REPLAY_MODULE['main']([str(database)], **kwargs)
                self.assertEqual(code, 3)
                payload = self.parse(stdout.getvalue())
                self.assertEqual(set(payload), {'status', 'reasons'})
                self.assertEqual(payload['status'], 'INCOMPLETE')
                self.assertTrue(any(expected_reason in reason
                                    for reason in payload['reasons']))

    def test_cli_missing_or_corrupt_database_is_incomplete(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            missing_path = root / 'missing.db'
            bad_path = root / 'bad.db'
            bad_path.write_bytes(b'not a database')
            for path in (missing_path, bad_path):
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout):
                    code = REPLAY_MODULE['main']([str(path)])
                self.assertEqual(code, 3)
                payload = self.parse(stdout.getvalue())
                self.assertEqual(payload['status'], 'INCOMPLETE')
                self.assertEqual(len(payload['reasons']), 1)


if __name__ == '__main__':
    unittest.main()

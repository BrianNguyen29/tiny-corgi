#!/usr/bin/env python3
"""Compare historical grants with a staged memory estimate on read-only SQLite history.

Offline replay is bounded for memory-constrained hosts: at most MAX_ROWS
(50000) input rows, MAX_WINDOWS (10000) distinct history windows and
MAX_WORKER_BUCKETS (1000) distinct (runner, workers) buckets. Exceeding any
bound aborts without partial stats: the CLI prints only an INCOMPLETE report
and exits 3. replay() also accepts lower limits for focused tests.
"""
import argparse
from collections import Counter, deque
from contextlib import closing
import json
import math
from pathlib import Path
import sqlite3
from statistics import median

PRIORS = {'cargo': (512, 512), 'nextest': (512, 512), 'cargo-nextest': (512, 512),
          'jest': (384, 448), 'vitest': (384, 448), 'pytest': (256, 320), 'go': (256, 256)}
HISTORY_LIMIT = 30
# Conservative bounds for offline replay on memory-constrained hosts.
MAX_ROWS = 50_000
MAX_WINDOWS = 10_000
MAX_WORKER_BUCKETS = 1_000
COUNT_KEYS = ('runs', 'oom', 'unverified_tree', 'excluded',
              'cold', 'early', 'partial', 'mature', 'pairs',
              'grant_under', 'candidate_under')


class ReplayLimitError(ValueError):
    pass


def estimate(prior, history):
    if not history:
        return 'cold', prior
    p90 = sorted(history)[math.ceil(.9 * len(history)) - 1]
    measured = max(64, math.floor(1.15 * p90 + .5))
    if len(history) < 3:
        return 'early', max(prior, measured)
    if len(history) < 10:
        return 'partial', max(math.ceil(prior / 2), measured)
    return 'mature', measured


def _nearest_rank(values, percentile):
    ordered = sorted(values)
    rank = max(1, math.ceil(percentile / 100 * len(ordered)))
    return ordered[rank - 1]


def _new_bucket():
    return {'counts': Counter(dict.fromkeys(COUNT_KEYS, 0)),
            'errors': {'grant': [], 'candidate': []},
            'queues': []}


def _valid_queue(value):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and value >= 0)


def _finalize(bucket):
    counts = bucket['counts']
    if counts['pairs']:
        pairs = counts['pairs']
        if 'models' in bucket:
            counts['models'] = {
                label: {'mae_mb': values['absolute_error_mb'] / pairs,
                        'under_rate': values['under'] / pairs,
                        'overreservation_mb': values['excess_mb'] / pairs}
                for label, values in bucket['models'].items()
            }
            counts['fixed_mb'] = bucket['fixed_mb']
            counts['history_coverage'] = 1 - counts['cold'] / pairs
            counts['pooled_history_coverage'] = counts.pop('pooled_history_hits') / pairs
        for label in ('grant', 'candidate'):
            counts[label + '_mae_mb'] = counts.pop(label + '_absolute_error_mb') / pairs
            counts[label + '_p90_absolute_error_mb'] = _nearest_rank(
                bucket['errors'][label], 90)
            counts[label + '_under_rate'] = counts[label + '_under'] / pairs
            counts[label + '_overreservation_mb'] = (
                counts.pop(label + '_overreservation_mb') / pairs)
            counts[label + '_peak_ratio'] = (
                counts.pop(label + '_peak_ratio_sum') / pairs)
        queues = bucket['queues']
        if queues:
            counts['queue_samples'] = len(queues)
            counts['queue_mean_ms'] = sum(queues) / len(queues)
            counts['queue_p50_ms'] = _nearest_rank(queues, 50)
            counts['queue_p95_ms'] = _nearest_rank(queues, 95)
            counts['queue_max_ms'] = max(queues)
    return dict(counts)


def model_predictions(fixed_mb, prior, pooled, history, candidate):
    """Compare forecasts before adding this run to either history window."""
    pooled_mb = prior
    if pooled:
        pooled_mb = max(64, math.floor(1.15 * _nearest_rank(pooled, 90) + .5))
    if len(history) >= 3:
        center = median(history)
        deviation = median(abs(peak - center) for peak in history)
        candidate = max(candidate, math.ceil(center + 2 * deviation))
    return {'m0_fixed': fixed_mb, 'm1_runner': prior,
            'm2_fingerprint': pooled_mb, 'm3_workers_mad': candidate}


def replay(rows, max_rows=MAX_ROWS, max_windows=MAX_WINDOWS,
           max_worker_buckets=MAX_WORKER_BUCKETS, fixed_mb=None):
    windows = {}
    pooled_windows = {}
    totals = {}
    by_workers = {}
    row_count = 0
    worker_bucket_count = 0
    for row in rows:
        row_count += 1
        if row_count > max_rows:
            raise ReplayLimitError(f'input exceeds {max_rows} rows')
        runner, fingerprint, workers, tree, peak, outcome, grant = row[:7]
        queue_ms = row[7] if len(row) > 7 else None
        runner_workers = by_workers.get(runner)
        worker_key = str(workers)
        if runner_workers is None or worker_key not in runner_workers:
            if worker_bucket_count >= max_worker_buckets:
                raise ReplayLimitError(
                    f'input exceeds {max_worker_buckets} distinct worker buckets')
            if runner_workers is None:
                runner_workers = by_workers[runner] = {}
            runner_workers[worker_key] = _new_bucket()
            worker_bucket_count += 1
        worker_bucket = runner_workers[worker_key]
        bucket = totals.get(runner)
        if bucket is None:
            bucket = totals[runner] = _new_bucket()
        counts = bucket['counts']
        worker_counts = worker_bucket['counts']
        is_oom = isinstance(outcome, str) and outcome.startswith('OomKilled.')
        for target in (counts, worker_counts):
            target['runs'] += 1
            target['oom'] += is_oom
            if not tree:
                target['unverified_tree'] += 1
        if (runner not in PRIORS or type(workers) is not int or workers < 1
                or type(peak) is not int or peak <= 0
                or type(grant) is not int or grant <= 0):
            for target in (counts, worker_counts):
                target['excluded'] += 1
            continue
        base, per_worker = PRIORS[runner]
        prior = math.floor((base + per_worker * workers) * 1.15 + .5)
        key = (runner, fingerprint, workers, tree)
        track_window = outcome == 'Passed' and bool(tree) and bool(fingerprint)
        if track_window and key not in windows and len(windows) >= max_windows:
            raise ReplayLimitError(
                f'input exceeds {max_windows} distinct history windows')
        history = windows.get(key, ()) if tree else ()
        stage, candidate = estimate(prior, history)
        if fixed_mb is not None:
            pooled_key = (runner, fingerprint, tree)
            pooled = pooled_windows.get(pooled_key, ()) if tree else ()
            predictions = model_predictions(fixed_mb, prior, pooled, history, candidate)
            for target in (bucket, worker_bucket):
                target['fixed_mb'] = fixed_mb
                target['counts']['pooled_history_hits'] += int(bool(pooled))
                models = target.setdefault('models', {})
                for label, reserve in predictions.items():
                    stats = models.setdefault(label, Counter())
                    stats['absolute_error_mb'] += abs(peak - reserve)
                    stats['under'] += int(peak > reserve)
                    stats['excess_mb'] += max(0, reserve - peak)
            if track_window:
                if pooled_key not in pooled_windows:
                    pooled_windows[pooled_key] = deque(maxlen=HISTORY_LIMIT)
                pooled_windows[pooled_key].append(peak)
        queue_ok = _valid_queue(queue_ms)
        for target_bucket, target_counts in ((bucket, counts),
                                             (worker_bucket, worker_counts)):
            target_counts[stage] += 1
            target_counts['pairs'] += 1
            for label, reserve in (('grant', grant), ('candidate', candidate)):
                error = abs(reserve - peak)
                target_counts[label + '_absolute_error_mb'] += error
                target_counts[label + '_under'] += reserve < peak
                target_counts[label + '_overreservation_mb'] += max(0, reserve - peak)
                target_counts[label + '_peak_ratio_sum'] += peak / reserve
                target_bucket['errors'][label].append(error)
            if queue_ok:
                target_bucket['queues'].append(queue_ms)
        if track_window:
            if key not in windows:
                windows[key] = deque(maxlen=HISTORY_LIMIT)
            windows[key].append(peak)
    report = {}
    for runner, bucket in totals.items():
        stats = _finalize(bucket)
        stats['by_workers'] = {
            workers: _finalize(worker_bucket)
            for workers, worker_bucket in by_workers[runner].items()
        }
        report[runner] = stats
    return report


def _print_incomplete(reason):
    print(json.dumps({'status': 'INCOMPLETE', 'reasons': [str(reason)]},
                     sort_keys=True, indent=2))


def main(argv=None, max_rows=None, max_windows=None, max_worker_buckets=None):
    max_rows = MAX_ROWS if max_rows is None else max_rows
    max_windows = MAX_WINDOWS if max_windows is None else max_windows
    max_worker_buckets = (MAX_WORKER_BUCKETS if max_worker_buckets is None
                          else max_worker_buckets)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('database', type=Path)
    parser.add_argument('--fixed-mb', type=int,
                        help='compare M0–M3 with a fixed M0 reservation in MiB')
    args = parser.parse_args(argv)
    if args.fixed_mb is not None and not 1 <= args.fixed_mb <= 2**63 - 1:
        parser.error('--fixed-mb must be a positive signed 64-bit integer')
    try:
        uri = args.database.resolve(strict=True).as_uri() + '?mode=ro'
        with closing(sqlite3.connect(uri, uri=True)) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('PRAGMA temp_store=FILE')
            report = replay(db.execute('''
                SELECT r.runner, r.fingerprint_key, r.allocated_workers, t.tree_hash,
                       r.peak_mb, r.outcome_class,
                       CASE WHEN json_valid(d.payload_json)
                            THEN json_extract(d.payload_json,'$.execution.reservation_mb') END,
                       CASE WHEN json_valid(d.payload_json)
                            THEN CASE WHEN json_type(d.payload_json,
                                                     '$.execution.queue_ms')
                                                IN ('integer', 'real')
                                      THEN json_extract(d.payload_json,
                                                        '$.execution.queue_ms') END
                       END
                FROM run_history r LEFT JOIN run_git_tree t ON t.run_id=r.id
                LEFT JOIN job_diagnostics d ON d.job_id=r.lease_id
                ORDER BY r.id LIMIT ?''', (max_rows + 1,)),
                           max_rows=max_rows, max_windows=max_windows,
                           max_worker_buckets=max_worker_buckets, fixed_mb=args.fixed_mb)
    except ReplayLimitError as error:
        _print_incomplete(error)
        return 3
    except (OSError, sqlite3.Error, MemoryError) as error:
        _print_incomplete(error)
        return 3
    print(json.dumps(report, sort_keys=True, indent=2))
    return 0 if any(entry['pairs'] for entry in report.values()) else 3


if __name__ == '__main__':
    raise SystemExit(main())

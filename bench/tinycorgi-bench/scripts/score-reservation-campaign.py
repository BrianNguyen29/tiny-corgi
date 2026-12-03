#!/usr/bin/env python3
"""Score a fixed 39-job calibration and 12-job evaluation against actual grants."""

import argparse
import json
from math import ceil
from pathlib import Path

CALIBRATION_COUNT = 39
EVALUATION_COUNT = 12


def score(lines):
    records = [json.loads(line) for line in lines]
    if len(records) < 2:
        raise ValueError('missing header or footer')
    header, *jobs, end = records
    if header.get('record') != 'header' or header.get('schema_version') != 1:
        raise ValueError('unsupported shadow header')
    if end.get('record') != 'end' or end.get('truncated') or end.get('records') != len(jobs):
        raise ValueError('incomplete shadow log')
    if len(jobs) != CALIBRATION_COUNT + EVALUATION_COUNT:
        raise ValueError(f'expected {CALIBRATION_COUNT} calibration and {EVALUATION_COUNT} evaluation jobs')
    if any(row.get('record') != 'job' for row in jobs):
        raise ValueError('unexpected record in job data')
    if len({row['lease_id'] for row in jobs}) != len(jobs):
        raise ValueError('duplicate lease observation')
    context = jobs[0]['grant']['context']
    if any(row['grant']['context'] != context for row in jobs):
        raise ValueError('fingerprint, Git tree or worker count changed')
    starts = [row['grant']['grant_ms'] for row in jobs]
    if any(first >= second for first, second in zip(starts[:-1], starts[1:], strict=True)):
        raise ValueError('grants are out of chronological order')
    calibration, evaluation = jobs[:CALIBRATION_COUNT], jobs[CALIBRATION_COUNT:]
    peaks = [row['eligible_peak_mb'] for row in calibration]
    # ceil(.95 * (39 + 1)) = 38. The maximum stays in the report for inspection.
    candidate = sorted(peaks)[37] if all(peak is not None for peak in peaks) else None
    outcomes = [
        {
            'lease_id': row['lease_id'],
            'actual_grant_mb': row['grant']['reservation_mb'],
            'kernel_peak_mb': row['kernel_peak_mb'],
            'eligible_peak_mb': row['eligible_peak_mb'],
            'outcome': row['outcome'],
            'reason': row['reason'],
        }
        for row in evaluation
    ]
    eligible = [row for row in outcomes if row['eligible_peak_mb'] is not None]
    report = {
        'status': 'INCOMPLETE',
        'profile': header['profile'],
        'context': context,
        'calibration_peaks_mb': peaks,
        'calibration_exclusions': [
            {'outcome': row['outcome'], 'kernel_peak_mb': row['kernel_peak_mb'], 'reason': row['reason']}
            for row in calibration if row['eligible_peak_mb'] is None
        ],
        'evaluation': outcomes,
        'candidate_mb': candidate,
        'rank': 38,
    }
    if candidate is None or not eligible:
        return report
    candidates = {
        'calibration_max': max(peaks),
        'rank_38_padded': max(candidate + 32, ceil(candidate * 105 / 100)),
    }

    def compare(reservations):
        delta = [reservation - row['eligible_peak_mb']
                 for reservation, row in zip(reservations, eligible, strict=True)]
        return {
            'misses': sum(value < 0 for value in delta),
            'mean_positive_excess_mb': sum(max(0, value) for value in delta) / len(delta),
        }

    report['actual'] = compare([row['actual_grant_mb'] for row in eligible])
    report['shadow'] = compare([candidate] * len(eligible))
    report['additional_shadow_candidates'] = {
        name: {'reservation_mb': bound, **compare([bound] * len(eligible))}
        for name, bound in candidates.items()
    }
    report['status'] = 'MEASURED' if len(eligible) == EVALUATION_COUNT else 'INCOMPLETE'
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('shadow_log', type=Path)
    args = parser.parse_args()
    try:
        lines = args.shadow_log.read_text(encoding='utf-8').splitlines()
        result = score(lines)
    except (OSError, KeyError, ValueError, TypeError) as error:
        result = {'status': 'INCOMPLETE', 'reason': str(error)}
    print(json.dumps(result, indent=2))
    return 0 if result['status'] == 'MEASURED' else 1


if __name__ == '__main__':
    raise SystemExit(main())

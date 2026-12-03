"""Score pre-registered micro-stagger pairs on the same VM and release schedule."""

import argparse
import json
import math
import statistics
from pathlib import Path


def arm_data(directory, round_number, variant):
    try:
        report = json.loads((directory / 'report.json').read_text())
        traces = (directory / f'scheduler_r{round_number}_interactive.jsonl').read_text().splitlines()
        steps = [json.loads(line) for line in traces]
    except (OSError, ValueError) as error:
        raise ValueError(f'{variant}: unreadable report or trace: {error}') from error
    if not steps or steps[-1].get('record') != 'end':
        raise ValueError(f'{variant}: scheduler trace is incomplete')
    if not report['reference_contract_met'] or round_number not in report['eligible_rounds']:
        raise ValueError(f'{variant}: reference arms are incomplete')
    if report['interactive_probe_variant'] != variant.replace('-', '_'):
        raise ValueError(f'{variant}: unexpected policy recorded')
    if report['release_mismatches'] or report['errors']:
        raise ValueError(f'{variant}: inconsistent release or arm errors')
    arm = next(arm for arm in report['arms'] if arm['arm'] == 'managed_interactive_probe')
    jobs = {job['lease_id']: job for job in arm['jobs']}
    first, *followers = arm['dispatch']['planned']
    trace_grants = [
        (step['now']['secs'] * 1_000_000_000 + step['now']['nanos'], grant['lease_id'])
        for step in steps
        if step.get('record') == 'step'
        for decision in step['decisions']
        if (grant := decision.get('Grant')) and grant['lease_id'] in jobs
    ]
    if len(trace_grants) != len(jobs) or jobs[trace_grants[0][1]]['label'] != first:
        raise ValueError(f'{variant}: observed first grant differs from planned leader')
    if not followers or any(timing['workload_started_ms'] is None for timing in arm['dispatch']['timings']):
        raise ValueError(f'{variant}: missing workload-start evidence')
    interactive = next(job for job in jobs.values() if job['priority'] == 'interactive')
    waits = interactive['client_trace']['queue_reasons']
    stagger_waited = any(reason.startswith('interactive probe micro-stagger') for reason in waits)
    should_wait = variant == 'micro-stagger' and report['dispatch_plan'] == 'cargo_first'
    if stagger_waited != should_wait:
        raise ValueError(f'{variant}: expected micro-stagger wait={should_wait}, observed={stagger_waited}')
    return report['release_schedule_ms'], arm, {
        'first_granted': first,
        'grant_order': [jobs[lease]['label'] for _, lease in trace_grants],
        'grant_delta_ms': (trace_grants[1][0] - trace_grants[0][0]) / 1_000_000,
        'interactive_ms': interactive['finished_ms'] - interactive['release_ms'],
        'stagger_waited': stagger_waited,
    }


def probe_window(arm, end_ms):
    return sorted(tick['total_ms'] for tick in arm['probe_ticks'] if tick['ok'] and tick['finished_ms'] <= end_ms)


def p95(values):
    return values[math.ceil(.95 * (len(values) - 1))] if values else None


def score_pair(root, round_number):
    base_schedule, base, base_evidence = arm_data(root / f'r{round_number}-control', round_number, 'control')
    treatment_schedule, treatment, treatment_evidence = arm_data(root / f'r{round_number}-micro-stagger', round_number, 'micro-stagger')
    if base_schedule != treatment_schedule:
        raise ValueError('control and treatment used different release schedules')
    common_ms = min(base['successful_makespan_ms'], treatment['successful_makespan_ms'])
    window = [probe_window(arm, common_ms) for arm in (base, treatment)]
    startup = [probe_window(arm, 5_000) for arm in (base, treatment)]
    if min(map(len, window)) < 40:
        raise ValueError('fewer than 40 probes in the common window')
    control_p95, treatment_p95 = map(p95, window)
    if control_p95 is None or control_p95 <= 0 or treatment_p95 is None:
        raise ValueError('common-window latency cannot be compared')
    return {
        'round': round_number, 'release_schedule_ms': base_schedule,
        'control': base_evidence, 'treatment': treatment_evidence, 'common_window_ms': common_ms,
        'common_ticks': list(map(len, window)), 'startup_ticks': list(map(len, startup)),
        'startup_p95_ms': list(map(p95, startup)), 'p95_ratio': treatment_p95 / control_p95,
        'makespan_ratio': treatment['successful_makespan_ms'] / base['successful_makespan_ms'],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('rounds', type=int, choices=[1, 4])
    args = parser.parse_args()
    pairs, exclusions = [], []
    for round_number in range(1, args.rounds + 1):
        try:
            pairs.append(score_pair(args.root, round_number))
        except (KeyError, ValueError, StopIteration, IndexError, ZeroDivisionError) as error:
            exclusions.append({'round': round_number, 'reason': str(error)})
    p95_ratio = statistics.median(pair['p95_ratio'] for pair in pairs) if pairs else None
    makespan_ratio = statistics.median(pair['makespan_ratio'] for pair in pairs) if pairs else None
    status = 'INCOMPLETE'
    if len(pairs) == 4 and p95_ratio is not None and makespan_ratio is not None:
        timeliness = all(pair['treatment']['interactive_ms'] <= 5_000 for pair in pairs)
        status = 'PASS' if p95_ratio <= 1.05 and makespan_ratio <= 1.05 and timeliness else 'FAIL'
    print(json.dumps({'status': status, 'p95_ratio': p95_ratio, 'makespan_ratio': makespan_ratio,
                      'pairs': pairs, 'exclusions': exclusions}, indent=2))


if __name__ == '__main__':
    main()

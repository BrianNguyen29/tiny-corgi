#!/usr/bin/env python3
"""Pure scorer for guarded local B0-B8 comparisons.

`score(rounds, arms, requested_rounds, minimum_samples=40)` validates paired
round evidence and returns a JSON-serializable report. It performs no I/O and
does not declare a winning arm.

Each round maps active arm names to a mapping with `success_count`, `job_count`,
`makespan_ms`, `verified`, `oom_kills`, `timeouts`, `residual`, and `probe`
(`samples`, `scheduled`, `missed`, `p95_ms`, `p99_ms`).

The report contains:
  status: `COMPLETE` when every guard passes, otherwise `INCOMPLETE`
  reasons: validation and gate failures (empty when `COMPLETE`)
  totals: per-arm observed counts and round counts
  comparisons: per comparison arm, paired `managed / arm` ratio summaries for
    `makespan_ms` and `probe_p95_ms`
  aa_gate: paired `preset / one_slot` gate requiring absolute median deviation
    at most 10% for p95 and 5% for makespan

Each ratio summary has `pairs`, `ratios`, `median`, and deterministic
`bootstrap_median_95` (1000 resamples with seed 82) when there are at least
five pairs.
"""

import math
import random
import statistics
from collections import Counter

CANONICAL_ARMS = (
    "direct",
    "static_j2",
    "one_slot",
    "two_slot",
    "preset",
    "managed",
    "coreslot",
    "leasehold",
    "slicewise",
)
CANDIDATE_ARM = "managed"
AA_NUMERATOR = "preset"
AA_DENOMINATOR = "one_slot"
AA_LIMITS = {"makespan_ms": 0.05, "probe_p95_ms": 0.10}
AA_REASONS = {"makespan_ms": "aa_makespan_unstable", "probe_p95_ms": "aa_p95_unstable"}
COUNT_FIELDS = ("success_count", "job_count", "oom_kills", "timeouts")
REQUIRED_FIELDS = (*COUNT_FIELDS, "makespan_ms", "verified", "residual", "probe")
PROBE_REQUIRED_FIELDS = ("samples", "scheduled", "missed", "p95_ms", "p99_ms")
MIN_ROUNDS = 5
MIN_SAMPLES = 40
MAX_MISSED_DIVISOR = 10
BOOTSTRAP_SEED = 82
BOOTSTRAP_ITERATIONS = 1000


def _is_count(value):
    return type(value) is int and value >= 0


def _is_positive_number(value):
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value > 0
    if isinstance(value, float):
        return math.isfinite(value) and value > 0
    return False


def _percentile(values, fraction):
    ordered = sorted(values)
    if not ordered:
        return None
    rank = max(1, math.ceil(fraction * len(ordered)))
    return ordered[rank - 1]


def probe_quality_problems(probe, required_samples=MIN_SAMPLES):
    """Return bounded sample and missed-tick problems for one arm probe."""
    if not isinstance(probe, dict):
        return ["invalid_probe: expected mapping"]
    required = (
        required_samples
        if type(required_samples) is int and required_samples >= 1
        else MIN_SAMPLES
    )
    problems = []
    counts = {}
    for field in ("samples", "scheduled", "missed"):
        value = probe.get(field)
        if _is_count(value):
            counts[field] = value
    samples = counts.get("samples")
    scheduled = counts.get("scheduled")
    missed = counts.get("missed")
    if samples is not None and samples < required:
        problems.append(f"insufficient_samples: {samples} < {required}")
    if scheduled == 0:
        problems.append("invalid_probe_scheduled: 0")
    if scheduled and samples is not None and samples > scheduled:
        problems.append(f"invalid_probe_samples: {samples} > scheduled {scheduled}")
    if scheduled and missed is not None and missed > scheduled:
        problems.append(f"invalid_probe_missed: {missed} > scheduled {scheduled}")
    if scheduled and samples is not None and missed is not None:
        if samples + missed != scheduled:
            problems.append(
                "inconsistent_probe_counts: "
                f"samples={samples} + missed={missed} != scheduled={scheduled}"
            )
        if missed * MAX_MISSED_DIVISOR > scheduled:
            problems.append(f"probe_missed_over_10pct: {missed}/{scheduled}")
    return problems


def _validate_arm(arm, required_samples):
    if not isinstance(arm, dict):
        return ["invalid_arm: expected mapping"]
    problems = []
    for field in REQUIRED_FIELDS:
        if field not in arm:
            problems.append(f"missing_field: {field}")

    counts = {}
    for field in COUNT_FIELDS:
        if field in arm:
            value = arm[field]
            if _is_count(value):
                counts[field] = value
            else:
                problems.append(f"invalid_{field}: {value!r}")

    success = counts.get("success_count")
    jobs = counts.get("job_count")
    if jobs == 0:
        problems.append("invalid_job_count: 0")
    if success is not None and jobs is not None and jobs > 0:
        if success > jobs:
            problems.append(f"invalid_success_count: {success} > {jobs}")
        elif success != jobs:
            problems.append(f"failed_jobs: {success}/{jobs}")
    if counts.get("oom_kills", 0) > 0:
        problems.append(f"oom_kills: {counts['oom_kills']}")
    if counts.get("timeouts", 0) > 0:
        problems.append(f"timeouts: {counts['timeouts']}")

    if "makespan_ms" in arm and not _is_positive_number(arm["makespan_ms"]):
        problems.append(f"invalid_makespan_ms: {arm['makespan_ms']!r}")

    if "verified" in arm:
        verified = arm["verified"]
        if not isinstance(verified, bool):
            problems.append(f"invalid_verified: {verified!r}")
        elif not verified:
            problems.append("unverified")

    if "residual" in arm:
        residual = arm["residual"]
        if not isinstance(residual, bool):
            problems.append(f"invalid_residual: {residual!r}")
        elif residual:
            problems.append("residual_work")

    if "probe" in arm:
        probe = arm["probe"]
        if not isinstance(probe, dict):
            problems.append("invalid_probe: expected mapping")
        else:
            for field in PROBE_REQUIRED_FIELDS:
                if field not in probe:
                    problems.append(f"missing_probe_field: {field}")
            for field in ("samples", "scheduled", "missed"):
                if field in probe and not _is_count(probe[field]):
                    problems.append(f"invalid_probe_{field}: {probe[field]!r}")
            probe_numbers = {}
            for field in ("p95_ms", "p99_ms"):
                if field in probe:
                    value = probe[field]
                    if _is_positive_number(value):
                        probe_numbers[field] = value
                    else:
                        problems.append(f"invalid_probe_{field}: {value!r}")
            p95 = probe_numbers.get("p95_ms")
            p99 = probe_numbers.get("p99_ms")
            if p95 is not None and p99 is not None and p99 < p95:
                problems.append(f"invalid_probe_p99_ms: {p99!r} < p95 {p95!r}")

            problems.extend(probe_quality_problems(probe, required_samples))
    return problems


def _metric_value(arm, metric):
    if metric == "makespan_ms":
        return arm["makespan_ms"]
    return arm["probe"]["p95_ms"]


def _ratio_summary(ratios):
    if not ratios:
        return {
            "pairs": 0,
            "ratios": [],
            "median": None,
            "bootstrap_median_95": None,
        }
    median = statistics.median(ratios)
    bootstrap = None
    if len(ratios) >= MIN_ROUNDS:
        rng = random.Random(BOOTSTRAP_SEED)
        samples = [
            statistics.median(rng.choices(ratios, k=len(ratios)))
            for _ in range(BOOTSTRAP_ITERATIONS)
        ]
        bootstrap = [_percentile(samples, 0.025), _percentile(samples, 0.975)]
    return {
        "pairs": len(ratios),
        "ratios": list(ratios),
        "median": median,
        "bootstrap_median_95": bootstrap,
    }


def _safe_ratio(top, bottom):
    try:
        value = top / bottom
    except OverflowError:
        return None
    if not isinstance(value, float) or not math.isfinite(value) or value <= 0:
        return None
    return value


def _paired_ratios(valid_rounds, numerator, denominator, metric, reasons=None):
    ratios = []
    for index, valid in enumerate(valid_rounds, start=1):
        top_arm = valid.get(numerator)
        bottom_arm = valid.get(denominator)
        if top_arm is None or bottom_arm is None:
            continue
        top = _metric_value(top_arm, metric)
        bottom = _metric_value(bottom_arm, metric)
        if bottom == 0:
            continue
        ratio = _safe_ratio(top, bottom)
        if ratio is None:
            if reasons is not None:
                reasons.append(
                    f"round {index}: {numerator}/{denominator} "
                    f"{metric} ratio_unrepresentable"
                )
            continue
        ratios.append(ratio)
    return _ratio_summary(ratios)


def short_pairs(rounds, arms, requested_rounds):
    """Describe paired W4 overhead independently of Git latency inference."""
    if (type(requested_rounds) is not int or requested_rounds < MIN_ROUNDS
            or not isinstance(rounds, list) or len(rounds) != requested_rounds
            or not isinstance(arms, (list, tuple))
            or any(name not in CANONICAL_ARMS for name in arms)
            or len(set(arms)) != len(arms)
            or not {"direct", "managed", "preset", "one_slot"}.issubset(arms)):
        return {"status": "INCOMPLETE", "reason": "missing paired rounds or controls"}
    differences = {name: [] for name in arms if name != "direct"}
    controls = []
    for index, row in enumerate(rounds, 1):
        if not isinstance(row, dict):
            return {"status": "INCOMPLETE", "reason": f"invalid round {index}"}
        for name in arms:
            arm = row.get(name)
            if (_validate_arm(arm, 1) or arm["job_count"] != 2 or arm.get("fail_open")
                    or arm["makespan_ms"] >= 2**64):
                return {"status": "INCOMPLETE", "reason": f"invalid round {index} {name}"}
        control = _safe_ratio(row["preset"]["makespan_ms"], row["one_slot"]["makespan_ms"])
        if control is None or control >= 2**64:
            return {"status": "INCOMPLETE", "reason": f"invalid A/A ratio in round {index}"}
        controls.append(control)
        for name, samples in differences.items():
            samples.append(row[name]["makespan_ms"] - row["direct"]["makespan_ms"])
    stable = abs(statistics.median(controls) - 1) <= AA_LIMITS["makespan_ms"]
    summaries = {}
    for name, samples in differences.items():
        summary = _ratio_summary(samples)
        summary["differences_ms"] = summary.pop("ratios")
        summaries[name] = summary
    return {"status": "COMPLETE" if stable else "INCOMPLETE",
            "aa_makespan": _ratio_summary(controls), "overhead_ms": summaries}


def observations(rounds, arms):
    """Describe successful runs independently of Git sample sufficiency."""
    def summarize(values):
        present = [value for value in values if value is not None]
        return {"n": len(present), "median": statistics.median(present) if present else None}

    metrics = {}
    traces = []
    for name in arms:
        runs = [row[name] for row in rounds if name in row and row[name]["verified"]
                and not row[name]["residual"] and not row[name]["timeouts"]
                and not row[name]["oom_kills"] and row[name]["success_count"] == row[name]["job_count"]]
        # Older reports divided the CPU cost of host snapshots by the shorter job interval.
        cpu = [run["parent_cpu"] for run in runs
               if _is_positive_number((run.get("parent_cpu") or {}).get("window_ms"))]
        metrics[name] = {
            "daemon_startup_ms": summarize(
                run.get("daemon_startup", {}).get("startup_ms") for run in runs),
            "interactive_latency_ms": summarize(run.get("interactive_latency_ms") for run in runs),
            "jobs_per_sec": summarize(
                run.get("aggregate", {}).get("throughput", {}).get("jobs_per_sec")
                for run in runs
            ),
            **{key: summarize(sample.get(key) for sample in cpu)
               for key in ("mean_cores", "throttled_usec", "utilization_pct",
                           "idle_budget_cores", "cpu_ms_per_job", "cpu_stall_usec",
                           "memory_stall_usec", "io_stall_usec")},
        }
        if name == CANDIDATE_ARM:
            traces = [job.get("trace") or {} for run in runs for job in run["jobs"]]

    stages = ("request", "grant", "workload_started", "workload_exited",
              "cleanup_finished", "client_finished")
    durations = {f"{start}_to_{end}_ms": [] for start, end in zip(stages, stages[1:])}
    reasons = Counter()
    details = {key: [] for key in ("config_to_ipc_ms", "ipc_to_fingerprint_ms",
                                   "prepare_to_spawn_ms", "spawn_to_attachment_ms")}
    waits = []
    cleanup = {"reclaim_ms": [], "cgroup_stats_finish_ms": [], "systemd_oom_check_ms": []}
    workload_cpu = []
    invalid = 0
    for trace in traces:
        if not isinstance(trace, dict):
            invalid += 1
            continue
        times = [trace.get(stage + "_us") for stage in stages]
        queued = trace.get("queue_reasons", [])
        if (not all(_is_count(t) and t < 2**64 for t in times) or times != sorted(times)
                or not isinstance(queued, list) or not all(isinstance(s, str) for s in queued)):
            invalid += 1
            continue
        for samples, start, end in zip(durations.values(), times, times[1:]):
            samples.append((end - start) / 1000)
        waits.append((times[1] - times[0]) / 1000)
        reclaim = trace.get("reclaim_finished_us")
        if (trace.get("reclaim_confirmed") is True and _is_count(reclaim)
                and times[3] <= reclaim <= times[4]):
            cleanup["reclaim_ms"].append((reclaim - times[3]) / 1000)
        for stage in ("cgroup_stats_finish", "systemd_oom_check"):
            duration = trace.get(stage + "_usec")
            if _is_count(duration) and duration <= times[4] - times[3]:
                cleanup[stage + "_ms"].append(duration / 1000)
        if _is_count(trace.get("cpu_usage_usec")) and trace["cpu_usage_usec"] < 2**64:
            workload_cpu.append(trace["cpu_usage_usec"] / 1000)
        for label, values in details.items():
            start, end = label.removesuffix("_ms").split("_to_")
            first, last = trace.get(start + "_us"), trace.get(end + "_us")
            if _is_count(first) and _is_count(last) and first <= last <= times[-1]:
                values.append((last - first) / 1000)
        reasons.update(set(queued))
    return {"arms": metrics, "invalid_traces": invalid, "queue_reasons": dict(reasons),
            "queue_p95_ms": _percentile(waits, .95) if waits else None,
            "scope_cpu_ms": summarize(workload_cpu),
            "cleanup": {key: summarize(values) for key, values in cleanup.items()},
            "client_stages": {key: summarize(values) for key, values in details.items()},
            "managed": {key: summarize(values) for key, values in durations.items()}}


def score(rounds, arms, requested_rounds, minimum_samples=MIN_SAMPLES):
    """Score paired guarded comparison rounds without reading external state."""
    reasons = []
    requested_output = None
    if type(requested_rounds) is not int or requested_rounds < 1:
        reasons.append(f"invalid_requested_rounds: {requested_rounds!r}")
    else:
        requested_output = requested_rounds
        if requested_rounds < MIN_ROUNDS:
            reasons.append(f"fewer_than_5_rounds_requested: {requested_rounds}")

    if type(minimum_samples) is not int or minimum_samples < 1:
        reasons.append(f"invalid_minimum_samples: {minimum_samples!r}")
        required_samples = MIN_SAMPLES
    else:
        required_samples = max(MIN_SAMPLES, minimum_samples)

    if isinstance(arms, (list, tuple)):
        seen = set()
        for name in arms:
            if not isinstance(name, str):
                reasons.append(f"invalid_arm: {name!r}")
            elif name not in CANONICAL_ARMS:
                reasons.append(f"invalid_arm: {name}")
            elif name in seen:
                reasons.append(f"duplicate_arm: {name}")
            else:
                seen.add(name)
        active = [name for name in CANONICAL_ARMS if name in seen]
    else:
        reasons.append("invalid_arms: expected list of arm names")
        seen = set()
        active = []

    if CANDIDATE_ARM not in seen:
        reasons.append("managed_arm_missing")
    comparison_arms = [name for name in active if name != CANDIDATE_ARM]
    if not comparison_arms:
        reasons.append("no_comparison_arms")
    for name in (AA_NUMERATOR, AA_DENOMINATOR):
        if name not in seen:
            reasons.append(f"missing_aa_arm: {name}")

    if isinstance(rounds, (list, tuple)):
        round_list = list(rounds)
    else:
        reasons.append("invalid_rounds: expected list")
        round_list = []
    if requested_output is not None:
        if len(round_list) < requested_output:
            reasons.append(
                f"missing_rounds: {len(round_list)} of {requested_output}"
            )
        elif len(round_list) > requested_output:
            reasons.append(
                f"extra_rounds: {len(round_list)} > {requested_output}"
            )
    if len(round_list) < MIN_ROUNDS:
        reasons.append(f"fewer_than_5_rounds: {len(round_list)}")

    totals = {
        name: {
            "rounds": 0,
            "valid_rounds": 0,
            "success_count": 0,
            "job_count": 0,
            "oom_kills": 0,
            "timeouts": 0,
        }
        for name in active
    }
    valid_rounds = []
    for index, row in enumerate(round_list, start=1):
        if not isinstance(row, dict):
            reasons.append(f"round {index}: invalid_round: expected mapping")
            valid_rounds.append({})
            continue
        valid = {}
        for name in active:
            if name not in row:
                reasons.append(f"round {index} {name}: missing_arm")
                continue
            totals[name]["rounds"] += 1
            arm = row[name]
            if isinstance(arm, dict):
                for field in COUNT_FIELDS:
                    value = arm.get(field)
                    if type(value) is int and value >= 0:
                        totals[name][field] += value
            problems = _validate_arm(arm, required_samples)
            if problems:
                for problem in problems:
                    reasons.append(f"round {index} {name}: {problem}")
            else:
                totals[name]["valid_rounds"] += 1
                valid[name] = arm
        valid_rounds.append(valid)

    comparisons = {}
    for name in comparison_arms:
        makespan = _paired_ratios(
            valid_rounds, CANDIDATE_ARM, name, "makespan_ms", reasons
        )
        p95 = _paired_ratios(
            valid_rounds, CANDIDATE_ARM, name, "probe_p95_ms", reasons
        )
        comparisons[name] = {"makespan_ms": makespan, "probe_p95_ms": p95}
        if makespan["median"] is None:
            reasons.append(f"managed_vs_{name}_makespan_ms_pairs_missing")
        if p95["median"] is None:
            reasons.append(f"managed_vs_{name}_probe_p95_ms_pairs_missing")

    aa_gate = {
        "numerator": AA_NUMERATOR,
        "denominator": AA_DENOMINATOR,
        "pass": True,
    }
    for metric in ("makespan_ms", "probe_p95_ms"):
        summary = dict(
            _paired_ratios(
                valid_rounds, AA_NUMERATOR, AA_DENOMINATOR, metric, reasons
            )
        )
        median = summary["median"]
        deviation = None if median is None else abs(median - 1.0)
        limit = AA_LIMITS[metric]
        passed = (summary["pairs"] >= MIN_ROUNDS and deviation is not None
                  and deviation <= limit + 1e-12)
        summary["abs_deviation"] = (
            None if deviation is None else round(deviation, 6)
        )
        summary["limit"] = limit
        summary["pass"] = passed
        aa_gate[metric] = summary
        if not passed:
            aa_gate["pass"] = False
            reasons.append(AA_REASONS[metric])

    return {
        "status": "COMPLETE" if not reasons else "INCOMPLETE",
        "reasons": reasons,
        "arms": active,
        "rounds": len(round_list),
        "requested_rounds": requested_output,
        "minimum_samples": required_samples,
        "totals": totals,
        "comparisons": comparisons,
        "aa_gate": aa_gate,
    }

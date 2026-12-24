#!/usr/bin/env python3
"""Bounded, fail-closed paired summary for the guarded competitive matrix.

The workflow archives one `report.json` and raw probe tick files for each
history (`cold` and `warm`).  This tool replays those archives with the
existing `competitive.py --replay` checker, then reports paired managed/arm
ratios, the A/A gate, actual queue percentiles, per-job fairness gaps and any
missing telemetry.  It never fabricates a competitor result: missing or
invalid evidence yields `INCOMPLETE` and exit status 3.
"""

import argparse
import contextlib
import json
import math
import os
import re
import stat
import tempfile
from pathlib import Path

import competitive
import competitive_score

SCHEMA_VERSION = 1
MIN_ROUNDS = 6
MAX_ROUNDS = 20
MAX_REPORT_BYTES = 16 * 1024 * 1024
MAX_TICK_BYTES = 8 * 1024 * 1024
MAX_SUMMARY_BYTES = 1024 * 1024
MAX_REASONS = 64
MAX_REASON_CHARS = 512
MAX_INLINE_REPLAY_REASONS = 16

REQUIRED_ARMS = (
    "one_slot",
    "preset",
    "direct",
    "static_j2",
    "two_slot",
    "managed",
    "coreslot",
)
PRIMARY_ARMS = {
    "B0": "direct",
    "B1": "static_j2",
    "B2": "managed",
    "reference": "coreslot",
}
COMPARISON_ARMS = ("direct", "static_j2", "coreslot")
REQUIRED_JOBS = 2
HISTORIES = ("cold", "warm")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
HEX40 = re.compile(r"^[0-9a-f]{40}$")
INTERNAL_KEYS = frozenset({
    "root", "cwd", "argv", "path", "host", "fixture_root", "binary_path",
    "ticks_file", "stdout_path", "stderr_path", "repository_path",
})
PUBLIC_TOP_FIELDS = (
    "schema_version", "status", "reasons", "minimum_rounds", "maximum_rounds",
    "expected_rounds", "arms", "primary_arms", "reference_systems",
    "pinned_binary_sha256",
)
PUBLIC_HISTORY_FIELDS = (
    "history", "status", "reasons", "rounds", "requested_rounds", "replay",
    "aa_gate", "paired", "arm_metrics", "latency_ms", "observations",
    "queue_percentiles_ms", "fairness", "paired_per_job_gaps_ms",
    "missing_telemetry", "binary_sha256", "coreslot_sha256", "scenario",
    "fixture_digest", "sampling",
)
PATH_PATTERNS = (
    re.compile(r"file://[^\s\"']+"),
    re.compile(r"[A-Za-z]:\\[^\s\"']+"),
    re.compile(r"\\\\[^\s\"']+"),
    re.compile(r"(?<![A-Za-z0-9_:/])/(?:[A-Za-z0-9_.@+-]+/)*[A-Za-z0-9_.@+-]+"),
)

# Agent-queue is listed for scope visibility only.  It needs a systemd-managed
# service and Linux cgroup delegation outside the hosted runner's unprivileged
# user guard, so this workflow does not run it and reports no result for it.
AGENT_QUEUE_CONSTRAINTS = (
    "agent-queue runs work through systemd units managed by a service, "
    "which the hosted Ubuntu runner user guard does not provision.",
    "Its Linux cgroup reservation/diagnostics path needs a service-managed "
    "delegated environment rather than the transient 2-CPU/2-GiB guard slice.",
    "It is excluded from this matrix; no agent-queue verdict or number is "
    "claimed.",
)


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value):
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    return False


def _number(value, minimum=0):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value < minimum:
        return None
    return float(value)


def _percentile(ordered, fraction):
    if not ordered:
        return None
    rank = max(1, math.ceil(fraction * len(ordered)))
    return ordered[rank - 1]


def _add_reason(reasons, text):
    if len(reasons) >= MAX_REASONS - 1:
        if not reasons or reasons[-1] != "reasons_truncated":
            reasons.append("reasons_truncated")
        return
    reasons.append(str(text)[:MAX_REASON_CHARS])


def _bounded_reasons(reasons):
    bounded = []
    seen = set()
    for reason in reasons:
        text = str(reason)[:MAX_REASON_CHARS]
        if text in seen and text != "reasons_truncated":
            continue
        seen.add(text)
        bounded.append(text)
        if len(bounded) >= MAX_REASONS:
            break
    return bounded


def _check_regular(path, limit, label):
    try:
        info = path.lstat()
    except OSError as error:
        raise ValueError(f"{label}: missing ({error.strerror or error})") from error
    if stat.S_ISLNK(info.st_mode):
        raise ValueError(f"{label}: symlink not allowed")
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"{label}: not a regular file")
    if info.st_size > limit:
        raise ValueError(f"{label}: exceeds {limit} bytes")


def _load_report(path):
    directory = Path(path)
    if directory.is_symlink():
        raise ValueError("history directory is a symlink")
    if not directory.is_dir():
        raise ValueError("history directory missing")
    report_path = directory / "report.json"
    _check_regular(report_path, MAX_REPORT_BYTES, "report.json")
    raw = report_path.read_bytes()
    if len(raw) > MAX_REPORT_BYTES:
        raise ValueError("report.json exceeds size limit")
    try:
        report = json.loads(raw)
    except ValueError as error:
        raise ValueError(f"report.json is not valid JSON: {error}") from error
    if not isinstance(report, dict):
        raise ValueError("report.json must be a JSON object")
    return report


def _summary(values, source):
    present = []
    missing = 0
    for value in values:
        if _is_number(value) and value >= 0:
            present.append(float(value))
        else:
            missing += 1
    ordered = sorted(present)
    return {
        "source": source,
        "n": len(ordered),
        "expected": len(values),
        "missing": missing,
        "p50_ms": _percentile(ordered, 0.50),
        "p95_ms": _percentile(ordered, 0.95),
        "p99_ms": _percentile(ordered, 0.99),
        "max_ms": ordered[-1] if ordered else None,
    }


def _missing_entry(history, arm, field, summary, status="MISSING", required=True,
                   reason=None):
    entry = {
        "history": history,
        "arm": arm,
        "field": field,
        "status": status,
        "required": required,
        "n": summary.get("n"),
        "expected": summary.get("expected"),
        "missing": summary.get("missing"),
    }
    if reason is not None:
        entry["reason"] = reason
    return entry


def _arm_jobs(report, arm):
    """Return per-round {0: job, 1: job} or None plus structural problems."""
    rounds = report.get("rounds") if isinstance(report.get("rounds"), list) else []
    result = []
    problems = []
    for round_number, entry in enumerate(rounds, 1):
        row = entry.get("arms") if isinstance(entry, dict) else None
        arm_record = row.get(arm) if isinstance(row, dict) else None
        jobs = arm_record.get("jobs") if isinstance(arm_record, dict) else None
        if not isinstance(jobs, list):
            result.append(None)
            problems.append(f"round {round_number} {arm}: missing_jobs")
            continue
        if len(jobs) != REQUIRED_JOBS:
            result.append(None)
            problems.append(f"round {round_number} {arm}: job_count_invalid")
            continue
        by_index = {}
        for job in jobs:
            if not isinstance(job, dict):
                continue
            index = job.get("index")
            if _is_int(index) and index in (0, 1) and index not in by_index:
                by_index[index] = job
        if set(by_index) != {0, 1}:
            result.append(None)
            problems.append(f"round {round_number} {arm}: malformed_jobs")
            continue
        result.append(by_index)
    return result, problems


def _job_value(jobs, index, field, minimum=0):
    if jobs is None:
        return None
    job = jobs.get(index)
    if not isinstance(job, dict):
        return None
    value = job.get(field)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value < minimum:
        return None
    return float(value)


def _telemetry(report, history, reasons, missing):
    arms = list(REQUIRED_ARMS)
    rounds = report.get("rounds") if isinstance(report.get("rounds"), list) else []
    expected_jobs = len(rounds) * REQUIRED_JOBS
    arm_jobs = {}
    for arm in arms:
        jobs, problems = _arm_jobs(report, arm)
        for problem in problems:
            _add_reason(reasons, problem)
        arm_jobs[arm] = jobs

    dispatch = {}
    managed_scheduler = _summary([], "job trace grant_us - request_us")
    scheduler_values = []
    fairness = {}
    missing_required = False
    arm_metrics = {}
    latency_metrics = {}

    for arm in arms:
        dispatch_values = []
        durations = {0: [], 1: []}
        finished = {0: [], 1: []}
        duration_gaps = []
        finish_gaps = []

        for jobs in arm_jobs[arm]:
            if jobs is None:
                dispatch_values.extend([None, None])
                for index in (0, 1):
                    durations[index].append(None)
                    finished[index].append(None)
                duration_gaps.append(None)
                finish_gaps.append(None)
                continue
            for index in (0, 1):
                started = _job_value(jobs, index, "started_ms")
                arrival = _job_value(jobs, index, "arrival_ms")
                if started is not None and arrival is not None and started >= arrival:
                    dispatch_values.append(started - arrival)
                else:
                    dispatch_values.append(None)
                durations[index].append(_job_value(jobs, index, "duration_ms"))
                finished[index].append(_job_value(jobs, index, "finished_ms"))
            d0, d1 = durations[0][-1], durations[1][-1]
            duration_gaps.append(
                abs(d0 - d1) if d0 is not None and d1 is not None else None
            )
            f0, f1 = finished[0][-1], finished[1][-1]
            finish_gaps.append(abs(f0 - f1) if f0 is not None and f1 is not None else None)

        dispatch_summary = _summary(
            dispatch_values, "job.started_ms - job.arrival_ms"
        )
        dispatch[arm] = dispatch_summary
        if dispatch_summary["missing"]:
            missing_required = True
            _add_reason(
                reasons,
                f"{arm} dispatch_wait_ms missing {dispatch_summary['missing']} "
                f"of {dispatch_summary['expected']} samples",
            )
            missing.append(
                _missing_entry(history, arm, "dispatch_wait_ms", dispatch_summary)
            )

        per_job = {}
        for index in (0, 1):
            duration_summary = _summary(durations[index], "job.duration_ms")
            finished_summary = _summary(finished[index], "job.finished_ms")
            per_job[str(index)] = {
                "duration_ms": duration_summary,
                "finished_ms": finished_summary,
            }
            if duration_summary["missing"]:
                missing_required = True
                _add_reason(
                    reasons,
                    f"{arm} job {index} duration_ms missing "
                    f"{duration_summary['missing']} of {duration_summary['expected']}",
                )
                missing.append(
                    _missing_entry(
                        history, arm, f"job_{index}_duration_ms", duration_summary
                    )
                )
            if finished_summary["missing"]:
                missing_required = True
                _add_reason(
                    reasons,
                    f"{arm} job {index} finished_ms missing "
                    f"{finished_summary['missing']} of {finished_summary['expected']}",
                )
                missing.append(
                    _missing_entry(
                        history, arm, f"job_{index}_finished_ms", finished_summary
                    )
                )
        gap_summary = _summary(duration_gaps, "abs(job0.duration_ms - job1.duration_ms)")
        finish_gap_summary = _summary(
            finish_gaps, "abs(job0.finished_ms - job1.finished_ms)"
        )
        if gap_summary["missing"]:
            missing_required = True
            _add_reason(
                reasons,
                f"{arm} job_duration_gap_ms missing {gap_summary['missing']} "
                f"of {gap_summary['expected']} samples",
            )
            missing.append(
                _missing_entry(history, arm, "job_duration_gap_ms", gap_summary)
            )
        if finish_gap_summary["missing"]:
            missing_required = True
            _add_reason(
                reasons,
                f"{arm} finish_gap_ms missing {finish_gap_summary['missing']} "
                f"of {finish_gap_summary['expected']} samples",
            )
            missing.append(
                _missing_entry(history, arm, "finish_gap_ms", finish_gap_summary)
            )
        fairness[arm] = {
            "per_job": per_job,
            "job_duration_gap_ms": gap_summary,
            "finish_gap_ms": finish_gap_summary,
        }

        makespans = []
        probe_fields = {
            "p95_ms": [],
            "p99_ms": [],
            "service_p95_ms": [],
            "lateness_p95_ms": [],
            "max_ms": [],
            "samples": [],
            "scheduled": [],
            "missed": [],
        }
        interactive = []
        for entry in rounds:
            row = entry.get("arms") if isinstance(entry, dict) else None
            arm_record = row.get(arm) if isinstance(row, dict) else None
            if not isinstance(arm_record, dict):
                makespans.append(None)
                interactive.append(None)
                for values in probe_fields.values():
                    values.append(None)
                continue
            makespans.append(_number(arm_record.get("makespan_ms")))
            probe = arm_record.get("probe")
            if not isinstance(probe, dict):
                probe = {}
            for field, values in probe_fields.items():
                values.append(_number(probe.get(field)))
            interactive.append(_number(arm_record.get("interactive_latency_ms")))
        probe_summaries = {
            field: _summary(values, f"arm.probe.{field}")
            for field, values in probe_fields.items()
        }
        arm_metrics[arm] = {
            "makespan_ms": _summary(makespans, "arm.makespan_ms"),
            "probe": probe_summaries,
            "interactive_latency_ms": _summary(
                interactive, "arm.interactive_latency_ms"
            ),
        }
        latency_metrics[arm] = {
            "interactive_latency_p95_ms": probe_summaries["p95_ms"],
            "probe_response_p95_ms": probe_summaries["p95_ms"],
            "probe_response_p99_ms": probe_summaries["p99_ms"],
            "probe_service_p95_ms": probe_summaries["service_p95_ms"],
            "probe_lateness_p95_ms": probe_summaries["lateness_p95_ms"],
            "probe_max_ms": probe_summaries["max_ms"],
            "interactive_latency_ms": arm_metrics[arm]["interactive_latency_ms"],
        }

        if arm == "managed":
            for jobs in arm_jobs[arm]:
                if jobs is None:
                    scheduler_values.extend([None, None])
                    continue
                for index in (0, 1):
                    job = jobs[index]
                    trace = job.get("trace")
                    request = trace.get("request_us") if isinstance(trace, dict) else None
                    grant = trace.get("grant_us") if isinstance(trace, dict) else None
                    if (
                        isinstance(request, bool)
                        or isinstance(grant, bool)
                        or not isinstance(request, int)
                        or not isinstance(grant, int)
                        or not 0 <= request <= grant < 2**64
                    ):
                        scheduler_values.append(None)
                        continue
                    wait_ms = (grant - request) / 1000.0
                    scheduler_values.append(wait_ms)
                    recorded = job.get("queue_ms")
                    if recorded is not None and (
                        not _is_number(recorded)
                        or abs(recorded - wait_ms) > 0.001
                    ):
                        _add_reason(
                            reasons,
                            f"managed round {len(scheduler_values) // 2} "
                            f"job {index}: queue_ms differs from trace",
                        )
                        scheduler_values[-1] = None
            managed_scheduler = _summary(
                scheduler_values, "job trace grant_us - request_us"
            )
            if managed_scheduler["missing"]:
                missing_required = True
                _add_reason(
                    reasons,
                    f"managed scheduler_queue_ms missing {managed_scheduler['missing']} "
                    f"of {managed_scheduler['expected']} samples",
                )
                missing.append(
                    _missing_entry(
                        history,
                        "managed",
                        "scheduler_queue_ms",
                        managed_scheduler,
                    )
                )

    coreslot_queue = {
        "status": "NOT_EXPOSED",
        "required": False,
        "n": None,
        "expected": expected_jobs,
        "missing": None,
        "p50_ms": None,
        "p95_ms": None,
        "p99_ms": None,
        "max_ms": None,
        "source": "coreslot status/tickets",
        "reason": (
            "coreslot exposes holds and tickets but no per-job enqueue/start "
            "timestamps; its process duration contains internal queue time"
        ),
    }
    missing.append(
        _missing_entry(
            history,
            "coreslot",
            "internal_queue_ms",
            {"n": None, "expected": expected_jobs, "missing": None},
            status="NOT_EXPOSED",
            required=False,
            reason=coreslot_queue["reason"],
        )
    )

    paired_per_job = {}
    for other in COMPARISON_ARMS:
        by_job = {}
        for index in (0, 1):
            differences = []
            for round_number in range(len(rounds)):
                managed = (
                    arm_jobs["managed"][round_number]
                    if round_number < len(arm_jobs["managed"]) else None
                )
                competitor = (
                    arm_jobs[other][round_number]
                    if round_number < len(arm_jobs[other]) else None
                )
                left = _job_value(managed, index, "duration_ms") if managed else None
                right = _job_value(competitor, index, "duration_ms") if competitor else None
                if left is not None and right is not None:
                    differences.append(abs(left - right))
                else:
                    differences.append(None)
            summary = _summary(
                differences,
                f"managed job {index} duration_ms - {other} job {index} duration_ms",
            )
            by_job[str(index)] = summary
            if summary["missing"]:
                missing_required = True
                _add_reason(
                    reasons,
                    f"managed_vs_{other} job {index} duration gap missing "
                    f"{summary['missing']} of {summary['expected']}",
                )
                missing.append(
                    _missing_entry(
                        history,
                        other,
                        f"paired_job_{index}_duration_gap_ms",
                        summary,
                    )
                )
        paired_per_job[other] = by_job

    rows = [entry.get("arms") for entry in rounds if isinstance(entry, dict)]
    try:
        observations = competitive_score.observations(rows, arms)
    except (KeyError, TypeError, ValueError):
        observations = None
    return {
        "queue_percentiles_ms": {
            "managed_scheduler_request_to_grant": managed_scheduler,
            "dispatch_wait_by_arm": dispatch,
            "coreslot_internal_queue": coreslot_queue,
        },
        "fairness": fairness,
        "paired_per_job_gaps_ms": paired_per_job,
        "arm_metrics": arm_metrics,
        "latency_ms": latency_metrics,
        "observations": observations,
    }, missing_required


def _validate_history(report, history, expected_rounds, expected_binary,
                      expected_coreslot, expected_commit, reasons):
    if not isinstance(report, dict):
        _add_reason(reasons, "report is not an object")
        return False
    valid = True
    if report.get("history") != history:
        _add_reason(reasons, f"history label {report.get('history')!r} != {history!r}")
        valid = False
    arms = report.get("arms")
    if not isinstance(arms, list) or arms != list(REQUIRED_ARMS):
        _add_reason(reasons, "arms must be exactly the six baselines plus coreslot")
        valid = False
    count = report.get("requested_rounds")
    if (
        isinstance(count, bool)
        or not isinstance(count, int)
        or not 1 <= count <= MAX_ROUNDS
    ):
        _add_reason(reasons, f"invalid requested_rounds: {count!r}")
        valid = False
    else:
        if count < MIN_ROUNDS:
            _add_reason(reasons, f"fewer_than_{MIN_ROUNDS}_rounds: {count}")
            valid = False
        if expected_rounds is not None and count != expected_rounds:
            _add_reason(
                reasons,
                f"requested_rounds {count} != expected {expected_rounds}",
            )
            valid = False
    rounds = report.get("rounds")
    if not isinstance(rounds, list) or not _is_int(count) or len(rounds) != count:
        _add_reason(reasons, "rounds count does not match requested_rounds")
        valid = False
    scenario = report.get("scenario")
    if not isinstance(scenario, str) or not scenario:
        _add_reason(reasons, "missing scenario")
        valid = False
    status = report.get("status")
    if status not in ("COMPLETE", "INCOMPLETE"):
        _add_reason(reasons, f"invalid report status: {status!r}")
        valid = False
    interval = report.get("interval_ms")
    if isinstance(interval, bool) or not isinstance(interval, int) or not 25 <= interval <= 1000:
        _add_reason(reasons, f"invalid interval_ms: {interval!r}")
        valid = False
    if not isinstance(report.get("fixture"), dict):
        _add_reason(reasons, "missing fixture metadata")
        valid = False

    for field, expected in (
        ("binary_sha256", expected_binary),
        ("coreslot_sha256", expected_coreslot),
    ):
        value = report.get(field)
        if not isinstance(value, str) or not HEX64.fullmatch(value):
            _add_reason(reasons, f"invalid {field}")
            valid = False
        elif expected is None:
            _add_reason(reasons, f"expected {field} not supplied")
            valid = False
        elif not isinstance(expected, str) or not HEX64.fullmatch(expected):
            _add_reason(reasons, f"invalid expected {field}")
            valid = False
        elif value != expected:
            _add_reason(reasons, f"{field} does not match pinned binary")
            valid = False

    if expected_commit is None:
        _add_reason(reasons, "expected coreslot commit not supplied")
        valid = False
    elif not isinstance(expected_commit, str) or not HEX40.fullmatch(expected_commit):
        _add_reason(reasons, "invalid expected coreslot commit")
        valid = False
    return valid


def _summarize_history(history, directory, expected_rounds, expected_binary,
                       expected_coreslot, expected_commit):
    reasons = []
    missing = []
    summary = {
        "history": history,
        "status": "INCOMPLETE",
        "reasons": reasons,
        "rounds": None,
        "requested_rounds": None,
        "replay": {"status": "INCOMPLETE", "raw_checks_ok": False, "reasons": []},
        "aa_gate": None,
        "paired": None,
        "queue_percentiles_ms": None,
        "fairness": None,
        "paired_per_job_gaps_ms": None,
        "arm_metrics": None,
        "latency_ms": None,
        "observations": None,
        "sampling": None,
        "missing_telemetry": missing,
        "binary_sha256": None,
        "coreslot_sha256": None,
        "scenario": None,
        "fixture_digest": None,
    }
    try:
        report = _load_report(directory)
    except (OSError, ValueError) as error:
        _add_reason(reasons, str(error))
        summary["reasons"] = _bounded_reasons(reasons)
        return summary, None

    raw_rounds = report.get("rounds")
    summary.update(
        rounds=len(raw_rounds) if isinstance(raw_rounds, list) else None,
        requested_rounds=report.get("requested_rounds"),
        binary_sha256=report.get("binary_sha256"),
        coreslot_sha256=report.get("coreslot_sha256"),
        scenario=report.get("scenario"),
    )
    fixture = report.get("fixture")
    if isinstance(fixture, dict):
        summary["fixture_digest"] = fixture.get("digest")
    summary["sampling"] = {
        "interval_ms": report.get("interval_ms"),
        "iterations": fixture.get("iterations") if isinstance(fixture, dict) else None,
        "work_ms": fixture.get("work_ms") if isinstance(fixture, dict) else None,
        "minimum_samples": competitive_score.MIN_SAMPLES,
        "max_missed_fraction": 1 / competitive_score.MAX_MISSED_DIVISOR,
    }

    validation_ok = _validate_history(
        report, history, expected_rounds, expected_binary, expected_coreslot,
        expected_commit, reasons,
    )

    replay = None
    try:
        replay = competitive.replay(Path(directory))
    except Exception as error:  # replay's contract is bounded INCOMPLETE
        _add_reason(reasons, f"replay raised {type(error).__name__}: {error}")
    replay_ok = (
        isinstance(replay, dict)
        and isinstance(replay.get("raw_checks"), dict)
        and replay["raw_checks"].get("ok") is True
    )
    if isinstance(replay, dict):
        replay_status = replay.get("status")
        replay_summary = {
            "status": (
                replay_status
                if replay_status in ("COMPLETE", "INCOMPLETE")
                else "INCOMPLETE"
            ),
            "raw_checks_ok": replay_ok,
            "reasons": _bounded_reasons(replay.get("reasons") or [])[
                :MAX_INLINE_REPLAY_REASONS
            ],
        }
        summary["replay"] = replay_summary
        if not replay_ok:
            for reason in replay.get("reasons") or []:
                _add_reason(reasons, f"replay: {reason}")
        elif replay.get("status") != "COMPLETE":
            for reason in replay.get("reasons") or []:
                _add_reason(reasons, f"score: {reason}")
    else:
        _add_reason(reasons, "replay returned no result")

    score_ok = False
    recomputed = None
    if replay_ok:
        stored_score = report.get("score")
        if not isinstance(stored_score, dict):
            _add_reason(reasons, "missing recorded score")
        else:
            try:
                rows = [entry.get("arms") for entry in report.get("rounds", [])]
                recomputed = competitive_score.score(
                    rows, report.get("arms"), report.get("requested_rounds")
                )
            except Exception as error:
                _add_reason(
                    reasons,
                    f"score recomputation failed: {type(error).__name__}: {error}",
                )
            else:
                if recomputed != stored_score:
                    _add_reason(reasons, "recorded score differs from recomputation")
                else:
                    score_ok = True

    if score_ok and recomputed is not None:
        summary["paired"] = recomputed.get("comparisons")
        summary["aa_gate"] = recomputed.get("aa_gate")
        aa_gate = recomputed.get("aa_gate")
        if not isinstance(aa_gate, dict) or aa_gate.get("pass") is not True:
            _add_reason(reasons, "aa_gate_failed")
        try:
            telemetry, missing_required = _telemetry(
                report, history, reasons, missing
            )
        except (KeyError, TypeError, ValueError, OSError) as error:
            _add_reason(
                reasons,
                f"telemetry summary failed: {type(error).__name__}: {error}",
            )
            missing_required = True
        else:
            summary.update(telemetry)
            if missing_required:
                _add_reason(reasons, "required_telemetry_missing")
    elif not validation_ok and not reasons:
        _add_reason(reasons, "invalid report")

    if validation_ok and replay_ok and score_ok and not reasons:
        summary["status"] = "COMPLETE"
    summary["reasons"] = _bounded_reasons(reasons)
    return summary, report if replay_ok else None


def summarize(cold_dir, warm_dir, *, expected_rounds=None,
              expected_binary_sha256=None, expected_coreslot_sha256=None,
              expected_coreslot_commit=None,
              coreslot_repository="core-slot/coreslot"):
    overall_reasons = []
    histories = {}
    reports = {}
    for history, directory in zip(HISTORIES, (cold_dir, warm_dir), strict=True):
        if history == "cold":
            result, report = _summarize_history(
                history, directory, expected_rounds, expected_binary_sha256,
                expected_coreslot_sha256, expected_coreslot_commit,
            )
        else:
            result, report = _summarize_history(
                history, directory, expected_rounds, expected_binary_sha256,
                expected_coreslot_sha256, expected_coreslot_commit,
            )
        histories[history] = result
        if report is not None:
            reports[history] = report

    if expected_rounds is None or not _is_int(expected_rounds):
        _add_reason(overall_reasons, "expected_rounds not supplied")
    elif not MIN_ROUNDS <= expected_rounds <= MAX_ROUNDS:
        _add_reason(
            overall_reasons,
            f"expected_rounds {expected_rounds} outside {MIN_ROUNDS}..{MAX_ROUNDS}",
        )
    if expected_binary_sha256 is None or not (
        isinstance(expected_binary_sha256, str)
        and HEX64.fullmatch(expected_binary_sha256)
    ):
        _add_reason(overall_reasons, "invalid expected binary SHA-256")
    if expected_coreslot_sha256 is None or not (
        isinstance(expected_coreslot_sha256, str)
        and HEX64.fullmatch(expected_coreslot_sha256)
    ):
        _add_reason(overall_reasons, "invalid expected coreslot SHA-256")
    if expected_coreslot_commit is None or not (
        isinstance(expected_coreslot_commit, str)
        and HEX40.fullmatch(expected_coreslot_commit)
    ):
        _add_reason(overall_reasons, "invalid expected coreslot commit")
    if not isinstance(coreslot_repository, str) or not coreslot_repository:
        _add_reason(overall_reasons, "invalid coreslot repository")

    for history in HISTORIES:
        result = histories[history]
        if result["status"] != "COMPLETE":
            for reason in result["reasons"]:
                _add_reason(overall_reasons, f"{history}: {reason}")

    if len(reports) == len(HISTORIES):
        cold, warm = reports["cold"], reports["warm"]
        for field in ("scenario", "requested_rounds", "binary_sha256", "coreslot_sha256"):
            if cold.get(field) != warm.get(field):
                _add_reason(overall_reasons, f"history_mismatch:{field}")
        cold_digest = (
            cold.get("fixture", {}).get("digest")
            if isinstance(cold.get("fixture"), dict) else None
        )
        warm_digest = (
            warm.get("fixture", {}).get("digest")
            if isinstance(warm.get("fixture"), dict) else None
        )
        if (
            (cold_digest is not None or warm_digest is not None)
            and cold_digest != warm_digest
        ):
            _add_reason(overall_reasons, "history_mismatch:fixture_digest")
    elif len(reports) != len(HISTORIES):
        _add_reason(overall_reasons, "missing_replay_valid_history")

    status = (
        "COMPLETE"
        if not overall_reasons
        and all(histories[history]["status"] == "COMPLETE" for history in HISTORIES)
        else "INCOMPLETE"
    )
    summary = {
        "schema_version": SCHEMA_VERSION,
        "status": status,
        "reasons": _bounded_reasons(overall_reasons),
        "minimum_rounds": MIN_ROUNDS,
        "maximum_rounds": MAX_ROUNDS,
        "expected_rounds": expected_rounds,
        "arms": list(REQUIRED_ARMS),
        "primary_arms": dict(PRIMARY_ARMS),
        "reference_systems": {
            "coreslot": {
                "repository": coreslot_repository,
                "commit": expected_coreslot_commit,
                "binary_sha256": expected_coreslot_sha256,
                "included": True,
            },
            "agent-queue": {
                "included": False,
                "status": "NOT_INCLUDED",
                "support_constraints": list(AGENT_QUEUE_CONSTRAINTS),
                "result": None,
            },
        },
        "pinned_binary_sha256": expected_binary_sha256,
        "histories": histories,
        "missing_telemetry": [
            entry for history in HISTORIES
            for entry in histories[history].get("missing_telemetry", [])
        ],
    }
    return summary


def write_summary(path, summary):
    path = Path(path)
    if path.is_symlink():
        raise ValueError("summary output must not be a symlink")
    parent = path.parent
    if not parent.is_dir() or parent.is_symlink():
        raise ValueError("summary output directory missing or unsafe")
    try:
        payload = (
            json.dumps(summary, sort_keys=True, allow_nan=False, separators=(",", ":"))
            + "\n"
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise ValueError(f"summary is not JSON serializable: {error}") from error
    if len(payload) > MAX_SUMMARY_BYTES:
        payload = (
            json.dumps(
                {
                    "schema_version": SCHEMA_VERSION,
                    "status": "INCOMPLETE",
                    "reasons": ["summary_size_limit"],
                },
                sort_keys=True,
                allow_nan=False,
                separators=(",", ":"),
            )
            + "\n"
        ).encode("utf-8")
    descriptor, temporary = tempfile.mkstemp(
        prefix=".competitive-matrix-summary-", dir=str(parent)
    )
    try:
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
        os.replace(temporary, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise


def _redact_paths(text):
    redacted = text
    for pattern in PATH_PATTERNS:
        redacted = pattern.sub("<redacted-path>", redacted)
    return redacted


def _public_value(value):
    if isinstance(value, dict):
        return {
            key: _public_value(item)
            for key, item in value.items()
            if key not in INTERNAL_KEYS
        }
    if isinstance(value, list):
        return [_public_value(item) for item in value]
    if isinstance(value, str):
        return _redact_paths(value)
    return value


def public_summary(summary):
    """Return an allowlisted, path-redacted view of a matrix summary."""
    if not isinstance(summary, dict):
        raise ValueError("summary must be a JSON object")
    public = {
        key: _public_value(summary[key])
        for key in PUBLIC_TOP_FIELDS
        if key in summary
    }
    public["anonymized"] = True
    histories = {}
    raw_histories = summary.get("histories")
    if isinstance(raw_histories, dict):
        for history in HISTORIES:
            raw = raw_histories.get(history)
            if not isinstance(raw, dict):
                continue
            entry = {
                key: _public_value(raw[key])
                for key in PUBLIC_HISTORY_FIELDS
                if key in raw
            }
            histories[history] = entry
    public["histories"] = histories
    if "missing_telemetry" in summary:
        public["missing_telemetry"] = _public_value(summary["missing_telemetry"])
    return public


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    summarize_parser = subparsers.add_parser(
        "summarize", help="summarize cold and warm archived matrix runs"
    )
    summarize_parser.add_argument("--cold", type=Path, required=True)
    summarize_parser.add_argument("--warm", type=Path, required=True)
    summarize_parser.add_argument("--out", type=Path, required=True)
    summarize_parser.add_argument(
        "--public-out",
        type=Path,
        help="optional allowlisted, path-redacted summary output",
    )
    summarize_parser.add_argument("--expected-rounds", type=int, required=True)
    summarize_parser.add_argument("--binary-sha256", required=True)
    summarize_parser.add_argument("--coreslot-sha256", required=True)
    summarize_parser.add_argument("--coreslot-commit", required=True)
    summarize_parser.add_argument(
        "--coreslot-repository", default="core-slot/coreslot"
    )
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.command != "summarize":
        raise SystemExit(2)
    summary = summarize(
        args.cold,
        args.warm,
        expected_rounds=args.expected_rounds,
        expected_binary_sha256=args.binary_sha256,
        expected_coreslot_sha256=args.coreslot_sha256,
        expected_coreslot_commit=args.coreslot_commit,
        coreslot_repository=args.coreslot_repository,
    )
    try:
        write_summary(args.out, summary)
        if args.public_out is not None:
            write_summary(args.public_out, public_summary(summary))
    except (OSError, ValueError) as error:
        print(f"INCOMPLETE {[str(error)[:MAX_REASON_CHARS]]}")
        return 3 if summary.get("status") != "COMPLETE" else 1
    print(summary["status"], summary["reasons"][:3])
    return 0 if summary["status"] == "COMPLETE" else 3


if __name__ == "__main__":
    raise SystemExit(main())

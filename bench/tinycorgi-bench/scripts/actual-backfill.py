#!/usr/bin/env python3
"""Experimental actual-backfill harness and fail-closed scorer.

This module prepares isolated control/treatment pilot arms and scores bounded
actual traces. It does not change the production scheduler or admission policy.
Treatment is deliberately opt-in and requires an explicit experimental flag.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import platform
import subprocess
import time
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCHEMA = "tinycorgi.actual-backfill.v1"
CONTROL = "control"
TREATMENT = "treatment"
MODES = (CONTROL, TREATMENT)
LOCK = "host:contention"
EXPERIMENTAL_FLAG = "experimental_actual_backfill"
EXPERIMENTAL_ARG = "--experimental-actual-backfill"
ROLES = ("A", "B", "C")
TERMINAL = {"completed", "failed", "timed_out", "cancelled"}


@dataclass(frozen=True)
class Limits:
    max_bytes: int = 4 * 1024 * 1024
    max_line_bytes: int = 256 * 1024
    max_records: int = 4096
    max_steps: int = 512
    max_jobs: int = 16
    max_reasons: int = 64


class IncompleteError(ValueError):
    pass


def _json_no_duplicates(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise IncompleteError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _cli_payload(value: Any) -> Any:
    """Return command data from the standard envelope or a legacy top-level payload."""
    if (
        isinstance(value, dict)
        and isinstance(value.get("data"), dict)
        and isinstance(value.get("schema_version"), int)
        and not isinstance(value.get("schema_version"), bool)
        and isinstance(value.get("status"), str)
        and isinstance(value.get("reasons"), list)
        and isinstance(value.get("warnings"), list)
    ):
        return value["data"]
    return value


def _bounded_reason(value: Any, limit: int = 512) -> str:
    raw = str(value)
    return raw if len(raw) <= limit else raw[: max(0, limit - 3)] + "..."


def _read_json(path: Path, limits: Limits) -> dict[str, Any]:
    try:
        with path.open("rb") as stream:
            data = stream.read(limits.max_bytes + 1)
    except OSError as exc:
        raise IncompleteError(f"cannot read {path}: {exc}") from exc
    if len(data) > limits.max_bytes:
        raise IncompleteError(f"{path} exceeds byte limit")
    try:
        value = json.loads(data.decode("utf-8"), object_pairs_hook=_json_no_duplicates)
    except (UnicodeError, json.JSONDecodeError, RecursionError, IncompleteError) as exc:
        raise IncompleteError(f"invalid JSON in {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise IncompleteError(f"{path} must contain an object")
    return value


def _read_trace(
    path: Path, limits: Limits
) -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, Any]]:
    try:
        with path.open("rb") as stream:
            header = None
            steps = []
            end = None
            total = 0
            for line_number, raw in enumerate(
                iter(lambda: stream.readline(limits.max_line_bytes + 1), b""), 1
            ):
                if line_number > limits.max_records:
                    raise IncompleteError("too many records")
                total += len(raw)
                if total > limits.max_bytes:
                    raise IncompleteError("trace exceeds byte limit")
                if len(raw) > limits.max_line_bytes:
                    raise IncompleteError(
                        f"trace line {line_number} exceeds line limit"
                    )
                if not raw.strip():
                    continue
                try:
                    record = json.loads(
                        raw.decode("utf-8"), object_pairs_hook=_json_no_duplicates
                    )
                except (
                    UnicodeError,
                    json.JSONDecodeError,
                    RecursionError,
                    IncompleteError,
                ) as exc:
                    raise IncompleteError(
                        f"invalid trace JSON at line {line_number}: {exc}"
                    ) from exc
                if not isinstance(record, dict):
                    raise IncompleteError(f"trace line {line_number} is not an object")
                kind = record.get("record")
                if kind == "header":
                    if header is not None or steps or end is not None:
                        raise IncompleteError("duplicate or out-of-order header")
                    header = record
                elif kind == "step":
                    if header is None or end is not None:
                        raise IncompleteError("step outside trace body")
                    if len(steps) >= limits.max_steps:
                        raise IncompleteError("too many trace steps")
                    if type(record.get("step")) is not int or record["step"] != len(
                        steps
                    ):
                        raise IncompleteError("trace step index is not contiguous")
                    steps.append(record)
                elif kind == "end":
                    if header is None or end is not None:
                        raise IncompleteError("duplicate or out-of-order end")
                    end = record
                else:
                    raise IncompleteError(f"unknown trace record {kind!r}")

    except OSError as exc:
        raise IncompleteError(f"cannot read trace {path}: {exc}") from exc
    if header is None or end is None:
        raise IncompleteError("trace is missing header or end")
    if end.get("truncated") is not False:
        raise IncompleteError("trace is truncated")
    if type(end.get("steps")) is not int or end["steps"] != len(steps):
        raise IncompleteError("end step count does not match trace")
    return header, steps, end


def arm_spec(mode: str, *, allow_experimental: bool = False) -> dict[str, Any]:
    if mode not in MODES:
        raise ValueError(f"unknown arm mode {mode!r}")
    if mode == TREATMENT and not allow_experimental:
        raise ValueError("treatment requires explicit experimental opt-in")
    return {
        "mode": mode,
        "experimental": mode == TREATMENT,
        "default_off": True,
        "feature_flag": EXPERIMENTAL_FLAG if mode == TREATMENT else None,
        "feature_argv": [EXPERIMENTAL_ARG] if mode == TREATMENT else [],
        "admission_policy": "experimental-actual-backfill"
        if mode == TREATMENT
        else "current",
    }


def arm_config(mode: str, *, allow_experimental: bool = False) -> str:
    arm_spec(mode, allow_experimental=allow_experimental)
    config = '[host]\nmemory_reserve_mb=1024\nunknown_job_mb=128\n[policy]\non_daemon_unavailable="fail"\n'
    if mode == TREATMENT:
        config += '[policy.interactive_probe]\nrunner="generic"\ngeneric_program="/bin/true"\nmax_reservation_mb=256\n'
    return config


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def prepare_pilot(
    out: Path, control_binary: Path, treatment_binary: Path
) -> dict[str, Any]:
    if not control_binary.is_file() or not treatment_binary.is_file():
        raise ValueError("both control and treatment binaries must exist")
    out = out.resolve()
    out.mkdir(parents=True, exist_ok=True, mode=0o700)
    if any(out.iterdir()):
        raise ValueError("pilot directory must be empty")
    arms = {}
    for mode, binary in ((CONTROL, control_binary), (TREATMENT, treatment_binary)):
        arm = out / mode
        arm.mkdir(mode=0o700)
        config = arm / "config.toml"
        config.write_text(arm_config(mode, allow_experimental=True), encoding="utf-8")
        arms[mode] = {
            **arm_spec(mode, allow_experimental=True),
            "binary": str(binary.resolve()),
            "binary_sha256": _sha256(binary),
            "config": str(config),
            "config_sha256": _sha256(config),
            "trace": str(arm / "actual-trace.jsonl"),
        }
    manifest = {
        "status": "PREPARED",
        "schema": SCHEMA,
        "backfill_canary": "no-go",
        "production_admission_changed": False,
        "host": {
            "kind": "synthetic",
            "system": platform.system(),
            "release": platform.release(),
            "machine": platform.machine(),
        },
        "arms": arms,
    }
    (out / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return manifest


def _require(condition: bool, reason: str, failures: list[str]) -> None:
    if not condition:
        failures.append(reason)


def unsigned(value, name):
    if type(value) is not int or not 0 <= value < 2**64:
        raise IncompleteError(f"invalid {name}")
    return value


def snapshot_hash(step):
    payload = {key: value for key, value in step.items() if key != "state_hash"}
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def _validate_job(job, role, failures):
    if not isinstance(job, dict) or job["role"] != role:
        raise IncompleteError(f"invalid job {role}")
    for key in (
        "request_id",
        "request_us",
        "decision_us",
        "actual_grant_us",
        "process_start_us",
        "finish_us",
        "queue_position",
        "orphan_processes",
        "leaked_locks",
    ):
        unsigned(job[key], key)
    if not isinstance(job["lease_id"], str) or not re.fullmatch(
        r"tc_[a-zA-Z0-9_]{1,128}", job["lease_id"]
    ):
        raise IncompleteError("invalid lease ID")
    if (
        type(job["exit_code"]) is not int
        or type(job["reclaim_confirmed"]) is not bool
        or job["outcome"] not in TERMINAL
    ):
        raise IncompleteError("invalid terminal evidence")
    if role == "C":
        if job["lock_acquired_us"] is not None or job["lock_released_us"] is not None:
            failures.append("C must be lock-free")
    else:
        acquired = unsigned(job["lock_acquired_us"], "lock_acquired_us")
        released = unsigned(job["lock_released_us"], "lock_released_us")
        _require(
            acquired == job["actual_grant_us"] and released >= job["finish_us"],
            f"{role} lock lifecycle",
            failures,
        )
    _require(
        job["request_us"]
        <= job["decision_us"]
        <= job["actual_grant_us"]
        <= job["process_start_us"]
        <= job["finish_us"],
        f"{role} timestamps",
        failures,
    )
    _require(
        job["exit_code"] == 0 and job["outcome"] == "completed",
        f"{role} failed workload",
        failures,
    )
    _require(
        job["reclaim_confirmed"]
        and not job["orphan_processes"]
        and not job["leaked_locks"],
        f"{role} cleanup failed",
        failures,
    )


def _score_arm(path, mode, spec, limits):
    expected = arm_spec(mode, allow_experimental=True)
    if any(spec[k] != v or type(spec[k]) is not type(v) for k, v in expected.items()):
        raise IncompleteError("arm policy mismatch")
    config = arm_config(mode, allow_experimental=True).encode()
    if (
        spec["config_sha256"] != hashlib.sha256(config).hexdigest()
        or (path / "config.toml").stat().st_size != len(config)
        or (path / "config.toml").read_bytes() != config
    ):
        raise IncompleteError("config mismatch")
    header, steps, end = _read_trace(path / "actual-trace.jsonl", limits)
    if header["schema"] != SCHEMA or header["mode"] != mode or header["lock"] != LOCK:
        raise IncompleteError("trace identity mismatch")
    for key in ("binary_sha256", "config_sha256"):
        if not re.fullmatch("[0-9a-f]{64}", spec[key]) or header[key] != spec[key]:
            raise IncompleteError(f"invalid {key}")
    jobs = header["job_records"]
    if (
        not isinstance(jobs, dict)
        or set(jobs) != set(ROLES)
        or header["jobs"] != list(ROLES)
        or len(jobs) > limits.max_jobs
        or len(steps) != 1
    ):
        raise IncompleteError("expected A/B/C and one decision snapshot")
    failures = []
    for role in ROLES:
        _validate_job(jobs[role], role, failures)
    for key in ("request_id", "lease_id"):
        if len({job[key] for job in jobs.values()}) != 3:
            raise IncompleteError(f"duplicate {key}")
    a, b, c = (jobs[r] for r in ROLES)
    step = steps[0]
    if step["state_hash"] != snapshot_hash(step):
        raise IncompleteError("snapshot hash mismatch")
    now = unsigned(step["at_us"], "at_us")
    if not isinstance(step["wait_reason"], str) or not step["wait_reason"].strip():
        raise IncompleteError("missing blocked-head wait reason")
    for role, job in jobs.items():
        if unsigned(step["request_ids"][role], "request_id") != job["request_id"]:
            raise IncompleteError("request identity mismatch")
    _require(
        a["process_start_us"]
        <= b["request_us"]
        <= c["request_us"]
        <= now
        < a["finish_us"],
        "A not running at decision",
        failures,
    )
    _require(
        step["a_lifecycle"] == "Running"
        and step["a_held_locks"] == [LOCK]
        and step["a_lease_id"] == a["lease_id"],
        "A lock owner",
        failures,
    )
    _require(
        step["b_waiting"] is True
        and step["b_lock_wait"] == LOCK
        and LOCK in step["wait_reason"]
        and now < a["lock_released_us"] <= b["lock_acquired_us"],
        "B lock wait",
        failures,
    )
    _require(
        unsigned(step["b_queue_position"], "B position") == b["queue_position"] == 1
        and unsigned(step["c_queue_position"], "C position") == c["queue_position"] == 2
        and step["c_candidate"] is True,
        "invalid queue",
        failures,
    )
    decision = "Grant" if mode == TREATMENT else "Wait"
    _require(
        step["policy"] == expected["admission_policy"]
        and step["decision"] == step["actual_outcome"] == decision
        and c["decision_us"] == now,
        "decision mismatch",
        failures,
    )
    if step["shadow_outcome"] not in ("Grant", "Wait", None):
        raise IncompleteError("invalid shadow outcome")
    if mode == TREATMENT:
        _require(
            c["actual_grant_us"] == now and c["process_start_us"] < a["finish_us"],
            "C did not start during lock wait",
            failures,
        )
    else:
        _require(
            now < c["actual_grant_us"] and b["actual_grant_us"] <= c["actual_grant_us"],
            "control granted C early",
            failures,
        )
    order = header["grant_order"]
    _require(
        order == (["A", "C", "B"] if mode == TREATMENT else ["A", "B", "C"]),
        "wrong grant order",
        failures,
    )
    _require(end["cleanup"] == "clean", "unclean footer", failures)
    raw = adapt_arm(path, mode, limits)
    if not failures and raw != (header, step, end):
        raise IncompleteError("derived trace disagrees with raw evidence")
    return {
        "mode": mode,
        "reasons": failures,
        "grant_order": order,
        "actual_grant_c": step["actual_outcome"] == "Grant",
        "queue_us": {
            r: j["actual_grant_us"] - j["request_us"] for r, j in jobs.items()
        },
        "makespan_us": unsigned(header["makespan_us"], "makespan_us"),
        "jobs": jobs,
    }


def incomplete(error):
    return {
        "status": "INCOMPLETE",
        "backfill_canary": "no-go",
        "reasons": [_bounded_reason(error)],
    }


def _validate_native_host(host: dict[str, Any]) -> None:
    """Validate native provenance before any native result is considered scoreable."""
    sha_fields = ("source_ref", "source_tree")
    for field in sha_fields:
        value = host.get(field)
        if type(value) is not str or not re.fullmatch(r"[0-9a-f]{40}", value):
            raise IncompleteError(f"invalid native host {field}")
    for field in ("rustc", "image", "cpu_max", "cpuset", "memory_max", "swap_max"):
        value = host.get(field)
        if type(value) is not str or not value.strip() or len(value) > 4096:
            raise IncompleteError(f"invalid native host {field}")
    affinity = host.get("affinity")
    if (
        type(affinity) is not list
        or not affinity
        or len(affinity) > 4096
        or any(type(cpu) is not int or cpu < 0 for cpu in affinity)
        or len(set(affinity)) != len(affinity)
    ):
        raise IncompleteError("invalid native host affinity")
    meminfo = host.get("meminfo")
    if (
        type(meminfo) is not list
        or not meminfo
        or len(meminfo) > 64
        or any(
            type(line) is not str
            or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_()]*:\s+\S.*", line)
            for line in meminfo
        )
    ):
        raise IncompleteError("invalid native host meminfo")


def score_evidence(root: Path, limits: Limits = Limits()):
    try:
        manifest = _read_json(root / "manifest.json", limits)
        if (
            manifest["schema"] != SCHEMA
            or manifest["backfill_canary"] != "no-go"
            or manifest["production_admission_changed"] is not False
            or set(manifest["arms"]) != set(MODES)
        ):
            raise IncompleteError("invalid pilot manifest")
        host = manifest["host"]
        if host.get("kind") not in ("synthetic", "native"):
            raise IncompleteError("invalid host provenance kind")
        if host["kind"] == "native":
            required = (
                "source_ref",
                "source_tree",
                "rustc",
                "image",
                "affinity",
                "cpu_max",
                "cpuset",
                "memory_max",
                "swap_max",
                "meminfo",
            )
            if any(key not in host for key in required):
                raise IncompleteError("native host provenance is incomplete")
            _validate_native_host(host)
        reports = [
            _score_arm(root / mode, mode, manifest["arms"][mode], limits)
            for mode in MODES
        ]
        reasons = [f"{r['mode']}: {reason}" for r in reports for reason in r["reasons"]]
        return {
            "status": "FAIL" if reasons else "COMPLETE",
            "reasons": reasons[: limits.max_reasons],
            "reports": reports,
            "backfill_canary": "no-go",
            "production_admission_changed": False,
        }
    except (
        AttributeError,
        IndexError,
        KeyError,
        OSError,
        TypeError,
        ValueError,
        RecursionError,
        OverflowError,
    ) as error:
        return incomplete(error)


def raw_records(path, limits):
    total = 0
    with path.open("rb") as stream:
        for index in range(limits.max_records + 1):
            data = stream.readline(limits.max_line_bytes + 1)
            if not data:
                return
            total += len(data)
            if (
                index >= limits.max_records
                or total > limits.max_bytes
                or len(data) > limits.max_line_bytes
            ):
                raise IncompleteError("raw trace limit")
            row = json.loads(data.decode(), object_pairs_hook=_json_no_duplicates)
            if not isinstance(row, dict):
                raise IncompleteError("invalid event")
            yield row


def decision_snapshot(path, jobs, mode, limits):
    # Observation.mode is an arm label only. Only delivered lease events and
    # the pre-decision queue establish an actual grant.
    a, b, c = (jobs[r] for r in ROLES)
    found = None
    count = 0
    stream = raw_records(path / "shadow.jsonl", limits)
    header = next(stream, None)
    if not header or header["record"] != "header" or header["schema_version"] != 1:
        raise IncompleteError("missing shadow header")
    for row in stream:
        if row["record"] == "end":
            if count != row["steps"] or next(stream, None) is not None:
                raise IncompleteError("bad shadow footer")
            break
        if row["record"] != "step" or row["step"] != count or count >= limits.max_steps:
            raise IncompleteError("bad shadow sequence")
        count += 1
        state = row["state"]
        now = (
            unsigned(row["now"]["secs"], "secs") * 1000000
            + unsigned(row["now"]["nanos"], "nanos") // 1000
        )
        if not c["request_us"] <= now <= c["actual_grant_us"]:
            continue
        if mode == TREATMENT and now != c["actual_grant_us"] and found is not None:
            continue
        if set(state["session_queues"]) != {"lock-study"} or set(state["running"]) != {
            a["lease_id"]
        }:
            continue
        queue = state["session_queues"]["lock-study"]
        holder = state["running"].get(a["lease_id"])
        if not holder or [item["request_id"] for item in queue] != [
            b["request_id"],
            c["request_id"],
        ]:
            continue
        if (
            holder["fingerprint"]["runner"] != "cargo"
            or holder["fingerprint"]["subcommand"] != "test"
            or state["held_locks"].get(LOCK) != a["lease_id"]
        ):
            continue
        if (
            queue[0]["locks"] != [LOCK]
            or queue[1]["locks"]
            or queue[1]["priority"] != "interactive"
            or queue[1]["fingerprint"]["runner"] != "generic"
        ):
            continue
        waits = {
            item["UpdateWait"]["request_id"]: item["UpdateWait"]
            for item in row["decisions"]
            if "UpdateWait" in item
        }
        if b["request_id"] not in waits or c["request_id"] not in waits:
            continue
        head = waits[b["request_id"]]
        decision = "Grant" if c["actual_grant_us"] == now else "Wait"
        found = dict(
            record="step",
            step=0,
            at_us=now,
            a_lifecycle=holder["lifecycle"],
            a_held_locks=holder["locks"],
            a_lease_id=a["lease_id"],
            request_ids={r: j["request_id"] for r, j in jobs.items()},
            b_waiting=True,
            b_queue_position=head["position"],
            b_lock_wait=queue[0]["locks"][0],
            wait_reason=head["reason"],
            c_candidate=True,
            c_queue_position=waits[c["request_id"]]["position"],
            policy=arm_spec(mode, allow_experimental=True)["admission_policy"],
            decision=decision,
            actual_outcome=decision,
            shadow_outcome=None,
        )
    else:
        raise IncompleteError("missing shadow end")
    if not found:
        raise IncompleteError("missing simultaneous A/B/C decision snapshot")
    found["state_hash"] = snapshot_hash(found)
    return found


def adapt_arm(path, mode, limits):
    stream = raw_records(path / "actual-events.jsonl", limits)
    if next(stream, None) != {
        "record": "header",
        "mode": mode,
        "source": "daemon",
        "schema": "tinycorgi.actual-backfill-events.v1",
    }:
        raise IncompleteError("invalid daemon header")
    events = {role: {} for role in ROLES}
    order = []
    previous_time = 0
    for event in stream:
        kind = event["record"]
        if kind == "end":
            if event["truncated"] is not False or next(stream, None) is not None:
                raise IncompleteError("bad daemon footer")
            cleanup = event["cleanup"]
            break
        at = unsigned(event["at_us"], "event time")
        if at < previous_time:
            raise IncompleteError("reversed event timestamp")
        previous_time = at
        if kind == "observation":
            continue
        role = event["role"]
        lifecycle = ("enqueue", "actual_grant", "process_start", "finish")
        if len(events[role]) >= len(lifecycle) or kind != lifecycle[len(events[role])]:
            raise IncompleteError("unexpected lifecycle event")
        events[role][kind] = event
        if kind == "actual_grant":
            order.append(role)
    else:
        raise IncompleteError("missing daemon footer")
    receipt = _read_json(path / "result.json", limits)
    jobs = {}
    for role, rows in events.items():
        enqueue, grant, start, finish = (
            rows[k] for k in ("enqueue", "actual_grant", "process_start", "finish")
        )
        if (
            Path(enqueue["worktree"]).parts[-2:] != (mode, role)
            or enqueue["request_id"] != grant["request_id"]
        ):
            raise IncompleteError("role or request mismatch")
        client = _read_json(path / f"{role}.json", limits)
        if (
            not grant["lease_id"]
            == start["lease_id"]
            == finish["lease_id"]
            == client["lease_id"]
        ):
            raise IncompleteError("lease mismatch")
        if (
            not finish["exit_code"]
            == client["exit_code"]
            == receipt["exit_codes"][role]
        ):
            raise IncompleteError("client/daemon exit mismatch")
        if unsigned(client["workload_started_us"], "start") > unsigned(
            client["workload_exited_us"], "exit"
        ):
            raise IncompleteError("missing client execution")
        jobs[role] = dict(
            role=role,
            request_id=grant["request_id"],
            lease_id=grant["lease_id"],
            request_us=enqueue["at_us"],
            decision_us=grant["at_us"],
            actual_grant_us=grant["at_us"],
            process_start_us=start["at_us"],
            finish_us=finish["at_us"],
            exit_code=finish["exit_code"],
            lock_acquired_us=grant["at_us"] if role != "C" else None,
            lock_released_us=finish["at_us"] if role != "C" else None,
            outcome="failed"
            if finish["exit_code"] or unsigned(client["oom_kills"], "oom_kills")
            else "completed",
            reclaim_confirmed=client["reclaim_confirmed"],
            orphan_processes=receipt["orphan_processes"],
            leaked_locks=receipt["leaked_locks"],
        )
    step = decision_snapshot(path, jobs, mode, limits)
    jobs["C"]["decision_us"] = step["at_us"]
    jobs["A"]["queue_position"] = 0
    jobs["B"]["queue_position"] = step["b_queue_position"]
    jobs["C"]["queue_position"] = step["c_queue_position"]
    header = dict(
        record="header",
        schema=SCHEMA,
        mode=mode,
        lock=LOCK,
        jobs=list(ROLES),
        job_records=jobs,
        binary_sha256=receipt["binary_sha256"],
        config_sha256=receipt["config_sha256"],
        grant_order=order,
        makespan_us=receipt["makespan_us"],
    )
    return header, step, dict(record="end", steps=1, cleanup=cleanup, truncated=False)


def wait_until(check, timeout):
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() >= deadline:
            raise IncompleteError("fixture milestone timed out")
        time.sleep(0.02)


def _cpuset_text(group, affinity):
    try:
        return (group / "cpuset.cpus.effective").read_text().strip()
    except FileNotFoundError:
        return ",".join(str(cpu) for cpu in sorted(affinity))


def native_slice():
    if (
        platform.system() != "Linux"
        or "microsoft" in platform.release().lower()
        or os.environ.get("WSL_DISTRO_NAME")
    ):
        raise IncompleteError("requires native Linux outside WSL")
    name = os.environ.get("TINYCORGI_SLICE", "")
    if not re.fullmatch(r"tinycorgi_[a-zA-Z0-9_]+\.slice", name):
        raise IncompleteError("requires a dedicated reference slice")
    group = Path(os.environ["SHARED_SLICE"]).resolve(strict=True)
    if group.name != name or not group.is_relative_to(Path("/sys/fs/cgroup")):
        raise IncompleteError("slice path mismatch")
    if (group / "memory.max").read_text().strip() != "10066329600" or (
        group / "memory.swap.max"
    ).read_text().strip() != "2147483648":
        raise IncompleteError("expected 9600 MiB RAM and 2048 MiB swap limits")
    for parent in (group, *group.parents):
        if parent == Path("/sys/fs/cgroup"):
            break
        quota, period = (parent / "cpu.max").read_text().split()
        if quota != "max" and int(quota) < 4 * int(period):
            raise IncompleteError("CPU quota below four")
    affinity = os.sched_getaffinity(0)
    cpus = set()
    for part in _cpuset_text(group, affinity).split(","):
        bounds = part.split("-")
        cpus.update(range(int(bounds[0]), int(bounds[-1]) + 1))
    if len(cpus.intersection(affinity)) < 4:
        raise IncompleteError("slice cpuset below four")
    return group


def populated(group):
    return int(
        dict(
            line.split() for line in (group / "cgroup.events").read_text().splitlines()
        )["populated"]
    )


def stop(child):
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=10)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait(timeout=5)


def run_arm(path, mode, spec, group):
    binary = Path(spec["binary"])
    if populated(group) or _sha256(binary) != spec["binary_sha256"]:
        raise IncompleteError("slice busy or binary changed")
    for role in ROLES:
        (path / role).mkdir()
    crate = path / "A"
    (crate / "src").mkdir()
    (crate / "Cargo.toml").write_text(
        '[package]\nname="lock-study"\nversion="0.1.0"\nedition="2021"\n[workspace]\n'
    )
    (crate / "src/lib.rs").write_text("""
#[test]
fn hold() {
    std::fs::write("../started", "running").unwrap();
    for _ in 0..12000 {
        if std::path::Path::new("../release").exists() { return; }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("release timeout");
}
""")
    env = {k: v for k, v in os.environ.items() if not k.startswith("TINYCORGI_")}
    env.update(
        TINYCORGI_SESSION="lock-study", TINYCORGI_SLICE=group.name, CARGO_BUILD_JOBS="1"
    )
    options = ["--socket", path / "sock", "--config", path / "config.toml"]
    clients = {}

    def launch(role, flags, argv):
        args = [
            binary,
            "run",
            *options,
            "--no-autostart",
            "--max-workers",
            "1",
            *flags,
            "--",
            *argv,
        ]
        with (path / f"{role}.log").open("x") as log:
            clients[role] = subprocess.Popen(
                args,
                cwd=path / role,
                env=dict(env, TINYCORGI_BENCH_JOB_TRACE=str(path / f"{role}.json")),
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    with (path / "daemon.log").open("x") as log:
        daemon = subprocess.Popen(
            [
                binary,
                "daemon",
                *options,
                "--db",
                path / "db",
                "--shadow-trace",
                path / "shadow.jsonl",
                "--actual-backfill-mode",
                mode,
                "--actual-backfill-trace",
                path / "actual-events.jsonl",
                *spec["feature_argv"],
            ],
            env=env,
            cwd=path,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    try:
        wait_until(lambda: (path / "sock").is_socket() or daemon.poll() is not None, 10)
        if daemon.poll() is not None:
            raise IncompleteError("daemon failed, inspect daemon.log")
        start = time.monotonic_ns()
        launch("A", ["--lock", LOCK], ["cargo", "test", "--offline", "--quiet"])
        wait_until(lambda: (path / "started").exists(), 60)
        if not populated(group):
            raise IncompleteError("A is outside the dedicated slice")
        launch("B", ["--lock", LOCK], ["/bin/sleep", "0.2"])

        def waiting():
            with (path / "B.log").open() as log:
                return f"lock '{LOCK}' held" in log.read(4096)

        wait_until(waiting, 15)
        launch("C", ["--priority", "interactive"], ["/bin/true"])
        time.sleep(5)
        if any(clients[r].poll() is not None for r in ("A", "B")):
            raise IncompleteError("fixture broke before release")
        (path / "release").touch()
        codes = {role: proc.wait(timeout=20) for role, proc in clients.items()}
        elapsed = (time.monotonic_ns() - start) // 1000
        status = _cli_payload(
            json.loads(
                subprocess.check_output(
                    [binary, "status", "--socket", path / "sock", "--json"],
                    env=env,
                    cwd=path,
                    timeout=5,
                )
            )
        )
        if status["running"] or status["queued"]:
            raise IncompleteError("jobs remain")
    finally:
        (path / "release").touch()
        for child in clients.values():
            stop(child)
        stop(daemon)
    if daemon.returncode != 0 or _sha256(binary) != spec["binary_sha256"]:
        raise IncompleteError("daemon failed or binary changed")
    result = dict(
        binary_sha256=_sha256(binary),
        config_sha256=_sha256(path / "config.toml"),
        exit_codes=codes,
        makespan_us=elapsed,
        orphan_processes=populated(group),
        leaked_locks=len(status["locks"]),
    )
    (path / "result.json").write_text(json.dumps(result))
    rows = adapt_arm(path, mode, Limits())
    (path / "actual-trace.jsonl").write_text(
        "".join(json.dumps(r, sort_keys=True) + "\n" for r in rows)
    )
    if result["orphan_processes"] or result["leaked_locks"]:
        raise IncompleteError("residual work or lock")


def interrupt(signum, frame):
    raise InterruptedError(f"pilot interrupted by signal {signum}")


def record_host(root, manifest, group, source):
    def output(*command):
        return subprocess.check_output(
            command, text=True, timeout=10, cwd=source
        ).strip()

    ref = output("git", "rev-parse", "HEAD")
    tree = output("git", "rev-parse", "HEAD^{tree}")
    if output("git", "status", "--porcelain", "--untracked-files=no"):
        raise IncompleteError("instrumented checkout has tracked changes")
    host = manifest["host"]
    host["kind"] = "native"
    affinity = sorted(os.sched_getaffinity(0))
    host.update(
        source_ref=ref,
        source_tree=tree,
        rustc=output("rustc", "-Vv"),
        image=os.environ.get("ImageVersion", platform.platform()),
        affinity=affinity,
        cpu_max=(group / "cpu.max").read_text().strip(),
        cpuset=_cpuset_text(group, affinity),
        memory_max=(group / "memory.max").read_text().strip(),
        swap_max=(group / "memory.swap.max").read_text().strip(),
        meminfo=[
            line
            for line in Path("/proc/meminfo").read_text().splitlines()
            if line.startswith(("MemTotal:", "SwapTotal:"))
        ],
    )
    for spec in manifest["arms"].values():
        binary = Path(spec["binary"])
        spec["version"] = output(binary, "--version")
        if "--actual-backfill-trace" not in output(binary, "daemon", "--help"):
            raise IncompleteError("both binaries require actual trace instrumentation")
        doctor = json.loads(output(binary, "doctor", "--smoke", "--json"))
        if (
            doctor["capability_level"] != "L3 Contain"
            or doctor["status"] != "passed"
            or doctor["lease_verified"] is not True
            or doctor["cleanup_verified"] is not True
        ):
            raise IncompleteError("L3 smoke failed")
    (root / "manifest.json").write_text(
        json.dumps(manifest, sort_keys=True, indent=2) + "\n"
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("prepare-pilot", "run-pilot"):
        pilot = sub.add_parser(name)
        pilot.add_argument("--out", type=Path, required=True)
        pilot.add_argument("--control-binary", type=Path, required=True)
        pilot.add_argument("--treatment-binary", type=Path, required=True)
        if name == "run-pilot":
            pilot.add_argument("--source", type=Path, required=True)
            pilot.add_argument(
                "--experimental-actual-backfill", action="store_true", required=True
            )
    score = sub.add_parser("score")
    score.add_argument("evidence", type=Path)
    score.add_argument("--json-out", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "score":
            result = score_evidence(args.evidence)
            if args.json_out:
                args.json_out.write_text(json.dumps(result, sort_keys=True) + "\n")
        else:
            live = args.command == "run-pilot"
            if live:
                group = native_slice()
            root = args.out.resolve()
            result = prepare_pilot(root, args.control_binary, args.treatment_binary)
            if live:
                signal.signal(signal.SIGTERM, interrupt)
                record_host(root, result, group, args.source.resolve(strict=True))
                for mode in MODES:
                    run_arm(root / mode, mode, result["arms"][mode], group)
                result = score_evidence(root)
                if result != score_evidence(root):
                    raise IncompleteError("non-deterministic replay")
    except (
        AttributeError,
        IndexError,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        RecursionError,
        OverflowError,
        subprocess.SubprocessError,
    ) as error:
        result = incomplete(error)
    print(json.dumps(result, indent=2, sort_keys=True))
    return {"COMPLETE": 0, "PREPARED": 0, "INCOMPLETE": 3, "FAIL": 1}[result["status"]]


if __name__ == "__main__":
    raise SystemExit(main())

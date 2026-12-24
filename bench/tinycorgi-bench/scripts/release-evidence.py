#!/usr/bin/env python3
"""Create and verify public-safe release evidence from real receipts.

The commands intentionally keep private paths and host details out of the
published JSON.  A complete release evidence file is written only after the
candidate binary, benchmark manifest, staged H09 output, compatibility run,
and all three native lifecycle receipts have been checked together.

Commands
========

``manifest``
    Write a public benchmark manifest containing identity computed from the
    supplied binary.  It records the H09 stage plan and preserves the current
    admission No-Go state.

``native-matrix``
    Read native ``native.json`` receipts recursively from a directory and
    write a path-free lifecycle matrix.  The command requires exactly one
    successful receipt for Linux, Windows, and macOS.

``verify``
    Verify the manifest, every H09 stage, the final compatibility run, and
    native receipts.  It writes the public-safe RC evidence only when all
    checks pass.  Missing or inconsistent inputs return exit code 3.
"""

import argparse
import hashlib
import json
import math
import os
import re
import runpy
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parent
RC = runpy.run_path(str(ROOT / "verify-release-candidate.py"))
SOAK = runpy.run_path(str(ROOT / "soak-stats.py"))

MANIFEST_SCHEMA = "tinycorgi.release-benchmark-manifest"
MATRIX_SCHEMA = "tinycorgi.native-lifecycle-matrix"
EVIDENCE_SCHEMA = "tinycorgi.rc-evidence"
SCHEMA_VERSION = 1
STAGES = (60, 300, 900, 1800, 3600, 7200, 28800)
PLATFORMS = ("linux", "windows", "macos")
REQUIRED_CHECKS = (
    "cancel",
    "reclaim_after_client_loss",
    "lock_release",
    "preset_profiles",
    "working_directory",
    "upgrade_compat",
)
PROGRESS_SCHEMA = "tinycorgi.soak-stages"
PROGRESS_SCHEMA_VERSION = 1
COMPAT_SECONDS = 20
HEX40 = re.compile(r"[0-9a-f]{40}")
HEX64 = re.compile(r"[0-9a-f]{64}")
MAX_JSON_BYTES = 1024 * 1024
MAX_START_BYTES = 64 * 1024
MAX_REASON_CHARS = 1024
MAX_REASONS = 200


def reason_list():
    return []


def note(reasons, message):
    text = str(message)
    if len(text) > MAX_REASON_CHARS:
        text = text[: MAX_REASON_CHARS - 3] + "..."
    if text in reasons or len(reasons) >= MAX_REASONS:
        return
    reasons.append(text)


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while True:
            chunk = stream.read(1024 * 1024)
            if not chunk:
                return digest.hexdigest()
            digest.update(chunk)


def is_sha256(value):
    return isinstance(value, str) and HEX64.fullmatch(value) is not None


def is_git_id(value):
    return isinstance(value, str) and HEX40.fullmatch(value) is not None


def is_version(value):
    return isinstance(value, str) and 0 < len(value) <= 64 and all(
        character.isprintable() for character in value
    )


def is_integer(value):
    return isinstance(value, int) and not isinstance(value, bool)


def load_json(path, label, reasons, max_bytes=MAX_JSON_BYTES):
    try:
        data = path.read_bytes()
    except OSError as error:
        note(reasons, f"{label}: unreadable: {error}")
        return None
    if len(data) > max_bytes:
        note(reasons, f"{label}: exceeds {max_bytes} bytes")
        return None
    try:
        value = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as error:
        note(reasons, f"{label}: invalid JSON: {error}")
        return None
    if not isinstance(value, dict):
        note(reasons, f"{label}: expected an object")
        return None
    return value


def write_new_json(path, value):
    if path.exists() or path.is_symlink():
        raise ValueError(f"refusing to overwrite existing output: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(value, stream, indent=2, sort_keys=True, ensure_ascii=True)
        stream.write("\n")


def identity_from_binary(binary, version, ref, tree, platform, reasons):
    if not binary.is_file() or binary.is_symlink():
        note(reasons, "binary: expected a regular file")
        binary_sha = None
    else:
        try:
            binary_sha = sha256_file(binary)
        except OSError as error:
            note(reasons, f"binary: unreadable: {error}")
            binary_sha = None
    if not is_version(version):
        note(reasons, "version: must be a nonempty printable string up to 64 characters")
    if not is_git_id(ref):
        note(reasons, "ref: must be 40 lowercase hexadecimal characters")
    if not is_git_id(tree):
        note(reasons, "tree: must be 40 lowercase hexadecimal characters")
    if platform not in PLATFORMS:
        note(reasons, f"platform: must be one of {', '.join(PLATFORMS)}")
    return binary_sha


def make_manifest(args):
    reasons = reason_list()
    binary = args.binary.expanduser().resolve()
    binary_sha = identity_from_binary(binary, args.version, args.ref, args.tree,
                                     args.platform, reasons)
    if reasons:
        return {"status": "INCOMPLETE", "reasons": reasons}, 3
    manifest = {
        "schema": MANIFEST_SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "campaign": "release-readiness",
        "binary": {
            "version": args.version,
            "ref": args.ref,
            "tree": args.tree,
            "platform": args.platform,
            "sha256": binary_sha,
        },
        "h09": {"stages_seconds": list(STAGES), "native_linux_required": True},
        "admission": {"backfill_canary": "No-Go", "production_admission_changed": False},
    }
    try:
        write_new_json(args.out, manifest)
    except (OSError, ValueError) as error:
        return {"status": "INCOMPLETE", "reasons": [str(error)]}, 3
    return {"status": "COMPLETE", "manifest_sha256": sha256_file(args.out)}, 0


def check_native_receipt(path, expected, reasons):
    receipt = load_json(path, f"native receipt {path.name}", reasons)
    if receipt is None:
        return None
    if receipt.get("schema") != "tinycorgi.native-verification":
        note(reasons, f"native receipt {path.name}: unsupported schema")
    if receipt.get("native") is not True:
        note(reasons, f"native receipt {path.name}: native must be true")
    platform = receipt.get("platform")
    if platform not in PLATFORMS:
        note(reasons, f"native receipt {path.name}: unsupported platform")
        platform = None
    for field in ("version", "ref", "tree", "binary_sha256", "previous_sha256"):
        value = receipt.get(field)
        valid = is_version(value) if field == "version" else (
            is_git_id(value) if field in ("ref", "tree") else is_sha256(value)
        )
        if not valid:
            note(reasons, f"native receipt {path.name}: invalid {field}")
        elif field in expected and value != expected[field]:
            note(reasons, f"native receipt {path.name}: {field} does not match source identity")
    checks = receipt.get("checks")
    if not isinstance(checks, dict):
        note(reasons, f"native receipt {path.name}: checks must be an object")
        checks = {}
    for field in REQUIRED_CHECKS:
        if checks.get(field) is not True:
            note(reasons, f"native receipt {path.name}: checks.{field} must be true")
    cleanup = receipt.get("cleanup")
    if (not isinstance(cleanup, dict) or cleanup.get("daemons_stopped") is not True
            or cleanup.get("temp_removed") is not True
            or cleanup.get("residual_work") is not False):
        note(reasons, f"native receipt {path.name}: cleanup is incomplete")
    if platform is None or not is_sha256(receipt.get("binary_sha256")):
        return None
    try:
        receipt_sha = sha256_file(path)
    except OSError as error:
        note(reasons, f"native receipt {path.name}: unreadable: {error}")
        return None
    return {
        "platform": platform,
        "version": receipt.get("version"),
        "ref": receipt.get("ref"),
        "tree": receipt.get("tree"),
        "binary_sha256": receipt.get("binary_sha256"),
        "previous_sha256": receipt.get("previous_sha256"),
        "checks": {field: True for field in REQUIRED_CHECKS},
        "cleanup": {"daemons_stopped": True, "temp_removed": True, "residual_work": False},
        "receipt_sha256": receipt_sha,
    }


def receipt_paths(directory):
    try:
        paths = sorted(path for path in directory.rglob("native.json") if path.is_file())
    except OSError as error:
        raise ValueError(f"native receipts directory is unreadable: {error}") from error
    return paths


def validate_receipts(directory, expected, reasons):
    if not directory.is_dir():
        note(reasons, "native receipts: directory is missing")
        return {}
    paths = receipt_paths(directory)
    if len(paths) > 16:
        note(reasons, "native receipts: too many receipt files")
    seen = {}
    for path in paths[:16]:
        record = check_native_receipt(path, expected, reasons)
        if record is None:
            continue
        platform = record["platform"]
        if platform in seen:
            note(reasons, f"native receipts: duplicate receipt for {platform}")
        else:
            seen[platform] = record
    for platform in PLATFORMS:
        if platform not in seen:
            note(reasons, f"native receipts: missing {platform}")
    digests = [record["binary_sha256"] for record in seen.values()]
    if len(digests) != len(set(digests)):
        note(reasons, "native receipts: platform binary SHA-256 values must be distinct")
    return seen


def validate_manifest(path, binary_sha, reasons):
    manifest = load_json(path, "benchmark manifest", reasons)
    if manifest is None:
        return None
    if manifest.get("schema") != MANIFEST_SCHEMA:
        note(reasons, f"benchmark manifest: schema must be {MANIFEST_SCHEMA}")
    if manifest.get("schema_version") != SCHEMA_VERSION:
        note(reasons, "benchmark manifest: unsupported schema_version")
    binary = manifest.get("binary")
    if not isinstance(binary, dict):
        note(reasons, "benchmark manifest: binary must be an object")
        return None
    for field, validator in (("version", is_version), ("ref", is_git_id),
                             ("tree", is_git_id), ("sha256", is_sha256)):
        if not validator(binary.get(field)):
            note(reasons, f"benchmark manifest: invalid binary.{field}")
    if binary.get("sha256") != binary_sha:
        note(reasons, "benchmark manifest: binary.sha256 does not match --binary")
    if binary.get("platform") not in PLATFORMS:
        note(reasons, "benchmark manifest: invalid binary.platform")
    h09 = manifest.get("h09")
    if not isinstance(h09, dict) or h09.get("stages_seconds") != list(STAGES):
        note(reasons, "benchmark manifest: h09.stages_seconds must contain the canonical H09 stages")
    if not isinstance(h09, dict) or h09.get("native_linux_required") is not True:
        note(reasons, "benchmark manifest: native_linux_required must be true")
    admission = manifest.get("admission")
    if (not isinstance(admission, dict) or admission.get("backfill_canary") != "No-Go"
            or admission.get("production_admission_changed") is not False):
        note(reasons, "benchmark manifest: admission must preserve No-Go and unchanged production admission")
    return manifest


def validate_progress_entry(entry, seconds, directory, previous_required, label, reasons):
    if not isinstance(entry, dict):
        note(reasons, f"{label}: expected an object")
        return
    if SOAK["nonnegative_int"](entry.get("seconds")) != seconds:
        note(reasons, f"{label}: seconds must be {seconds}")
    if entry.get("directory") != directory:
        note(reasons, f"{label}: directory must be {directory}")
    cycles = SOAK["nonnegative_int"](entry.get("cycles"))
    if cycles is None or cycles <= 0:
        note(reasons, f"{label}: cycles must be a positive integer")
    if SOAK["nonnegative_number"](entry.get("p95_ms")) is None:
        note(reasons, f"{label}: p95_ms must be a nonnegative number")
    if entry.get("guarded") is not True:
        note(reasons, f"{label}: guarded must be true")
    monitored = SOAK["nonnegative_int"](entry.get("monitored_pids"))
    if monitored is None or monitored <= 0:
        note(reasons, f"{label}: monitored_pids must be a positive integer")
    for field in ("rss_peak_kib", "fds_peak", "elapsed_s"):
        if SOAK["nonnegative_number"](entry.get(field)) is None:
            note(reasons, f"{label}: {field} must be a nonnegative number")
    checked = entry.get("previous_binary_checked")
    if not isinstance(checked, bool):
        note(reasons, f"{label}: previous_binary_checked must be a boolean")
    elif checked != previous_required:
        expected = "true" if previous_required else "false"
        note(reasons, f"{label}: previous_binary_checked must be {expected}")
    pressure = SOAK["nonnegative_int"](entry.get("pressure_checks"))
    if pressure is None or pressure < 1:
        note(reasons, f"{label}: pressure_checks must be a positive integer")
    if previous_required:
        if not is_sha256(entry.get("previous_sha256")):
            note(reasons, f"{label}: previous_sha256 must be 64 lowercase hex characters")
        if not isinstance(entry.get("previous"), str) or not entry["previous"]:
            note(reasons, f"{label}: previous must be a nonempty path string")


def monitor_metrics(report, label, reasons):
    by_pid = report.get("by_pid")
    if not isinstance(by_pid, dict) or not by_pid:
        note(reasons, f"{label}: monitor per-PID RSS/FD data is missing")
        return None
    total_cycles = 0
    rss_peak = 0
    fds_peak = 0
    for pid, entry in by_pid.items():
        if (not isinstance(pid, str) or not pid.isdigit()
                or not pid.strip("0")):
            note(reasons, f"{label}: monitor contains an invalid PID key")
            return None
        if not isinstance(entry, dict):
            note(reasons, f"{label}: monitor PID {pid} entry is not an object")
            return None
        cycles = SOAK["nonnegative_int"](entry.get("cycles"))
        if cycles is None or cycles == 0:
            note(reasons, f"{label}: monitor PID {pid} cycles must be positive")
            return None
        total_cycles += cycles
        for field in ("rss_kib", "fds"):
            metric = entry.get(field)
            if not isinstance(metric, dict):
                note(reasons, f"{label}: monitor PID {pid} {field} is missing")
                return None
            values = {}
            for key in ("first", "last", "max"):
                value = SOAK["nonnegative_number"](metric.get(key))
                if value is None:
                    note(reasons, f"{label}: monitor PID {pid} {field}.{key} is invalid")
                    return None
                values[key] = value
            if values["max"] < values["first"] or values["max"] < values["last"]:
                note(reasons, f"{label}: monitor PID {pid} {field}.max is inconsistent")
                return None
            if field == "rss_kib":
                rss_peak = max(rss_peak, values["max"])
            else:
                fds_peak = max(fds_peak, values["max"])
    report_cycles = SOAK["nonnegative_int"](report.get("cycles"))
    if report_cycles is not None and total_cycles != report_cycles:
        note(reasons,
             f"{label}: monitor per-PID rows {total_cycles} do not cover all {report_cycles} cycles")
        return None
    return {
        "monitored_pids": len(by_pid),
        "rss_peak_kib": rss_peak,
        "fds_peak": fds_peak,
    }


def validate_stage_run(directory, label, binary_sha, expected_seconds,
                       previous_required, reasons):
    if directory.is_symlink() or not directory.is_dir():
        note(reasons, f"{label}: evidence directory is missing")
        return None
    try:
        report = SOAK["analyze"](directory)
    except (OSError, ValueError, TypeError, RecursionError) as error:
        note(reasons, f"{label}: cannot analyze cycles: {error}")
        return None
    for reason in report.get("reasons", []):
        note(reasons, f"{label}: {reason}")
    if report.get("status") != "COMPLETE" and not report.get("reasons"):
        note(reasons, f"{label}: soak-stats reported INCOMPLETE")
    cycles = SOAK["nonnegative_int"](report.get("cycles"))
    if cycles is None or cycles == 0:
        note(reasons, f"{label}: no completed cycles recorded")
    if report.get("duplicate_leases"):
        note(reasons, f"{label}: duplicate leases recorded")
    if SOAK["nonnegative_int"](report.get("missing_cycle_count")) != 0:
        note(reasons, f"{label}: missing cycles recorded")
    if report.get("missing_cycles"):
        note(reasons, f"{label}: missing cycle IDs recorded")
    status_ms = report.get("status_ms")
    computed_p95 = None
    if not isinstance(status_ms, dict):
        note(reasons, f"{label}: soak-stats status_ms is missing")
    else:
        computed_p95 = SOAK["nonnegative_number"](status_ms.get("p95"))
        if computed_p95 is None:
            note(reasons, f"{label}: soak-stats p95 is missing")
    monitor = monitor_metrics(report, label, reasons)

    cycle_reasons = []
    rows = SOAK["load_cycles"](directory / "cycles.jsonl", cycle_reasons)
    for reason in cycle_reasons:
        note(reasons, f"{label}: {reason}")

    start = load_json(directory / "start.json", f"{label} start.json",
                      reasons, MAX_START_BYTES)
    summary = load_json(directory / "summary.json", f"{label} summary.json",
                        reasons, SOAK["MAX_SUMMARY_BYTES"])

    start_sha = start_requested = start_guarded = None
    if isinstance(start, dict):
        start_sha = start.get("binary_sha256")
        if not is_sha256(start_sha):
            note(reasons, f"{label} start.json: binary_sha256 must be 64 lowercase hex characters")
            start_sha = None
        elif binary_sha is not None and start_sha != binary_sha:
            note(reasons, f"{label} start.json: binary_sha256 does not match --binary")
        start_requested = SOAK["nonnegative_int"](start.get("requested_seconds"))
        if start_requested is None:
            note(reasons, f"{label} start.json: requested_seconds must be a nonnegative integer")
        start_guarded = start.get("guarded")
        if start_guarded is not True:
            note(reasons, f"{label} start.json: guarded must be true")

    summary_sha = summary_requested = summary_guarded = None
    elapsed = summary_p95 = previous_checked = summary_cycles = None
    if isinstance(summary, dict):
        summary_sha = summary.get("binary_sha256")
        if not is_sha256(summary_sha):
            note(reasons, f"{label} summary.json: binary_sha256 must be 64 lowercase hex characters")
            summary_sha = None
        elif binary_sha is not None and summary_sha != binary_sha:
            note(reasons, f"{label} summary.json: binary_sha256 does not match --binary")
        summary_requested = SOAK["nonnegative_int"](summary.get("requested_seconds"))
        if summary_requested is None:
            note(reasons, f"{label} summary.json: requested_seconds must be a nonnegative integer")
        elapsed = SOAK["nonnegative_number"](summary.get("elapsed_s"))
        if elapsed is None:
            note(reasons, f"{label} summary.json: elapsed_s must be a nonnegative number")
        summary_p95 = SOAK["nonnegative_number"](summary.get("status_cli_p95_ms"))
        if summary_p95 is None:
            note(reasons, f"{label} summary.json: status_cli_p95_ms must be a nonnegative number")
        summary_cycles = SOAK["nonnegative_int"](summary.get("cycles"))
        if summary_cycles is None:
            note(reasons, f"{label} summary.json: cycles must be a nonnegative integer")
        elif cycles is not None and summary_cycles != cycles:
            note(reasons,
                 f"{label} summary.json: cycles {summary_cycles} does not match parser cycles {cycles}")
        summary_guarded = summary.get("guarded")
        if summary_guarded is not True:
            note(reasons, f"{label} summary.json: guarded must be true")
        previous_checked = summary.get("previous_binary_checked")
        if not isinstance(previous_checked, bool):
            note(reasons, f"{label} summary.json: previous_binary_checked must be a boolean")
            previous_checked = None
        elif previous_checked != previous_required:
            expected = "true" if previous_required else "false"
            note(reasons, f"{label} summary.json: previous_binary_checked must be {expected}")

    if start_sha and summary_sha and start_sha != summary_sha:
        note(reasons, f"{label}: start.json and summary.json binary_sha256 differ")
    if (start_requested is not None and summary_requested is not None
            and start_requested != summary_requested):
        note(reasons, f"{label}: start.json and summary.json requested_seconds differ")
    if (isinstance(start_guarded, bool) and isinstance(summary_guarded, bool)
            and start_guarded != summary_guarded):
        note(reasons, f"{label}: start.json and summary.json guarded differ")

    if expected_seconds is not None:
        if start_requested is not None and start_requested != expected_seconds:
            note(reasons,
                 f"{label} start.json: requested_seconds {start_requested} must be {expected_seconds}")
        if summary_requested is not None and summary_requested != expected_seconds:
            note(reasons,
                 f"{label} summary.json: requested_seconds {summary_requested} must be {expected_seconds}")
    else:
        if start_requested is not None and start_requested <= 0:
            note(reasons, f"{label} start.json: requested_seconds must be positive")
        if summary_requested is not None and summary_requested <= 0:
            note(reasons, f"{label} summary.json: requested_seconds must be positive")

    requested_target = (summary_requested if summary_requested is not None
                        else start_requested)
    if requested_target is not None:
        if elapsed is not None and elapsed < requested_target:
            note(reasons,
                 f"{label} summary.json: elapsed_s {elapsed} is shorter than {requested_target}")
        if rows:
            last_cycle_elapsed = rows[-1]["elapsed_s"]
            if last_cycle_elapsed < requested_target:
                note(reasons,
                     f"{label}: last cycle elapsed_s {last_cycle_elapsed} is earlier than requested_seconds {requested_target}")
        else:
            note(reasons, f"{label}: no cycle rows to cover requested_seconds")

    if computed_p95 is None and summary_p95 is not None:
        note(reasons, f"{label} summary.json: no cycle p95 to compare")
    elif (computed_p95 is not None and summary_p95 is not None
          and not math.isclose(summary_p95, computed_p95, rel_tol=1e-9, abs_tol=1e-9)):
        note(reasons,
             f"{label} summary.json: status_cli_p95_ms {summary_p95} does not match cycles p95 {computed_p95}")

    return {
        "status": report.get("status"),
        "cycles": cycles,
        "p95_ms": computed_p95,
        "elapsed_s": elapsed,
        "guarded": summary_guarded if isinstance(summary_guarded, bool) else None,
        "previous_binary_checked": previous_checked,
        "monitored_pids": monitor["monitored_pids"] if monitor else None,
        "rss_peak_kib": monitor["rss_peak_kib"] if monitor else None,
        "fds_peak": monitor["fds_peak"] if monitor else None,
    }


def compare_progress_entry(entry, actual, label, reasons):
    if not isinstance(entry, dict) or not isinstance(actual, dict):
        return
    entry_seconds = SOAK["nonnegative_int"](entry.get("seconds"))
    if entry_seconds is not None and actual.get("seconds") is not None:
        if entry_seconds != actual["seconds"]:
            note(reasons, f"{label}: progress seconds do not match verified evidence")
    entry_cycles = SOAK["nonnegative_int"](entry.get("cycles"))
    if (entry_cycles is not None and actual.get("cycles") is not None
            and entry_cycles != actual["cycles"]):
        note(reasons,
             f"{label}: progress cycles {entry_cycles} does not match verified cycles {actual['cycles']}")
    for field in ("p95_ms", "elapsed_s", "rss_peak_kib", "fds_peak"):
        left = SOAK["nonnegative_number"](entry.get(field))
        right = actual.get(field)
        if left is None or right is None:
            continue
        if not math.isclose(left, right, rel_tol=1e-9, abs_tol=1e-9):
            note(reasons,
                 f"{label}: progress {field} does not match verified evidence")
    if isinstance(entry.get("guarded"), bool) and isinstance(actual.get("guarded"), bool):
        if entry["guarded"] != actual["guarded"]:
            note(reasons, f"{label}: progress guarded does not match verified evidence")
    if isinstance(entry.get("previous_binary_checked"), bool) and isinstance(
            actual.get("previous_binary_checked"), bool):
        if entry["previous_binary_checked"] != actual["previous_binary_checked"]:
            note(reasons,
                 f"{label}: progress previous_binary_checked does not match verified evidence")
    left_monitored = SOAK["nonnegative_int"](entry.get("monitored_pids"))
    right_monitored = actual.get("monitored_pids")
    if (left_monitored is not None and right_monitored is not None
            and left_monitored != right_monitored):
        note(reasons, f"{label}: progress monitored_pids does not match verified evidence")


def validate_staged(staged, binary_sha, reasons, through=STAGES[-1]):
    progress = load_json(staged / "progress.json", "soak progress.json", reasons)
    if progress is None:
        return None
    if progress.get("schema") != PROGRESS_SCHEMA:
        note(reasons, "soak progress: unsupported schema")
    schema_version = progress.get("schema_version")
    if not is_integer(schema_version) or schema_version != PROGRESS_SCHEMA_VERSION:
        note(reasons, "soak progress: unsupported schema_version")
    progress_sha = progress.get("binary_sha256")
    if not is_sha256(progress_sha):
        note(reasons, "soak progress: binary_sha256 must be 64 lowercase hex characters")
    elif binary_sha is not None and progress_sha != binary_sha:
        note(reasons, "soak progress: binary_sha256 does not match --binary")
    if not is_integer(through) or through not in STAGES:
        note(reasons, "soak progress: invalid requested through stage")
        through = STAGES[-1]
    progress_through = progress.get("through")
    if not is_integer(progress_through) or progress_through != through:
        note(reasons, f"soak progress: through must be {through}")
    entries = progress.get("stages")
    expected_count = STAGES.index(through) + 1
    if not isinstance(entries, list) or len(entries) != expected_count:
        note(reasons, f"soak progress: {expected_count} H09 stage(s) are required")
        entries = entries if isinstance(entries, list) else []
    for index, seconds in enumerate(STAGES[:expected_count]):
        entry = entries[index] if index < len(entries) and isinstance(entries[index], dict) else None
        label = f"stage-{seconds}"
        if entry is None:
            note(reasons, f"soak progress: missing {label}")
            continue
        validate_progress_entry(entry, seconds, label, False,
                                f"soak progress: {label}", reasons)
        if "binary_sha256" in entry and (
                not is_sha256(entry.get("binary_sha256"))
                or (binary_sha is not None and entry.get("binary_sha256") != binary_sha)):
            note(reasons, f"soak progress: {label} binary identity mismatch")
        actual = validate_stage_run(
            staged / label, f"soak progress: {label}", binary_sha, seconds,
            False, reasons)
        if actual is not None:
            actual["seconds"] = seconds
            compare_progress_entry(entry, actual, f"soak progress: {label}", reasons)
    compat = progress.get("compat")
    if not isinstance(compat, dict) or compat.get("directory") != "compat":
        note(reasons, "soak progress: compatibility receipt is missing")
    else:
        validate_progress_entry(compat, COMPAT_SECONDS, "compat", True,
                                "soak progress: compat", reasons)
    return progress


def same_path(left, right):
    try:
        if os.path.samefile(left, right):
            return True
    except OSError:
        pass
    try:
        return left.resolve() == right.resolve()
    except OSError:
        return False


def verify_release(args):
    reasons = reason_list()
    binary = args.binary.expanduser().resolve()
    try:
        binary_sha = sha256_file(binary)
    except OSError as error:
        note(reasons, f"binary: unreadable: {error}")
        binary_sha = None
    manifest = validate_manifest(args.manifest.expanduser().resolve(), binary_sha, reasons)
    if (isinstance(manifest, dict) and isinstance(manifest.get("binary"), dict)
            and manifest["binary"].get("platform") != "linux"):
        note(reasons, "benchmark manifest: binary.platform must be linux for release evidence")
    staged = args.staged.expanduser().resolve()
    progress = validate_staged(staged, binary_sha, reasons)
    final_stage = staged / f"stage-{STAGES[-1]}"
    final_reasons = []
    final = RC["validate_run"](final_stage, "soak", final_reasons, binary_sha, soak_mode=True)
    for item in final_reasons:
        note(reasons, item)
    if final.get("status") != "COMPLETE":
        note(reasons, "soak: final 28800 second stage did not verify as COMPLETE")
    final_cycles = SOAK["nonnegative_int"](final.get("cycles"))
    if final_cycles is None or final_cycles == 0:
        note(reasons, "soak: final 28800 second stage has no verified cycles")

    progress_final = None
    if isinstance(progress, dict) and isinstance(progress.get("stages"), list):
        entries = progress["stages"]
        if len(entries) == len(STAGES) and isinstance(entries[-1], dict):
            progress_final = entries[-1]
    if progress_final is None:
        note(reasons, "soak: final stage progress entry is unavailable")
    else:
        progress_cycles = SOAK["nonnegative_int"](progress_final.get("cycles"))
        if final_cycles is not None and progress_cycles != final_cycles:
            note(reasons,
                 f"soak: final stage cycles {final_cycles} do not match progress cycles {progress_cycles}")
        compare_progress_entry(
            progress_final,
            {
                "cycles": final_cycles,
                "p95_ms": SOAK["nonnegative_number"](final.get("p95_ms")),
                "elapsed_s": SOAK["nonnegative_number"](final.get("elapsed_s")),
                "guarded": final.get("guarded"),
                "previous_binary_checked": final.get("previous_binary_checked"),
                "monitored_pids": (SOAK["nonnegative_int"](progress_final.get("monitored_pids"))
                                   if isinstance(progress_final, dict) else None),
            },
            "soak: final stage",
            reasons,
        )

    compat = None
    compat_path = args.compat.expanduser()
    if compat_path.is_symlink() or not compat_path.is_dir():
        note(reasons, "compat: directory is missing")
    else:
        compat_dir = compat_path.resolve()
        compat_reasons = []
        compat = RC["validate_run"](
            compat_dir, "compat", compat_reasons, binary_sha, soak_mode=False)
        for item in compat_reasons:
            note(reasons, item)
        if compat.get("status") != "COMPLETE":
            note(reasons, "compat: verifier did not return COMPLETE")
        compat_cycles = SOAK["nonnegative_int"](compat.get("cycles"))
        if compat_cycles is None or compat_cycles == 0:
            note(reasons, "compat: no verified cycles")
        soak_identity = final.get("_identity")
        compat_identity = compat.get("_identity")
        if (same_path(final_stage, compat_dir)
                or (soak_identity is not None and compat_identity is not None
                    and soak_identity == compat_identity)):
            note(reasons, "compat and soak must be different artifacts")
        progress_compat = (progress.get("compat")
                           if isinstance(progress, dict) else None)
        if isinstance(progress_compat, dict):
            compat_p95 = SOAK["nonnegative_number"](compat.get("p95_ms"))
            compat_elapsed = SOAK["nonnegative_number"](compat.get("elapsed_s"))
            try:
                compat_report = SOAK["analyze"](compat_dir)
            except (OSError, ValueError, TypeError, RecursionError) as error:
                note(reasons, f"compat: cannot analyze cycles: {error}")
                compat_report = None
            compat_monitor = (monitor_metrics(compat_report, "compat", reasons)
                              if isinstance(compat_report, dict) else None)
            compare_progress_entry(
                progress_compat,
                {
                    "seconds": SOAK["nonnegative_int"](compat.get("requested_seconds")),
                    "cycles": compat_cycles,
                    "p95_ms": compat_p95,
                    "elapsed_s": compat_elapsed,
                    "guarded": compat.get("guarded"),
                    "previous_binary_checked": compat.get("previous_binary_checked"),
                    "monitored_pids": (compat_monitor["monitored_pids"]
                                       if compat_monitor else None),
                    "rss_peak_kib": (compat_monitor["rss_peak_kib"]
                                     if compat_monitor else None),
                    "fds_peak": (compat_monitor["fds_peak"]
                                 if compat_monitor else None),
                },
                "soak progress: compat",
                reasons,
            )
            progress_seconds = SOAK["nonnegative_int"](progress_compat.get("seconds"))
            compat_seconds = SOAK["nonnegative_int"](compat.get("requested_seconds"))
            if (progress_seconds is not None and compat_seconds is not None
                    and progress_seconds != compat_seconds):
                note(reasons,
                     "soak progress: compat seconds do not match compatibility run")

    expected = {}
    if isinstance(manifest, dict) and isinstance(manifest.get("binary"), dict):
        expected = manifest["binary"]
    native = validate_receipts(args.receipts.expanduser().resolve(), expected, reasons)
    if binary_sha is not None and isinstance(native, dict):
        linux = native.get("linux")
        if linux is not None and linux.get("binary_sha256") != binary_sha:
            note(reasons, "native receipts: linux binary_sha256 does not match --binary")
    if reasons:
        return {"status": "INCOMPLETE", "binary_sha256": binary_sha,
                "reasons": reasons}, 3
    source = manifest["binary"]
    native_platforms = []
    native_receipts = []
    platform_sha256 = {}
    for platform in PLATFORMS:
        record = native[platform]
        platform_sha256[platform] = record["binary_sha256"]
        native_platforms.append({
            "platform": platform,
            "native": True,
            "version": record["version"],
            "ref": record["ref"],
            "tree": record["tree"],
            "binary_sha256": record["binary_sha256"],
            "checks": record["checks"],
        })
        native_receipts.append({
            "platform": platform,
            "receipt_sha256": record["receipt_sha256"],
        })
    evidence = {
        "schema": EVIDENCE_SCHEMA,
        "schema_version": 1,
        "source": {
            "version": source["version"],
            "ref": source["ref"],
            "tree": source["tree"],
            "platform_sha256": platform_sha256,
        },
        "native_platforms": native_platforms,
        "native_receipts": native_receipts,
        "benchmark_manifest": {
            "schema": MANIFEST_SCHEMA,
            "sha256": sha256_file(args.manifest.expanduser().resolve()),
            "stages_seconds": list(STAGES),
        },
        "soak": {
            "binary_sha256": binary_sha,
            "cycles": final_cycles,
            "oom_kills": 0,
            "residual_work": False,
        },
    }
    report = {"status": "COMPLETE", "binary_sha256": binary_sha,
              "platforms": list(PLATFORMS), "stages": list(STAGES),
              "evidence_sha256": None, "reasons": []}
    try:
        write_new_json(args.out, evidence)
        report["evidence_sha256"] = sha256_file(args.out)
    except (OSError, ValueError) as error:
        return {"status": "INCOMPLETE", "binary_sha256": binary_sha,
                "reasons": [str(error)]}, 3
    return report, 0


def verify_h09(args):
    reasons = reason_list()
    binary = args.binary.expanduser().resolve()
    try:
        binary_sha = sha256_file(binary)
    except OSError as error:
        note(reasons, f"binary: unreadable: {error}")
        binary_sha = None
    validate_manifest(args.manifest.expanduser().resolve(), binary_sha, reasons)
    validate_staged(args.staged.expanduser().resolve(), binary_sha, reasons, args.through)
    report = {"status": "COMPLETE" if not reasons else "INCOMPLETE",
              "binary_sha256": binary_sha, "through": args.through,
              "reasons": reasons}
    return report, 0 if not reasons else 3


def native_matrix(args):
    reasons = reason_list()
    expected = {"version": args.version, "ref": args.ref, "tree": args.tree}
    for field, validator in (("version", is_version), ("ref", is_git_id), ("tree", is_git_id)):
        if not validator(expected[field]):
            note(reasons, f"{field}: invalid source identity")
    records = validate_receipts(args.receipts.expanduser().resolve(), expected, reasons)
    if reasons:
        return {"status": "INCOMPLETE", "reasons": reasons}, 3
    platforms = []
    for platform in PLATFORMS:
        record = records[platform]
        platforms.append({
            "platform": platform,
            "version": record["version"],
            "ref": record["ref"],
            "tree": record["tree"],
            "binary_sha256": record["binary_sha256"],
            "previous_sha256": record["previous_sha256"],
            "receipt_sha256": record["receipt_sha256"],
            "checks": record["checks"],
            "cleanup": record["cleanup"],
        })
    matrix = {
        "schema": MATRIX_SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "status": "COMPLETE",
        "source": expected,
        "platforms": platforms,
        "release_gate": "BLOCKED_ON_H09",
    }
    try:
        write_new_json(args.out, matrix)
    except (OSError, ValueError) as error:
        return {"status": "INCOMPLETE", "reasons": [str(error)]}, 3
    return {"status": "COMPLETE", "platforms": list(PLATFORMS),
            "matrix_sha256": sha256_file(args.out), "reasons": []}, 0


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest="command", required=True)

    manifest = commands.add_parser("manifest")
    manifest.add_argument("--binary", required=True, type=Path)
    manifest.add_argument("--version", required=True)
    manifest.add_argument("--ref", required=True)
    manifest.add_argument("--tree", required=True)
    manifest.add_argument("--platform", required=True, choices=PLATFORMS)
    manifest.add_argument("--out", required=True, type=Path)

    matrix = commands.add_parser("native-matrix")
    matrix.add_argument("--receipts", required=True, type=Path)
    matrix.add_argument("--version", required=True)
    matrix.add_argument("--ref", required=True)
    matrix.add_argument("--tree", required=True)
    matrix.add_argument("--out", required=True, type=Path)

    verify = commands.add_parser("verify")
    verify.add_argument("--binary", required=True, type=Path)
    verify.add_argument("--manifest", required=True, type=Path)
    verify.add_argument("--staged", required=True, type=Path)
    verify.add_argument("--compat", required=True, type=Path)
    verify.add_argument("--receipts", required=True, type=Path)
    verify.add_argument("--out", required=True, type=Path)

    h09 = commands.add_parser("h09")
    h09.add_argument("--binary", required=True, type=Path)
    h09.add_argument("--manifest", required=True, type=Path)
    h09.add_argument("--staged", required=True, type=Path)
    h09.add_argument("--through", required=True, type=int, choices=STAGES)
    return root


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        if args.command == "manifest":
            report, code = make_manifest(args)
        elif args.command == "native-matrix":
            report, code = native_matrix(args)
        elif args.command == "verify":
            report, code = verify_release(args)
        else:
            report, code = verify_h09(args)
    except (OSError, ValueError, TypeError, KeyError, RecursionError, RuntimeError) as error:
        report, code = {"status": "INCOMPLETE", "reasons": [str(error)[:MAX_REASON_CHARS]]}, 3
    print(json.dumps(report, indent=2, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())

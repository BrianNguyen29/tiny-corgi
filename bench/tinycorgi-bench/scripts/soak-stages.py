#!/usr/bin/env python3
"""Run bounded, verified soak stages with lease-soak.py and soak-stats.py.

CLI contract
============

    python3 -B soak-stages.py --binary PATH --out DIR \
        [--through SECONDS] [--previous PATH]

``--through`` is one of 60, 300, 900, 1800, 3600, 7200 or 28800 seconds and
defaults to 60. ``--previous`` optionally enables a separate 20 second
compatibility/rollback precheck directory before the staged soak.

Evidence layout
===============

The driver owns ``DIR/progress.json`` (atomic replace after every verified
stage or compatibility precheck). Each stage is a fresh directory
``DIR/stage-<seconds>`` created by ``lease-soak.py``; the optional
compatibility precheck lives in ``DIR/compat``. No existing stage, compat
directory, progress file or ``guard-failure.json`` is ever overwritten or
deleted.

A stage is accepted only after all of these checks pass:

* ``lease-soak.py`` exits 0 under the watchdog and ``soak-stats.py`` exits 0
  with ``COMPLETE`` and no reasons (bounded parser).
* ``start.json`` and ``summary.json`` name the current ``--binary`` SHA-256,
  the exact stage duration, guarded=true, matching p95 (summary vs cycle rows),
  elapsed >= duration, last cycle elapsed >= duration, and the expected
  ``previous_binary_checked`` flag.
* ``soak-stats.py`` reports nonempty per-PID RSS and FD monitor data covering
  every cycle, and the driver checks host pressure before, during and after
  the subprocess watchdog.
* ``guard-failure.json`` is absent and no untracked stage evidence exists.

On resume every recorded stage and compatibility directory is re-verified
from its files; valid entries are skipped, while corrupt, partial or
interrupted evidence fails closed with exit code 3. On WSL the shared
``bench_limits`` guard supplies the 3 GiB preflight and the 2 GiB host pressure
watchdog.
"""

import argparse
import contextlib
import hashlib
import json
import math
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import bench_limits

STAGE_CHOICES = (60, 300, 900, 1800, 3600, 7200, 28800)
DEFAULT_THROUGH = 60
COMPAT_SECONDS = 20
COMPAT_DIRECTORY = "compat"
PROGRESS_NAME = "progress.json"
PROGRESS_SCHEMA = "tinycorgi.soak-stages"
PROGRESS_SCHEMA_VERSION = 1
GUARD_FAILURE_NAME = "guard-failure.json"
MAX_START_BYTES = 64 * 1024
MAX_SUMMARY_BYTES = 1024 * 1024
MAX_PROGRESS_BYTES = 1024 * 1024
MAX_CYCLES_LINE_BYTES = 64 * 1024
MAX_CYCLES_TOTAL_BYTES = 16 * 1024 * 1024
MAX_CYCLES_LINES = 100_000
MAX_STATS_OUTPUT_BYTES = 4 * 1024 * 1024
MAX_SUBPROCESS_OUTPUT_BYTES = 1024 * 1024
MAX_LOG_TAIL_BYTES = 16 * 1024
MAX_REASON_CHARS = 1024
LEASE_GRACE_SEC = 120
STATS_TIMEOUT_SEC = 15
WATCHDOG_POLL_SEC = 0.2
PRESSURE_CHECK_INTERVAL_SEC = 0.5
TERMINATE_GRACE_SEC = 3.0
MAX_INT_BITS = 64


class StageError(RuntimeError):
    pass


class Interrupted(Exception):
    pass


class Completed:
    __slots__ = ("returncode", "stdout", "stderr", "stdout_truncated", "stderr_truncated")

    def __init__(self, returncode, stdout, stderr, stdout_truncated, stderr_truncated):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr
        self.stdout_truncated = stdout_truncated
        self.stderr_truncated = stderr_truncated


_received_signal = None
_active_process = None


def shorten(text, limit=MAX_REASON_CHARS):
    value = str(text).strip()
    if len(value) > limit:
        return value[:limit - 3] + "..."
    return value


def install_signal_handlers():
    previous = {}

    def handler(signum, _frame):
        global _received_signal
        if _received_signal is None:
            _received_signal = signum
        raise Interrupted(f"interrupted by signal {signum}")

    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        with contextlib.suppress(OSError, ValueError):
            previous[signum] = signal.getsignal(signum)
            signal.signal(signum, handler)
    return previous


def restore_signal_handlers(previous):
    for signum, handler in previous.items():
        with contextlib.suppress(OSError, ValueError):
            signal.signal(signum, handler)


def nonnegative_number(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        if value.bit_length() > MAX_INT_BITS or value < 0:
            return None
        return value
    if isinstance(value, float) and math.isfinite(value) and value >= 0:
        return value
    return None


def nonnegative_int(value):
    if (isinstance(value, int) and not isinstance(value, bool)
            and value >= 0 and value.bit_length() <= MAX_INT_BITS):
        return value
    return None


def is_sha256(value):
    return (isinstance(value, str) and len(value) == 64
            and all(character in "0123456789abcdef" for character in value))


def values_match(left, right):
    if isinstance(left, bool) or isinstance(right, bool):
        return left is right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return math.isclose(left, right, rel_tol=1e-9, abs_tol=1e-9)
    return left == right


def load_json_object(path, limit, label):
    try:
        with path.open("rb") as stream:
            data = stream.read(limit + 1)
    except FileNotFoundError as error:
        raise StageError(f"{label}: missing") from error
    except OSError as error:
        raise StageError(f"{label}: unreadable: {shorten(error)}") from error
    if len(data) > limit:
        raise StageError(f"{label}: exceeds {limit} bytes")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as error:
        raise StageError(f"{label}: unreadable UTF-8: {shorten(error)}") from error
    try:
        value = json.loads(text)
    except (json.JSONDecodeError, ValueError, RecursionError) as error:
        raise StageError(f"{label}: invalid JSON: {shorten(error)}") from error
    if not isinstance(value, dict):
        raise StageError(f"{label}: expected a JSON object")
    return value


def hash_binary(path):
    try:
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()
    except OSError as error:
        raise StageError(f"binary unreadable: {shorten(error)}") from error


def read_stream(stream, limit):
    try:
        stream.seek(0)
        data = stream.read(limit + 1)
    except (OSError, ValueError):
        return b"", False
    if len(data) > limit:
        return data[:limit], True
    return data, False


def terminate_process(process):
    if process is None or process.poll() is not None:
        return
    for signum, grace in ((signal.SIGTERM, TERMINATE_GRACE_SEC),
                          (signal.SIGKILL, 1.0)):
        try:
            os.killpg(process.pid, signum)
        except (ProcessLookupError, PermissionError, OSError):
            with contextlib.suppress(ProcessLookupError, OSError):
                process.send_signal(signum)
        try:
            process.wait(timeout=grace)
            return
        except subprocess.TimeoutExpired:
            continue
    with contextlib.suppress(subprocess.TimeoutExpired, OSError):
        process.wait(timeout=1.0)


def run_watchdog(argv, timeout, pressure_tick, label,
                 stdout_limit=MAX_SUBPROCESS_OUTPUT_BYTES):
    """Run one subprocess tree with timeout, signal and pressure watchdog."""
    global _active_process
    start = time.monotonic()
    deadline = start + timeout
    next_pressure = start
    with contextlib.ExitStack() as resources:
        stdout_file = resources.enter_context(tempfile.TemporaryFile())
        stderr_file = resources.enter_context(tempfile.TemporaryFile())
        process = None
        failure = None
        stdout_data = b""
        stderr_data = b""
        stdout_truncated = False
        stderr_truncated = False
        exit_code = None
        try:
            try:
                process = subprocess.Popen(
                    argv, stdin=subprocess.DEVNULL, stdout=stdout_file,
                    stderr=stderr_file, start_new_session=True, close_fds=True)
            except OSError as error:
                raise StageError(f"{label}: failed to start: {shorten(error)}") from error
            _active_process = process
            while True:
                returncode = process.poll()
                if returncode is not None:
                    exit_code = returncode
                    break
                if _received_signal is not None:
                    raise Interrupted(f"interrupted by signal {_received_signal}")
                now = time.monotonic()
                if now >= deadline:
                    raise StageError(f"{label}: watchdog timeout after {timeout:.1f}s")
                if now >= next_pressure:
                    try:
                        pressure_tick()
                    except bench_limits.ResourceLimit as error:
                        raise StageError(
                            f"{label}: pressure guard: {shorten(error)}") from error
                    next_pressure = time.monotonic() + PRESSURE_CHECK_INTERVAL_SEC
                sleep_for = min(WATCHDOG_POLL_SEC, max(0.0, deadline - time.monotonic()))
                if sleep_for > 0:
                    time.sleep(sleep_for)
        except BaseException as error:
            failure = error
        finally:
            if process is not None and process.poll() is None:
                terminate_process(process)
            _active_process = None
            stdout_data, stdout_truncated = read_stream(stdout_file, stdout_limit)
            stderr_data, stderr_truncated = read_stream(stderr_file, MAX_LOG_TAIL_BYTES)
        if failure is not None:
            if isinstance(failure, StageError):
                detail = (stderr_data.decode("utf-8", "replace").strip()
                          or stdout_data.decode("utf-8", "replace").strip())
                if detail:
                    raise StageError(f"{failure} :: {shorten(detail)}") from failure
                raise failure
            raise failure
        if exit_code is None:
            raise StageError(f"{label}: subprocess exited without a status")
        return Completed(
            exit_code,
            stdout_data.decode("utf-8", "replace"),
            stderr_data.decode("utf-8", "replace"),
            stdout_truncated,
            stderr_truncated,
        )


class PressureMonitor:
    def __init__(self):
        self.checks = 0

    def tick(self):
        try:
            bench_limits.check_host()
        except bench_limits.ResourceLimit:
            raise
        except OSError as error:
            raise StageError(f"host pressure check failed: {shorten(error)}") from error
        self.checks += 1


def preflight():
    try:
        bench_limits.guard_harness()
        start_check = getattr(bench_limits, "check_start_host", None)
        if callable(start_check):
            start_check()
        else:
            bench_limits.check_host()
    except bench_limits.ResourceLimit as error:
        raise StageError(f"preflight guard: {shorten(error)}") from error


def check_guard_failure(out):
    path = out / GUARD_FAILURE_NAME
    if path.exists() or path.is_symlink():
        raise StageError(
            f"{GUARD_FAILURE_NAME} present in {out}; refusing to overwrite evidence after guard failure")


def directory_has_entries(path):
    try:
        with os.scandir(path) as entries:
            return next(entries, None) is not None
    except OSError as error:
        raise StageError(f"cannot inspect {path}: {shorten(error)}") from error


def validate_progress_entry(entry, seconds, directory, previous_required, label):
    if not isinstance(entry, dict):
        raise StageError(f"{label}: expected an object")
    if nonnegative_int(entry.get("seconds")) != seconds:
        raise StageError(f"{label}: seconds must be {seconds}")
    if entry.get("directory") != directory:
        raise StageError(f"{label}: directory must be {directory}")
    if not (isinstance(entry.get("cycles"), int) and not isinstance(entry.get("cycles"), bool)
            and entry["cycles"] > 0):
        raise StageError(f"{label}: cycles must be a positive integer")
    if nonnegative_number(entry.get("p95_ms")) is None:
        raise StageError(f"{label}: p95_ms must be a nonnegative number")
    if entry.get("guarded") is not True:
        raise StageError(f"{label}: guarded must be true")
    if not (isinstance(entry.get("monitored_pids"), int)
            and not isinstance(entry.get("monitored_pids"), bool)
            and entry["monitored_pids"] > 0):
        raise StageError(f"{label}: monitored_pids must be a positive integer")
    for field in ("rss_peak_kib", "fds_peak", "elapsed_s"):
        if nonnegative_number(entry.get(field)) is None:
            raise StageError(f"{label}: {field} must be a nonnegative number")
    checked = entry.get("previous_binary_checked")
    if not isinstance(checked, bool):
        raise StageError(f"{label}: previous_binary_checked must be a boolean")
    if previous_required and checked is not True:
        raise StageError(f"{label}: previous_binary_checked must be true")
    if not previous_required and checked is not False:
        raise StageError(f"{label}: previous_binary_checked must be false")
    pressure_checks = entry.get("pressure_checks")
    if not (isinstance(pressure_checks, int)
            and not isinstance(pressure_checks, bool)
            and pressure_checks >= 1):
        raise StageError(f"{label}: pressure_checks must be a positive integer")
    if previous_required:
        if not is_sha256(entry.get("previous_sha256")):
            raise StageError(f"{label}: previous_sha256 must be 64 lowercase hex characters")
        if not isinstance(entry.get("previous"), str) or not entry["previous"]:
            raise StageError(f"{label}: previous must be a nonempty path string")


def load_progress(path, binary_sha):
    progress = load_json_object(path, MAX_PROGRESS_BYTES, "progress.json")
    if progress.get("schema") != PROGRESS_SCHEMA:
        raise StageError(f"progress.json: schema must be {PROGRESS_SCHEMA}")
    version = progress.get("schema_version")
    if not (isinstance(version, int) and not isinstance(version, bool)
            and version == PROGRESS_SCHEMA_VERSION):
        raise StageError(f"progress.json: schema_version must be {PROGRESS_SCHEMA_VERSION}")
    if not is_sha256(progress.get("binary_sha256")):
        raise StageError("progress.json: binary_sha256 must be 64 lowercase hex characters")
    if progress["binary_sha256"] != binary_sha:
        raise StageError("progress.json: binary_sha256 does not match --binary")
    through = nonnegative_int(progress.get("through"))
    if through not in STAGE_CHOICES:
        raise StageError("progress.json: through must be one of the stage choices")
    stages = progress.get("stages")
    if not isinstance(stages, list) or len(stages) > len(STAGE_CHOICES):
        raise StageError("progress.json: stages must be a bounded list")
    for index, entry in enumerate(stages):
        seconds = STAGE_CHOICES[index]
        validate_progress_entry(entry, seconds, f"stage-{seconds}", False,
                                f"progress.json stages[{index}]")
    compat = progress.get("compat")
    if compat is not None:
        validate_progress_entry(compat, COMPAT_SECONDS, COMPAT_DIRECTORY, True,
                                "progress.json compat")
    return progress


def write_progress(out, progress):
    try:
        data = (json.dumps(progress, indent=2, sort_keys=True) + "\n").encode("utf-8")
    except (TypeError, ValueError) as error:
        raise StageError(f"cannot serialize progress.json: {shorten(error)}") from error
    if len(data) > MAX_PROGRESS_BYTES:
        raise StageError(f"progress.json exceeds {MAX_PROGRESS_BYTES} bytes")
    try:
        descriptor, temporary = tempfile.mkstemp(prefix=".progress.json.", dir=out)
    except OSError as error:
        raise StageError(f"cannot create progress temporary file: {shorten(error)}") from error
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, out / PROGRESS_NAME)
        directory_fd = os.open(out, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except OSError as error:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise StageError(f"cannot write progress.json atomically: {shorten(error)}") from error


def check_untracked_evidence(out, progress):
    recorded = {entry["directory"] for entry in progress["stages"]}
    for seconds in STAGE_CHOICES:
        name = f"stage-{seconds}"
        path = out / name
        if (path.exists() or path.is_symlink()) and name not in recorded:
            raise StageError(
                f"{name} exists without a progress.json entry; refusing to overwrite interrupted evidence")
    compat = out / COMPAT_DIRECTORY
    if (compat.exists() or compat.is_symlink()) and progress.get("compat") is None:
        raise StageError(
            f"{COMPAT_DIRECTORY} exists without a progress.json entry; refusing to overwrite interrupted evidence")


def prepare_out(out, binary, binary_sha, through):
    check_guard_failure(out)
    if ((out.exists() or out.is_symlink())
            and (out.is_symlink() or not out.is_dir())):
        raise StageError(f"--out {out} must be a directory")
    progress_path = out / PROGRESS_NAME
    if progress_path.exists() or progress_path.is_symlink():
        if progress_path.is_symlink() or not progress_path.is_file():
            raise StageError("progress.json must be a regular file")
        progress = load_progress(progress_path, binary_sha)
        check_guard_failure(out)
        check_untracked_evidence(out, progress)
        return progress
    if out.exists() and directory_has_entries(out):
        raise StageError(
            f"--out {out} contains existing files without progress.json; refusing to overwrite evidence")
    try:
        out.mkdir(parents=True, mode=0o700, exist_ok=True)
    except OSError as error:
        raise StageError(f"cannot create --out {out}: {shorten(error)}") from error
    progress = {
        "schema": PROGRESS_SCHEMA,
        "schema_version": PROGRESS_SCHEMA_VERSION,
        "binary": str(binary),
        "binary_sha256": binary_sha,
        "through": through,
        "stages": [],
        "compat": None,
    }
    write_progress(out, progress)
    return progress


def last_cycle_elapsed(path, label):
    try:
        stream = path.open("rb")
    except OSError as error:
        raise StageError(f"{label}: cycles.jsonl unreadable: {shorten(error)}") from error
    total_bytes = 0
    line_count = 0
    rows = 0
    last_elapsed = None
    try:
        with stream:
            while True:
                remaining = MAX_CYCLES_TOTAL_BYTES - total_bytes
                read_limit = min(MAX_CYCLES_LINE_BYTES + 1, max(1, remaining + 1))
                line = stream.readline(read_limit)
                if not line:
                    break
                line_count += 1
                total_bytes += len(line)
                if line_count > MAX_CYCLES_LINES:
                    raise StageError(f"{label}: cycles.jsonl exceeds {MAX_CYCLES_LINES} lines")
                if total_bytes > MAX_CYCLES_TOTAL_BYTES:
                    raise StageError(f"{label}: cycles.jsonl exceeds {MAX_CYCLES_TOTAL_BYTES} bytes")
                if len(line) > MAX_CYCLES_LINE_BYTES:
                    raise StageError(
                        f"{label}: cycles.jsonl line {line_count} exceeds {MAX_CYCLES_LINE_BYTES} bytes")
                if not line.strip():
                    continue
                try:
                    row = json.loads(line.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as error:
                    raise StageError(
                        f"{label}: cycles.jsonl line {line_count} invalid: {shorten(error)}") from error
                if not isinstance(row, dict):
                    raise StageError(f"{label}: cycles.jsonl line {line_count} is not an object")
                elapsed = nonnegative_number(row.get("elapsed_s"))
                if elapsed is None:
                    raise StageError(
                        f"{label}: cycles.jsonl line {line_count} elapsed_s is invalid")
                last_elapsed = elapsed
                rows += 1
    except OSError as error:
        raise StageError(f"{label}: cycles.jsonl unreadable: {shorten(error)}") from error
    if rows == 0 or last_elapsed is None:
        raise StageError(f"{label}: cycles.jsonl has no completed cycles")
    return last_elapsed


def stats_failure_detail(result):
    try:
        report = json.loads(result.stdout)
    except (json.JSONDecodeError, ValueError, AttributeError):
        report = None
    if isinstance(report, dict):
        reasons = report.get("reasons")
        if isinstance(reasons, list) and reasons:
            return shorten("; ".join(str(reason) for reason in reasons))
    detail = result.stderr.strip() or result.stdout.strip()
    return shorten(detail) if detail else "no diagnostic output"


def subprocess_failure_detail(result):
    detail = result.stderr.strip() or result.stdout.strip()
    if result.stdout_truncated or result.stderr_truncated:
        suffix = " (output truncated)"
    else:
        suffix = ""
    if detail:
        return shorten(detail) + suffix
    return f"no diagnostic output{suffix}"


def verify_monitor_report(report, label):
    by_pid = report.get("by_pid")
    if not isinstance(by_pid, dict) or not by_pid:
        raise StageError(f"{label}: monitor per-PID RSS/FD data is missing")
    total_cycles = 0
    monitored_pids = 0
    rss_peak = 0
    fds_peak = 0
    for pid, entry in by_pid.items():
        if (not isinstance(pid, str) or not pid.isdigit()
                or not pid.strip("0")):
            raise StageError(f"{label}: monitor contains an invalid PID key")
        if not isinstance(entry, dict):
            raise StageError(f"{label}: monitor PID {pid} entry is not an object")
        cycles = nonnegative_int(entry.get("cycles"))
        if cycles is None or cycles == 0:
            raise StageError(f"{label}: monitor PID {pid} cycles must be positive")
        total_cycles += cycles
        for field in ("rss_kib", "fds"):
            metric = entry.get(field)
            if not isinstance(metric, dict):
                raise StageError(f"{label}: monitor PID {pid} {field} is missing")
            values = {}
            for key in ("first", "last", "max"):
                value = nonnegative_number(metric.get(key))
                if value is None:
                    raise StageError(f"{label}: monitor PID {pid} {field}.{key} is invalid")
                values[key] = value
            if values["max"] < values["first"] or values["max"] < values["last"]:
                raise StageError(f"{label}: monitor PID {pid} {field}.max is inconsistent")
            if field == "rss_kib":
                rss_peak = max(rss_peak, values["max"])
            else:
                fds_peak = max(fds_peak, values["max"])
        monitored_pids += 1
    if total_cycles != report["cycles"]:
        raise StageError(
            f"{label}: monitor per-PID rows {total_cycles} do not cover all {report['cycles']} cycles")
    return monitored_pids, rss_peak, fds_peak


def verify_run_directory(directory, binary_sha, expected_seconds, previous_required, monitor):
    label = directory.name
    if directory.is_symlink() or not directory.exists() or not directory.is_dir():
        raise StageError(f"{label}: missing evidence directory")
    start = load_json_object(directory / "start.json", MAX_START_BYTES,
                             f"{label} start.json")
    summary = load_json_object(directory / "summary.json", MAX_SUMMARY_BYTES,
                               f"{label} summary.json")
    start_sha = start.get("binary_sha256")
    if not is_sha256(start_sha):
        raise StageError(f"{label} start.json: binary_sha256 must be 64 lowercase hex characters")
    if start_sha != binary_sha:
        raise StageError(f"{label} start.json: binary_sha256 does not match --binary")
    summary_sha = summary.get("binary_sha256")
    if not is_sha256(summary_sha):
        raise StageError(f"{label} summary.json: binary_sha256 must be 64 lowercase hex characters")
    if summary_sha != binary_sha:
        raise StageError(f"{label} summary.json: binary_sha256 does not match --binary")
    start_requested = nonnegative_int(start.get("requested_seconds"))
    if start_requested is None:
        raise StageError(f"{label} start.json: requested_seconds must be a nonnegative integer")
    if start_requested != expected_seconds:
        raise StageError(
            f"{label} start.json: requested_seconds {start_requested} must be {expected_seconds}")
    summary_requested = nonnegative_int(summary.get("requested_seconds"))
    if summary_requested is None:
        raise StageError(f"{label} summary.json: requested_seconds must be a nonnegative integer")
    if summary_requested != expected_seconds:
        raise StageError(
            f"{label} summary.json: requested_seconds {summary_requested} must be {expected_seconds}")
    if start.get("guarded") is not True:
        raise StageError(f"{label} start.json: guarded must be true")
    if summary.get("guarded") is not True:
        raise StageError(f"{label} summary.json: guarded must be true")
    elapsed = nonnegative_number(summary.get("elapsed_s"))
    if elapsed is None:
        raise StageError(f"{label} summary.json: elapsed_s must be a nonnegative number")
    if elapsed < expected_seconds:
        raise StageError(
            f"{label} summary.json: elapsed_s {elapsed} is shorter than {expected_seconds}")
    previous_checked = summary.get("previous_binary_checked")
    if not isinstance(previous_checked, bool):
        raise StageError(f"{label} summary.json: previous_binary_checked must be a boolean")
    if previous_required and previous_checked is not True:
        raise StageError(f"{label} summary.json: previous_binary_checked must be true")
    if not previous_required and previous_checked is not False:
        raise StageError(f"{label} summary.json: previous_binary_checked must be false")

    stats_script = Path(__file__).with_name("soak-stats.py")
    if not stats_script.is_file():
        raise StageError("soak-stats.py is missing next to soak-stages.py")
    monitor.tick()
    result = run_watchdog(
        [sys.executable, "-B", str(stats_script), str(directory)],
        STATS_TIMEOUT_SEC, monitor.tick, f"{label} soak-stats",
        stdout_limit=MAX_STATS_OUTPUT_BYTES)
    if result.stdout_truncated:
        raise StageError(f"{label}: soak-stats output exceeds {MAX_STATS_OUTPUT_BYTES} bytes")
    if result.returncode != 0:
        raise StageError(
            f"{label}: soak-stats exited {result.returncode}: {stats_failure_detail(result)}")
    try:
        report = json.loads(result.stdout)
    except (json.JSONDecodeError, ValueError) as error:
        raise StageError(f"{label}: soak-stats returned invalid JSON: {shorten(error)}") from error
    if not isinstance(report, dict):
        raise StageError(f"{label}: soak-stats report is not an object")
    if report.get("status") != "COMPLETE":
        raise StageError(
            f"{label}: soak-stats status {report.get('status')!r}: {stats_failure_detail(result)}")
    if report.get("reasons") != []:
        raise StageError(f"{label}: soak-stats returned unexpected reasons")
    cycles = nonnegative_int(report.get("cycles"))
    if cycles is None or cycles == 0:
        raise StageError(f"{label}: soak-stats reported no completed cycles")
    if report.get("duplicate_leases") != []:
        raise StageError(f"{label}: soak-stats reported duplicate leases")
    if nonnegative_int(report.get("missing_cycle_count")) != 0:
        raise StageError(f"{label}: soak-stats reported missing cycles")
    if report.get("missing_cycles") != []:
        raise StageError(f"{label}: soak-stats reported missing cycle IDs")
    status_ms = report.get("status_ms")
    if not isinstance(status_ms, dict):
        raise StageError(f"{label}: soak-stats status_ms is missing")
    computed_p95 = nonnegative_number(status_ms.get("p95"))
    if computed_p95 is None:
        raise StageError(f"{label}: soak-stats p95 is missing")
    summary_cycles = nonnegative_int(summary.get("cycles"))
    if summary_cycles is None:
        raise StageError(f"{label} summary.json: cycles must be a nonnegative integer")
    if summary_cycles != cycles:
        raise StageError(
            f"{label}: summary cycles {summary_cycles} does not match parser cycles {cycles}")
    summary_p95 = nonnegative_number(summary.get("status_cli_p95_ms"))
    if summary_p95 is None:
        raise StageError(f"{label} summary.json: status_cli_p95_ms must be a nonnegative number")
    if not math.isclose(summary_p95, computed_p95, rel_tol=1e-9, abs_tol=1e-9):
        raise StageError(
            f"{label}: summary status_cli_p95_ms {summary_p95} does not match cycles p95 {computed_p95}")
    last_elapsed = last_cycle_elapsed(directory / "cycles.jsonl", label)
    if last_elapsed < expected_seconds:
        raise StageError(
            f"{label}: last cycle elapsed_s {last_elapsed} is earlier than {expected_seconds}")
    monitored_pids, rss_peak, fds_peak = verify_monitor_report(report, label)
    monitor.tick()
    return {
        "seconds": expected_seconds,
        "directory": directory.name,
        "cycles": cycles,
        "p95_ms": computed_p95,
        "guarded": True,
        "monitored_pids": monitored_pids,
        "rss_peak_kib": rss_peak,
        "fds_peak": fds_peak,
        "elapsed_s": elapsed,
        "previous_binary_checked": previous_checked,
    }


def verify_progress_match(entry, evidence, label):
    for field in ("seconds", "directory", "cycles", "guarded", "monitored_pids",
                  "rss_peak_kib", "fds_peak", "elapsed_s", "previous_binary_checked",
                  "p95_ms"):
        if field not in entry or not values_match(entry.get(field), evidence.get(field)):
            raise StageError(
                f"{label}: progress.json field {field} does not match verified evidence")


def run_lease_soak(directory, binary, seconds, previous, monitor, label):
    lease_script = Path(__file__).with_name("lease-soak.py")
    if not lease_script.is_file():
        raise StageError("lease-soak.py is missing next to soak-stages.py")
    if directory.exists() or directory.is_symlink():
        raise StageError(f"{directory.name}: evidence directory already exists; refusing to overwrite")
    command = [sys.executable, "-B", str(lease_script),
               "--binary", str(binary), "--out", str(directory),
               "--seconds", str(seconds)]
    if previous is not None:
        command.extend(["--previous", str(previous)])
    monitor.tick()
    result = run_watchdog(
        command, seconds + LEASE_GRACE_SEC, monitor.tick, f"{label} lease-soak")
    if result.returncode != 0:
        raise StageError(
            f"{label}: lease-soak exited {result.returncode}: {subprocess_failure_detail(result)}")
    monitor.tick()


def handle_compat(out, progress, binary, binary_sha, through,
                  previous, previous_sha):
    directory = out / COMPAT_DIRECTORY
    entry = progress.get("compat")
    if previous is None:
        if entry is not None:
            monitor = PressureMonitor()
            evidence = verify_run_directory(
                directory, binary_sha, COMPAT_SECONDS, True, monitor)
            verify_progress_match(entry, evidence, COMPAT_DIRECTORY)
            check_guard_failure(out)
        return
    if entry is not None:
        if previous_sha is None or entry.get("previous_sha256") != previous_sha:
            raise StageError(
                "progress.json compat previous_sha256 does not match --previous")
        monitor = PressureMonitor()
        evidence = verify_run_directory(
            directory, binary_sha, COMPAT_SECONDS, True, monitor)
        verify_progress_match(entry, evidence, COMPAT_DIRECTORY)
        check_guard_failure(out)
        return
    if directory.exists() or directory.is_symlink():
        raise StageError(
            f"{COMPAT_DIRECTORY} exists without a progress.json entry; refusing to overwrite interrupted evidence")
    monitor = PressureMonitor()
    run_lease_soak(directory, binary, COMPAT_SECONDS, previous, monitor, COMPAT_DIRECTORY)
    check_guard_failure(out)
    evidence = verify_run_directory(directory, binary_sha, COMPAT_SECONDS, True, monitor)
    check_guard_failure(out)
    new_entry = {
        **evidence,
        "previous": str(previous),
        "previous_sha256": previous_sha,
        "pressure_checks": monitor.checks,
    }
    validate_progress_entry(new_entry, COMPAT_SECONDS, COMPAT_DIRECTORY, True,
                            "progress.json compat")
    progress["compat"] = new_entry
    progress["through"] = through
    write_progress(out, progress)


def run_driver(args):
    try:
        binary = args.binary.expanduser().resolve(strict=True)
    except OSError as error:
        raise StageError(f"--binary unreadable: {shorten(error)}") from error
    if not binary.is_file():
        raise StageError(f"--binary {binary} is not a file")
    previous = None
    if args.previous is not None:
        try:
            previous = args.previous.expanduser().resolve(strict=True)
        except OSError as error:
            raise StageError(f"--previous unreadable: {shorten(error)}") from error
        if not previous.is_file():
            raise StageError(f"--previous {previous} is not a file")
    out = args.out.expanduser().resolve()
    if ((out.exists() or out.is_symlink())
            and (out.is_symlink() or not out.is_dir())):
        raise StageError(f"--out {out} must be a directory")
    check_guard_failure(out)
    preflight()
    binary_sha = hash_binary(binary)
    previous_sha = hash_binary(previous) if previous is not None else None
    progress = prepare_out(out, binary, binary_sha, args.through)
    for entry in progress["stages"]:
        if entry["seconds"] > args.through:
            raise StageError(
                f"existing progress contains stage {entry['seconds']} beyond --through {args.through}")
    handle_compat(out, progress, binary, binary_sha, args.through,
                  previous, previous_sha)
    plan = [seconds for seconds in STAGE_CHOICES if seconds <= args.through]
    recorded = {entry["seconds"]: entry for entry in progress["stages"]}
    for seconds in plan:
        directory_name = f"stage-{seconds}"
        directory = out / directory_name
        entry = recorded.get(seconds)
        if entry is not None:
            monitor = PressureMonitor()
            evidence = verify_run_directory(
                directory, binary_sha, seconds, False, monitor)
            verify_progress_match(entry, evidence, directory_name)
            check_guard_failure(out)
            continue
        if directory.exists() or directory.is_symlink():
            raise StageError(
                f"{directory_name} exists without a progress.json entry; refusing to overwrite interrupted evidence")
        monitor = PressureMonitor()
        run_lease_soak(directory, binary, seconds, None, monitor, directory_name)
        check_guard_failure(out)
        evidence = verify_run_directory(directory, binary_sha, seconds, False, monitor)
        check_guard_failure(out)
        new_entry = {**evidence, "pressure_checks": monitor.checks}
        validate_progress_entry(new_entry, seconds, directory_name, False,
                                f"progress.json {directory_name}")
        if (len(progress["stages"]) >= len(STAGE_CHOICES)
                or STAGE_CHOICES[len(progress["stages"])] != seconds):
            raise StageError(f"{directory_name}: progress stages are not in canonical order")
        progress["stages"].append(new_entry)
        progress["through"] = args.through
        write_progress(out, progress)
        recorded[seconds] = new_entry
    if hash_binary(binary) != binary_sha:
        raise StageError("--binary changed during staged soak")
    if previous is not None and hash_binary(previous) != previous_sha:
        raise StageError("--previous changed during compatibility precheck")
    check_guard_failure(out)
    return {
        "status": "COMPLETE",
        "binary": str(binary),
        "binary_sha256": binary_sha,
        "through": args.through,
        "progress": str(out / PROGRESS_NAME),
        "stages": progress["stages"],
        "compat": progress.get("compat"),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path,
                        help="candidate tinycorgi binary to soak")
    parser.add_argument("--out", required=True, type=Path,
                        help="new or resumable evidence directory")
    parser.add_argument("--through", type=int, choices=STAGE_CHOICES,
                        default=DEFAULT_THROUGH,
                        help="final stage duration in seconds (default: 60)")
    parser.add_argument("--previous", type=Path,
                        help="optional previous binary for the compatibility precheck")
    args = parser.parse_args(argv)
    global _received_signal
    _received_signal = None
    previous_handlers = install_signal_handlers()
    try:
        report = run_driver(args)
    except Interrupted as error:
        print(json.dumps({"status": "INCOMPLETE", "reasons": [shorten(error)]},
                         indent=2, sort_keys=True))
        return 3
    except bench_limits.ResourceLimit as error:
        print(json.dumps({"status": "INCOMPLETE",
                          "reasons": [f"pressure guard: {shorten(error)}"]},
                         indent=2, sort_keys=True))
        return 3
    except KeyboardInterrupt:
        print(json.dumps({"status": "INCOMPLETE",
                          "reasons": ["interrupted by keyboard"]},
                         indent=2, sort_keys=True))
        return 130
    except (StageError, OSError, subprocess.SubprocessError, ValueError, TypeError) as error:
        print(json.dumps({"status": "INCOMPLETE", "reasons": [shorten(error)]},
                         indent=2, sort_keys=True))
        return 3
    finally:
        if _active_process is not None:
            terminate_process(_active_process)
        restore_signal_handlers(previous_handlers)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

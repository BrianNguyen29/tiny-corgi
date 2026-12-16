#!/usr/bin/env python3
"""Paired Linux TUI on/off overhead smoke over an isolated private daemon.

The CLI accepts ``--binary PATH --out DIR --pairs N --order ORDER`` and
writes ``DIR/evidence.json`` for every outcome, including assertion failures,
timeouts and interrupts. Runs use ``bench_limits.guard_harness()`` before any
load, an isolated private daemon in ``/dev/shm``, the shared guard slice when
present, and always stop/drain cleanup. ``--pairs`` accepts 1..50 (default 5)
and ``--order`` accepts ``off-on``, ``on-off`` or ``off-off`` (default
``off-on``). ``off-off`` is an A/A control: two sequential equal blocks of
managed jobs (arms ``off`` and ``off2``) with no TUI and no required TUI
metrics.

Matched arms run short managed jobs with a distinct explicit
``TINYCORGI_SESSION`` per job. The TUI arm keeps ``tinycorgi top`` attached to a
real PTY slave (stdin and stdout) while draining output into bounded memory and
stops it with Ctrl+C or ``q``. Job latency comes from the opt-in job trace when
present, otherwise the sample is clearly labelled as elapsed wall time. JSON
reports p95, both arm admission p95 values, TUI peak RSS, TUI CPU and explicit
limits; missing or malformed evidence marks the run INCOMPLETE.
"""

import argparse
import contextlib
import fcntl
import hashlib
import json
import math
import os
import pty
import runpy
import signal
import struct
import subprocess
import sys
import tempfile
import termios
import threading
import time
from pathlib import Path

import bench_limits

_c = runpy.run_path(str(Path(__file__).with_name("lease-contention.py")))
Deadline = _c["Deadline"]
ContentionError = _c["ContentionError"]
CheckFailure = _c["CheckFailure"]
SmokeTimeout = _c["SmokeTimeout"]
require = _c["require"]
Context = _c["Context"]
HOST_CONFIG = _c["HOST_CONFIG"]
prepare_env = _c["prepare_env"]
shared_slice_name = _c["shared_slice_name"]
sha256_file = _c["sha256_file"]
write_evidence = _c["write_evidence"]
start_daemon = _c["start_daemon"]
cleanup_resources = _c["cleanup_resources"]
terminate_process = _c["terminate_process"]
launch_client = _c["launch_client"]
wait_client = _c["wait_client"]
load_trace = _c["load_trace"]
child_env = _c["child_env"]
trace_path = _c["trace_path"]
rel = _c["rel"]
read_log_tail = _c["read_log_tail"]
TERMINATE_GRACE_SECS = _c["TERMINATE_GRACE_SECS"]

SCHEMA = "tinycorgi.top-overhead"
SCHEMA_VERSION = 1
DEFAULT_TIMEOUT_SECS = 60
MIN_TIMEOUT_SECS = 10
MAX_TIMEOUT_SECS = 300
PAIRS = 5
DEFAULT_PAIRS = PAIRS
MIN_PAIRS = 1
MAX_PAIRS = 50
ORDERS = ("off-on", "on-off", "off-off")
DEFAULT_ORDER = "off-on"
ARM_ORDERS = {
    "off-on": ("off", "on"),
    "on-off": ("on", "off"),
    "off-off": ("off", "off2"),
}
TUI_ARMS = frozenset({"on"})
SHORT_JOB_SLEEP_SECS = 0.05
JOB_TIMEOUT_SECS = 5.0
TOP_STARTUP_SECS = 5.0
TOP_STOP_GRACE_SECS = 3.0
MAX_PTY_OUTPUT_BYTES = 64 * 1024
LIMIT_P95_OVERHEAD_MS = 200.0
LIMIT_TUI_RSS_MIB = 128.0
LIMIT_TUI_CPU_PCT = 50.0
CLEAN_STOP_CODES = (0, 130, -signal.SIGINT)

_cleanup_in_progress = False


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT_SECS,
        help="overall bounded run timeout in seconds",
    )
    parser.add_argument(
        "--pairs",
        type=int,
        default=DEFAULT_PAIRS,
        help=f"paired samples per arm ({MIN_PAIRS}..{MAX_PAIRS})",
    )
    parser.add_argument(
        "--order",
        choices=ORDERS,
        default=DEFAULT_ORDER,
        help="arm execution order",
    )
    return parser


def parse_args(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if not MIN_TIMEOUT_SECS <= args.timeout <= MAX_TIMEOUT_SECS:
        parser.error(
            f"--timeout must be between {MIN_TIMEOUT_SECS} and {MAX_TIMEOUT_SECS} seconds"
        )
    if not MIN_PAIRS <= args.pairs <= MAX_PAIRS:
        parser.error(f"--pairs must be between {MIN_PAIRS} and {MAX_PAIRS}")
    if not args.binary.is_file():
        parser.error(f"--binary is not a file: {args.binary}")
    args.binary = args.binary.resolve()
    args.out = args.out.resolve()
    if args.out.exists():
        parser.error(f"--out must be a new directory: {args.out}")
    return args


def limits(pairs=PAIRS, order=DEFAULT_ORDER):
    return {
        "sample_pairs": pairs,
        "order": order,
        "max_p95_overhead_ms": LIMIT_P95_OVERHEAD_MS,
        "max_tui_rss_mib": LIMIT_TUI_RSS_MIB,
        "max_tui_cpu_pct": LIMIT_TUI_CPU_PCT,
        "max_pty_output_bytes": MAX_PTY_OUTPUT_BYTES,
    }


def arms_for_order(order):
    return list(dict.fromkeys(ARM_ORDERS.get(order, ARM_ORDERS[DEFAULT_ORDER])))


def new_report(args, binary_digest):
    pairs = getattr(args, "pairs", PAIRS)
    order = getattr(args, "order", DEFAULT_ORDER)
    return {
        "schema": SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "tool": "top-overhead",
        "binary": str(args.binary),
        "binary_sha256": binary_digest,
        "config_sha256": hashlib.sha256(HOST_CONFIG.encode("utf-8")).hexdigest(),
        "guarded": bool(bench_limits.guarded()),
        "timeout_secs": args.timeout,
        "order": order,
        "arm_order": list(ARM_ORDERS.get(order, ARM_ORDERS[DEFAULT_ORDER])),
        "started_unix_s": round(time.time(), 3),
        "finished_unix_s": None,
        "duration_ms": None,
        "status": "INCOMPLETE",
        "timed_out": False,
        "stage": "init",
        "error": None,
        "error_stage": None,
        "slice": None,
        "shared_slice": False,
        "daemon": None,
        "limits": limits(pairs, order),
        "arms": {
            arm: {"samples": [], "summary": None} for arm in arms_for_order(order)
        },
        "comparison": None,
        "tui": None,
        "missing_evidence": [],
        "limit_failures": [],
        "cleanup": None,
    }


def _number(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def _nonnegative_number(value):
    return _number(value) and value >= 0


def _exceeds(value, limit):
    return _number(value) and value > limit


def percentile(values, fraction=0.95):
    """Nearest-rank percentile, `None` for an empty sample."""
    ordered = sorted(values)
    if not ordered:
        return None
    rank = max(1, math.ceil(fraction * len(ordered)))
    return ordered[rank - 1]


def report_pair_count(report):
    record = report.get("limits") if isinstance(report, dict) else None
    if not isinstance(record, dict):
        record = {}
    pairs = record.get("sample_pairs", PAIRS)
    if type(pairs) is not int or not MIN_PAIRS <= pairs <= MAX_PAIRS:
        return PAIRS
    return pairs


def _report_order(report):
    if not isinstance(report, dict):
        return DEFAULT_ORDER
    order = report.get("order")
    if order is None:
        record = report.get("limits")
        if isinstance(record, dict):
            order = record.get("order", DEFAULT_ORDER)
    return DEFAULT_ORDER if order is None else order


def report_arm_order(report):
    order = _report_order(report)
    return ARM_ORDERS.get(order, ARM_ORDERS[DEFAULT_ORDER])


def comparison_arm_names(report):
    order = _report_order(report)
    if order == "off-off":
        return ("off", "off2")
    return ("off", "on")


def _index_counts(rows):
    counts = {}
    invalid = []
    if not isinstance(rows, list):
        return counts, invalid
    for row in rows:
        index = row.get("index") if isinstance(row, dict) else None
        if type(index) is not int or index < 1:
            invalid.append(index)
            continue
        counts[index] = counts.get(index, 0) + 1
    return counts, invalid


class BoundedDrain:
    """Drain PTY output while retaining at most ``limit`` trailing bytes."""

    def __init__(self, limit=MAX_PTY_OUTPUT_BYTES):
        if limit < 1:
            raise ValueError("limit must be positive")
        self.limit = int(limit)
        self._lock = threading.Lock()
        self._tail = bytearray()
        self._total = 0
        self._digest = hashlib.sha256()

    def feed(self, chunk):
        if not chunk:
            return
        with self._lock:
            self._total += len(chunk)
            self._digest.update(chunk)
            self._tail.extend(chunk)
            if len(self._tail) > self.limit:
                del self._tail[: len(self._tail) - self.limit]

    def stats(self):
        with self._lock:
            return {
                "output_bytes": self._total,
                "output_retained_bytes": len(self._tail),
                "output_sha256": self._digest.hexdigest(),
            }

    def tail(self):
        with self._lock:
            return bytes(self._tail)


def pump_fd(fd, drain, stop_event):
    while not stop_event.is_set():
        try:
            chunk = os.read(fd, 65536)
        except BlockingIOError:
            stop_event.wait(0.02)
            continue
        except OSError:
            break
        if not chunk:
            break
        drain.feed(chunk)


def _child_tty():
    os.setsid()
    fcntl.ioctl(0, termios.TIOCSCTTY, 0)


def start_tui(ctx):
    master_fd, slave_fd = pty.openpty()
    log_path = Path(ctx.out) / "tui-stderr.log"
    try:
        with contextlib.suppress(OSError):
            fcntl.ioctl(
                slave_fd,
                termios.TIOCSWINSZ,
                struct.pack("HHHH", 40, 120, 0, 0),
            )
        log = log_path.open("ab")
    except BaseException:
        os.close(slave_fd)
        os.close(master_fd)
        raise
    argv = [str(ctx.binary), "top"]
    env = child_env(ctx, session="top-overhead-tui")
    try:
        process = subprocess.Popen(
            argv,
            cwd=ctx.root,
            env=env,
            stdin=slave_fd,
            stdout=slave_fd,
            stderr=log,
            preexec_fn=_child_tty,
            close_fds=True,
        )
    except BaseException:
        log.close()
        os.close(slave_fd)
        os.close(master_fd)
        raise
    os.close(slave_fd)
    with contextlib.suppress(OSError):
        os.set_blocking(master_fd, False)
    drain = BoundedDrain()
    stop_event = threading.Event()
    thread = threading.Thread(
        target=pump_fd, args=(master_fd, drain, stop_event), daemon=True
    )
    thread.start()
    record = {
        "label": "tui",
        "process": process,
        "log": log,
        "log_path": log_path,
        "log_file": rel(ctx, log_path),
        "argv": argv,
        "started_at": time.monotonic(),
        "finished_at": None,
        "client_exit": None,
        "master_fd": master_fd,
        "drain": drain,
        "stop_event": stop_event,
        "thread": thread,
        "stop": None,
    }
    ctx.clients.append(record)
    return record


def wait_for_tui_output(ctx, top):
    stop_at = time.monotonic() + min(TOP_STARTUP_SECS, ctx.deadline.remaining())
    while True:
        code = top["process"].poll()
        if code is not None:
            tail = read_log_tail(top["log_path"])[-300:]
            raise ContentionError(
                f"top exited before rendering (exit {code}): {tail}"
            )
        if top["drain"].stats()["output_bytes"] > 0:
            return
        now = time.monotonic()
        if now >= stop_at:
            raise ContentionError("top produced no PTY output before startup deadline")
        time.sleep(min(0.05, max(0.0, stop_at - now)))


def proc_usage(pid, proc_root=Path("/proc")):
    path = Path(proc_root) / str(pid) / "stat"
    try:
        text = path.read_text(encoding="utf-8")
        fields = text.rsplit(")", 1)[1].split()
        ticks = int(fields[11]) + int(fields[12])
        rss_kib = int(fields[21]) * os.sysconf("SC_PAGE_SIZE") // 1024
    except (OSError, ValueError, IndexError) as error:
        raise ContentionError(f"cannot read {path}: {type(error).__name__}: {error}") from error
    if ticks < 0 or rss_kib < 0:
        raise ContentionError(f"negative usage in {path}")
    return {"cpu_ticks": ticks, "rss_kib": rss_kib}


def read_tui_usage(pid, proc_root=Path("/proc")):
    try:
        return time.monotonic(), proc_usage(pid, proc_root), None
    except ContentionError as error:
        return None, None, str(error)


def summarize_readings(readings, clk_tck):
    base = {
        "rss_peak_kib": None,
        "rss_peak_mib": None,
        "cpu_time_ms": None,
        "cpu_pct": None,
        "samples": len(readings),
    }
    if len(readings) < 2:
        return {**base, "error": "insufficient TUI proc samples"}
    first_t, first = readings[0]
    last_t, last = readings[-1]
    elapsed = last_t - first_t
    if elapsed <= 0 or clk_tck <= 0:
        return {**base, "error": "invalid TUI measurement interval"}
    delta = last["cpu_ticks"] - first["cpu_ticks"]
    if delta < 0:
        return {**base, "error": "TUI CPU ticks moved backwards"}
    rss_peak = max(entry["rss_kib"] for _, entry in readings)
    return {
        "rss_peak_kib": rss_peak,
        "rss_peak_mib": round(rss_peak / 1024.0, 3),
        "cpu_time_ms": round(delta * 1000.0 / clk_tck, 3),
        "cpu_pct": round(delta / clk_tck / elapsed * 100.0, 3),
        "samples": len(readings),
        "error": None,
    }


def summarize_tui(top, readings, stop, metrics_error):
    try:
        clk_tck = os.sysconf("SC_CLK_TCK")
    except (ValueError, OSError):
        clk_tck = 0
    usage = summarize_readings(readings, clk_tck)
    error = usage.pop("error", None)
    if metrics_error:
        error = metrics_error if not error else f"{error}; {metrics_error}"
    output = top["drain"].stats()
    return {
        "pid": top["process"].pid,
        "argv": top["argv"],
        "log_file": top.get("log_file"),
        "output_bytes": output["output_bytes"],
        "output_retained_bytes": output["output_retained_bytes"],
        "output_sha256": output["output_sha256"],
        "stop": stop,
        "metrics_error": error,
        **usage,
    }


def _wait_exit(process, timeout):
    try:
        return process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        return None


def stop_tui(top):
    process = top["process"]
    code = process.poll()
    if code is not None:
        stop = {"mode": "already-exited", "exit_code": code}
    else:
        stop = None
        for mode, payload in (("ctrl-c", b"\x03"), ("q", b"q")):
            fd = top.get("master_fd")
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.write(fd, payload)
            code = _wait_exit(process, TOP_STOP_GRACE_SECS)
            if code is not None:
                stop = {"mode": mode, "exit_code": code}
                break
        if stop is None:
            code = terminate_process(process, TERMINATE_GRACE_SECS)
            stop = {"mode": "terminated", "exit_code": code}
    top["client_exit"] = stop["exit_code"]
    top["finished_at"] = time.monotonic()
    top["stop"] = stop
    return stop


def close_tui_pty(top):
    stop_event = top.get("stop_event")
    if stop_event is not None:
        stop_event.set()
    thread = top.get("thread")
    if thread is not None:
        thread.join(timeout=2.0)
    fd = top.get("master_fd")
    if fd is not None:
        with contextlib.suppress(OSError):
            os.close(fd)
        top["master_fd"] = None


def short_workload():
    return [sys.executable, "-c", f"import time; time.sleep({SHORT_JOB_SLEEP_SECS})"]


def sample_job(ctx, arm, index):
    label = f"{arm}-{index:02d}"
    session = f"top-overhead-{arm}-{index}"
    trace_file = trace_path(ctx, label)
    record = launch_client(ctx, label, session, None, short_workload(), trace_file)
    code = wait_client(ctx, record, JOB_TIMEOUT_SECS, label)
    elapsed_ms = round((record["finished_at"] - record["started_at"]) * 1000.0, 3)
    require(code == 0, f"{label}: managed job exited {code}")
    sample = {
        "index": index,
        "label": label,
        "session": session,
        "exit_code": code,
        "elapsed_ms": elapsed_ms,
        "latency_ms": elapsed_ms,
        "timing_source": "elapsed",
        "trace_file": rel(ctx, trace_file),
        "log_file": rel(ctx, record["log_path"]),
    }
    try:
        trace = load_trace(trace_file, label, expected_exit=0)
    except CheckFailure as error:
        sample["trace_error"] = str(error)
    else:
        sample["lease_id"] = trace["lease_id"]
        sample["latency_ms"] = float(trace["client_finished_ms"])
        sample["timing_source"] = "trace"
        request = trace.get("request_us")
        grant = trace.get("grant_us")
        if (type(request) is int and type(grant) is int
                and 0 <= request <= grant < 2**63
                and request // 1000 == trace["request_ms"]
                and grant // 1000 == trace["grant_ms"]):
            sample["admission_us"] = grant - request
    return sample


def summarize_arm(rows):
    latencies = [
        float(row["latency_ms"])
        for row in rows
        if isinstance(row, dict) and _number(row.get("latency_ms"))
    ]
    admissions = [
        row["admission_us"]
        for row in rows
        if isinstance(row, dict)
        and type(row.get("admission_us")) is int
        and row["admission_us"] >= 0
    ]
    sources = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        source = row.get("timing_source")
        if isinstance(source, str):
            sources[source] = sources.get(source, 0) + 1
    sessions = [
        row.get("session")
        for row in rows
        if isinstance(row, dict) and isinstance(row.get("session"), str)
    ]
    counts, _ = _index_counts(rows)
    return {
        "count": len(rows),
        "sessions_distinct": len(set(sessions)) == len(sessions),
        "distinct_sessions": len(set(sessions)),
        "duplicate_indices": sorted(
            index for index, count in counts.items() if count > 1
        ),
        "timing_sources": sources,
        "p50_ms": percentile(latencies, 0.5),
        "p95_ms": percentile(latencies, 0.95),
        "p99_ms": percentile(latencies, 0.99),
        "admission_samples": len(admissions),
        "admission_p50_us": percentile(admissions, 0.5),
        "admission_p95_us": percentile(admissions, 0.95),
        "admission_p99_us": percentile(admissions, 0.99),
        "min_ms": min(latencies) if latencies else None,
        "max_ms": max(latencies) if latencies else None,
    }


def _infer_arm_name(rows, fallback):
    labels = set()
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, dict):
                continue
            label = row.get("label")
            if isinstance(label, str) and "-" in label:
                labels.add(label.split("-", 1)[0])
    if len(labels) == 1:
        name = next(iter(labels))
        if name:
            return name
    return fallback


def compare_arms(off_rows, on_rows, arm_names=None):
    if not isinstance(off_rows, list) or not isinstance(on_rows, list):
        return None
    if not off_rows or not on_rows:
        return None
    if arm_names is None:
        first_name = _infer_arm_name(off_rows, "off")
        second_name = _infer_arm_name(on_rows, "on")
    else:
        first_name, second_name = arm_names
    if first_name == second_name:
        second_name = "on" if first_name != "on" else "off"
    off_counts, _ = _index_counts(off_rows)
    on_counts, _ = _index_counts(on_rows)
    off_rows_by_index = {}
    for row in off_rows:
        if not isinstance(row, dict):
            continue
        index = row.get("index")
        if type(index) is int and index >= 1 and index not in off_rows_by_index:
            off_rows_by_index[index] = row
    on_rows_by_index = {}
    for row in on_rows:
        if not isinstance(row, dict):
            continue
        index = row.get("index")
        if type(index) is int and index >= 1 and index not in on_rows_by_index:
            on_rows_by_index[index] = row
    off = {}
    for index, row in off_rows_by_index.items():
        value = row.get("latency_ms")
        if not _number(value):
            return None
        off[index] = float(value)
    on = {}
    for index, row in on_rows_by_index.items():
        value = row.get("latency_ms")
        if not _number(value):
            return None
        on[index] = float(value)
    keys = sorted(set(off) & set(on))
    if not keys:
        return None
    off_values = [off[key] for key in keys]
    on_values = [on[key] for key in keys]
    deltas = [round(on[key] - off[key], 3) for key in keys]
    off_p95 = percentile(off_values, 0.95)
    on_p95 = percentile(on_values, 0.95)
    if off_p95 is None or on_p95 is None:
        return None

    def admission_p95(rows_by_index):
        values = []
        for key in keys:
            admission = rows_by_index[key].get("admission_us")
            if type(admission) is not int or admission < 0:
                return None
            values.append(admission)
        return percentile(values, 0.95)

    first_admission_p95 = admission_p95(off_rows_by_index)
    second_admission_p95 = admission_p95(on_rows_by_index)
    if first_admission_p95 is not None and second_admission_p95 is not None:
        admission_change = second_admission_p95 - first_admission_p95
    else:
        admission_change = None
    p95_delta = round(on_p95 - off_p95, 3)
    return {
        "arm_a": first_name,
        "arm_b": second_name,
        "pairs": len(keys),
        f"{first_name}_p95_ms": off_p95,
        f"{second_name}_p95_ms": on_p95,
        "first_p95_ms": off_p95,
        "second_p95_ms": on_p95,
        "p95_overhead_ms": p95_delta,
        "p95_delta_ms": p95_delta,
        f"{first_name}_admission_p95_us": first_admission_p95,
        f"{second_name}_admission_p95_us": second_admission_p95,
        "first_admission_p95_us": first_admission_p95,
        "second_admission_p95_us": second_admission_p95,
        "admission_p95_change_us": admission_change,
        "admission_p95_delta_us": admission_change,
        "admission_p95_overhead_us": admission_change,
        "paired_delta_p50_ms": percentile(deltas, 0.5),
        "paired_delta_p95_ms": percentile(deltas, 0.95),
        "paired_deltas_ms": deltas,
        "missing_pairs": sorted(set(off) ^ set(on)),
        f"{first_name}_missing_indices": sorted(set(on) - set(off)),
        f"{second_name}_missing_indices": sorted(set(off) - set(on)),
        f"{first_name}_duplicate_indices": sorted(
            index for index, count in off_counts.items() if count > 1
        ),
        f"{second_name}_duplicate_indices": sorted(
            index for index, count in on_counts.items() if count > 1
        ),
    }


def sample_on_arm(ctx, report):
    pairs = report_pair_count(report)
    rows = report["arms"]["on"]["samples"]
    top = start_tui(ctx)
    readings = []
    metrics_error = None
    try:
        wait_for_tui_output(ctx, top)
        stamp, usage, error = read_tui_usage(top["process"].pid)
        if error and metrics_error is None:
            metrics_error = error
        if usage is not None:
            readings.append((stamp, usage))
        for index in range(1, pairs + 1):
            code = top["process"].poll()
            if code is not None:
                raise ContentionError(
                    f"top exited before on-arm sample {index} (exit {code})"
                )
            rows.append(sample_job(ctx, "on", index))
            report["arms"]["on"]["summary"] = summarize_arm(rows)
            stamp, usage, error = read_tui_usage(top["process"].pid)
            if error and metrics_error is None:
                metrics_error = error
            if usage is not None:
                readings.append((stamp, usage))
        code = top["process"].poll()
        if code is not None:
            raise ContentionError(f"top exited during on-arm sampling (exit {code})")
    finally:
        stop = stop_tui(top)
        report["arms"]["on"]["summary"] = summarize_arm(rows)
        report["tui"] = summarize_tui(top, readings, stop, metrics_error)
        close_tui_pty(top)
    return rows


def missing_evidence(report):
    if not isinstance(report, dict):
        return ["report"]
    missing = []
    order = report.get("order")
    limits_record = report.get("limits")
    if order is None and isinstance(limits_record, dict):
        order = limits_record.get("order", DEFAULT_ORDER)
    if order is None:
        order = DEFAULT_ORDER
    if order not in ARM_ORDERS:
        missing.append(f"order:{order}")
        order = DEFAULT_ORDER
    if limits_record is not None:
        if not isinstance(limits_record, dict):
            missing.append("limits")
        else:
            if limits_record.get("order") != order:
                missing.append("limits:order")
            candidate_pairs = limits_record.get("sample_pairs")
            if (
                type(candidate_pairs) is not int
                or not MIN_PAIRS <= candidate_pairs <= MAX_PAIRS
            ):
                missing.append("limits:sample_pairs")
    pairs = report_pair_count(report)
    expected_arm_order = ARM_ORDERS[order]
    arm_order_record = report.get("arm_order")
    if arm_order_record is not None and arm_order_record != list(expected_arm_order):
        missing.append("arm_order")
    expected_arms = list(dict.fromkeys(expected_arm_order))
    arms = report.get("arms")
    if not isinstance(arms, dict):
        missing.append("arms")
        arms = {}
    expected_indices = set(range(1, pairs + 1))
    samples_by_arm = {}
    for arm in expected_arms:
        entry = arms.get(arm)
        if not isinstance(entry, dict):
            missing.append(f"{arm}_arm")
            samples_by_arm[arm] = []
            missing.append(f"{arm}_samples:0/{pairs}")
            continue
        rows = entry.get("samples")
        if not isinstance(rows, list):
            missing.append(f"{arm}_samples")
            rows = []
        samples_by_arm[arm] = rows
        if len(rows) != pairs:
            missing.append(f"{arm}_samples:{len(rows)}/{pairs}")
        summary = entry.get("summary")
        if (
            not isinstance(summary, dict)
            or summary.get("count") != len(rows)
            or (
                rows
                and (
                    not _number(summary.get("p95_ms"))
                    or not _number(summary.get("admission_p95_us"))
                )
            )
        ):
            missing.append(f"{arm}_summary")
        counts, invalid = _index_counts(rows)
        missing_indices = sorted(expected_indices - set(counts))
        extra_indices = sorted(set(counts) - expected_indices)
        duplicate_indices = sorted(
            index for index, count in counts.items() if count > 1
        )
        if missing_indices or extra_indices or invalid:
            missing.append(
                f"{arm}_indices:missing={missing_indices},"
                f"extra={extra_indices},invalid={len(invalid)}"
            )
        if duplicate_indices:
            missing.append(f"{arm}_duplicate_indices:{duplicate_indices}")
    rows = []
    malformed_rows = 0
    for arm in expected_arms:
        for row in samples_by_arm[arm]:
            if isinstance(row, dict):
                rows.append(row)
            else:
                malformed_rows += 1
    if malformed_rows:
        missing.append("malformed_rows")
    leases = [row.get("lease_id") for row in rows]
    if (any(not isinstance(lease, str) or not lease.startswith("tc_") for lease in leases)
            or len(set(leases)) != len(rows)
            or any(row.get("timing_source") != "trace" for row in rows)):
        missing.append("distinct_managed_leases")
    if any(type(row.get("admission_us")) is not int or row["admission_us"] < 0 for row in rows):
        missing.append("admission_timing")
    sessions = [row.get("session") for row in rows]
    if (
        any(not isinstance(session, str) or not session for session in sessions)
        or len(set(sessions)) != len(sessions)
    ):
        missing.append("sessions_not_distinct")
    labels = [row.get("label") for row in rows]
    if (
        any(not isinstance(label, str) or not label for label in labels)
        or len(set(labels)) != len(labels)
    ):
        missing.append("labels_not_distinct")
    if any(
        not _number(row.get("latency_ms")) or row["latency_ms"] < 0
        for row in rows
    ):
        missing.append("latency_timing")
    comparison = report.get("comparison")
    if not isinstance(comparison, dict):
        missing.append("comparison")
    else:
        if not _number(comparison.get("p95_overhead_ms")):
            missing.append("comparison:p95_overhead_ms")
        if type(comparison.get("pairs")) is not int or comparison.get("pairs") != pairs:
            missing.append("comparison:pairs")
        for arm in expected_arms:
            if not _number(comparison.get(f"{arm}_p95_ms")):
                missing.append(f"comparison:{arm}_p95_ms")
            admission_p95 = comparison.get(f"{arm}_admission_p95_us")
            if not _nonnegative_number(admission_p95):
                missing.append(f"comparison:{arm}_admission_p95_us")
        if not _number(comparison.get("admission_p95_change_us")):
            missing.append("comparison:admission_p95_change_us")
        if not _number(comparison.get("paired_delta_p50_ms")) or not _number(
            comparison.get("paired_delta_p95_ms")
        ):
            missing.append("comparison:paired_delta")
        deltas = comparison.get("paired_deltas_ms")
        if not isinstance(deltas, list) or any(not _number(item) for item in deltas):
            missing.append("comparison:paired_deltas_ms")
    needs_tui = any(arm in TUI_ARMS for arm in expected_arms)
    tui = report.get("tui")
    if needs_tui or tui is not None:
        if not isinstance(tui, dict):
            missing.append("tui")
        else:
            if not _number(tui.get("output_bytes")) or tui["output_bytes"] <= 0:
                missing.append("tui_output")
            if not _number(tui.get("rss_peak_mib")):
                missing.append("tui_rss")
            if not _number(tui.get("cpu_pct")):
                missing.append("tui_cpu")
            stop = tui.get("stop")
            if (
                not isinstance(stop, dict)
                or stop.get("mode") not in ("ctrl-c", "q")
                or stop.get("exit_code") not in CLEAN_STOP_CODES
            ):
                missing.append("tui_stop")
    cleanup = report.get("cleanup")
    if not isinstance(cleanup, dict):
        missing.append("cleanup")
    elif not isinstance(cleanup.get("errors"), list) or cleanup.get("errors"):
        missing.append("cleanup_errors")
    daemon = report.get("daemon")
    if (
        not isinstance(daemon, dict)
        or type(daemon.get("pid")) is not int
        or not isinstance(daemon.get("log_file"), str)
    ):
        missing.append("daemon")
    return missing


def limit_failures(report):
    failures = []
    comparison = report.get("comparison") if isinstance(report, dict) else None
    if not isinstance(comparison, dict):
        comparison = {}
    p95 = comparison.get("p95_overhead_ms")
    if _exceeds(p95, LIMIT_P95_OVERHEAD_MS):
        failures.append(f"p95_overhead_ms {p95} > {LIMIT_P95_OVERHEAD_MS}")
    tui = report.get("tui") if isinstance(report, dict) else None
    if not isinstance(tui, dict):
        tui = {}
    rss = tui.get("rss_peak_mib")
    if _exceeds(rss, LIMIT_TUI_RSS_MIB):
        failures.append(f"rss_peak_mib {rss} > {LIMIT_TUI_RSS_MIB}")
    cpu = tui.get("cpu_pct")
    if _exceeds(cpu, LIMIT_TUI_CPU_PCT):
        failures.append(f"cpu_pct {cpu} > {LIMIT_TUI_CPU_PCT}")
    return failures


def execute_smoke(args, report):
    global _cleanup_in_progress
    deadline = Deadline(args.timeout)
    shared = shared_slice_name()
    with tempfile.TemporaryDirectory(dir="/dev/shm", prefix="topoverhead") as tmp:
        root = Path(tmp)
        report["stage"] = "prepare_env"
        env = prepare_env(root)
        config = root / "host.toml"
        config.write_text(HOST_CONFIG, encoding="utf-8")
        slice_name = env["TINYCORGI_SLICE"]
        report["slice"] = slice_name
        report["shared_slice"] = shared is not None
        ctx = Context(args.binary, root, args.out, env, config, deadline)
        report["stage"] = "guard_slice"
        bench_limits.guard_slice(slice_name)
        daemon = None
        try:
            report["stage"] = "start_daemon"
            daemon = start_daemon(args.binary, root, config, env, args.out, deadline)
            report["daemon"] = {
                "pid": daemon["process"].pid,
                "log_file": rel(ctx, daemon["log_path"]),
            }
            pairs = report_pair_count(report)
            for arm in report_arm_order(report):
                report["stage"] = f"{arm}_arm"
                if arm in TUI_ARMS:
                    sample_on_arm(ctx, report)
                else:
                    rows = report["arms"][arm]["samples"]
                    for index in range(1, pairs + 1):
                        rows.append(sample_job(ctx, arm, index))
                        report["arms"][arm]["summary"] = summarize_arm(rows)
            first_arm, second_arm = comparison_arm_names(report)
            report["comparison"] = compare_arms(
                report["arms"][first_arm]["samples"],
                report["arms"][second_arm]["samples"],
                arm_names=(first_arm, second_arm),
            )
            report["stage"] = "complete"
        except BaseException:
            report["error_stage"] = report.get("stage")
            raise
        finally:
            report["stage"] = "cleanup"
            _cleanup_in_progress = True
            try:
                cleanup = cleanup_resources(ctx.clients, daemon, slice_name)
            finally:
                _cleanup_in_progress = False
            report["cleanup"] = cleanup


def _terminate_on_signal(signum, _frame):
    if _cleanup_in_progress:
        return
    raise SystemExit(128 + signum)


def main(argv=None):
    args = parse_args(argv)
    bench_limits.guard_harness()
    try:
        args.out.mkdir(mode=0o700)
    except OSError as error:
        build_parser().error(f"cannot create --out {args.out}: {error}")
    report = new_report(args, sha256_file(args.binary))
    started = time.monotonic()
    signal.signal(signal.SIGTERM, _terminate_on_signal)
    exit_code = 3
    aborted = None
    timed_out = False
    try:
        execute_smoke(args, report)
    except SmokeTimeout as error:
        aborted = f"timeout: {error}"
        timed_out = True
        exit_code = 3
    except CheckFailure as error:
        aborted = f"check failed: {error}"
        exit_code = 1
    except KeyboardInterrupt:
        aborted = "interrupted by SIGINT"
        exit_code = 130
    except SystemExit as error:
        code = error.code if isinstance(error.code, int) else 1
        aborted = (
            f"terminated by signal ({code})"
            if code >= 128
            else f"system exit ({code})"
        )
        exit_code = code
    except (
        ContentionError,
        bench_limits.ResourceLimit,
        OSError,
        subprocess.SubprocessError,
    ) as error:
        aborted = f"harness error: {type(error).__name__}: {error}"
        exit_code = 3
    except Exception as error:
        aborted = f"unexpected error: {type(error).__name__}: {error}"
        exit_code = 3
    report["finished_unix_s"] = round(time.time(), 3)
    report["duration_ms"] = round((time.monotonic() - started) * 1000, 1)
    missing = missing_evidence(report)
    failures = limit_failures(report)
    report["missing_evidence"] = missing
    report["limit_failures"] = failures
    if aborted is not None:
        report["error"] = aborted
        report["error_stage"] = report.get("error_stage") or report.get("stage")
        report["timed_out"] = timed_out
        report["status"] = "FAIL" if exit_code == 1 else "INCOMPLETE"
    elif missing:
        report["error"] = "missing evidence: " + "; ".join(missing)
        report["error_stage"] = report.get("error_stage") or report.get("stage")
        report["status"] = "INCOMPLETE"
        exit_code = 3
    elif failures:
        report["error"] = "limit exceeded: " + "; ".join(failures)
        report["error_stage"] = report.get("error_stage") or report.get("stage")
        report["status"] = "FAIL"
        exit_code = 1
    else:
        report["error"] = None
        report["status"] = "PASS"
        exit_code = 0
    try:
        evidence_path = write_evidence(args.out, report)
    except OSError as error:
        print(f"[top-overhead] cannot write evidence: {error}", file=sys.stderr)
        return 3 if exit_code == 0 else exit_code
    limits_record = report.get("limits")
    if not isinstance(limits_record, dict):
        limits_record = {}
    comparison = report.get("comparison")
    if not isinstance(comparison, dict):
        comparison = {}
    tui = report.get("tui")
    if not isinstance(tui, dict):
        tui = {}
    summary = {
        "status": report["status"],
        "timed_out": report["timed_out"],
        "error": report["error"],
        "missing_evidence": missing,
        "limit_failures": failures,
        "order": report.get("order"),
        "sample_pairs": limits_record.get("sample_pairs"),
        "p95_overhead_ms": comparison.get("p95_overhead_ms"),
        "tui_rss_peak_mib": tui.get("rss_peak_mib"),
        "tui_cpu_pct": tui.get("cpu_pct"),
        "evidence": str(evidence_path),
    }
    print(json.dumps(summary))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())

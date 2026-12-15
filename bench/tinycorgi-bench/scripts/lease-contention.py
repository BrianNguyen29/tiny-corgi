#!/usr/bin/env python3
"""Bounded Linux multi-agent lease contention smoke over a real daemon.

The CLI accepts ``--binary PATH --out DIR`` and writes ``DIR/evidence.json`` for
every outcome, including assertion failures, timeouts and interrupts. Each run
owns a private daemon state directory in ``/dev/shm`` through the fixture
``isolated_env`` helper, uses ``bench_limits.guard_harness()`` and the configured
systemd slice (``bench_limits.shared_slice()`` when the newer API is present,
otherwise the isolated fixture default), and always drains/stops the slice.

The smoke covers four checks with small sleep/gate workloads only:

* three distinct sessions contend for one host lock: one runs, two queue, one
  queued client is cancelled, and the remaining queued request completes;
* ten short sequential requests each receive a distinct lease inside a bounded
  wait, with lock handoff between requests;
* a nested PATH shim invocation inherits the outer ``TINYCORGI_LEASE`` and
  passes through to the real runner without requesting a second lease;
* no residual running jobs, queued requests or held locks remain.

On a guarded WSL host the harness first re-execs itself under the bounded guard
scope. Timeouts kill live clients and the daemon before the slice is drained.
"""

import argparse
import contextlib
import hashlib
import json
import os
import runpy
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import bench_limits

SCHEMA = "tinycorgi.lease-contention"
SCHEMA_VERSION = 1
DEFAULT_TIMEOUT_SECS = 60
MIN_TIMEOUT_SECS = 5
MAX_TIMEOUT_SECS = 300
STARTUP_TIMEOUT_SECS = 10.0
STATUS_TIMEOUT_SECS = 5.0
CONTENTION_WAIT_SECS = 8.0
QUEUE_REMOVE_SECS = 5.0
COMPLETION_WAIT_SECS = 8.0
SHORT_REQUESTS = 10
SHORT_SLEEP_SECONDS = 0.05
SHORT_REQUEST_TIMEOUT_SECS = 5.0
SHORT_REQUEST_BOUND_MS = 5000
NESTED_COMPLETION_WAIT_SECS = 8.0
RESIDUAL_WAIT_SECS = 5.0
TERMINATE_GRACE_SECS = 2.0
MAX_JSON_BYTES = 256 * 1024
MAX_LOG_TAIL_BYTES = 4096
LOCK_KEY = "host:contention85"
NESTED_LOCK_KEY = "host:contention85:nested"
TRACE_FIELDS = (
    "request_ms",
    "grant_ms",
    "workload_started_ms",
    "workload_exited_ms",
    "cleanup_finished_ms",
    "client_finished_ms",
)

_fixture = runpy.run_path(str(Path(__file__).with_name("resource-fixtures.py")))
HOST_CONFIG = _fixture["HOST_CONFIG"]
_cleanup_in_progress = False


class ContentionError(RuntimeError):
    """Harness error that makes the smoke incomplete."""


class CheckFailure(ContentionError):
    """Observed behavior violated an asserted contention invariant."""


class SmokeTimeout(ContentionError):
    """The overall bounded smoke deadline expired."""


class Deadline:
    """Monotonic bounded execution deadline."""

    def __init__(self, seconds, clock=time.monotonic):
        self.clock = clock
        self.expires_at = clock() + seconds

    def remaining(self, cap=None):
        left = self.expires_at - self.clock()
        if left <= 0:
            raise SmokeTimeout("smoke timeout exceeded")
        return min(left, cap) if cap is not None else left

    def expired(self):
        return self.expires_at <= self.clock()


class Context:
    """Mutable per-run paths, environment and live client registry."""

    def __init__(self, binary, root, out, env, config, deadline):
        self.binary = binary
        self.root = root
        self.out = out
        self.env = env
        self.config = config
        self.deadline = deadline
        self.clients = []
        self.seen_leases = set()


def isolated_env(root):
    return _fixture["isolated_env"](root)


def require(condition, message):
    if not condition:
        raise CheckFailure(message)


def shared_slice_name():
    getter = getattr(bench_limits, "shared_slice", None)
    if not callable(getter):
        return None
    try:
        value = getter()
    except (OSError, subprocess.SubprocessError, RuntimeError):
        return None
    return value if isinstance(value, str) and value else None


def prepare_env(root):
    env = dict(isolated_env(root))
    shared = shared_slice_name()
    if shared is not None:
        env["TINYCORGI_SLICE"] = shared
    require(
        isinstance(env.get("TINYCORGI_SLICE"), str) and env["TINYCORGI_SLICE"].endswith(".slice"),
        "isolated environment is missing a valid TINYCORGI_SLICE",
    )
    return env


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(65536), b""):
            digest.update(block)
    return digest.hexdigest()


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--lost-client", action="store_true",
                        help="also kill a private lease client and verify recovery under the guard")
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT_SECS,
        help="overall bounded run timeout in seconds",
    )
    return parser


def parse_args(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if not MIN_TIMEOUT_SECS <= args.timeout <= MAX_TIMEOUT_SECS:
        parser.error(
            f"--timeout must be between {MIN_TIMEOUT_SECS} and {MAX_TIMEOUT_SECS} seconds"
        )
    if not args.binary.is_file():
        parser.error(f"--binary is not a file: {args.binary}")
    args.binary = args.binary.resolve()
    args.out = args.out.resolve()
    if args.out.exists():
        parser.error(f"--out must be a new directory: {args.out}")
    return args


def new_report(args, binary_digest):
    return {
        "schema": SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "tool": "lease-contention",
        "binary": str(args.binary),
        "binary_sha256": binary_digest,
        "config_sha256": hashlib.sha256(HOST_CONFIG.encode("utf-8")).hexdigest(),
        "guarded": bool(bench_limits.guarded()),
        "timeout_secs": args.timeout,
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
        "checks": [],
        "scenarios": {},
        "residual": None,
        "cleanup": None,
    }


def write_evidence(out, report):
    target = Path(out) / "evidence.json"
    temporary = Path(out) / ".evidence.json.tmp"
    data = json.dumps(report, indent=2, ensure_ascii=False) + "\n"
    try:
        temporary.write_text(data, encoding="utf-8")
        os.replace(temporary, target)
    except BaseException:
        with contextlib.suppress(OSError):
            temporary.unlink()
        raise
    return target


def rel(ctx, path):
    try:
        return str(Path(path).relative_to(ctx.out))
    except ValueError:
        return str(path)


def close_log(log):
    if log is not None:
        with contextlib.suppress(OSError):
            log.close()


def read_log_tail(path, limit=MAX_LOG_TAIL_BYTES):
    try:
        with Path(path).open("rb") as stream:
            stream.seek(0, os.SEEK_END)
            size = stream.tell()
            stream.seek(max(0, size - limit))
            return stream.read(limit).decode("utf-8", errors="replace")
    except OSError:
        return ""


def read_json_bounded(path, label, limit=MAX_JSON_BYTES):
    path = Path(path)
    try:
        with path.open("rb") as stream:
            data = stream.read(limit + 1)
    except OSError as error:
        raise CheckFailure(f"{label}: cannot read {path}: {error}") from error
    if len(data) > limit:
        raise CheckFailure(f"{label}: JSON exceeds {limit} bytes")
    try:
        value = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as error:
        raise CheckFailure(f"{label}: invalid JSON in {path}: {error}") from error
    if not isinstance(value, dict):
        raise CheckFailure(f"{label}: expected one JSON object")
    return value


def require_status_shape(snapshot, label="status"):
    require(isinstance(snapshot, dict), f"{label}: expected JSON object")
    for key in ("running", "queued", "locks"):
        require(isinstance(snapshot.get(key), list), f"{label}: missing {key} list")
    for entry in snapshot["running"]:
        require(isinstance(entry, dict), f"{label}: malformed running entry")
        require(
            isinstance(entry.get("lease_id"), str) and entry["lease_id"],
            f"{label}: running entry missing lease_id",
        )
        require(
            isinstance(entry.get("session_id"), str) and entry["session_id"],
            f"{label}: running entry missing session_id",
        )
    for entry in snapshot["queued"]:
        require(isinstance(entry, dict), f"{label}: malformed queued entry")
        require(
            isinstance(entry.get("session_id"), str) and entry["session_id"],
            f"{label}: queued entry missing session_id",
        )
        require(
            type(entry.get("position")) is int and entry["position"] >= 1,
            f"{label}: queued entry missing position",
        )
        require(isinstance(entry.get("reason"), str), f"{label}: queued entry missing reason")
    for entry in snapshot["locks"]:
        require(isinstance(entry, dict), f"{label}: malformed lock entry")
        for key in ("lock", "lease_id", "session_id"):
            require(
                isinstance(entry.get(key), str) and entry[key],
                f"{label}: lock entry missing {key}",
            )
    return snapshot


def parse_status_payload(text, label="status"):
    if not isinstance(text, str):
        raise CheckFailure(f"{label}: status output is not text")
    if len(text.encode("utf-8")) > MAX_JSON_BYTES:
        raise CheckFailure(f"{label}: status JSON exceeds {MAX_JSON_BYTES} bytes")
    try:
        payload = json.loads(text)
    except (TypeError, ValueError) as error:
        raise CheckFailure(f"{label}: invalid status JSON: {error}") from error
    return require_status_shape(payload, label)


def summarize_snapshot(snapshot):
    require_status_shape(snapshot, "snapshot")
    return {
        "running": [
            {"lease_id": job["lease_id"], "session_id": job["session_id"]}
            for job in snapshot["running"]
        ],
        "queued": [
            {
                "position": job["position"],
                "session_id": job["session_id"],
                "reason": job["reason"],
            }
            for job in snapshot["queued"]
        ],
        "locks": [
            {
                "lock": lock["lock"],
                "lease_id": lock["lease_id"],
                "session_id": lock["session_id"],
            }
            for lock in snapshot["locks"]
        ],
    }


def assert_contention_snapshot(snapshot, lock, holder_session, queued_sessions):
    require_status_shape(snapshot, "contention status")
    running = snapshot["running"]
    queued = snapshot["queued"]
    locks = snapshot["locks"]
    require(len(running) == 1, f"expected 1 running job, saw {len(running)}")
    require(len(queued) == 2, f"expected 2 queued jobs, saw {len(queued)}")
    require(len(locks) == 1, f"expected 1 held lock, saw {len(locks)}")
    holder = running[0]
    holder_lease = holder["lease_id"]
    require(
        holder["session_id"] == holder_session,
        f"running session {holder['session_id']!r} != {holder_session!r}",
    )
    queued_ids = [entry["session_id"] for entry in queued]
    require(len(set(queued_ids)) == 2, f"queued sessions are not distinct: {queued_ids}")
    require(
        set(queued_ids) == set(queued_sessions),
        f"queued sessions {sorted(queued_ids)} != {sorted(queued_sessions)}",
    )
    sessions = [holder_session, *queued_ids]
    require(len(set(sessions)) == 3, f"expected 3 distinct sessions, saw {sessions}")
    held = locks[0]
    require(held["lock"] == lock, f"held lock {held['lock']!r} != {lock!r}")
    require(held["lease_id"] == holder_lease, "lock holder lease does not match running lease")
    require(
        held["session_id"] == holder_session,
        "lock holder session does not match running session",
    )
    for entry in queued:
        require(
            lock in entry["reason"],
            f"queued session {entry['session_id']!r} reason does not cite {lock}: "
            f"{entry['reason']!r}",
        )
    return {
        "running_lease": holder_lease,
        "queued_sessions": queued_ids,
        "distinct_sessions": sessions,
    }


def assert_after_cancel_snapshot(snapshot, lock, holder_session, remaining_session):
    require_status_shape(snapshot, "after-cancel status")
    running = snapshot["running"]
    queued = snapshot["queued"]
    locks = snapshot["locks"]
    require(len(running) == 1, f"after cancel expected 1 running job, saw {len(running)}")
    require(len(queued) == 1, f"after cancel expected 1 queued job, saw {len(queued)}")
    require(len(locks) == 1, f"after cancel expected 1 held lock, saw {len(locks)}")
    holder = running[0]
    require(
        holder["session_id"] == holder_session,
        f"after cancel running session {holder['session_id']!r} != {holder_session!r}",
    )
    remaining = queued[0]
    require(
        remaining["session_id"] == remaining_session,
        f"after cancel queued session {remaining['session_id']!r} != {remaining_session!r}",
    )
    require(
        remaining_session != holder_session,
        "remaining queued session duplicates the running session",
    )
    require(lock in remaining["reason"], f"remaining queued reason lacks {lock}")
    held = locks[0]
    require(held["lock"] == lock and held["lease_id"] == holder["lease_id"],
            "after cancel lock owner does not match running lease")
    require(held["session_id"] == holder_session, "after cancel lock session mismatch")
    return {"running_lease": holder["lease_id"], "queued_session": remaining_session}


def check_residual_status(snapshot):
    require_status_shape(snapshot, "residual status")
    require(not snapshot["running"], f"residual running jobs: {snapshot['running']}")
    require(not snapshot["queued"], f"residual queued jobs: {snapshot['queued']}")
    require(not snapshot["locks"], f"residual locks: {snapshot['locks']}")
    return {"running": [], "queued": [], "locks": []}


def validate_trace_record(record, label, expected_exit=0):
    require(isinstance(record, dict), f"{label}: trace must be a JSON object")
    lease = record.get("lease_id")
    require(
        isinstance(lease, str) and lease.startswith("tc_"),
        f"{label}: invalid lease_id {lease!r}",
    )
    exit_code = record.get("exit_code")
    require(type(exit_code) is int, f"{label}: invalid exit_code {exit_code!r}")
    require(exit_code == expected_exit, f"{label}: exit_code {exit_code} != {expected_exit}")
    workers = record.get("allocated_workers")
    require(type(workers) is int and workers >= 1,
            f"{label}: invalid allocated_workers {workers!r}")
    offsets = []
    for key in TRACE_FIELDS:
        value = record.get(key)
        require(type(value) is int and value >= 0,
                f"{label}: missing or invalid {key}: {value!r}")
        offsets.append(value)
    require(offsets == sorted(offsets), f"{label}: non-monotonic trace timestamps {offsets}")
    reasons = record.get("queue_reasons")
    require(isinstance(reasons, list) and all(isinstance(reason, str) for reason in reasons),
            f"{label}: queue_reasons must be a string list")
    return record


def load_trace(path, label, expected_exit=0):
    record = read_json_bounded(path, f"{label} trace")
    return validate_trace_record(record, label, expected_exit=expected_exit)


def register_lease(ctx, lease_id, label):
    require(
        isinstance(lease_id, str) and lease_id.startswith("tc_"),
        f"{label}: invalid lease {lease_id!r}",
    )
    require(lease_id not in ctx.seen_leases, f"{label}: reused lease {lease_id}")
    ctx.seen_leases.add(lease_id)
    return lease_id


def validate_cancelled_client(exit_code, trace_path, marker_path):
    require(
        type(exit_code) is int and exit_code != 0,
        f"queued cancellation: client exited with {exit_code!r}",
    )
    require(
        not Path(trace_path).exists(),
        f"queued cancellation: cancelled request wrote trace {trace_path}",
    )
    require(
        not Path(marker_path).exists(),
        f"queued cancellation: cancelled workload executed {marker_path}",
    )
    return {"exit_code": exit_code, "trace_absent": True, "marker_absent": True}


def summarize_short_requests(rows, bound_ms, expected_count=SHORT_REQUESTS):
    require(isinstance(rows, list), "short requests: rows must be a list")
    require(
        len(rows) == expected_count,
        f"short requests: expected {expected_count}, saw {len(rows)}",
    )
    seen = set()
    leases = []
    waits = []
    grants = []
    for index, row in enumerate(rows, 1):
        require(isinstance(row, dict), f"short request {index}: malformed row")
        lease = row.get("lease_id")
        require(
            isinstance(lease, str) and lease.startswith("tc_"),
            f"short request {index}: invalid lease_id {lease!r}",
        )
        require(lease not in seen, f"short request {index}: reused lease {lease}")
        seen.add(lease)
        leases.append(lease)
        exit_code = row.get("exit_code")
        require(
            type(exit_code) is int and exit_code == 0,
            f"short request {index}: exit_code {exit_code!r}",
        )
        wait_ms = row.get("duration_ms")
        require(
            isinstance(wait_ms, (int, float))
            and not isinstance(wait_ms, bool)
            and wait_ms >= 0,
            f"short request {index}: invalid duration_ms {wait_ms!r}",
        )
        require(
            wait_ms <= bound_ms,
            f"short request {index}: wait {wait_ms} ms exceeds bound {bound_ms} ms",
        )
        grant_ms = row.get("grant_ms")
        require(
            type(grant_ms) is int and grant_ms >= 0,
            f"short request {index}: invalid grant_ms {grant_ms!r}",
        )
        require(
            grant_ms <= bound_ms,
            f"short request {index}: grant wait {grant_ms} ms exceeds bound {bound_ms} ms",
        )
        waits.append(float(wait_ms))
        grants.append(grant_ms)
    return {
        "count": len(rows),
        "distinct_leases": len(seen),
        "max_wait_ms": max(waits),
        "max_grant_ms": max(grants),
        "bound_ms": bound_ms,
        "leases": leases,
    }


def validate_nested_evidence(marker, outer_trace, nested_trace_path):
    require(isinstance(marker, dict), "nested passthrough: marker must be a JSON object")
    lease = marker.get("lease")
    require(
        isinstance(lease, str) and lease.startswith("tc_"),
        f"nested passthrough: marker missing lease, saw {lease!r}",
    )
    outer_lease = outer_trace.get("lease_id")
    require(
        lease == outer_lease,
        f"nested passthrough: nested lease {lease!r} != outer lease {outer_lease!r}",
    )
    require(
        isinstance(marker.get("argv"), list),
        "nested passthrough: marker missing argv list",
    )
    require(
        not Path(nested_trace_path).exists(),
        f"nested passthrough: nested shim requested a second lease ({nested_trace_path})",
    )
    return {
        "lease": lease,
        "outer_lease": outer_lease,
        "argv": marker["argv"],
        "workers": marker.get("workers"),
        "depth": marker.get("depth"),
    }


def terminate_process(process, grace=TERMINATE_GRACE_SECS):
    """Terminates one process, escalating from SIGTERM to SIGKILL after ``grace``."""
    code = process.poll()
    if code is not None:
        return code
    with contextlib.suppress(OSError):
        process.terminate()
    try:
        return process.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        pass
    with contextlib.suppress(OSError):
        process.kill()
    try:
        return process.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        return process.poll()


def managed_argv(ctx, workload, lock=None):
    argv = [
        str(ctx.binary),
        "run",
        "--no-autostart",
        "--config",
        str(ctx.config),
    ]
    if lock is not None:
        argv.extend(["--lock", lock])
    argv.append("--")
    argv.extend(str(part) for part in workload)
    return argv


def child_env(ctx, session=None, trace=None):
    env = dict(ctx.env)
    env.pop("TINYCORGI_LEASE", None)
    if session is not None:
        env["TINYCORGI_SESSION"] = session
    if trace is not None:
        env["TINYCORGI_BENCH_JOB_TRACE"] = str(trace)
    else:
        env.pop("TINYCORGI_BENCH_JOB_TRACE", None)
    return env


def trace_path(ctx, name):
    path = ctx.out / "traces" / f"{name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def client_log_path(ctx, name):
    path = ctx.out / "logs" / f"{name}.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def spawn_client(ctx, label, argv, env, log_path):
    log = log_path.open("wb")
    try:
        process = subprocess.Popen(
            argv,
            cwd=ctx.root,
            env=env,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
    except BaseException:
        close_log(log)
        raise
    record = {
        "label": label,
        "process": process,
        "log": log,
        "log_path": log_path,
        "argv": list(argv),
        "started_at": time.monotonic(),
        "finished_at": None,
        "client_exit": None,
    }
    ctx.clients.append(record)
    return record


def wait_client(ctx, record, timeout, label):
    step = ctx.deadline.remaining(timeout)
    try:
        code = record["process"].wait(timeout=step)
    except subprocess.TimeoutExpired as error:
        code = terminate_process(record["process"], TERMINATE_GRACE_SECS)
        record["client_exit"] = code
        record["finished_at"] = time.monotonic()
        close_log(record["log"])
        record["log"] = None
        if ctx.deadline.expired():
            raise SmokeTimeout(f"{label}: smoke timeout while waiting") from error
        raise CheckFailure(f"{label}: exceeded bounded wait of {timeout:.1f}s") from error
    record["finished_at"] = time.monotonic()
    record["client_exit"] = code
    close_log(record["log"])
    record["log"] = None
    return code


def launch_client(ctx, label, session, lock, workload, trace):
    argv = managed_argv(ctx, workload, lock)
    env = child_env(ctx, session=session, trace=trace)
    return spawn_client(ctx, label, argv, env, client_log_path(ctx, label))


def run_command(argv, cwd, env, timeout, label):
    try:
        return subprocess.run(
            argv,
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        raise CheckFailure(f"{label}: command timed out after {timeout:.1f}s") from error
    except OSError as error:
        raise ContentionError(f"{label}: {type(error).__name__}: {error}") from error


def query_status(ctx):
    timeout = ctx.deadline.remaining(STATUS_TIMEOUT_SECS)
    result = run_command(
        [str(ctx.binary), "status", "--json"],
        ctx.root,
        ctx.env,
        timeout,
        "status",
    )
    if result.returncode != 0:
        tail = (result.stderr or "").strip()[-500:]
        raise ContentionError(f"status exited {result.returncode}: {tail}")
    return parse_status_payload(result.stdout, "status")


def wait_for_status(ctx, predicate, timeout, description):
    stop_at = time.monotonic() + min(timeout, ctx.deadline.remaining())
    last = None
    while True:
        last = query_status(ctx)
        if predicate(last):
            return last
        now = time.monotonic()
        if now >= stop_at:
            summary = summarize_snapshot(last) if last is not None else None
            raise CheckFailure(f"timed out waiting for {description}: last={summary}")
        time.sleep(min(0.05, max(0.0, stop_at - now)))


def start_daemon(binary, root, config, env, out, deadline):
    log_path = out / "daemon.log"
    log = log_path.open("ab")
    socket_path = Path(env["TINYCORGI_SOCKET"])
    try:
        process = subprocess.Popen(
            [str(binary), "daemon", "--config", str(config)],
            cwd=root,
            env=env,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
    except BaseException:
        close_log(log)
        raise
    try:
        ready_by = time.monotonic() + min(STARTUP_TIMEOUT_SECS, deadline.remaining())
        while True:
            if process.poll() is not None:
                raise ContentionError(
                    f"daemon exited before its socket was ready (exit {process.returncode})"
                )
            try:
                if socket_path.is_socket():
                    break
            except OSError:
                pass
            if time.monotonic() >= ready_by:
                if deadline.expired():
                    raise SmokeTimeout("smoke timeout while starting daemon")
                raise ContentionError(
                    f"daemon socket did not appear within {STARTUP_TIMEOUT_SECS:.1f}s"
                )
            time.sleep(0.05)
    except BaseException:
        terminate_process(process, TERMINATE_GRACE_SECS)
        close_log(log)
        raise
    return {
        "process": process,
        "log": log,
        "log_path": log_path,
        "started_at": time.monotonic(),
    }


def cleanup_resources(clients, daemon, slice_name):
    global _cleanup_in_progress
    _cleanup_in_progress = True
    report = {
        "clients": [],
        "daemon_exit": None,
        "slice_stopped": False,
        "errors": [],
    }
    try:
        for record in clients:
            label = record.get("label", "client")
            process = record.get("process")
            code = record.get("client_exit")
            terminated = False
            try:
                if code is None and process is not None:
                    polled = process.poll()
                    if polled is None:
                        code = terminate_process(process, TERMINATE_GRACE_SECS)
                        terminated = True
                    else:
                        code = polled
                report["clients"].append(
                    {"label": label, "terminated": terminated, "exit": code}
                )
            except Exception as error:
                report["errors"].append(
                    f"client {label}: {type(error).__name__}: {error}"
                )
                report["clients"].append(
                    {"label": label, "terminated": False, "exit": None}
                )
            close_log(record.get("log"))
            record["log"] = None
        if daemon is not None:
            process = daemon.get("process")
            if process is not None:
                try:
                    code = terminate_process(process, TERMINATE_GRACE_SECS)
                    report["daemon_exit"] = code
                    if code != 0:
                        report["errors"].append(f"daemon shutdown exit {code}")
                except Exception as error:
                    report["errors"].append(
                        f"daemon shutdown: {type(error).__name__}: {error}"
                    )
            close_log(daemon.get("log"))
            daemon["log"] = None
        try:
            bench_limits.stop_drained_slice(slice_name)
            report["slice_stopped"] = True
        except Exception as error:
            report["errors"].append(
                f"slice cleanup: {type(error).__name__}: {error}"
            )
    finally:
        _cleanup_in_progress = False
    return report


def execute_check(report, name, function):
    report["stage"] = name
    scenario = {}
    report["scenarios"][name] = scenario
    started = time.monotonic()
    function(scenario)
    report["checks"].append(
        {
            "name": name,
            "passed": True,
            "duration_ms": round((time.monotonic() - started) * 1000, 1),
        }
    )
    return scenario


def small_sleep_workload(seconds=SHORT_SLEEP_SECONDS):
    return [sys.executable, "-c", f"import time; time.sleep({seconds})"]


def scenario_same_lock(ctx, record):
    record["lock"] = LOCK_KEY
    sessions = {
        "holder": "contention-holder",
        "remaining": "contention-remaining",
        "cancelled": "contention-cancelled",
    }
    record["sessions"] = sessions
    gate = ctx.root / "contention_gate.py"
    gate.write_text(
        "import sys, time\n"
        "from pathlib import Path\n"
        "while not Path(sys.argv[1]).exists():\n"
        "    time.sleep(0.05)\n",
        encoding="utf-8",
    )
    release = ctx.root / "holder.release"
    cancelled_marker = ctx.root / "cancelled-ran"
    holder_trace = trace_path(ctx, "same-lock-holder")
    remaining_trace = trace_path(ctx, "same-lock-remaining")
    cancelled_trace = trace_path(ctx, "same-lock-cancelled")
    cancelled_script = (
        "import sys, time\n"
        "from pathlib import Path\n"
        "Path(sys.argv[1]).write_text('ran', encoding='utf-8')\n"
        "time.sleep(0.05)\n"
    )

    holder = launch_client(
        ctx,
        "same-lock-holder",
        sessions["holder"],
        LOCK_KEY,
        [sys.executable, str(gate), str(release)],
        holder_trace,
    )
    record["holder"] = {
        "session": sessions["holder"],
        "argv": holder["argv"],
        "log_file": rel(ctx, holder["log_path"]),
    }
    holder_running = wait_for_status(
        ctx,
        lambda snapshot: (
            len(snapshot["running"]) == 1
            and snapshot["running"][0]["session_id"] == sessions["holder"]
            and not snapshot["queued"]
            and any(
                lock["lock"] == LOCK_KEY
                and lock["session_id"] == sessions["holder"]
                and lock["lease_id"] == snapshot["running"][0]["lease_id"]
                for lock in snapshot["locks"]
            )
        ),
        CONTENTION_WAIT_SECS,
        "lock holder running",
    )
    record["holder_running_status"] = summarize_snapshot(holder_running)

    remaining = launch_client(
        ctx,
        "same-lock-remaining",
        sessions["remaining"],
        LOCK_KEY,
        small_sleep_workload(),
        remaining_trace,
    )
    record["remaining"] = {
        "session": sessions["remaining"],
        "argv": remaining["argv"],
        "log_file": rel(ctx, remaining["log_path"]),
    }
    cancelled = launch_client(
        ctx,
        "same-lock-cancelled",
        sessions["cancelled"],
        LOCK_KEY,
        [sys.executable, "-c", cancelled_script, str(cancelled_marker)],
        cancelled_trace,
    )
    record["cancelled"] = {
        "session": sessions["cancelled"],
        "argv": cancelled["argv"],
        "log_file": rel(ctx, cancelled["log_path"]),
    }
    contention = wait_for_status(
        ctx,
        lambda snapshot: (
            len(snapshot["running"]) == 1
            and len(snapshot["queued"]) == 2
            and len(snapshot["locks"]) == 1
        ),
        CONTENTION_WAIT_SECS,
        "one running and two queued on the shared lock",
    )
    observed = assert_contention_snapshot(
        contention,
        LOCK_KEY,
        sessions["holder"],
        {sessions["remaining"], sessions["cancelled"]},
    )
    record["contention_status"] = summarize_snapshot(contention)
    record["observed"] = observed

    record["phase"] = "queued_cancel"
    cancel_code = terminate_process(cancelled["process"], TERMINATE_GRACE_SECS)
    cancelled["client_exit"] = cancel_code
    cancelled["finished_at"] = time.monotonic()
    close_log(cancelled["log"])
    cancelled["log"] = None
    cancellation = validate_cancelled_client(
        cancel_code, cancelled_trace, cancelled_marker
    )
    record["cancelled"].update(
        {
            "exit": cancel_code,
            "cancellation": cancellation,
            "trace_file": rel(ctx, cancelled_trace),
            "marker_file": rel(ctx, cancelled_marker),
            "log_tail": read_log_tail(cancelled["log_path"]),
        }
    )
    after_cancel = wait_for_status(
        ctx,
        lambda snapshot: (
            len(snapshot["running"]) == 1
            and len(snapshot["queued"]) == 1
            and snapshot["queued"][0]["session_id"] == sessions["remaining"]
        ),
        QUEUE_REMOVE_SECS,
        "queued cancellation observed",
    )
    assert_after_cancel_snapshot(
        after_cancel, LOCK_KEY, sessions["holder"], sessions["remaining"]
    )
    record["after_cancel_status"] = summarize_snapshot(after_cancel)

    record["phase"] = "release_holder"
    release.write_text("release\n", encoding="utf-8")
    released_at = time.monotonic()
    holder_code = wait_client(ctx, holder, COMPLETION_WAIT_SECS, "same-lock holder")
    require(holder_code == 0, f"lock holder exited {holder_code}")
    remaining_code = wait_client(
        ctx, remaining, COMPLETION_WAIT_SECS, "remaining queued request"
    )
    remaining_wait_ms = round((remaining["finished_at"] - released_at) * 1000, 1)
    require(remaining_code == 0, f"remaining queued request exited {remaining_code}")

    holder_trace_data = load_trace(holder_trace, "same-lock holder", expected_exit=0)
    remaining_trace_data = load_trace(
        remaining_trace, "remaining queued request", expected_exit=0
    )
    register_lease(ctx, holder_trace_data["lease_id"], "same-lock holder")
    register_lease(ctx, remaining_trace_data["lease_id"], "remaining queued request")
    record["holder"].update(
        {
            "exit": holder_code,
            "trace_file": rel(ctx, holder_trace),
            "trace": holder_trace_data,
        }
    )
    record["remaining"].update(
        {
            "exit": remaining_code,
            "trace_file": rel(ctx, remaining_trace),
            "trace": remaining_trace_data,
            "wait_after_release_ms": remaining_wait_ms,
        }
    )
    record["phase"] = "complete"


def scenario_short_requests(ctx, record):
    record["lock"] = LOCK_KEY
    record["requested"] = SHORT_REQUESTS
    record["bound_ms"] = SHORT_REQUEST_BOUND_MS
    record["requests"] = []
    started = time.monotonic()
    for index in range(1, SHORT_REQUESTS + 1):
        label = f"short-{index:02d}"
        session = f"contention-short-{index}"
        trace_file = trace_path(ctx, label)
        request = launch_client(
            ctx,
            label,
            session,
            LOCK_KEY,
            small_sleep_workload(),
            trace_file,
        )
        request_started = request["started_at"]
        code = wait_client(ctx, request, SHORT_REQUEST_TIMEOUT_SECS, label)
        duration_ms = round((request["finished_at"] - request_started) * 1000, 1)
        trace = load_trace(trace_file, label, expected_exit=0)
        register_lease(ctx, trace["lease_id"], label)
        record["requests"].append(
            {
                "index": index,
                "session": session,
                "exit_code": code,
                "duration_ms": duration_ms,
                "lease_id": trace["lease_id"],
                "grant_ms": trace["grant_ms"],
                "queue_reasons": trace["queue_reasons"],
                "trace_file": rel(ctx, trace_file),
                "log_file": rel(ctx, request["log_path"]),
            }
        )
    summary = summarize_short_requests(record["requests"], SHORT_REQUEST_BOUND_MS)
    record["summary"] = summary
    record["total_ms"] = round((time.monotonic() - started) * 1000, 1)


def scenario_nested_passthrough(ctx, record):
    record["lock"] = NESTED_LOCK_KEY
    real_dir = ctx.root / "nested-real"
    shim_dir = ctx.root / "nested-shims"
    real_dir.mkdir()
    shim_dir.mkdir()
    shim_link = shim_dir / "pytest"
    shim_link.symlink_to(ctx.binary)
    real_runner = real_dir / "pytest"
    real_runner.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "out = Path(os.environ['CONTENTION_NESTED_OUT'])\n"
        "out.write_text(json.dumps({\n"
        "    'argv': sys.argv,\n"
        "    'lease': os.environ.get('TINYCORGI_LEASE'),\n"
        "    'workers': os.environ.get('TINYCORGI_WORKERS'),\n"
        "    'depth': os.environ.get('TINYCORGI_SHIM_DEPTH'),\n"
        "}), encoding='utf-8')\n"
        "print('nested-passthrough-ok')\n",
        encoding="utf-8",
    )
    real_runner.chmod(0o755)
    driver = ctx.root / "nested_driver.py"
    driver.write_text(
        "import os, subprocess, sys\n"
        "shim, marker, nested_trace, real_dir, shim_dir = sys.argv[1:]\n"
        "if not os.environ.get('TINYCORGI_LEASE', '').startswith('tc_'):\n"
        "    sys.exit(97)\n"
        "env = dict(os.environ)\n"
        "env['PATH'] = os.pathsep.join([real_dir, shim_dir, env.get('PATH', '')])\n"
        "env['CONTENTION_NESTED_OUT'] = marker\n"
        "env['TINYCORGI_BENCH_JOB_TRACE'] = nested_trace\n"
        "completed = subprocess.run(\n"
        "    [shim, '-q', 'fixture_test.py'],\n"
        "    env=env, capture_output=True, text=True, timeout=5,\n"
        ")\n"
        "sys.stdout.write(completed.stdout)\n"
        "sys.stderr.write(completed.stderr)\n"
        "sys.exit(completed.returncode)\n",
        encoding="utf-8",
    )
    outer_trace = trace_path(ctx, "nested-outer")
    inner_trace = trace_path(ctx, "nested-inner-absent")
    marker_path = ctx.out / "nested-marker.json"
    outer = launch_client(
        ctx,
        "nested-outer",
        "contention-nested",
        NESTED_LOCK_KEY,
        [
            sys.executable,
            str(driver),
            str(shim_link),
            str(marker_path),
            str(inner_trace),
            str(real_dir),
            str(shim_dir),
        ],
        outer_trace,
    )
    code = wait_client(ctx, outer, NESTED_COMPLETION_WAIT_SECS, "nested outer")
    require(code == 0, f"nested outer exited {code}: {read_log_tail(outer['log_path'])}")
    outer_trace_data = load_trace(outer_trace, "nested outer", expected_exit=0)
    register_lease(ctx, outer_trace_data["lease_id"], "nested outer")
    marker = read_json_bounded(marker_path, "nested passthrough marker")
    summary = validate_nested_evidence(marker, outer_trace_data, inner_trace)
    require(
        "nested-passthrough-ok" in read_log_tail(outer["log_path"]),
        "nested passthrough did not reach the real runner",
    )
    record.update(
        {
            "outer": {
                "session": "contention-nested",
                "argv": outer["argv"],
                "exit_code": code,
                "trace_file": rel(ctx, outer_trace),
                "trace": outer_trace_data,
                "log_file": rel(ctx, outer["log_path"]),
                "log_tail": read_log_tail(outer["log_path"]),
            },
            "marker_file": rel(ctx, marker_path),
            "marker": marker,
            "inner_trace_file": rel(ctx, inner_trace),
            "inner_trace_exists": inner_trace.exists(),
            "summary": summary,
        }
    )


def scenario_lost_client(ctx, record):
    require(shared_slice_name(), "lost-client requires the shared guard")
    marker = ctx.root / "victim.pid"
    workload = [
        sys.executable, "-c",
        "import os, sys, time, pathlib\n"
        "p = pathlib.Path(sys.argv[1])\n"
        "tmp = p.with_suffix('.tmp')\n"
        "tmp.write_text(str(os.getpid()))\n"
        "tmp.replace(p)\n"
        "time.sleep(45)\n",
        str(marker),
    ]
    holder = launch_client(ctx, "victim", "victim", LOCK_KEY, workload, trace_path(ctx, "victim"))
    snapshot = wait_for_status(
        ctx, lambda state: marker.exists() and any(
            job["session_id"] == "victim" for job in state["running"]),
        CONTENTION_WAIT_SECS, "victim running",
    )
    record["before"] = summarize_snapshot(snapshot)
    pid = int(marker.read_text())
    record["workload_pid"] = pid
    group = Path(f"/proc/{pid}/cgroup").read_text()
    require(f"/{shared_slice_name()}/" in group, "victim outside guard")
    started = time.monotonic()
    holder["process"].kill()
    require(wait_client(ctx, holder, 3, "victim") == -signal.SIGKILL, "client exited early")
    wait_for_status(ctx, lambda state: not state["running"] and not state["locks"]
                    and not state["queued"], 25, "reclaimed victim lease")
    record["recovery_ms"] = round((time.monotonic() - started) * 1000, 1)
    record["orphan"] = Path(f"/proc/{pid}").exists()
    require(not record["orphan"], "workload PID still present after release")
    trace = trace_path(ctx, "successor")
    successor = launch_client(ctx, "successor", "successor", LOCK_KEY, ["/bin/true"], trace)
    require(wait_client(ctx, successor, 5, "successor") == 0, "lock reuse failed")
    record["successor"] = load_trace(trace, "successor", expected_exit=0)
    register_lease(ctx, record["successor"]["lease_id"], "successor")


def scenario_residual(ctx, record):
    snapshot = wait_for_status(
        ctx,
        lambda current: (
            not current["running"] and not current["queued"] and not current["locks"]
        ),
        RESIDUAL_WAIT_SECS,
        "no residual locks or jobs",
    )
    summary = check_residual_status(snapshot)
    record.update(summary)
    record["status"] = summarize_snapshot(snapshot)


def execute_smoke(args, report):
    deadline = Deadline(args.timeout)
    shared = shared_slice_name()
    with tempfile.TemporaryDirectory(dir="/dev/shm", prefix="contention") as tmp:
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
        error = None
        try:
            report["stage"] = "start_daemon"
            daemon = start_daemon(args.binary, root, config, env, args.out, deadline)
            report["daemon"] = {
                "pid": daemon["process"].pid,
                "log_file": rel(ctx, daemon["log_path"]),
            }
            execute_check(
                report,
                "same_lock_and_queued_cancel",
                lambda scenario: scenario_same_lock(ctx, scenario),
            )
            execute_check(
                report,
                "short_requests",
                lambda scenario: scenario_short_requests(ctx, scenario),
            )
            execute_check(
                report,
                "nested_passthrough",
                lambda scenario: scenario_nested_passthrough(ctx, scenario),
            )
            if args.lost_client:
                execute_check(report, "lost_client", lambda check: scenario_lost_client(ctx, check))
            report["residual"] = execute_check(
                report,
                "residual_state",
                lambda scenario: scenario_residual(ctx, scenario),
            )
        except BaseException as error_value:
            error = error_value
            report["error_stage"] = report.get("stage")
        finally:
            report["stage"] = "cleanup"
            cleanup = cleanup_resources(ctx.clients, daemon, slice_name)
            report["cleanup"] = cleanup
        if error is not None:
            raise error
        if cleanup["errors"]:
            raise ContentionError("cleanup failed: " + "; ".join(cleanup["errors"]))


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
    except (ContentionError, bench_limits.ResourceLimit, OSError, subprocess.SubprocessError) as error:
        aborted = f"harness error: {type(error).__name__}: {error}"
        exit_code = 3
    except Exception as error:
        aborted = f"unexpected error: {type(error).__name__}: {error}"
        exit_code = 3
    report["finished_unix_s"] = round(time.time(), 3)
    report["duration_ms"] = round((time.monotonic() - started) * 1000, 1)
    if aborted is None:
        report["status"] = "PASS"
        report["error"] = None
        exit_code = 0
    else:
        report["error"] = aborted
        report["error_stage"] = report.get("error_stage") or report.get("stage")
        report["timed_out"] = timed_out
        report["status"] = "FAIL" if exit_code == 1 else "INCOMPLETE"
    try:
        evidence_path = write_evidence(args.out, report)
    except OSError as error:
        print(f"[lease-contention] cannot write evidence: {error}", file=sys.stderr)
        return 3 if exit_code == 0 else exit_code
    summary = {
        "status": report["status"],
        "timed_out": report["timed_out"],
        "error": report["error"],
        "checks": [check["name"] for check in report["checks"]],
        "evidence": str(evidence_path),
    }
    print(json.dumps(summary))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())

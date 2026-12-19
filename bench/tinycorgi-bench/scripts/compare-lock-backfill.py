"""Compare the interactive probe on/off with a lock-blocked head and an unlocked follower.

Each arm keeps the same session and lock fixture:

* A is a real tiny `cargo test` request (runner `cargo`, subcommand `test`) holding
  `host:contention`. Its test writes a started marker and stays running until the
  harness creates the release marker.
* B is queued behind it in the same session and waits for `host:contention` as queue head.
* C is an interactive `/bin/true` probe at queue position 2. It is never the session head,
  so it is evaluated only as a shadow-backfill candidate.

The decision-time evidence is taken from one recorded trace step where A is Running while
holding the lock, B is the waiting queue head and C is the single non-head candidate. The
same step is replayed through the read-only `shadow-score` command to record C's exact
shadow outcome (`Grant` or `Wait` plus the wait reason) for both control and treatment.
A treatment arm must observe the expected shadow `Grant`; a control arm must observe the
cold-start probe `Wait`, and a mismatch fails with the trace evidence instead of being
downgraded. The asset also preserves deterministic replay, actual outcome coverage and
cleanup checks, and keeps the existing comparison threshold and `no-go` canary.
"""

import argparse
import json
import os
import statistics
import subprocess
import time
from pathlib import Path

SESSION = "lock-study"
LOCK = "host:contention"
PROBE_PROGRAM = "/bin/true"
PROBE_MAX_RESERVATION_MB = 256
HOST_UNKNOWN_JOB_MB = 128
HOST_MEMORY_RESERVE_MB = 1024
CONTROL_WAIT_REASON = "cold-start warm-up probe slot busy"

FIXTURE_MANIFEST = """[package]
name = "tinycorgi-lock-probe"
version = "0.1.0"
edition = "2021"
publish = false

[workspace]
"""

FIXTURE_LIB = """//! Minimal cargo-test fixture for the lock-backfill benchmark.
"""

FIXTURE_TEST = """use std::env;
use std::fs;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn hold_until_release() {
    let started = PathBuf::from(env::var("LOCK_PROBE_STARTED").expect("LOCK_PROBE_STARTED"));
    let release = PathBuf::from(env::var("LOCK_PROBE_RELEASE").expect("LOCK_PROBE_RELEASE"));
    fs::write(&started, b"running\\n").expect("write started marker");
    let deadline = Instant::now() + Duration::from_secs(120);
    while !release.exists() {
        if Instant::now() >= deadline {
            panic!("release marker did not appear before the fixture deadline");
        }
        thread::sleep(Duration::from_millis(10));
    }
}
"""


def until(predicate, seconds=20, what="fixture milestone"):
    deadline = time.monotonic() + seconds
    while not predicate():
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        time.sleep(0.02)


def arm_config(enabled):
    config = (
        f"[host]\nmemory_reserve_mb={HOST_MEMORY_RESERVE_MB}\n"
        f"unknown_job_mb={HOST_UNKNOWN_JOB_MB}\n\n"
        '[policy]\non_daemon_unavailable="fail"\n'
    )
    if enabled:
        config += (
            f'[policy.interactive_probe]\nrunner="generic"\n'
            f'generic_program="{PROBE_PROGRAM}"\n'
            f"max_reservation_mb={PROBE_MAX_RESERVATION_MB}\n"
        )
    return config


def write_cargo_fixture(root):
    crate = root / "cargo-fixture"
    (crate / "src").mkdir(parents=True)
    (crate / "tests").mkdir()
    (crate / "Cargo.toml").write_text(FIXTURE_MANIFEST, encoding="utf-8")
    (crate / "src" / "lib.rs").write_text(FIXTURE_LIB, encoding="utf-8")
    (crate / "tests" / "hold.rs").write_text(FIXTURE_TEST, encoding="utf-8")
    return crate


def read_log(path, role, limit=4000):
    try:
        return (path / f"{role}.log").read_text(encoding="utf-8", errors="replace")[-limit:]
    except OSError as error:
        return f"<cannot read {role}.log: {error}>"


def duration_ms(value):
    if not isinstance(value, dict):
        return 0.0
    return int(value.get("secs", 0)) * 1000.0 + int(value.get("nanos", 0)) / 1_000_000.0


def load_json(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"cannot read JSON file {path}: {error}") from error


def load_trace(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    header_line = None
    steps = []
    for line_number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError as error:
            raise ValueError(f"invalid shadow trace JSON at line {line_number}: {error}") from error
        if record.get("record") == "header":
            if header_line is not None or steps:
                raise ValueError(f"unexpected duplicate/out-of-order header at line {line_number}")
            header_line = line
        elif record.get("record") == "step":
            steps.append((line_number, record))
    if header_line is None:
        raise ValueError(f"shadow trace {path} has no header")
    return header_line, steps


def build_lease_maps(steps):
    lease_to_request = {}
    request_to_lease = {}
    for _, step in steps:
        for decision in step.get("decisions", []):
            if not isinstance(decision, dict) or "Grant" not in decision:
                continue
            grant = decision["Grant"]
            lease_to_request[grant["lease_id"]] = grant["request_id"]
            request_to_lease[grant["request_id"]] = grant["lease_id"]
    return lease_to_request, request_to_lease


def candidate_state(step, jobs, request_to_lease, lease_to_request):
    state = step.get("state") or {}
    lease_ids = {role: job.get("lease_id") for role, job in jobs.items()}
    a_lease = lease_ids.get("A")
    b_lease = lease_ids.get("B")
    c_lease = lease_ids.get("C")
    if not (a_lease and b_lease and c_lease):
        return None
    running = state.get("running") or {}
    if set(running) != {a_lease}:
        return None
    lease_a = running[a_lease]
    fingerprint_a = lease_a.get("fingerprint") or {}
    if (
        lease_a.get("lifecycle") != "Running"
        or fingerprint_a.get("runner") != "cargo"
        or fingerprint_a.get("subcommand") != "test"
        or LOCK not in (lease_a.get("locks") or [])
        or (state.get("held_locks") or {}).get(LOCK) != a_lease
    ):
        return None
    queues = state.get("session_queues") or {}
    if set(queues) != {SESSION}:
        return None
    queue = queues[SESSION]
    if len(queue) != 2:
        return None
    if sum(max(0, len(entries) - 1) for entries in queues.values()) != 1:
        return None
    b_request, c_request = queue
    b_id = b_request.get("request_id")
    c_id = c_request.get("request_id")
    if request_to_lease.get(b_id) != b_lease or request_to_lease.get(c_id) != c_lease:
        return None
    if b_request.get("locks") != [LOCK]:
        return None
    if c_request.get("locks") != [] or c_request.get("priority") != "interactive":
        return None
    fingerprint_c = c_request.get("fingerprint") or {}
    if fingerprint_c.get("runner") != "generic":
        return None
    waits = {}
    for decision in step.get("decisions") or []:
        if isinstance(decision, dict) and "UpdateWait" in decision:
            wait = decision["UpdateWait"]
            waits[wait.get("request_id")] = wait
    b_wait = waits.get(b_id)
    c_wait = waits.get(c_id)
    if b_wait is None or c_wait is None:
        return None
    if b_wait.get("position") != 1 or c_wait.get("position") != 2:
        return None
    b_reason = b_wait.get("reason") or ""
    if LOCK not in b_reason or "held" not in b_reason:
        return None
    return {
        "trace_step": step.get("step"),
        "A": {
            "lease_id": a_lease,
            "request_id": lease_to_request.get(a_lease),
            "lifecycle": lease_a.get("lifecycle"),
            "runner": fingerprint_a.get("runner"),
            "subcommand": fingerprint_a.get("subcommand"),
            "locks": lease_a.get("locks"),
            "held_lock": LOCK,
            "age_since_grant_ms": round(
                duration_ms(step.get("now")) - duration_ms(lease_a.get("granted_at")), 3
            ),
        },
        "B": {
            "lease_id": b_lease,
            "request_id": b_id,
            "queue_position": 1,
            "locks": b_request.get("locks"),
            "queued": True,
            "waiting": True,
            "wait_reason": b_reason,
        },
        "C": {
            "lease_id": c_lease,
            "request_id": c_id,
            "queue_position": 2,
            "priority": c_request.get("priority"),
            "runner": fingerprint_c.get("runner"),
            "queue_wait_reason": c_wait.get("reason"),
        },
    }


def build_candidate_trace(header_line, step):
    derived = dict(step)
    derived["step"] = 0
    derived.pop("actual_outcomes", None)
    return (
        header_line.strip()
        + "\n"
        + json.dumps(derived, separators=(",", ":"))
        + "\n"
        + json.dumps({"record": "end", "steps": 1, "actual_outcomes": 0}, separators=(",", ":"))
        + "\n"
    )


def summarize_candidate(report):
    status = report.get("status")
    if status != "complete":
        raise ValueError(f"candidate step score is incomplete: {report.get('reasons')}")
    trace = report.get("trace")
    if not isinstance(trace, dict):
        raise ValueError("candidate step score has no complete trace summary")
    shadow = trace.get("shadow") or {}
    if shadow.get("candidate_observations") != 1:
        raise ValueError(
            "decision step must expose exactly one shadow candidate: "
            + json.dumps(shadow, sort_keys=True)
        )
    grants = shadow.get("grant_observations", 0)
    waits = shadow.get("wait_observations", 0)
    if grants == 1 and waits == 0:
        return {
            "outcome": "Grant",
            "reason": None,
            "workers": shadow.get("hypothetical_grant_workers_total"),
            "reservation_mb": shadow.get("hypothetical_reserved_mb_total"),
        }
    if grants == 0 and waits == 1:
        reasons = shadow.get("wait_reasons") or {}
        if len(reasons) != 1:
            raise ValueError(f"candidate wait must have exactly one reason: {reasons}")
        reason, count = next(iter(reasons.items()))
        if count != 1:
            raise ValueError(f"candidate wait reason count must be one: {reasons}")
        return {
            "outcome": "Wait",
            "reason": reason,
            "workers": None,
            "reservation_mb": None,
        }
    raise ValueError(
        "unexpected candidate shadow outcome: " + json.dumps(shadow, sort_keys=True)
    )


def validate_decision_time(decision, enabled):
    evidence = json.dumps(decision, sort_keys=True)
    lease_a = decision.get("A") or {}
    if (
        lease_a.get("lifecycle") != "Running"
        or lease_a.get("runner") != "cargo"
        or lease_a.get("subcommand") != "test"
        or lease_a.get("held_lock") != LOCK
    ):
        raise ValueError(f"decision step does not show A Running cargo test holding {LOCK}: {evidence}")
    lease_b = decision.get("B") or {}
    if (
        lease_b.get("queue_position") != 1
        or lease_b.get("waiting") is not True
        or LOCK not in (lease_b.get("wait_reason") or "")
    ):
        raise ValueError(f"decision step does not show B queued/waiting at head on {LOCK}: {evidence}")
    lease_c = decision.get("C") or {}
    if (
        lease_c.get("queue_position") != 2
        or lease_c.get("priority") != "interactive"
        or lease_c.get("runner") != "generic"
    ):
        raise ValueError(f"decision step does not show C as interactive position 2: {evidence}")
    if enabled:
        if lease_c.get("outcome") != "Grant":
            raise ValueError(f"treatment arm did not observe the expected shadow Grant for C: {evidence}")
        if not isinstance(lease_c.get("workers"), int) or lease_c["workers"] < 1:
            raise ValueError(f"treatment arm shadow Grant has no valid worker count: {evidence}")
        if (
            not isinstance(lease_c.get("reservation_mb"), int)
            or lease_c["reservation_mb"] <= 0
            or lease_c["reservation_mb"] > PROBE_MAX_RESERVATION_MB
        ):
            raise ValueError(f"treatment arm shadow Grant exceeds the probe budget: {evidence}")
        if lease_c.get("reason") is not None:
            raise ValueError(f"treatment arm shadow Grant unexpectedly carries a wait reason: {evidence}")
    else:
        if lease_c.get("outcome") != "Wait":
            raise ValueError(f"control arm unexpectedly observed shadow {lease_c.get('outcome')} for C: {evidence}")
        if lease_c.get("reason") != CONTROL_WAIT_REASON:
            raise ValueError(
                f"control arm C waited for {lease_c.get('reason')!r}, expected {CONTROL_WAIT_REASON!r}: "
                + evidence
            )


def run_arm(args, path, enabled):
    path.mkdir(parents=True)
    crate = write_cargo_fixture(path)
    (path / "host.toml").write_text(arm_config(enabled), encoding="utf-8")
    options = ["--socket", str(path / "sock"), "--config", str(path / "host.toml")]
    trace = path / "shadow.jsonl"
    clients = {}
    env = dict(os.environ, TINYCORGI_SESSION=SESSION)
    env.pop("TINYCORGI_LEASE", None)
    daemon = subprocess.Popen(
        [args.binary, "daemon", *options, "--db", path / "db", "--shadow-trace", trace],
        env=env,
    )
    try:
        until(lambda: (path / "sock").is_socket(), what="daemon socket")

        def launch(role, flags, argv, extra_env=None):
            with (path / f"{role}.log").open("w") as log:
                child_env = dict(
                    env,
                    TINYCORGI_BENCH_JOB_TRACE=str(path / f"{role}.json"),
                    **(extra_env or {}),
                )
                clients[role] = subprocess.Popen(
                    [
                        args.binary,
                        "run",
                        *options,
                        "--no-autostart",
                        "--max-workers",
                        "1",
                        *flags,
                        "--",
                        *argv,
                    ],
                    cwd=path,
                    stdout=log,
                    stderr=log,
                    env=child_env,
                )

        start = time.monotonic_ns()
        launch(
            "A",
            ["--lock", LOCK],
            [
                "cargo",
                "test",
                "--manifest-path",
                str(crate / "Cargo.toml"),
                "--offline",
                "--quiet",
            ],
            {
                "LOCK_PROBE_STARTED": str(path / "started"),
                "LOCK_PROBE_RELEASE": str(path / "release"),
            },
        )
        until(
            lambda: (path / "started").exists() or clients["A"].poll() is not None,
            seconds=60,
            what="cargo fixture started marker",
        )
        if not (path / "started").exists():
            raise RuntimeError(
                f"A exited before creating the started marker: {read_log(path, 'A')}"
            )
        launch("B", ["--lock", LOCK], ["sh", "-c", "sleep .2"])
        until(
            lambda: f"lock '{LOCK}' held" in read_log(path, "B")
            or clients["B"].poll() is not None,
            what="B lock wait notice",
        )
        if f"lock '{LOCK}' held" not in read_log(path, "B"):
            raise RuntimeError(
                f"B exited before reporting the lock wait: {read_log(path, 'B')}"
            )
        launch("C", ["--priority", "interactive"], [PROBE_PROGRAM])
        until(
            lambda: "position 2" in read_log(path, "C")
            or clients["C"].poll() is not None,
            what="C queue position 2 notice",
        )
        if "position 2" not in read_log(path, "C"):
            raise RuntimeError(
                f"C exited before reaching queue position 2: {read_log(path, 'C')}"
            )
        if clients["A"].poll() is not None:
            raise RuntimeError(
                f"A exited before the probe window: {read_log(path, 'A')}"
            )
        time.sleep(5)
        if clients["A"].poll() is not None:
            raise RuntimeError(f"A exited during the probe window: {read_log(path, 'A')}")
        for role in ("B", "C"):
            if clients[role].poll() is not None:
                raise RuntimeError(
                    f"{role} exited during the probe window: {read_log(path, role)}"
                )
        (path / "release").touch()
        for role, process in clients.items():
            code = process.wait(timeout=20)
            if code:
                raise RuntimeError(
                    f"{role} failed with exit code {code}: {read_log(path, role)}"
                )
        makespan = (time.monotonic_ns() - start) / 1e6
    finally:
        (path / "release").touch()
        for process in clients.values():
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=10)
        daemon.terminate()
        try:
            daemon.wait(timeout=10)
        except subprocess.TimeoutExpired:
            daemon.kill()
            daemon.wait(timeout=10)
    if daemon.poll() is None or any(process.poll() is None for process in clients.values()):
        raise RuntimeError("fixture cleanup left a live process behind")
    for name in ("score", "repeat"):
        subprocess.run(
            [args.bench, "shadow-score", trace, "--json-out", path / f"{name}.json"],
            stdout=subprocess.DEVNULL,
            check=True,
        )
    if (path / "score.json").read_bytes() != (path / "repeat.json").read_bytes():
        raise ValueError("non-deterministic replay")
    report = load_json(path / "score.json")
    if report["status"] != "complete":
        raise ValueError(f"shadow trace is incomplete: {report.get('reasons')}")
    counts = report["trace"]
    outcomes = counts["actual_outcomes"]
    if (
        outcomes["completed"] != 3
        or outcomes["observed"] != 3
        or outcomes["missing_granted_requests"] != 0
    ):
        raise ValueError(f"missing completed outcomes: {outcomes}")
    jobs = {role: load_json(path / f"{role}.json") for role in clients}
    if any(
        job.get("exit_code") != 0 or job.get("reclaim_confirmed") is not True
        for job in jobs.values()
    ):
        raise ValueError(f"actual outcome or reclaim evidence is incomplete: {jobs}")
    role_by_lease = {job["lease_id"]: role for role, job in jobs.items()}
    header_line, steps = load_trace(trace)
    lease_to_request, request_to_lease = build_lease_maps(steps)
    order = []
    matches = []
    for line_number, step in steps:
        order.extend(
            role_by_lease[decision["Grant"]["lease_id"]]
            for decision in step.get("decisions", [])
            if isinstance(decision, dict) and "Grant" in decision
        )
        decision = candidate_state(step, jobs, request_to_lease, lease_to_request)
        if decision is not None:
            matches.append((line_number, step, decision))
    if order != ["A", "B", "C"] or counts["shadow"]["distinct_candidates"] != 1:
        raise ValueError(f"unexpected grant sequence {order} or shadow candidates {counts['shadow']}")
    if not matches:
        raise ValueError(
            "no recorded step has A Running cargo test holding host:contention, "
            "B queued as head and C interactive at position 2; "
            f"trace={trace} jobs={jobs}"
        )
    line_number, step, decision = matches[0]
    decision["trace_line"] = line_number
    decision["probe_window"] = {
        "matching_steps": len(matches),
        "first_step": matches[0][1].get("step"),
        "last_step": matches[-1][1].get("step"),
        "first_line": matches[0][0],
        "last_line": matches[-1][0],
        "span_ms": round(
            duration_ms(matches[-1][1].get("now")) - duration_ms(matches[0][1].get("now")),
            3,
        ),
    }
    derived_trace = path / "candidate_step.shadow.jsonl"
    derived_score = path / "candidate_score.json"
    derived_trace.write_text(build_candidate_trace(header_line, step), encoding="utf-8")
    subprocess.run(
        [args.bench, "shadow-score", derived_trace, "--json-out", derived_score],
        stdout=subprocess.DEVNULL,
        check=True,
    )
    candidate = summarize_candidate(load_json(derived_score))
    candidate["derived_trace"] = derived_trace.name
    candidate["derived_score"] = derived_score.name
    decision["C"].update(candidate)
    validate_decision_time(decision, enabled)
    return {
        "arm": path.name,
        "makespan_ms": makespan,
        "grant_order": order,
        "queue_wait_ms": {
            role: (job["grant_us"] - job["request_us"]) / 1000
            for role, job in jobs.items()
        },
        "hypothetical_grants": counts["shadow"]["grant_observations"],
        "candidate_observations": counts["shadow"]["candidate_observations"],
        "shadow_wait_reasons": counts["shadow"]["wait_reasons"],
        "completed": outcomes["completed"],
        "actual_outcomes": {
            role: {
                "exit_code": job.get("exit_code"),
                "reclaim_confirmed": job.get("reclaim_confirmed"),
            }
            for role, job in jobs.items()
        },
        "cleanup_confirmed": all(
            job.get("reclaim_confirmed") is True for job in jobs.values()
        ),
        "decision_time": decision,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("bench", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--pairs", type=int, choices=range(1, 6), default=4)
    args = parser.parse_args()
    args.binary, args.bench, args.out = (p.resolve() for p in (args.binary, args.bench, args.out))
    args.out.mkdir(parents=True, exist_ok=False)
    pairs = []
    for n in range(args.pairs):
        pair = {}
        for enabled in ((False, True) if n % 2 == 0 else (True, False)):
            name = "on" if enabled else "off"
            pair[name] = run_arm(args, args.out / str(n + 1) / name, enabled)
        on_c = pair["on"]["decision_time"]["C"]
        off_c = pair["off"]["decision_time"]["C"]
        if on_c["outcome"] != "Grant" or off_c["outcome"] != "Wait":
            raise RuntimeError(
                "paired run did not separate treatment shadow Grant from control Wait: "
                f"on={on_c} off={off_c}"
            )
        pairs.append(pair)
    ratios = {
        key: statistics.median(getter(p["on"]) / getter(p["off"]) for p in pairs)
        for key, getter in [
            ("makespan", lambda a: a["makespan_ms"]),
            ("C_queue", lambda a: a["queue_wait_ms"]["C"]),
            ("B_queue", lambda a: a["queue_wait_ms"]["B"]),
        ]
    }
    paired_shadow_distinction = all(
        pair["on"]["decision_time"]["C"]["outcome"] == "Grant"
        and pair["off"]["decision_time"]["C"]["outcome"] == "Wait"
        for pair in pairs
    )
    result = {
        "pairs": pairs,
        "median_paired_ratios": ratios,
        "paired_shadow_distinction_passed": paired_shadow_distinction,
        "probe_comparison_passed": len(pairs) >= 4
        and ratios["C_queue"] <= 0.90
        and ratios["makespan"] <= 1.05,
        "backfill_canary": "no-go",
    }
    (args.out / "comparison.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()

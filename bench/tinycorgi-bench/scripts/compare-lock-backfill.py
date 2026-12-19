"""Compare the interactive probe on/off with a lock-blocked head and an unlocked follower."""

import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile
from collections import Counter
import time


def until(predicate, seconds=20):
    deadline = time.monotonic() + seconds
    while not predicate():
        if time.monotonic() > deadline:
            raise TimeoutError("timed out waiting for fixture milestone")
        time.sleep(0.02)


def run_arm(args, path, enabled):
    path.mkdir(parents=True)
    fixture = path / "cargo-fixture"
    (fixture / "tests").mkdir(parents=True)
    (fixture / "Cargo.toml").write_text(
        "[package]\nname = \"tinycorgi-lock-fixture\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"
    )
    (fixture / "tests" / "hold.rs").write_text(
        "use std::{env, fs, thread, time::Duration};\n\n"
        "#[test]\nfn hold_until_release() {\n"
        "    let started = env::var_os(\"TINYCORGI_FIXTURE_STARTED\").unwrap();\n"
        "    let release = env::var_os(\"TINYCORGI_FIXTURE_RELEASE\").unwrap();\n"
        "    fs::write(started, b\"running\\n\").unwrap();\n"
        "    while !std::path::Path::new(&release).exists() {\n"
        "        thread::sleep(Duration::from_millis(20));\n"
        "    }\n"
        "}\n"
    )
    config = '[host]\nunknown_job_mb=128\n[policy]\non_daemon_unavailable="fail"\n'
    if enabled:
        config += '[policy.interactive_probe]\nrunner="generic"\ngeneric_program="/bin/true"\nmax_reservation_mb=256\n'
    (path / "host.toml").write_text(config)
    options = ["--socket", str(path / "sock"), "--config", str(path / "host.toml")]
    trace = path / "shadow.jsonl"
    clients = {}
    env = dict(os.environ, TINYCORGI_SESSION="lock-study")
    env.pop("TINYCORGI_LEASE", None)
    daemon = subprocess.Popen([args.binary, "daemon", *options, "--db", path / "db",
                               "--shadow-trace", trace], env=env)
    try:
        until(lambda: (path / "sock").is_socket())
        def launch(role, flags, argv, extra_env=None):
            with (path / f"{role}.log").open("w") as log:
                clients[role] = subprocess.Popen(
                    [args.binary, "run", *options, "--no-autostart", "--max-workers", "1",
                     *flags, "--", *argv], cwd=path, stdout=log, stderr=log,
                    env=dict(env, TINYCORGI_BENCH_JOB_TRACE=str(path / f"{role}.json"),
                             **(extra_env or {})))
        start = time.monotonic_ns()
        launch("A", ["--lock", "host:contention"], ["cargo", "test",
               "--manifest-path", str(fixture / "Cargo.toml"), "--test", "hold", "--",
               "--nocapture"], {"TINYCORGI_FIXTURE_STARTED": str(path / "started"),
                                "TINYCORGI_FIXTURE_RELEASE": str(path / "release")})
        until(lambda: (path / "started").exists(), seconds=60)
        launch("B", ["--lock", "host:contention"], ["sh", "-c", "sleep .2"])
        until(lambda: "lock 'host:contention' held" in (path / "B.log").read_text())
        launch("C", ["--priority", "interactive"], ["/bin/true"])
        until(lambda: "position 2" in (path / "C.log").read_text())
        time.sleep(17)  # Cover the scheduler's 15-second cold-start window.
        (path / "release").touch()
        for role, process in clients.items():
            if process.wait(timeout=20):
                raise RuntimeError(f"{role} failed")
        makespan = (time.monotonic_ns() - start) / 1e6
    finally:
        (path / "release").touch()
        for process in clients.values():
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
        daemon.terminate()
        daemon.wait(timeout=10)
    for name in ("score", "repeat"):
        subprocess.run([args.bench, "shadow-score", trace, "--json-out", path / f"{name}.json"],
                       stdout=subprocess.DEVNULL, check=True)
    if (path / "score.json").read_bytes() != (path / "repeat.json").read_bytes():
        raise ValueError("non-deterministic replay")
    report = json.loads((path / "score.json").read_bytes())
    counts = report["trace"]
    if report["status"] != "complete" or counts["actual_outcomes"]["completed"] != 3:
        raise ValueError("missing completed outcomes")
    jobs = {role: json.loads((path / f"{role}.json").read_bytes()) for role in clients}
    role_by_lease = {job["lease_id"]: role for role, job in jobs.items()}
    order = []
    records = [json.loads(line) for line in trace.read_text().splitlines()]
    steps = [record for record in records if record["record"] == "step"]
    for step in steps:
        order.extend(role_by_lease[d["Grant"]["lease_id"]] for d in step["decisions"] if "Grant" in d)
    if order != ["A", "B", "C"] or counts["shadow"]["distinct_candidates"] != 1:
        raise ValueError("unexpected candidate or grant sequence")
    if report["evidence"] != "actual_outcomes_covered" or any(
        job["exit_code"] or not job["reclaim_confirmed"] for job in jobs.values()
    ):
        raise ValueError("incomplete actual outcome or reclaim evidence")
    config = records[0]["config"]
    policy = config["policy"]
    probe = {"runner": "generic", "generic_program": "/bin/true", "max_reservation_mb": 256}
    if (config["host"]["unknown_job_mb"] != 128
            or any(policy.get(key) is not None for key in ("cold_cargo_pair_max_mb", "known_test_pair_max_mb"))
            or policy.get("interactive_probe") != (probe if enabled else None)):
        raise ValueError("trace header does not isolate the requested policy")
    observations = decision_observations(args.bench, records, jobs, enabled)
    eligible = [row for row in observations if row["held_and_waiting"]]
    if not any(row["age_s"] >= 15 for row in eligible):
        raise ValueError("missing contention evidence beyond the 15-second window")
    if not any(row["age_s"] < 15 for row in eligible):
        raise ValueError("missing contention evidence inside the 15-second window")
    return dict(arm=path.name, makespan_ms=makespan, grant_order=order,
                queue_wait_ms={r: (j["grant_us"]-j["request_us"])/1000 for r,j in jobs.items()},
                hypothetical_grants=counts["shadow"]["grant_observations"],
                candidate_observations=counts["shadow"]["candidate_observations"],
                completed=counts["actual_outcomes"]["completed"],
                decision_observations=observations,
                probe_window_passed=window_passes(observations, enabled),
                reclaim_confirmed=all(job["reclaim_confirmed"] for job in jobs.values()),
                probe_wait_reasons=counts["shadow"]["wait_reasons"])


def seconds(timestamp):
    return timestamp["secs"] + timestamp["nanos"] / 1e9


def window_passes(observations, enabled):
    window = [row for row in observations if row["held_and_waiting"] and 0 <= row["age_s"] < 15]
    return bool(window) and all(
        row["outcome"] == "Grant" if enabled else
        row["outcome"] == "Wait" and row["reason"] == "cold-start warm-up probe slot busy"
        for row in window
    )


def decision_observations(bench, records, jobs, enabled):
    """Difference cumulative shadow scores for validated prefixes with exactly one candidate."""
    prefix = [json.dumps(records[0])]
    observations = []
    grants = outcomes = 0
    reasons = Counter()
    request_ids = {grant["lease_id"]: grant["request_id"] for step in records
                   for decision in step.get("decisions", []) if (grant := decision.get("Grant"))}
    a = jobs["A"]["lease_id"]
    b_id, c_id = (request_ids[jobs[role]["lease_id"]] for role in ("B", "C"))
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp) / "prefix.jsonl"
        for step in records[1:]:
            if step["record"] != "step":
                continue
            prefix.append(json.dumps(step))
            outcomes += len(step.get("actual_outcomes", []))
            state = step["state"]
            queue = state["session_queues"].get("lock-study", [])
            if len(queue) < 2:
                continue
            if [req["request_id"] for req in queue] != [b_id, c_id]:
                raise ValueError("unexpected shadow candidate identity")
            footer = dict(record="end", steps=step["step"] + 1, actual_outcomes=outcomes)
            source.write_text("\n".join([*prefix, json.dumps(footer)]) + "\n")
            result = subprocess.check_output([bench, "shadow-score", source], timeout=10)
            shadow = json.loads(result)["trace"]["shadow"]
            if shadow["candidate_observations"] != len(observations) + 1:
                raise ValueError("ambiguous shadow decision")
            current = Counter(shadow["wait_reasons"])
            delta = list((current - reasons).elements())
            granted = shadow["grant_observations"] - grants
            if (granted, len(delta)) not in ((1, 0), (0, 1)):
                raise ValueError("missing shadow outcome")
            lease = state["running"].get(a, {})
            holder = state["held_locks"].get("host:contention")
            blocked = any(wait["request_id"] == b_id and wait["position"] == 1
                          and wait["reason"] == "lock 'host:contention' held by session 'lock-study'"
                          for d in step["decisions"] if (wait := d.get("UpdateWait")))
            fp = lease.get("fingerprint", {})
            held = (lease.get("lifecycle") == "Running" and holder == a and blocked
                    and fp.get("runner") == "cargo" and fp.get("subcommand") == "test"
                    and queue[0]["locks"] == ["host:contention"] and not queue[1]["locks"]
                    and queue[1]["priority"] == "interactive"
                    and len(state["running"]) == 1 and lease["is_cold_start"]
                    and queue[1]["fingerprint"]["runner"] == "generic"
                    and queue[1]["memory_model"]["is_generic_cold_start"]
                    and queue[1]["memory_model"]["is_cold_start"])
            if held and queue[1]["generic_probe_match"] is not enabled:
                raise ValueError("candidate program match does not agree with the arm")
            observations.append(dict(step=step["step"], a_lifecycle=lease.get("lifecycle"),
                                     b_waiting_on_lock=blocked, held_and_waiting=held,
                                     age_s=seconds(step["now"]) - seconds(lease["granted_at"])
                                     if lease else None, outcome="Grant" if granted else "Wait",
                                     reason=delta[0] if delta else None))
            grants, reasons = shadow["grant_observations"], current
    return observations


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
            pair[name] = run_arm(args, args.out / str(n+1) / name, enabled)
        pairs.append(pair)
        if not all(arm["probe_window_passed"] for arm in pair.values()):
            break
    distinguished = all(arm["probe_window_passed"] for pair in pairs for arm in pair.values())
    complete = len(pairs) >= 4 and distinguished
    ratios = {key: statistics.median(
        getter(p["on"]) / getter(p["off"]) for p in pairs)
        for key, getter in [("makespan", lambda a: a["makespan_ms"]),
                            ("C_queue", lambda a: a["queue_wait_ms"]["C"]),
                            ("B_queue", lambda a: a["queue_wait_ms"]["B"])]} if complete else None
    result = dict(execution="shadow", measured_benefit=False,
                  execution_thresholds={"C_queue": 0.90, "makespan": 1.05, "B_queue": 1.05},
                  pairs=pairs, median_paired_ratios=ratios,
                  pilot_passed=all(arm["probe_window_passed"] for arm in pairs[0].values()),
                  probe_comparison_passed=complete, backfill_canary="no-go")
    (args.out / "comparison.json").write_text(json.dumps(result, indent=2)+"\n")


    if not distinguished:
        raise SystemExit("probe arms failed to distinguish in the active window; see comparison.json")


if __name__ == "__main__":
    main()

"""Compare the interactive probe on/off with a lock-blocked head and an unlocked follower."""

import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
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
    config = '[policy]\non_daemon_unavailable="fail"\n'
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
        time.sleep(5)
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
    observed = False
    decision_observations = []
    for line in trace.read_text().splitlines():
        step = json.loads(line)
        if step["record"] != "step":
            continue
        state = step["state"]
        queue = state["session_queues"].get("lock-study", [])
        if state["held_locks"].get("host:contention") == jobs["A"]["lease_id"] and len(queue) == 2:
            observed |= (queue[0]["locks"] == ["host:contention"] and queue[1]["locks"] == []
                         and queue[1]["priority"] == "interactive")
            if observed:
                decision_observations.append({
                    "step": step["step"],
                    "a_running": jobs["A"]["lease_id"] in state["running"],
                    "b_request_id": queue[0]["request_id"],
                    "b_waiting": queue[0]["last_wait_reason"] is not None,
                    "c_request_id": queue[1]["request_id"],
                    "c_queue_position": 2,
                    "c_actual_decision": next((d for d in step["decisions"]
                                               if d.get("UpdateWait", {}).get("request_id") == queue[1]["request_id"]),
                                              None),
                })
        order.extend(role_by_lease[d["Grant"]["lease_id"]] for d in step["decisions"] if "Grant" in d)
    if not observed or order != ["A", "B", "C"] or counts["shadow"]["distinct_candidates"] != 1:
        raise ValueError("unexpected lock, queue or grant sequence")
    if not any(item["a_running"] and item["b_waiting"] for item in decision_observations):
        raise ValueError("no decision step captured with A running and B waiting")
    return dict(arm=path.name, makespan_ms=makespan, grant_order=order,
                queue_wait_ms={r: (j["grant_us"]-j["request_us"])/1000 for r,j in jobs.items()},
                hypothetical_grants=counts["shadow"]["grant_observations"],
                candidate_observations=counts["shadow"]["candidate_observations"],
                completed=counts["actual_outcomes"]["completed"],
                decision_observations=decision_observations,
                positive_probe_observed=(counts["shadow"]["grant_observations"] > 0),
                probe_wait_reasons=counts["shadow"]["wait_reasons"])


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
    ratios = {key: statistics.median(
        getter(p["on"]) / getter(p["off"]) for p in pairs)
        for key, getter in [("makespan", lambda a: a["makespan_ms"]),
                            ("C_queue", lambda a: a["queue_wait_ms"]["C"])]}
    result = dict(pairs=pairs, median_paired_ratios=ratios,
                  probe_comparison_passed=len(pairs)>=4
                  and all(pair["on"]["positive_probe_observed"]
                          and not pair["off"]["positive_probe_observed"] for pair in pairs)
                  and ratios["C_queue"]<=0.90
                  and ratios["makespan"]<=1.05, backfill_canary="no-go")
    (args.out / "comparison.json").write_text(json.dumps(result, indent=2)+"\n")


if __name__ == "__main__":
    main()

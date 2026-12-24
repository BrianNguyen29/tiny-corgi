#!/usr/bin/env python3
"""Tests for the bounded fail-closed competitive matrix summary and workflow."""

import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import competitive
import competitive_score

SCRIPT_DIR = Path(__file__).resolve().parent

MODULE_PATH = SCRIPT_DIR / "competitive-matrix.py"
WORKFLOW_PATH = SCRIPT_DIR.parents[2] / ".github" / "workflows" / "competitive-matrix.yml"

spec = importlib.util.spec_from_file_location("competitive_matrix", MODULE_PATH)
if spec is None or spec.loader is None:
    raise RuntimeError(f"cannot load {MODULE_PATH}")
MATRIX = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = MATRIX
spec.loader.exec_module(MATRIX)

BINARY_SHA = "1" * 64
CORESLOT_SHA = "2" * 64
CORESLOT_COMMIT = "08c2a37f7d29f07d1d8421c3b3d0919261db4b09"
EXPECTED_ROUNDS = 6

ARM_DURATIONS = {
    "managed": (20.0, 30.0),
    "direct": (15.0, 25.0),
    "static_j2": (16.0, 26.0),
    "coreslot": (18.0, 28.0),
    "preset": (20.0, 30.0),
    "one_slot": (20.0, 30.0),
    "two_slot": (20.0, 30.0),
}
ARM_MAKESPAN = {
    "managed": 120.0,
    "direct": 90.0,
    "static_j2": 95.0,
    "coreslot": 98.0,
    "preset": 100.0,
    "one_slot": 100.0,
    "two_slot": 100.0,
}


def _trace(history, round_number, job_index):
    request = 1_000_000 + round_number * 1000 + job_index * 100
    wait_ms = round_number * 100 + job_index * 10
    grant = request + wait_ms * 1000
    started = grant + 100_000
    exited = started + 50_000
    cleanup = exited + 10_000
    return {
        "lease_id": f"tc_{history}_{round_number}_{job_index}",
        "allocated_workers": 1,
        "request_us": request,
        "grant_us": grant,
        "workload_started_us": started,
        "workload_exited_us": exited,
        "cleanup_finished_us": cleanup,
        "client_finished_us": cleanup + 10_000,
        "reclaim_finished_us": exited + 5_000,
        "reclaim_confirmed": True,
        "cgroup_stats_finish_usec": 100,
        "systemd_oom_check_usec": 1000,
        "queue_reasons": [],
    }


def build_history(out, history, rounds=EXPECTED_ROUNDS, arms=None):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    arms = tuple(arms or MATRIX.REQUIRED_ARMS)
    config = out / "host.toml"
    config.write_text("[policy]\nmonitor_host_pressure=true\n", encoding="utf-8")
    entries = []
    for round_number in range(1, rounds + 1):
        order = competitive.comparison_order(round_number - 1, list(arms), competitive.ORDER)
        row = {}
        for name in order:
            ticks = [
                {
                    "due": 1,
                    "start": 1,
                    "end": 1.010,
                    "response_ms": 10,
                    "lateness_ms": 0,
                    "duration_ms": 10,
                    "ok": True,
                    "error": None,
                    "mode": "git",
                    "stages_ms": {"git": 10},
                }
                for _ in range(40)
            ]
            tick_path = out / f"round-{round_number}-{name}.jsonl"
            tick_path.write_text(
                "".join(json.dumps(tick) + "\n" for tick in ticks), encoding="utf-8"
            )
            probe = competitive.low.summarize_ticks(ticks, 40)
            probe["samples"] = probe["successful"]
            durations = ARM_DURATIONS[name]
            jobs = []
            for index in (0, 1):
                trace = None
                if name == "managed":
                    trace = _trace(history, round_number, index)
                job = {
                    "index": index,
                    "label": f"job-{index}",
                    "argv": ["/bin/true"],
                    "exit": 0,
                    "timeout": False,
                    "started_ms": 0.0,
                    "arrival_ms": 0.0,
                    "duration_ms": durations[index],
                    "finished_ms": durations[index],
                    "tests": {"passed": 1, "failed": 0},
                    "stderr_tail": "",
                    "trace": trace,
                    "queue_ms": None,
                }
                if trace is not None:
                    job["queue_ms"] = (
                        trace["grant_us"] - trace["request_us"]
                    ) / 1000.0
                jobs.append(job)
            arm = {
                "ticks_file": tick_path.name,
                "ticks_sha256": competitive.low._digest(tick_path),
                "probe": probe,
                "job_count": 2,
                "success_count": 2,
                "makespan_ms": ARM_MAKESPAN[name],
                "elapsed_ms": ARM_MAKESPAN[name],
                "oom_kills": 0,
                "timeouts": 0,
                "verified": True,
                "residual": False,
                "fail_open": False,
                "scope_residual_pids": [],
                "slice": {"shared": True, "drained": True, "error": None},
                "daemon": {"exit": 0},
                "jobs": jobs,
                "parent_cpu": None,
                "aggregate": {"throughput": {"jobs_per_sec": 1.0}},
            }
            if name == "managed":
                arm["daemon_startup"] = {
                    "socket_ms": 5,
                    "startup_ms": 70,
                    "status_checks": 1,
                }
            row[name] = arm
        entries.append({"round": round_number, "order": order, "arms": row})
    rows = [entry["arms"] for entry in entries]
    report = {
        "scenario": "W1",
        "history": history,
        "arms": list(arms),
        "requested_rounds": rounds,
        "interval_ms": 25,
        "settle_secs": 10,
        "binary_sha256": BINARY_SHA,
        "coreslot_sha256": CORESLOT_SHA,
        "order_scheme": competitive.ORDER,
        "daemon_start": "ready",
        "fixture": {
            "digest": "a" * 64,
            "history": history,
            "daemon_start": "ready",
            "work_ms": 1,
            "iterations": 50000000,
        },
        "policies": competitive.policy_settings(config, None),
        "config_sha256": competitive.low._digest(config),
        "rounds": entries,
    }
    refresh_derived(out, report, rows, arms, entries, config)
    return out


def refresh_derived(out, report, rows, arms, entries, config=None):
    config = config or (Path(out) / "host.toml")
    report["policies"] = competitive.policy_settings(config, None)
    report["config_sha256"] = competitive.low._digest(config)
    report["score"] = competitive_score.score(rows, list(arms), report["requested_rounds"])
    report["status"] = report["score"]["status"]
    report["observations"] = competitive_score.observations(rows, list(arms))
    report["aa_delta_ms"] = competitive.control_diagnostics(entries)
    report["raw_checks"] = competitive.low.verify_raw_ticks(Path(out), report)
    (Path(out) / "report.json").write_text(
        json.dumps(report, allow_nan=False), encoding="utf-8"
    )


def load_report(path):
    try:
        return json.loads((Path(path) / "report.json").read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise AssertionError(f"cannot read test report: {error}") from error


def summarize_dirs(cold, warm, **overrides):
    kwargs = {
        "expected_rounds": EXPECTED_ROUNDS,
        "expected_binary_sha256": BINARY_SHA,
        "expected_coreslot_sha256": CORESLOT_SHA,
        "expected_coreslot_commit": CORESLOT_COMMIT,
    }
    kwargs.update(overrides)
    return MATRIX.summarize(cold, warm, **kwargs)


class CompetitiveMatrixTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.base = Path(cls.temp.name) / "base"
        cls.cold = build_history(cls.base / "cold", "cold")
        cls.warm = build_history(cls.base / "warm", "warm")
        replay = competitive.replay(cls.cold)
        if replay.get("status") != "COMPLETE" or not replay.get("raw_checks", {}).get("ok"):
            raise AssertionError(f"fixture does not replay: {replay}")

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def copy_pair(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        shutil.copytree(self.cold, root / "cold")
        shutil.copytree(self.warm, root / "warm")
        return root / "cold", root / "warm"

    def test_complete_summary_has_paired_aa_queue_fairness_and_missing(self):
        summary = summarize_dirs(self.cold, self.warm)
        self.assertEqual(summary["status"], "COMPLETE", summary["reasons"])
        self.assertEqual(summary["minimum_rounds"], 6)
        self.assertEqual(summary["expected_rounds"], 6)
        self.assertEqual(summary["arms"], list(MATRIX.REQUIRED_ARMS))
        self.assertEqual(summary["primary_arms"]["B0"], "direct")
        self.assertEqual(summary["primary_arms"]["B1"], "static_j2")
        self.assertEqual(summary["primary_arms"]["B2"], "managed")
        self.assertEqual(summary["primary_arms"]["reference"], "coreslot")
        self.assertEqual(summary["reference_systems"]["coreslot"]["commit"], CORESLOT_COMMIT)
        self.assertFalse(summary["reference_systems"]["agent-queue"]["included"])
        self.assertIsNone(summary["reference_systems"]["agent-queue"]["result"])
        self.assertTrue(summary["reference_systems"]["agent-queue"]["support_constraints"])

        for history in ("cold", "warm"):
            result = summary["histories"][history]
            self.assertEqual(result["status"], "COMPLETE", result["reasons"])
            self.assertTrue(result["aa_gate"]["pass"])
            self.assertEqual(result["aa_gate"]["makespan_ms"]["pairs"], 6)
            self.assertEqual(result["paired"]["direct"]["makespan_ms"]["median"], 120.0 / 90.0)
            self.assertEqual(result["paired"]["static_j2"]["makespan_ms"]["median"], 120.0 / 95.0)
            self.assertEqual(result["paired"]["coreslot"]["makespan_ms"]["median"], 120.0 / 98.0)

            queue = result["queue_percentiles_ms"]["managed_scheduler_request_to_grant"]
            self.assertEqual(queue["source"], "job trace grant_us - request_us")
            self.assertEqual(queue["n"], 12)
            self.assertEqual(queue["expected"], 12)
            self.assertEqual(queue["missing"], 0)
            self.assertEqual(queue["p50_ms"], 310.0)
            self.assertEqual(queue["p95_ms"], 610.0)
            self.assertEqual(queue["p99_ms"], 610.0)
            self.assertEqual(queue["max_ms"], 610.0)
            dispatch = result["queue_percentiles_ms"]["dispatch_wait_by_arm"]
            self.assertEqual(set(dispatch), set(MATRIX.REQUIRED_ARMS))
            for stats in dispatch.values():
                self.assertEqual(stats["missing"], 0)
                self.assertEqual(stats["p50_ms"], 0.0)

            fairness = result["fairness"]["managed"]
            self.assertEqual(fairness["job_duration_gap_ms"]["p50_ms"], 10.0)
            self.assertEqual(fairness["finish_gap_ms"]["p50_ms"], 10.0)
            self.assertEqual(fairness["per_job"]["0"]["duration_ms"]["p50_ms"], 20.0)
            self.assertEqual(fairness["per_job"]["1"]["duration_ms"]["p50_ms"], 30.0)
            gaps = result["paired_per_job_gaps_ms"]
            self.assertEqual(gaps["direct"]["0"]["p50_ms"], 5.0)
            self.assertEqual(gaps["direct"]["1"]["p50_ms"], 5.0)
            self.assertEqual(gaps["coreslot"]["0"]["p50_ms"], 2.0)

        self.assertEqual(summary["histories"]["cold"]["fixture_digest"], "a" * 64)
        cold = summary["histories"]["cold"]
        self.assertEqual(cold["sampling"]["interval_ms"], 25)
        self.assertEqual(cold["sampling"]["iterations"], 50000000)
        self.assertEqual(cold["sampling"]["minimum_samples"], 40)
        self.assertEqual(cold["latency_ms"]["direct"]["probe_response_p95_ms"]["n"], 6)
        self.assertEqual(cold["latency_ms"]["direct"]["probe_response_p95_ms"]["p50_ms"], 10.0)
        self.assertEqual(cold["arm_metrics"]["managed"]["makespan_ms"]["p50_ms"], 120.0)
        self.assertEqual(cold["arm_metrics"]["managed"]["probe"]["samples"]["missing"], 0)
        self.assertEqual(cold["observations"]["arms"]["managed"]["jobs_per_sec"]["n"], 6)
        missing_fields = [entry["field"] for entry in summary["missing_telemetry"]]
        self.assertIn("internal_queue_ms", missing_fields)
        coreslot_missing = [
            entry for entry in summary["missing_telemetry"]
            if entry["field"] == "internal_queue_ms"
        ]
        self.assertTrue(coreslot_missing)
        self.assertTrue(all(entry["required"] is False for entry in coreslot_missing))

    def test_fewer_than_six_rounds_is_incomplete(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        five = build_history(root / "cold", "cold", rounds=5)
        warm = build_history(root / "warm", "warm", rounds=5)
        summary = summarize_dirs(five, warm, expected_rounds=5)
        self.assertEqual(summary["status"], "INCOMPLETE")
        self.assertTrue(
            any("fewer_than_6_rounds" in reason for reason in summary["reasons"]),
            summary["reasons"],
        )

    def test_missing_or_tampered_evidence_is_incomplete_without_metrics(self):
        cold, warm = self.copy_pair()
        (cold / "round-1-managed.jsonl").unlink()
        summary = summarize_dirs(cold, warm)
        self.assertEqual(summary["status"], "INCOMPLETE")
        self.assertIsNone(summary["histories"]["cold"]["paired"])
        self.assertIn("INCOMPLETE", summary["histories"]["cold"]["status"])
        self.assertTrue(
            any("replay" in reason for reason in summary["histories"]["cold"]["reasons"]),
            summary["histories"]["cold"]["reasons"],
        )

    def test_oversized_report_fails_closed(self):
        cold, warm = self.copy_pair()
        report = cold / "report.json"
        report.write_bytes(b"")
        with report.open("r+b") as stream:
            stream.truncate(MATRIX.MAX_REPORT_BYTES + 1)
        summary = summarize_dirs(cold, warm)
        self.assertEqual(summary["status"], "INCOMPLETE")
        self.assertTrue(
            any("exceeds" in reason for reason in summary["histories"]["cold"]["reasons"]),
            summary["histories"]["cold"]["reasons"],
        )
        self.assertIsNone(summary["histories"]["cold"]["paired"])

    def test_wrong_pinned_hashes_or_history_label_fail_closed(self):
        cold, warm = self.copy_pair()
        report = load_report(cold)
        report["history"] = "warm"
        (cold / "report.json").write_text(json.dumps(report), encoding="utf-8")
        summary = summarize_dirs(cold, warm, expected_binary_sha256="3" * 64)
        self.assertEqual(summary["status"], "INCOMPLETE")
        reasons = summary["reasons"]
        self.assertTrue(
            any("history label" in reason for reason in reasons), reasons
        )
        self.assertTrue(
            any("binary_sha256 does not match" in reason for reason in reasons),
            reasons,
        )

    def test_missing_managed_queue_telemetry_is_explicit_and_incomplete(self):
        cold, warm = self.copy_pair()
        report = load_report(cold)
        rows = [entry["arms"] for entry in report["rounds"]]
        managed = report["rounds"][0]["arms"]["managed"]
        del managed["jobs"][0]["trace"]["request_us"]
        refresh_derived(cold, report, rows, report["arms"], report["rounds"])
        summary = summarize_dirs(cold, warm)
        self.assertEqual(summary["status"], "INCOMPLETE")
        cold_result = summary["histories"]["cold"]
        self.assertEqual(cold_result["status"], "INCOMPLETE")
        queue = cold_result["queue_percentiles_ms"]["managed_scheduler_request_to_grant"]
        self.assertEqual(queue["missing"], 1)
        self.assertEqual(queue["n"], 11)
        self.assertTrue(
            any(
                entry["history"] == "cold"
                and entry["arm"] == "managed"
                and entry["field"] == "scheduler_queue_ms"
                and entry["required"] is True
                for entry in summary["missing_telemetry"]
            ),
            summary["missing_telemetry"],
        )

    def test_aa_gate_failure_is_incomplete_and_reported(self):
        cold, warm = self.copy_pair()
        report = load_report(cold)
        rows = [entry["arms"] for entry in report["rounds"]]
        for entry in report["rounds"]:
            entry["arms"]["preset"]["makespan_ms"] = 130.0
            entry["arms"]["preset"]["elapsed_ms"] = 130.0
        refresh_derived(cold, report, rows, report["arms"], report["rounds"])
        summary = summarize_dirs(cold, warm)
        self.assertEqual(summary["status"], "INCOMPLETE")
        cold_result = summary["histories"]["cold"]
        self.assertFalse(cold_result["aa_gate"]["pass"])
        self.assertTrue(
            any(
                "aa_makespan_unstable" in reason
                for reason in cold_result["reasons"]
            ),
            cold_result["reasons"],
        )

    def test_cli_exit_code_and_bounded_output(self):
        cold, warm = self.copy_pair()
        report = load_report(cold)
        rows = [entry["arms"] for entry in report["rounds"]]
        del report["rounds"][0]["arms"]["managed"]["jobs"][0]["trace"]["request_us"]
        refresh_derived(cold, report, rows, report["arms"], report["rounds"])
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "summary.json"
            command = [
                sys.executable,
                "-B",
                str(MODULE_PATH),
                "summarize",
                "--cold",
                str(cold),
                "--warm",
                str(warm),
                "--out",
                str(out),
                "--expected-rounds",
                str(EXPECTED_ROUNDS),
                "--binary-sha256",
                BINARY_SHA,
                "--coreslot-sha256",
                CORESLOT_SHA,
                "--coreslot-commit",
                CORESLOT_COMMIT,
                "--coreslot-repository",
                "core-slot/coreslot",
            ]
            result = subprocess.run(command, capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertIn("INCOMPLETE", result.stdout)
            self.assertTrue(out.is_file())
            self.assertLessEqual(out.stat().st_size, MATRIX.MAX_SUMMARY_BYTES)
            try:
                output = json.loads(out.read_text(encoding="utf-8"))
            except (OSError, ValueError) as error:
                raise AssertionError(f"invalid summary output: {error}") from error
            self.assertEqual(output["status"], "INCOMPLETE")
            self.assertFalse(output["reference_systems"]["agent-queue"]["included"])

    def test_cli_exit_zero_for_complete_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "summary.json"
            result = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    str(MODULE_PATH),
                    "summarize",
                    "--cold",
                    str(self.cold),
                    "--warm",
                    str(self.warm),
                    "--out",
                    str(out),
                    "--expected-rounds",
                    str(EXPECTED_ROUNDS),
                    "--binary-sha256",
                    BINARY_SHA,
                    "--coreslot-sha256",
                    CORESLOT_SHA,
                    "--coreslot-commit",
                    CORESLOT_COMMIT,
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("COMPLETE", result.stdout)
            self.assertTrue(out.is_file())

    def test_public_summary_redacts_paths_and_keeps_metrics(self):
        summary = summarize_dirs(self.cold, self.warm)
        summary["reasons"] = [
            "/home/runner/work/private-repo failed",
            "C:\\Users\\runner\\secret\\report.json",
            "https://example.invalid/core-slot/coreslot",
            "safe_reason",
        ]
        summary["histories"]["cold"]["reasons"].append(
            "/tmp/private-cache/round-1.jsonl unreadable"
        )
        public = MATRIX.public_summary(summary)
        self.assertTrue(public["anonymized"])
        encoded = json.dumps(public)
        self.assertNotIn("private-repo", encoded)
        self.assertNotIn("private-cache", encoded)
        self.assertNotIn("secret", encoded)
        self.assertIn("safe_reason", encoded)
        self.assertIn("https://example.invalid/core-slot/coreslot", encoded)
        self.assertEqual(public["status"], "COMPLETE")
        self.assertEqual(
            public["histories"]["cold"]["latency_ms"]["direct"]
            ["probe_response_p95_ms"]["p50_ms"],
            10.0,
        )
        self.assertEqual(
            public["histories"]["warm"]["paired"]["direct"]["makespan_ms"]["median"],
            120.0 / 90.0,
        )
        self.assertIn("<redacted-path>", encoded)

    def test_cli_public_summary_matches_allowlist(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "summary.json"
            public_out = root / "public-summary.json"
            result = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    str(MODULE_PATH),
                    "summarize",
                    "--cold",
                    str(self.cold),
                    "--warm",
                    str(self.warm),
                    "--out",
                    str(out),
                    "--public-out",
                    str(public_out),
                    "--expected-rounds",
                    str(EXPECTED_ROUNDS),
                    "--binary-sha256",
                    BINARY_SHA,
                    "--coreslot-sha256",
                    CORESLOT_SHA,
                    "--coreslot-commit",
                    CORESLOT_COMMIT,
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            public = json.loads(public_out.read_text(encoding="utf-8"))
            self.assertTrue(public["anonymized"])
            self.assertEqual(public["status"], "COMPLETE")
            for key in ("arm_metrics", "latency_ms", "observations", "sampling"):
                self.assertIn(key, public["histories"]["cold"])
            self.assertNotIn("fixture_root", json.dumps(public))

    def test_workflow_invariants(self):
        text = WORKFLOW_PATH.read_text(encoding="utf-8")
        self.assertRegex(text, r"(?m)^on:\n  workflow_dispatch:")
        self.assertNotRegex(text, r"(?m)^  (push|pull_request):")
        self.assertIn("runs-on: ubuntu-24.04", text)
        self.assertIn("timeout-minutes: 240", text)
        self.assertIn("contents: read", text)
        self.assertNotIn("contents: write", text)
        self.assertNotIn("secrets.", text)
        self.assertIn("TC_BENCH_GUARD: '1'", text)
        self.assertIn("loginctl enable-linger", text)
        self.assertIn("systemctl --user show-environment", text)
        self.assertIn("cgroup2fs", text)
        self.assertIn("core-slot/coreslot", text)
        self.assertIn(CORESLOT_COMMIT, text)
        self.assertIn("08c2a37", text)
        self.assertIn("gh api", text)
        self.assertIn("repos/${CORESLOT_REPOSITORY}/commits/${CORESLOT_SHORT_SHA}", text)
        self.assertIn("goreleaser release", text)
        self.assertIn("actions/setup-go", text)
        self.assertIn("main:[[:space:]]+\\./cmd/coreslot", text)
        self.assertIn("go build", text)
        self.assertIn("--history \"$history\"", text)
        self.assertIn("for history in cold warm", text)
        self.assertIn('host_config="$matrix/host.toml"', text)
        self.assertIn("[host]", text)
        self.assertIn("memory_reserve_mb=128", text)
        self.assertIn("unknown_job_mb=128", text)
        self.assertIn("default_max_workers=2", text)
        self.assertRegex(
            text,
            r"\[host\]\s*\n\s*memory_reserve_mb=128\s*\n\s*unknown_job_mb=128"
            r"\s*\n\s*default_max_workers=2",
        )
        self.assertRegex(text, r"\[policy\]\s*\n\s*monitor_host_pressure=true")
        self.assertIn('--config "$host_config"', text)
        self.assertIn("--coreslot \"$CORESLOT_BINARY\"", text)
        self.assertIn("--scenario \"$BENCH_SCENARIO\"", text)
        self.assertIn("--rounds \"$ROUNDS\"", text)
        self.assertIn("--iterations 200000000", text)
        self.assertIn("--interval-ms 100", text)
        self.assertIn("--settle-secs 10", text)
        self.assertNotIn("--iterations 50000000", text)
        self.assertNotIn("--interval-ms 50", text)
        self.assertNotIn("--iterations 10000000", text)
        self.assertNotIn("--interval-ms 25", text)
        self.assertIn("--public-out \"$matrix/public-summary.json\"", text)
        self.assertIn("public-summary.json", text)
        self.assertIn("test \"$ROUNDS\" -ge 6", text)
        self.assertIn("--replay \"$out\"", text)
        self.assertIn("competitive-matrix.py", text)
        self.assertIn("summarize", text)
        provenance_step = text.split("- name: Record benchmark provenance", 1)[1]
        provenance_step = provenance_step.split("\n      - name:", 1)[0]
        self.assertRegex(
            provenance_step,
            r"(?m)^        env:\n          ROUNDS: \$\{\{ inputs\.rounds \}\}$",
        )
        self.assertIn("if: always()", text)
        self.assertIn("actions/upload-artifact@", text)
        self.assertNotRegex(text, r"(?m)^\s*uses: actions/(checkout|upload-artifact)@v")


if __name__ == "__main__":
    unittest.main()

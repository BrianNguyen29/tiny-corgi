#!/usr/bin/env python3
"""Known-answer tests for low-core.py: scorer, CLI contract and cleanup paths."""

import importlib.util
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

HARNESS = Path(__file__).with_name("low-core.py")

FAKE_BINARY = '''#!/usr/bin/env python3
"""Stands in for `tinycorgi` so the CLI can be tested without cargo or a daemon."""

import json
import sys

PRESET = json.loads(r"""__PRESET__""")

if sys.argv[1:2] == ["preset"]:
    print(json.dumps(PRESET))
    raise SystemExit(0)
raise SystemExit(f"unexpected argv: {sys.argv[1:]}")
'''


def load_harness():
    spec = importlib.util.spec_from_file_location("low_core_harness", HARNESS)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {HARNESS}")
    module = importlib.util.module_from_spec(spec)
    # Dataclasses resolve annotations through sys.modules, so register before executing.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


LOW_CORE = load_harness()


def preset_payload(workers: int | None = 2, slots: int | None = 1):
    return {
        "schema": "tinycorgi.preset",
        "schema_version": 1,
        "profiles": [
            {"profile": "compile", "workers_per_command": 3, "command_slots": 1,
             "estimated_peak_mib": 5632, "commands": ["cargo build -j 3"]},
            {"profile": "test", "workers_per_command": workers, "command_slots": slots,
             "estimated_peak_mib": 2944, "commands": []},
        ],
    }


def make_arm(name, p95=10.0, makespan=1000.0, ticks=40, successes=2, job_count=2,
             lease=True, fail_open=False, error=None, daemon_exit=0, populated=None,
             leases=None):
    if leases is None:
        leases = ([f"tc_low_core_{name}_{index}" for index in range(job_count)]
                  if lease else [None] * job_count)
    jobs = [
        {"exit": 0 if index < successes else 1, "timeout": False,
         "trace": {"lease_id": leases[index]} if index < len(leases) and leases[index] else None}
        for index in range(job_count)
    ]
    arm = {
        "cap": 1,
        "workers": None if name == "direct" else 2,
        "elapsed_ms": makespan,
        "makespan_ms": makespan if successes == job_count else None,
        "success_count": successes,
        "job_count": job_count,
        "fail_open": fail_open,
        "lease_verified": (LOW_CORE.distinct_managed_leases(jobs)
                           if name == "managed" else None),
        "jobs": jobs,
        "probe": {"ticks": ticks, "successful": ticks, "p95_ms": p95},
        "error": error,
    }
    if name == "managed":
        arm["daemon"] = {"exit": daemon_exit}
        arm["slice"] = {"populated": populated}
    return arm


def make_round(number, min_samples=20, drop=(), **per_arm):
    arms = {}
    for name in LOW_CORE.ARMS:
        if name in drop:
            continue
        values = per_arm.get(name, {})
        arms[name] = make_arm(name, **values)
        arms[name]["problems"] = LOW_CORE.arm_problems(name, arms[name], min_samples)
    return {"round": number, "order": LOW_CORE.order_for_round(number - 1),
            "settle": {"settled": True}, "arms": arms}


def make_aa_round(number, slots=1, min_samples=20, drop=(), **per_arm):
    reference = LOW_CORE.aa_reference_name(slots)
    arms = {}
    for name in ("preset", reference):
        if name in drop:
            continue
        arm = make_arm(name, **per_arm.get(name, {}))
        arm["cap"] = slots
        arm["problems"] = LOW_CORE.arm_problems(name, arm, min_samples)
        arms[name] = arm
    return {"round": number,
            "order": LOW_CORE.order_for_round(number - 1, ("preset", reference)),
            "settle": {"settled": True}, "arms": arms}


def write_fake_binary(root, payload):
    path = root / "fake-tinycorgi"
    path.write_text(FAKE_BINARY.replace("__PRESET__", json.dumps(payload)), encoding="utf-8")
    path.chmod(0o755)
    return path


class ScorerTest(unittest.TestCase):
    def test_relative_output_is_resolved_before_changing_cwd(self):
        args = LOW_CORE.parse_args(['--binary', sys.executable, '--out', 'relative/new-run',
                                    '--rounds', '1'])
        self.assertEqual(args.out, Path.cwd() / 'relative/new-run')

    def test_slice_names_are_private_to_each_directory(self):
        self.assertNotEqual(LOW_CORE.slice_name(Path('a/run')), LOW_CORE.slice_name(Path('b/run')))

    def test_slice_read_failure_invalidates_arm(self):
        arm = make_arm('managed')
        arm['slice']['error'] = 'unreadable events'
        self.assertIn('managed_slice_unconfirmed', LOW_CORE.arm_problems('managed', arm, 1))

    def test_missing_guarded_slice_invalidates_arm(self):
        arm = make_arm('managed')
        with mock.patch.object(LOW_CORE.bench_limits, 'guarded', return_value=True), \
                mock.patch.object(LOW_CORE, 'control_group', return_value=None):
            arm['slice'] = LOW_CORE.cleanup_slice('fixture.slice')
        self.assertIn('managed_slice_unconfirmed', LOW_CORE.managed_problems(arm))

    def test_probe_error_invalidates_arm_even_with_enough_ticks(self):
        arm = make_arm('direct')
        arm['probe']['errors'] = ['git failed']
        self.assertIn('probe_error', LOW_CORE.arm_problems('direct', arm, 1))

    def test_percentile_uses_nearest_rank(self):
        self.assertEqual(LOW_CORE.percentile([1, 2, 3], 0.95), 3)
        self.assertEqual(LOW_CORE.percentile(list(range(1, 21)), 0.95), 19)
        self.assertEqual(LOW_CORE.percentile([5.0], 0.50), 5.0)
        self.assertIsNone(LOW_CORE.percentile([], 0.95))

    def test_round_order_rotates_every_arm_once(self):
        for index in range(5):
            order = LOW_CORE.order_for_round(index)
            self.assertEqual(sorted(order), sorted(LOW_CORE.ARMS))
            self.assertEqual(order[0], LOW_CORE.ARMS[index])

    def test_complete_fast_round_passes(self):
        report = LOW_CORE.score(
            [make_round(i, managed={"makespan": 500.0}) for i in range(1, 6)], 5, 20
        )
        self.assertEqual(report["verdict"], "PASS", report["reasons"])
        self.assertEqual(report["reasons"], [])
        self.assertTrue(report["gates"]["latency"])
        self.assertTrue(report["gates"]["makespan"])
        self.assertEqual(report["comparisons"]["managed_vs_preset"]["p95"]["median"], 1.0)
        self.assertEqual(
            report["comparisons"]["managed_vs_preset"]["makespan"]["median"], 0.5
        )

    def test_smoke_and_bootstrap(self):
        rows = [make_round(i) for i in range(1, 6)]
        report = LOW_CORE.score(rows[:4], 4, 20)
        self.assertEqual(report['verdict'], 'INCOMPLETE')
        metric = LOW_CORE.score(rows, 5, 20)['comparisons']['managed_vs_preset']['p95']
        self.assertEqual(metric['bootstrap_median_95'], [1, 1])

    def test_unstable_identical_controls(self):
        rows = [make_round(i, preset={'p95': 12, 'makespan': 1060}) for i in range(1, 6)]
        single = LOW_CORE.score(rows, 5, 20)
        self.assertIn('aa_makespan_unstable', single['reasons'])
        for row in rows:
            row['arms']['preset']['cap'] = 2
        report = LOW_CORE.score(rows, 5, 20)
        self.assertEqual(report['verdict'], 'INCOMPLETE')
        self.assertIn('aa_p95_unstable', report['reasons'])
        self.assertIn('aa_makespan_unstable', report['reasons'])

    def test_missed_threshold_and_pressure(self):
        arm = make_arm('direct')
        arm['probe'].update(scheduled=100, missed=10)
        self.assertEqual(LOW_CORE.arm_problems('direct', arm, 10), [])
        arm['probe']['missed'] = 11
        self.assertIn('probe_missed_over_10pct', LOW_CORE.arm_problems('direct', arm, 10))
        with mock.patch.object(Path, 'read_text', return_value='MemAvailable: 1024 kB'):
            with self.assertRaises(LOW_CORE.bench_limits.ResourceLimit):
                LOW_CORE.bench_limits.check_host()

    def test_guard_checks_both_memory_and_cpu_limits(self):
        limits = LOW_CORE.bench_limits
        for data in [('max', '0', '200000 100000'), ('2147483648', '1', '200000 100000'),
                     ('2147483648', '0', '201000 100000')]:
            with mock.patch.object(Path, 'read_text', side_effect=data):
                with self.assertRaises(limits.ResourceLimit):
                    limits.verify_limits('/fixture')

    def test_host_stop_conditions(self):
        limits = LOW_CORE.bench_limits
        for psi, swap, kills in [(5, 0, 0), (0, 100000, 0), (0, 0, 1)]:
            data = ['MemAvailable: 8192000 kB', f'some avg10={psi}',
                    f'pswpout {swap}\noom_kill {kills}']
            with mock.patch.dict(limits._last, time=time.monotonic(), pswpout=0, oom_kill=0), \
                    mock.patch.object(Path, 'read_text', side_effect=data), \
                    mock.patch.object(Path, 'exists', return_value=True):
                with self.assertRaises(limits.ResourceLimit):
                    limits.check_host()

    def test_checkpoint_and_output_bound(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            LOW_CORE.write_report(out, {'rounds': []})
            path = LOW_CORE.write_report(out, {'rounds': [1]})
            self.assertEqual(json.loads(LOW_CORE.read_output(path)), {'rounds': [1]})
            with self.assertRaises(LOW_CORE.HarnessError):
                LOW_CORE.read_output(path, 4)

    def test_slow_managed_arm_fails_the_gates(self):
        report = LOW_CORE.score(
            [make_round(i, managed={"makespan": 1600.0}) for i in range(1, 6)], 5, 20
        )
        self.assertEqual(report["verdict"], "FAIL")
        self.assertFalse(report["gates"]["makespan"])
        self.assertTrue(report["gates"]["latency"])

    def test_insufficient_probe_samples_is_incomplete(self):
        report = LOW_CORE.score([make_round(1, direct={"ticks": 3})], 1, 20)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(
            any("direct" in reason and "insufficient_probe_samples" in reason
                for reason in report["reasons"]),
            report["reasons"],
        )

    def test_failed_job_removes_makespan_and_invalidates_round(self):
        arm = make_arm("direct", successes=1)
        self.assertIsNone(arm["makespan_ms"])
        report = LOW_CORE.score([make_round(1, direct={"successes": 1})], 1, 20)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("job_failed: 1/2" in reason for reason in report["reasons"]))

    def test_managed_lease_is_required(self):
        report = LOW_CORE.score([make_round(1, managed={"lease": False})], 1, 20)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("managed_lease_missing" in reason for reason in report["reasons"]))

    def test_duplicate_managed_lease_is_incomplete(self):
        report = LOW_CORE.score(
            [make_round(1, managed={"leases": ["tc_same", "tc_same"]})], 1, 20
        )
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("managed_lease_duplicate" in reason
                            for reason in report["reasons"]), report["reasons"])
        shared = [{"trace": {"lease_id": "tc_same"}}, {"trace": {"lease_id": "tc_same"}}]
        self.assertFalse(LOW_CORE.distinct_managed_leases(shared))

    def test_lease_without_the_tc_prefix_is_incomplete(self):
        report = LOW_CORE.score(
            [make_round(1, managed={"leases": ["lease_a", "tc_b"]})], 1, 20
        )
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("managed_lease_missing" in reason
                            for reason in report["reasons"]), report["reasons"])

    def test_daemon_exit_failure_is_incomplete(self):
        report = LOW_CORE.score([make_round(1, managed={"daemon_exit": 1})], 1, 20)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("managed_daemon_exit: 1" in reason
                            for reason in report["reasons"]), report["reasons"])

    def test_missing_daemon_evidence_is_incomplete(self):
        arm = make_arm("managed")
        del arm["daemon"]
        self.assertIn("managed_daemon_missing", LOW_CORE.arm_problems("managed", arm, 20))

    def test_populated_slice_is_incomplete(self):
        report = LOW_CORE.score([make_round(1, managed={"populated": "1"})], 1, 20)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("managed_slice_populated" in reason
                            for reason in report["reasons"]), report["reasons"])

    def test_drained_slice_keeps_the_round_valid(self):
        report = LOW_CORE.score(
            [make_round(i, managed={"populated": "0", "makespan": 500.0}) for i in range(1, 6)], 5, 20
        )
        self.assertEqual(report["verdict"], "PASS", report["reasons"])
        self.assertEqual(report["reasons"], [])

    def test_fail_open_is_never_scored_as_managed(self):
        report = LOW_CORE.score([make_round(1, managed={"fail_open": True})], 1, 20)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("managed_fail_open" in reason for reason in report["reasons"]))

    def test_arm_error_and_missing_arm_are_incomplete(self):
        report = LOW_CORE.score([make_round(1, drop=("managed",))], 1, 20)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("managed: arm_missing" in reason for reason in report["reasons"]))
        errored = LOW_CORE.score([make_round(1, preset={"error": "daemon died"})], 1, 20)
        self.assertTrue(any("arm_error: daemon died" in reason for reason in errored["reasons"]))

    def test_round_count_must_match_the_request(self):
        report = LOW_CORE.score([make_round(1)], 2, 20)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertIn("measured_rounds: 1 of 2", report["reasons"])

    def test_aa_only_cannot_prove_managed_win(self):
        rows = [make_aa_round(i) for i in range(1, 6)]
        report = LOW_CORE.score(rows, 5, 20, aa_only=True)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertIn("aa_only_no_managed_win", report["reasons"])
        self.assertTrue(report["aa_only"])
        self.assertFalse(report["managed_win"])
        self.assertEqual(report["gates"], {})
        self.assertIn("aa_preset_vs_one_slot", report["comparisons"])
        self.assertNotIn("managed_vs_preset", report["comparisons"])

    def test_aa_only_reports_unstable_controls_and_missing_arm(self):
        rows = [make_aa_round(i, preset={"p95": 12, "makespan": 1060})
                for i in range(1, 6)]
        report = LOW_CORE.score(rows, 5, 20, aa_only=True)
        self.assertIn("aa_p95_unstable", report["reasons"])
        self.assertIn("aa_makespan_unstable", report["reasons"])
        missing = [make_aa_round(i, drop=("preset_one_slot",)) for i in range(1, 6)]
        report = LOW_CORE.score(missing, 5, 20, aa_only=True)
        self.assertTrue(any("preset_one_slot: arm_missing" in reason
                            for reason in report["reasons"]), report["reasons"])

    def test_aa_only_picks_two_slot_reference_when_preset_allows_two(self):
        rows = [make_aa_round(i, slots=2) for i in range(1, 6)]
        report = LOW_CORE.score(rows, 5, 20, aa_only=True)
        self.assertIn("aa_preset_vs_two_slot", report["comparisons"])
        self.assertEqual(report["verdict"], "INCOMPLETE")

    def test_confirmation_requires_forty_samples(self):
        rows = [make_round(i, managed={"makespan": 500.0}) for i in range(1, 6)]
        for row in rows:
            for arm in row["arms"].values():
                arm["probe"]["ticks"] = 39
                arm["probe"]["successful"] = 39
        report = LOW_CORE.score(rows, 5, 10)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("insufficient_confirmation_samples: 39 < 40" in reason
                            for reason in report["reasons"]), report["reasons"])
        for row in rows:
            for arm in row["arms"].values():
                arm["probe"]["ticks"] = 40
                arm["probe"]["successful"] = 40
        report = LOW_CORE.score(rows, 5, 10)
        self.assertEqual(report["verdict"], "PASS", report["reasons"])
        self.assertTrue(report["managed_win"])

    def test_smoke_keeps_incomplete_reason(self):
        report = LOW_CORE.score([make_round(1)], 1, 10)
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertIn("smoke_only_less_than_five_rounds", report["reasons"])
        aa_report = LOW_CORE.score([make_aa_round(1)], 1, 10, aa_only=True)
        self.assertEqual(aa_report["verdict"], "INCOMPLETE")
        self.assertIn("smoke_only_less_than_five_rounds", aa_report["reasons"])

    def test_raw_check_failure_is_incomplete(self):
        rows = [make_round(i, managed={"makespan": 500.0}) for i in range(1, 6)]
        report = LOW_CORE.score(
            rows, 5, 20,
            raw_checks={"ok": False, "problems": ["round 1 preset: ticks_sha256_mismatch"]},
        )
        self.assertEqual(report["verdict"], "INCOMPLETE")
        self.assertTrue(any("raw_ticks: round 1 preset: ticks_sha256_mismatch" in reason
                            for reason in report["reasons"]), report["reasons"])

    def test_raw_tick_checks_verify_digest_counts_p95_and_stages(self):
        def tick(due, response):
            return {"due": due, "start": due + 0.01, "end": due + 0.01 + response / 1000.0,
                    "response_ms": response, "lateness_ms": 10.0,
                    "duration_ms": response, "ok": True, "error": None,
                    "mode": "combined",
                    "stages_ms": {"git": 1.0, "read": 0.5, "write": 0.2, "fsync": 0.3}}

        ticks = [tick(0.0, 10.0), tick(1.0, 20.0)]
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            raw = out / "round-1-preset.jsonl"
            raw.write_text("".join(json.dumps(item) + "\n" for item in ticks), encoding="utf-8")
            report = {"rounds": [{"round": 1, "arms": {"preset": {
                "ticks_file": raw.name,
                "ticks_sha256": LOW_CORE._digest(raw),
                "probe": LOW_CORE.summarize_ticks(ticks, len(ticks)),
            }}}]}
            checks = LOW_CORE.verify_raw_ticks(out, report)
            self.assertTrue(checks["ok"], checks["problems"])
            self.assertEqual(checks["checked"], 1)
            probe = report["rounds"][0]["arms"]["preset"]["probe"]
            probe["p99_ms"] = 1000
            self.assertFalse(LOW_CORE.verify_raw_ticks(out, report)["ok"])
            probe["p99_ms"] = 20.0
            report["rounds"][0]["arms"]["preset"]["probe"]["successful"] = 3
            checks = LOW_CORE.verify_raw_ticks(out, report)
            self.assertFalse(checks["ok"])
            self.assertTrue(any("successful_mismatch" in problem for problem in checks["problems"]))
            report["rounds"][0]["arms"]["preset"]["probe"]["successful"] = len(ticks)
            with raw.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(ticks[0]) + "\n")
            checks = LOW_CORE.verify_raw_ticks(out, report)
            self.assertFalse(checks["ok"])
            self.assertTrue(any("ticks_sha256_mismatch" in problem
                                for problem in checks["problems"]))
            self.assertTrue(any("ticks_count_mismatch" in problem
                                for problem in checks["problems"]))
            raw.unlink()
            checks = LOW_CORE.verify_raw_ticks(out, report)
            self.assertTrue(any("ticks_file_unreadable" in problem
                                for problem in checks["problems"]))

    def test_count_tests_reads_libtest_results(self):
        ok = "running 3 tests\ntest result: ok. 3 passed; 0 failed; 0 ignored; finished in 4s\n"
        self.assertEqual(LOW_CORE.count_tests(ok), {"passed": 3, "failed": 0})
        failed = "test result: FAILED. 2 passed; 1 failed; 0 ignored\n"
        self.assertEqual(LOW_CORE.count_tests(failed), {"passed": 2, "failed": 1})
        self.assertEqual(LOW_CORE.count_tests(ok + failed), {"passed": 5, "failed": 1})

    def test_base_env_drops_control_plane_state(self):
        polluted = {"PATH": "/bin", "TINYCORGI_LEASE": "tc_1",
                    "TINYCORGI_SOCKET": "/run/tinycorgi/sock",
                    "CARGO_BUILD_JOBS": "8", "RUST_TEST_THREADS": "8"}
        with mock.patch.dict(os.environ, polluted, clear=True):
            env = LOW_CORE.base_env()
        self.assertNotIn("TINYCORGI_LEASE", env)
        self.assertNotIn("TINYCORGI_SOCKET", env)
        self.assertNotIn("CARGO_BUILD_JOBS", env)
        self.assertNotIn("RUST_TEST_THREADS", env)
        self.assertEqual(env["TINYCORGI_DISABLE_AUTOSTART"], "1")

    def test_private_paths_stay_inside_the_output_directory(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            for value in LOW_CORE.private_paths(out).values():
                self.assertTrue(Path(value).is_relative_to(out), value)


class ProbeTest(unittest.TestCase):
    def test_slow_tick_skips_missed_deadlines(self):
        self.assertEqual(LOW_CORE.next_slot(1, 1.26, 0.05), 6)
        self.assertEqual(LOW_CORE.next_slot(1, 1.01, 0.05), 1)
        tick = dict(ok=True, lateness_ms=40, duration_ms=10, response_ms=50)
        stats = LOW_CORE.summarize_ticks([tick], 5)
        self.assertEqual(stats["missed"], 4)
        self.assertEqual(stats["p95_ms"], 50)
        self.assertEqual(stats["p99_ms"], 50)
        self.assertEqual(stats["service_p95_ms"], 10)

    def test_window_uses_scheduled_time(self):
        probe = LOW_CORE.Probe(None, None, 0.05, {})
        probe._ticks = [dict(due=1, start=2), dict(due=2, start=3)]
        self.assertEqual(probe.window(2, 3), [dict(due=2, start=3)])

    def test_shadow_is_observational_and_handles_missing_counters(self):
        before = dict(total=100, idle=10, effective_cores=4, host_cores=6)
        after = dict(before, total=200, idle=60)
        sample = LOW_CORE.cpu_shadow(before, after, 2, 2)
        self.assertEqual(sample["host_busy_cores"], 3)
        self.assertFalse(sample["budgets"]["balanced"]["fits"])
        self.assertTrue(sample["budgets"]["throughput"]["fits"])
        self.assertIsNone(LOW_CORE.cpu_shadow(None, after, 2, 2))
        self.assertIsNone(LOW_CORE.cpu_shadow(before, before, 2, 2))

    def test_slice_cpu_excludes_prime_and_rejects_resets(self):
        before = {"usage_usec": 100, "nr_throttled": 2}
        after = {"usage_usec": 2100, "nr_throttled": 3}
        self.assertEqual(LOW_CORE.measured_cpu(before, after, 1),
                         {"usage_usec": 2000, "nr_throttled": 1, "mean_cores": 2})
        self.assertIsNone(LOW_CORE.measured_cpu(after, before, 1))
        self.assertIsNone(LOW_CORE.measured_cpu(None, after, 1))
        self.assertIsNone(LOW_CORE.measured_cpu({}, after, 1))

    def test_cpu_budget_respects_ancestor_and_affinity(self):
        with mock.patch.object(LOW_CORE.os, "sched_getaffinity", return_value={1, 2, 3}), \
                mock.patch.object(Path, "read_text", side_effect=[
                    "200000 100000", "150000 100000", "max 100000", OSError()]):
            self.assertEqual(LOW_CORE.cpu_budget("/parent/child"), 1.5)
            self.assertEqual(LOW_CORE.cpu_budget("/parent"), 3)
            self.assertIsNone(LOW_CORE.cpu_budget("/parent"))

    def test_probe_rejects_unknown_mode(self):
        with self.assertRaises(ValueError):
            LOW_CORE.Probe(None, None, 0.02, {}, mode="bogus")

    @unittest.skipUnless(shutil.which("git"), "git is required by the latency probe")
    def test_probe_modes_record_only_their_stages(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            repo, probe_dir = LOW_CORE.make_probe_inputs(out, 2)
            for mode, expected in LOW_CORE.PROBE_STAGES.items():
                with self.subTest(mode):
                    probe = LOW_CORE.Probe(repo, probe_dir, 0.02, dict(os.environ), mode=mode)
                    probe._tick(time.monotonic())
                    tick = probe._ticks[-1]
                    self.assertTrue(tick["ok"], tick["error"])
                    self.assertEqual(tick["mode"], mode)
                    self.assertEqual(set(tick["stages_ms"]), set(expected))
                    for value in tick["stages_ms"].values():
                        self.assertGreaterEqual(value, 0.0)
                    self.assertGreaterEqual(tick["duration_ms"], 0.0)

    def test_filesystem_probe_does_not_require_git(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            with mock.patch.object(LOW_CORE.shutil, "which", return_value=None):
                repo, probe_dir = LOW_CORE.make_probe_inputs(root, 2, mode="filesystem")
            self.assertIsNone(repo)
            self.assertTrue((probe_dir / "read.bin").is_file())
            with mock.patch.object(LOW_CORE.shutil, "which", return_value=None), \
                    self.assertRaises(LOW_CORE.HarnessError):
                LOW_CORE.make_probe_inputs(root / "other", 2, mode="git")

    def test_failed_stage_keeps_other_stages_and_error(self):
        with tempfile.TemporaryDirectory() as scratch:
            probe_dir = Path(scratch) / "probe"
            probe_dir.mkdir()
            probe = LOW_CORE.Probe(None, probe_dir, 0.02, {}, mode="filesystem")
            probe._tick(time.monotonic())
            tick = probe._ticks[-1]
            self.assertFalse(tick["ok"])
            self.assertIn("read:", tick["error"])
            self.assertEqual(set(tick["stages_ms"]), {"read", "write"})
            self.assertTrue((probe_dir / "write.tmp").exists())

    def test_stage_summary_tolerates_missing_stages(self):
        ticks = [
            {"ok": True, "response_ms": 10, "duration_ms": 2, "lateness_ms": 0,
             "stages_ms": {"git": 1.0, "read": 0.5}},
            {"ok": False, "response_ms": 50, "duration_ms": 20, "lateness_ms": 0,
             "error": "boom", "stages_ms": {"git": 9.0}},
            {"ok": True, "response_ms": 20, "duration_ms": 4, "lateness_ms": 0},
        ]
        stats = LOW_CORE.summarize_ticks(ticks, len(ticks))
        self.assertEqual(stats["stage_p95_ms"]["git"], 1.0)
        self.assertEqual(stats["stage_p95_ms"]["read"], 0.5)
        self.assertIsNone(stats["stage_p95_ms"]["write"])
        self.assertIsNone(stats["stage_p95_ms"]["fsync"])
        self.assertEqual(stats["stage_samples"], {"git": 1, "read": 1, "write": 0, "fsync": 0})

    def test_parse_pressure_and_io_counters(self):
        psi = LOW_CORE.parse_pressure(
            "some avg10=1.50 avg60=0.50 avg300=0.10 total=123\n"
            "full avg10=0.50 avg60=0.20 avg300=0.05 total=45\n")
        self.assertEqual(psi["some"]["total"], 123)
        self.assertEqual(psi["full"]["avg10"], 0.5)
        self.assertIsNone(LOW_CORE.parse_pressure("bad"))
        counters = LOW_CORE.parse_io_counters("pswpin 10\npswpout 20\npgscan 3\nother 5\n")
        self.assertEqual(counters, {"pswpin": 10, "pswpout": 20, "pgscan": 3})
        self.assertIsNone(LOW_CORE.parse_io_counters("pswpin bad\n"))

    def test_aggregate_payload_includes_cpu_io_memory_psi_throughput(self):
        before = {
            "cpu": {"total": 100, "idle": 10, "effective_cores": 4, "host_cores": 4},
            "memory": {"total_mb": 1000, "available_mb": 500},
            "psi": {"memory": {"some": {"avg10": 0.1, "total": 100},
                                "full": {"avg10": 0.0, "total": 0}},
                    "cpu": {"some": {"avg10": 0.2, "total": 10}}, "io": None},
            "io": {"pswpin": 10, "pswpout": 20, "pgpgin": 100, "pgpgout": 200,
                   "pgscan": 1, "pgsteal": 1},
        }
        after = {
            "cpu": {"total": 200, "idle": 60, "effective_cores": 4, "host_cores": 4},
            "memory": {"total_mb": 1000, "available_mb": 450},
            "psi": {"memory": {"some": {"avg10": 0.5, "total": 200},
                                "full": {"avg10": 0.2, "total": 50}},
                    "cpu": {"some": {"avg10": 0.4, "total": 60}}, "io": None},
            "io": {"pswpin": 15, "pswpout": 60, "pgpgin": 110, "pgpgout": 260,
                   "pgscan": 4, "pgsteal": 3},
        }
        ticks = [{"ok": True, "stages_ms": {"git": 1.0, "read": 0.5,
                                              "write": 0.2, "fsync": 0.3}}]
        probe_host = {"min_available_mb": 420,
                      "psi_peak": {"memory": {"some_avg10": 0.8, "full_avg10": 0.3}}}
        parent_cpu = {"usage_usec": 500000, "mean_cores": 0.5}
        aggregate = LOW_CORE.build_aggregate(
            before, after, 1000.0, ticks, [{"tests": {"passed": 4, "failed": 0}}],
            1, 2, probe_host, parent_cpu)
        self.assertEqual(aggregate["cpu"]["busy_cores"], 2.0)
        self.assertEqual(aggregate["cpu"]["parent_slice"], parent_cpu)
        self.assertEqual(aggregate["io"]["pswpin"], 5)
        self.assertEqual(aggregate["io"]["pswpout"], 40)
        self.assertEqual(aggregate["io"]["swap_out_mib"],
                         round(40 * LOW_CORE._page_size() / (1024 * 1024), 3))
        self.assertEqual(aggregate["memory"]["available_delta_mb"], -50)
        self.assertEqual(aggregate["memory"]["min_available_mb"], 420)
        self.assertEqual(aggregate["psi"]["memory"]["some_total_us"], 100)
        self.assertEqual(aggregate["psi"]["memory"]["some_avg10_peak"], 0.8)
        self.assertEqual(aggregate["psi"]["memory"]["full_total_us"], 50)
        self.assertEqual(aggregate["psi"]["cpu"]["some_total_us"], 50)
        self.assertIsNone(aggregate["psi"]["io"])
        self.assertEqual(aggregate["throughput"]["jobs_per_sec"], 1.0)
        self.assertEqual(aggregate["throughput"]["tests_passed"], 4)
        self.assertEqual(aggregate["throughput"]["probe_stage_counts"],
                         {"git": 1, "read": 1, "write": 1, "fsync": 1})
        self.assertEqual(aggregate["throughput"]["probe_read_bytes"], 64 * 1024)
        self.assertEqual(aggregate["throughput"]["probe_write_bytes"], 4 * 1024)

    def test_aggregate_missing_counters_are_null_not_fabricated(self):
        aggregate = LOW_CORE.build_aggregate(
            {"cpu": None, "memory": {"total_mb": None, "available_mb": None},
             "psi": None, "io": None}, {}, 0, [], [], 0, 2, None, None)
        self.assertIsNone(aggregate["cpu"])
        self.assertIsNone(aggregate["io"])
        self.assertIsNone(aggregate["memory"])
        self.assertIsNone(aggregate["psi"])
        self.assertIsNone(aggregate["throughput"]["jobs_per_sec"])
        self.assertEqual(LOW_CORE.counter_deltas({"pswpin": 10}, {"pswpin": 5}, ("pswpin",)),
                         {"pswpin": None})
        self.assertEqual(LOW_CORE.cpu_aggregate(None, None, {"usage_usec": 5}),
                         {"busy_cores": None, "busy_pct": None, "total_ticks": None,
                          "idle_ticks": None, "busy_ticks": None, "host_cores": None,
                          "effective_cores": None, "parent_slice": {"usage_usec": 5}})

    def test_parent_cpu_reported_for_non_managed_arm(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            probe = mock.Mock()
            probe.ident = None
            probe.interval_s = 1.2
            tick = {"due": 0.0, "start": 0.01, "end": 0.05, "response_ms": 50.0,
                    "lateness_ms": 10.0, "duration_ms": 40.0, "ok": True, "error": None,
                    "mode": "git", "stages_ms": {"git": 1.0}}
            probe.window.return_value = [tick]
            probe.host_summary.return_value = {"min_available_mb": 1000, "psi_peak": {}}
            fixture = {"root": str(out), "work_ms": 1, "auto_workers": False,
                       "history": "cold", "crates": []}
            context = LOW_CORE.ArmContext(
                binary=Path(sys.executable), out=out, round_index=1, workers=2,
                preset_slots=1, fixture=fixture, env={}, probe=probe, timeout_s=10)
            spec = {"name": "preset", "cap": 1, "workers": 2, "jobs": []}
            jobs = [
                {"index": index, "label": str(index), "argv": [], "exit": 0,
                 "timeout": False, "duration_ms": 10.0,
                 "tests": {"passed": 1, "failed": 0}, "stderr_tail": "", "trace": None}
                for index in range(2)
            ]
            before = {"cpu": {"total": 100, "idle": 10, "effective_cores": 4, "host_cores": 4},
                      "memory": {"total_mb": 1000, "available_mb": 500},
                      "psi": None, "io": None}
            after = {"cpu": {"total": 200, "idle": 60, "effective_cores": 4, "host_cores": 4},
                     "memory": {"total_mb": 1000, "available_mb": 450},
                     "psi": None, "io": None}
            parent_before = {"usage_usec": 1000, "nr_throttled": 0, "throttled_usec": 0}
            parent_after = {"usage_usec": 2001000, "nr_throttled": 2, "throttled_usec": 5}
            with mock.patch.object(LOW_CORE, "shared_slice_name",
                                   return_value="tinycorgi_guard_x.slice"), \
                    mock.patch.object(LOW_CORE, "shared_parent_group",
                                      return_value="/user.slice/tinycorgi_guard_x.slice"), \
                    mock.patch.object(LOW_CORE.time, "monotonic_ns",
                                      side_effect=[0, 1_250_000_000]), \
                    mock.patch.object(LOW_CORE, "cpu_budget", return_value=2), \
                    mock.patch.object(LOW_CORE, "slice_cpu",
                                      side_effect=[parent_before, parent_after]), \
                    mock.patch.object(LOW_CORE, "host_snapshot", side_effect=[before, after]), \
                    mock.patch.object(LOW_CORE, "launch_jobs",
                                      return_value={"origin": 0.0, "end": 1.0, "jobs": jobs}):
                arm = LOW_CORE.measure(spec, context)
            self.assertEqual(arm["parent_cpu"]["usage_usec"], 2000000)
            self.assertEqual(arm["parent_cpu"]["window_ms"], 1250.0)
            self.assertEqual(arm["parent_cpu"]["mean_cores"], 1.6)
            self.assertEqual(arm["parent_cpu"]["utilization_pct"], 80)
            self.assertEqual(arm["parent_cpu"]["idle_budget_cores"], 0.4)
            self.assertEqual(arm["aggregate"]["cpu"]["parent_slice"], arm["parent_cpu"])
            self.assertEqual(arm["aggregate"]["cpu"]["busy_cores"], 2.0)
            self.assertEqual(arm["aggregate"]["throughput"]["jobs_per_sec"], 2.0)
            self.assertNotIn("managed_cpu", arm)

    def test_mixed_workload_keeps_cargo_flags_local(self):
        with tempfile.TemporaryDirectory() as root:
            fixture = LOW_CORE.write_fixture(Path(root), 100, iterations=50, mixed=True)
            cargo, pytest = LOW_CORE.job_commands(fixture, 2)
            self.assertIn("-j", cargo["argv"])
            self.assertEqual(pytest["argv"][0], "pytest")
            self.assertEqual(pytest["argv"][-1], "test_checksum.py")
            self.assertNotIn("-j", pytest["argv"])
            self.assertNotIn("scripts/test_audit_docs.py", pytest["argv"])
            generated = Path(pytest["cwd"]) / "test_checksum.py"
            self.assertTrue(generated.is_file())
            self.assertIn("assert state ==", generated.read_text())
            self.assertEqual(LOW_CORE.count_tests("2 passed in 0.13s")["passed"], 2)

            with tempfile.TemporaryDirectory() as other:
                second = LOW_CORE.write_fixture(
                    Path(other), 100, iterations=50, mixed=True
                )
                self.assertEqual(fixture["digest"], second["digest"])
                second_file = Path(LOW_CORE.job_commands(second, 2)[1]["cwd"]) / "test_checksum.py"
                self.assertEqual(generated.read_text(), second_file.read_text())

    def test_go_worker_flags_and_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = LOW_CORE.write_fixture(Path(tmp), 100, mixed_go=True)
            cargo, go = LOW_CORE.job_commands(fixture, 2)
            self.assertIn('-j', cargo['argv'])
            self.assertEqual(go['argv'], ['go', 'test', '-p', '2', '-count=1', '-v', './...'])
            self.assertNotIn('-p', LOW_CORE.job_commands(fixture, None)[1]['argv'])
            self.assertEqual(LOW_CORE.count_tests('--- PASS: TestChecksum (0.01s)')['passed'], 1)

    def test_reused_seed_lease_is_invalid(self):
        managed = make_arm("managed")
        managed["prime"] = managed["jobs"]
        self.assertIn("reused_seed_lease", LOW_CORE.managed_problems(managed))

    def test_fixed_fixture_checksum(self):
        self.assertIn("7806831264735756412u64", LOW_CORE.fixed_source(1))
        self.assertIn("9396908728118811419u64", LOW_CORE.fixed_source(2))

    def test_auto_workers_omits_overrides(self):
        command = LOW_CORE.managed_command(Path("tinycorgi"), Path("out"), 1, None,
                                           ["cargo", "test"])
        self.assertNotIn("--max-workers", command)
        self.assertNotIn("-j", command)

    @unittest.skipUnless(shutil.which("git"), "git is required by the latency probe")
    def test_probe_collects_ticks_and_stops(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            repo, probe_dir = LOW_CORE.make_probe_inputs(out, 5)
            probe = LOW_CORE.Probe(repo, probe_dir, 0.02, dict(os.environ))
            probe.start()
            time.sleep(0.6)
            probe.stop()
            ticks = probe.window(0, time.monotonic())
            self.assertGreaterEqual(len(ticks), 2)
            self.assertTrue(all(tick["ok"] for tick in ticks), ticks[0]["error"])
            self.assertFalse(probe.is_alive())


def fake_fixture(root):
    return {"root": str(root), "work_ms": 1,
            "crates": [{"name": "low-core-alpha", "cwd": str(root / "alpha")},
                       {"name": "low-core-beta", "cwd": str(root / "beta")}]}


class WarmupTest(unittest.TestCase):
    def test_failed_warmup_stops_the_run(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            jobs = [{"label": "low-core-alpha", "exit": 101, "timeout": False},
                    {"label": "low-core-beta", "exit": 0, "timeout": False}]
            launched = {"origin": 0.0, "end": 0.0, "jobs": jobs}
            with (mock.patch.object(LOW_CORE, "launch_jobs", return_value=launched),
                  self.assertRaises(LOW_CORE.HarnessError) as caught):
                LOW_CORE.run_warmup(out, fake_fixture(out), 2, {}, 60)
            self.assertIn("warmup failed", str(caught.exception))
            self.assertIn("low-core-alpha=101", str(caught.exception))

    def test_timed_out_warmup_stops_the_run(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            jobs = [{"label": "low-core-alpha", "exit": -15, "timeout": True},
                    {"label": "low-core-beta", "exit": 0, "timeout": False}]
            launched = {"origin": 0.0, "end": 0.0, "jobs": jobs}
            with (mock.patch.object(LOW_CORE, "launch_jobs", return_value=launched),
                  self.assertRaises(LOW_CORE.HarnessError) as caught):
                LOW_CORE.run_warmup(out, fake_fixture(out), 2, {}, 60)
            self.assertIn("low-core-alpha=timeout", str(caught.exception))


class CleanupTest(unittest.TestCase):
    def test_terminate_process_reaps_the_process_group(self):
        process = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            start_new_session=True,
        )
        try:
            started = time.monotonic()
            LOW_CORE.terminate_process(process)
            self.assertEqual(process.poll(), -signal.SIGTERM)
            self.assertLess(time.monotonic() - started, 5)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)

    def job(self, out, label, body):
        pidfile = out / f"{label}.pid"
        script = (
            "import os, pathlib, time; "
            f"pathlib.Path({str(pidfile)!r}).write_text(str(os.getpid())); " + body
        )
        return {"label": label, "cwd": str(out), "argv": [sys.executable, "-c", script],
                "env": dict(os.environ)}, pidfile

    def test_launch_jobs_records_a_timeout(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            job, _ = self.job(out, "slow", "time.sleep(60)")
            spec = {"name": "preset_one_slot", "cap": 1, "workers": 2, "jobs": [job]}
            launched = LOW_CORE.launch_jobs(spec, out / "logs", timeout_s=0.05)
            self.assertEqual(len(launched["jobs"]), 1)
            self.assertTrue(launched["jobs"][0]["timeout"])
            self.assertEqual(launched["jobs"][0]["exit"], -signal.SIGTERM)

    def test_launch_jobs_reaps_children_when_an_arm_aborts(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            fast, _ = self.job(out, "fast", "time.sleep(0.1)")
            slow, slow_pidfile = self.job(out, "slow", "time.sleep(60)")
            spec = {"name": "preset_two_slot", "cap": 2, "workers": 2, "jobs": [fast, slow]}
            finish = LOW_CORE._finish

            def abort(job, code):
                finish(job, code)
                raise RuntimeError("boom")

            with (mock.patch.object(LOW_CORE, "_finish", side_effect=abort),
                  self.assertRaises(RuntimeError)):
                LOW_CORE.launch_jobs(spec, out / "logs", timeout_s=60)
            try:
                pid = int(slow_pidfile.read_text(encoding="utf-8"))
            except (OSError, ValueError) as error:
                self.fail(f"child pid was not recorded: {error}")
            self.assertFalse(Path(f"/proc/{pid}").exists(), f"child {pid} survived the abort")


class SharedSliceTest(unittest.TestCase):
    SHARED = "tinycorgi_guard_x.slice"

    def test_active_slice_name_uses_shared_api_with_getattr_fallback(self):
        out = Path("out")
        self.assertEqual(LOW_CORE.active_slice_name(out), LOW_CORE.slice_name(out))
        with mock.patch.object(LOW_CORE.bench_limits, "shared_slice", create=True,
                               return_value=self.SHARED):
            self.assertEqual(LOW_CORE.active_slice_name(out), self.SHARED)
            context = mock.Mock()
            context.out = out
            context.round_index = 1
            self.assertEqual(LOW_CORE.managed_env(context)["TINYCORGI_SLICE"], self.SHARED)

    def test_workload_children_excludes_harness_scope_and_other_cgroups(self):
        with tempfile.TemporaryDirectory() as scratch:
            proc = Path(scratch) / "proc"
            (proc / "self").mkdir(parents=True)
            parent = "/user.slice/" + self.SHARED
            harness = parent + "/run-1.scope"
            (proc / "self" / "cgroup").write_text(f"0::{harness}\n", encoding="utf-8")
            memberships = {
                100: harness,
                101: harness + "/child",
                102: parent + "/run-2.scope",
                103: parent,
                104: "/user.slice/other.slice/run-3.scope",
            }
            for pid, path in memberships.items():
                directory = proc / str(pid)
                directory.mkdir()
                (directory / "cgroup").write_text(f"0::{path}\n", encoding="utf-8")
            state = LOW_CORE.workload_children(self.SHARED, proc_root=proc)
            self.assertEqual(state["control_group"], parent)
            self.assertEqual(state["workload_children"], [102, 103])
            self.assertFalse(state["drained"])
            for pid in (102, 103):
                (proc / str(pid) / "cgroup").write_text(
                    f"0::{harness}\n", encoding="utf-8")
            state = LOW_CORE.workload_children(self.SHARED, proc_root=proc)
            self.assertTrue(state["drained"])
            self.assertEqual(state["workload_children"], [])

    def test_shared_cleanup_never_stops_parent(self):
        drain = {"shared": self.SHARED, "control_group": "/user.slice/" + self.SHARED,
                 "current_cgroup": "/user.slice/" + self.SHARED + "/run-1.scope",
                 "workload_children": [], "drained": True, "error": None}
        with mock.patch.object(LOW_CORE, "shared_slice_name", return_value=self.SHARED), \
                mock.patch.object(LOW_CORE, "workload_children", return_value=drain), \
                mock.patch.object(LOW_CORE.subprocess, "run",
                                  side_effect=AssertionError("shared parent stopped")):
            state = LOW_CORE.cleanup_slice(self.SHARED, wait_seconds=0)
        self.assertTrue(state["shared"])
        self.assertTrue(state["drained"])
        self.assertEqual(state["name"], self.SHARED)
        with mock.patch.object(LOW_CORE, "shared_slice_name", return_value=self.SHARED), \
                mock.patch.object(LOW_CORE.subprocess, "run",
                                  side_effect=AssertionError("shared parent stopped")):
            state = LOW_CORE.cleanup_slice("tinycorgi_other.slice", wait_seconds=0)
        self.assertIn("error", state)
        self.assertFalse(state["drained"])

    def test_shared_state_uses_optional_snapshot_api(self):
        drain = {"shared": self.SHARED, "control_group": "/user.slice/" + self.SHARED,
                 "current_cgroup": "/user.slice/" + self.SHARED + "/run-1.scope",
                 "workload_children": [], "drained": True, "error": None}
        with mock.patch.object(LOW_CORE, "workload_children", return_value=drain), \
                mock.patch.object(LOW_CORE.bench_limits, "snapshot", create=True,
                                  return_value={"workload_children": [55], "drained": False}):
            state = LOW_CORE.shared_slice_state(self.SHARED)
        self.assertEqual(state["workload_children"], [55])
        self.assertFalse(state["drained"])

    def test_shared_drain_problems_invalidate_arms(self):
        arm = make_arm("preset")
        arm["drain"] = {"shared": self.SHARED, "drained": False,
                        "workload_children": [42], "error": None}
        self.assertIn("workload_children_present", LOW_CORE.arm_problems("preset", arm, 1))
        managed = make_arm("managed")
        managed["slice"] = {"name": self.SHARED, "shared": True, "control_group": "/x",
                            "populated": "1", "drained": True,
                            "workload_children": [], "error": None}
        managed["drain"] = {"shared": self.SHARED, "drained": True,
                            "workload_children": [], "error": None}
        self.assertEqual(LOW_CORE.arm_problems("managed", managed, 1), [])
        managed["slice"]["drained"] = False
        managed["slice"]["workload_children"] = [7]
        self.assertIn("workload_children_present", LOW_CORE.managed_problems(managed))

    def test_managed_arm_shared_uses_parent_cpu_not_managed_only(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            probe = mock.Mock()
            probe.ident = None
            fixture = {"root": str(out), "work_ms": 1, "auto_workers": False,
                       "history": "cold", "crates": [], "rebuild": False}
            context = LOW_CORE.ArmContext(
                binary=Path(sys.executable), out=out, round_index=1, workers=2,
                preset_slots=1, fixture=fixture, env={}, probe=probe, timeout_s=10)
            state = {"name": self.SHARED, "shared": True, "control_group": "/x",
                     "populated": "1", "drained": True, "workload_children": [],
                     "error": None}
            measured = {"cap": 2, "workers": 2, "success_count": 2, "job_count": 2,
                        "jobs": [], "probe": LOW_CORE.summarize_ticks([]),
                        "parent_cpu": {"usage_usec": 7}, "makespan_ms": 0.0, "error": None}
            with mock.patch.object(LOW_CORE, "shared_slice_name", return_value=self.SHARED), \
                    mock.patch.object(LOW_CORE, "active_slice_name", return_value=self.SHARED), \
                    mock.patch.object(LOW_CORE.bench_limits, "guard_slice") as guard, \
                    mock.patch.object(LOW_CORE, "start_daemon",
                                      return_value={"dir": out, "process": object(),
                                                    "log": object()}), \
                    mock.patch.object(LOW_CORE, "stop_daemon", return_value={"exit": 0}), \
                    mock.patch.object(LOW_CORE, "cleanup_slice", return_value=state), \
                    mock.patch.object(LOW_CORE, "measure", return_value=measured):
                arm = LOW_CORE.execute_arm("managed", context)
            guard.assert_called_once_with(self.SHARED)
            self.assertIsNone(arm["managed_cpu"])
            self.assertEqual(arm["parent_cpu"], {"usage_usec": 7})
            self.assertTrue(arm["drain"]["drained"])
            self.assertTrue(arm["slice"]["shared"])

    def test_daemon_log_uses_bounded_log_when_available(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "daemon.log"
            handle = LOW_CORE.open_daemon_log(path)
            os.write(handle.fileno(), b"log\n")
            handle.close()
            self.assertTrue(path.exists())
            sentinel = object()
            with mock.patch.object(LOW_CORE.bench_limits, "bounded_log", create=True,
                                   return_value=sentinel) as factory:
                self.assertIs(LOW_CORE.open_daemon_log(path), sentinel)
            factory.assert_called_once_with(path)

    def test_daemon_log_stays_open_until_daemon_stopped(self):
        events = []

        class FakeLog:
            closed = False

            def close(self):
                self.closed = True

        log = FakeLog()

        class FakeProcess:
            def poll(self):
                return None

            def wait(self, timeout=None):
                events.append(("wait", log.closed))
                return 0

        with mock.patch.object(LOW_CORE, "terminate_process",
                               side_effect=lambda proc: events.append(
                                   ("terminate", log.closed))):
            result = LOW_CORE.stop_daemon({"process": FakeProcess(), "log": log})
        self.assertEqual(result, {"exit": 0})
        self.assertEqual(events, [("terminate", False), ("wait", False)])
        self.assertTrue(log.closed)

    def test_start_daemon_closes_log_after_failed_launch(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            context = mock.Mock()
            context.out = out
            context.round_index = 1
            context.binary = Path("/bin/true")
            context.env = {}
            log = mock.Mock()
            process = mock.Mock()
            process.poll.return_value = 1
            process.wait.return_value = 0
            with mock.patch.object(LOW_CORE, "open_daemon_log", return_value=log) as open_log, \
                    mock.patch.object(LOW_CORE.subprocess, "Popen", return_value=process), \
                    mock.patch.object(LOW_CORE, "terminate_process") as terminate, \
                    self.assertRaises(LOW_CORE.HarnessError):
                LOW_CORE.start_daemon(context)
            open_log.assert_called_once()
            terminate.assert_called_once_with(process)
            log.close.assert_called_once()


class CliTest(unittest.TestCase):
    def invoke(self, *argv):
        return subprocess.run([sys.executable, "-B", HARNESS, *argv], capture_output=True,
                              text=True, timeout=180, check=False)

    def read_report(self, out):
        path = out / "report.json"
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            self.fail(f"cannot read {path}: {error}")

    def test_dry_run_writes_plan_and_fixture(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            binary = write_fake_binary(root, preset_payload())
            out = root / "out"
            result = self.invoke("--binary", str(binary), "--out", str(out), "--rounds", "2",
                                 "--dry-run")
            self.assertEqual(result.returncode, 0, result.stderr)
            report = self.read_report(out)
            plan = report["plan"]
            self.assertEqual(report["verdict"], "PLAN")
            self.assertEqual(plan["workers"], 2)
            self.assertEqual(plan["preset_slots"], 1)
            self.assertEqual(plan["orders"][0], list(LOW_CORE.ARMS))
            self.assertEqual(plan["orders"][1], LOW_CORE.order_for_round(1))
            self.assertEqual(len(plan["warmup"]), 2)
            self.assertIn("cargo", plan["warmup"][0][0])
            self.assertEqual(plan["arms"]["preset_one_slot"]["cap"], 1)
            self.assertEqual(plan["arms"]["preset_two_slot"]["cap"], 2)
            self.assertFalse(plan["aa_only"])
            self.assertEqual(plan["probe_mode"], "combined")
            self.assertEqual(plan["probe_stages"], ["git", "read", "write", "fsync"])
            self.assertEqual(plan["confirmation_samples"], 40)
            self.assertFalse(report["settings"]["aa_only"])
            self.assertEqual(report["settings"]["probe_mode"], "combined")
            self.assertTrue(report["raw_checks"]["ok"])
            self.assertIn("--no-autostart", plan["arms"]["managed"]["argv"][0])
            self.assertIn("test-threads=2", " ".join(plan["arms"]["preset"]["argv"][0]))
            self.assertEqual(plan["arms"]["direct"]["workers"], None)
            for crate in ("alpha", "beta"):
                self.assertTrue((out / "fixture" / crate / "Cargo.toml").is_file())
                self.assertTrue((out / "fixture" / crate / "tests" / f"{crate}.rs").is_file())
            self.assertIn('on_daemon_unavailable = "fail"',
                          (out / "host.toml").read_text(encoding="utf-8"))
            self.assertEqual(report["binary"]["sha256"],
                             LOW_CORE.hashlib.sha256(binary.read_bytes()).hexdigest())

    def test_aa_only_dry_run_with_fixed_work_and_git_probe(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            binary = write_fake_binary(root, preset_payload(workers=2, slots=1))
            out = root / "out"
            result = self.invoke("--binary", str(binary), "--out", str(out), "--rounds", "2",
                                 "--dry-run", "--aa-only", "--probe-mode", "git",
                                 "--fixed-iterations", "1000")
            self.assertEqual(result.returncode, 0, result.stderr)
            report = self.read_report(out)
            plan = report["plan"]
            self.assertEqual(report["verdict"], "PLAN")
            self.assertTrue(report["settings"]["aa_only"])
            self.assertEqual(report["settings"]["probe_mode"], "git")
            self.assertTrue(plan["aa_only"])
            self.assertEqual(plan["probe_mode"], "git")
            self.assertEqual(plan["probe_stages"], ["git"])
            self.assertEqual(sorted(plan["arms"]), ["preset", "preset_one_slot"])
            self.assertNotIn("managed", plan["arms"])
            self.assertEqual(sorted(plan["orders"][0]), ["preset", "preset_one_slot"])
            self.assertEqual(plan["orders"][0], list(reversed(plan["orders"][1])))
            self.assertEqual(report["fixture"]["iterations"], 1000)
            source = (out / "fixture" / "alpha" / "src" / "lib.rs").read_text(encoding="utf-8")
            self.assertIn("0..1000u64", source)
            self.assertTrue(report["raw_checks"]["ok"])

    def test_default_min_samples_matches_confirmation_floor(self):
        args = LOW_CORE.parse_args(["--binary", sys.executable, "--out", "min-sample-run",
                                    "--rounds", "1"])
        self.assertEqual(args.min_samples, 40)
        self.assertEqual(args.probe_mode, "combined")
        self.assertFalse(args.aa_only)

    def test_excluded_preset_profile_is_incomplete(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            binary = write_fake_binary(root, preset_payload(workers=None, slots=None))
            out = root / "out"
            result = self.invoke("--binary", str(binary), "--out", str(out), "--rounds", "1",
                                 "--dry-run")
            self.assertEqual(result.returncode, 3, result.stderr)
            report = self.read_report(out)
            self.assertEqual(report["verdict"], "INCOMPLETE")
            self.assertTrue(any("excluded it" in reason for reason in report["reasons"]),
                            report["reasons"])

    def test_invalid_preset_json_is_incomplete(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            binary = root / "fake-tinycorgi"
            binary.write_text("#!/usr/bin/env python3\nprint('not json')\n", encoding="utf-8")
            binary.chmod(0o755)
            out = root / "out"
            result = self.invoke("--binary", str(binary), "--out", str(out), "--rounds", "1",
                                 "--dry-run")
            self.assertEqual(result.returncode, 3, result.stderr)
            report = self.read_report(out)
            self.assertTrue(any("invalid JSON" in reason for reason in report["reasons"]),
                            report["reasons"])

    def test_invalid_arguments_are_rejected(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            binary = write_fake_binary(root, preset_payload())
            existing = root / "existing"
            existing.mkdir()
            cases = {
                "existing out": ("--binary", str(binary), "--out", str(existing),
                                 "--rounds", "1"),
                "zero rounds": ("--binary", str(binary), "--out", str(root / "a"),
                                "--rounds", "0"),
                "missing binary": ("--binary", str(root / "absent"), "--out", str(root / "b"),
                                   "--rounds", "1"),
                "directory binary": ("--binary", str(root), "--out", str(root / "c"),
                                     "--rounds", "1"),
                "missing rounds": ("--binary", str(binary), "--out", str(root / "d")),
                "bad probe mode": ("--binary", str(binary), "--out", str(root / "probe"),
                                   "--rounds", "1", "--probe-mode", "bogus"),
            }
            for label, argv in cases.items():
                with self.subTest(label):
                    result = self.invoke(*argv)
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertNotIn("Traceback", result.stderr)


if __name__ == "__main__":
    unittest.main()

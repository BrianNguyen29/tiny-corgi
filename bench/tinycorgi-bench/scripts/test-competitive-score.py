#!/usr/bin/env python3
"""Known-answer tests for competitive_score.py."""

import copy
import importlib.util
import json
import sys
import unittest
from pathlib import Path

MODULE_PATH = Path(__file__).with_name("competitive_score.py")
ALL_ARMS = (
    "direct", "static_j2", "one_slot", "two_slot", "preset", "managed",
    "coreslot", "leasehold", "slicewise",
)
COMPARISON_ARMS = tuple(arm for arm in ALL_ARMS if arm != "managed")


def load_scorer():
    spec = importlib.util.spec_from_file_location("competitive_score", MODULE_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {MODULE_PATH}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


SCORER = load_scorer()


def make_probe(**overrides):
    probe = {
        "samples": 40,
        "scheduled": 40,
        "missed": 0,
        "p95_ms": 100.0,
        "p99_ms": 120.0,
    }
    probe.update(overrides)
    return probe


def make_arm(**overrides):
    arm = {
        "success_count": 2,
        "job_count": 2,
        "makespan_ms": 1000.0,
        "verified": True,
        "oom_kills": 0,
        "timeouts": 0,
        "residual": False,
        "probe": make_probe(),
    }
    for key, value in overrides.items():
        if key == "probe" and isinstance(value, dict):
            arm["probe"].update(value)
            if ("p95_ms" in value and "p99_ms" not in value
                    and arm["probe"]["p99_ms"] < value["p95_ms"]):
                arm["probe"]["p99_ms"] = value["p95_ms"]
        else:
            arm[key] = value
    return arm


def make_round(overrides=None, arms=ALL_ARMS, drop=()):
    overrides = overrides or {}
    row = {}
    for name in arms:
        if name in drop:
            continue
        row[name] = make_arm(**overrides.get(name, {}))
    return row


def complete_rounds(count=5, overrides=None):
    return [make_round(overrides) for _ in range(count)]


class CompetitiveScoreTest(unittest.TestCase):
    def test_short_pairs_require_clean_jobs_but_not_forty_git_samples(self):
        rows = complete_rounds()
        for row in rows:
            for name, arm in row.items():
                arm["makespan_ms"] = 10 if name == "managed" else 2
                arm["probe"].update(samples=1, scheduled=1, missed=0)
        result = SCORER.short_pairs(rows, ALL_ARMS, 5)
        self.assertEqual(result["status"], "COMPLETE")
        self.assertEqual(result["overhead_ms"]["managed"]["median"], 8)
        self.assertEqual(SCORER.score(rows, ALL_ARMS, 5)["status"], "INCOMPLETE")
        for duration in (10**400, 1e-320):
            invalid = copy.deepcopy(rows)
            invalid[0]["one_slot"]["makespan_ms"] = duration
            self.assertEqual(SCORER.short_pairs(invalid, ALL_ARMS, 5)["status"], "INCOMPLETE")
        rows[0]["managed"]["residual"] = True
        self.assertEqual(SCORER.short_pairs(rows, ALL_ARMS, 5)["status"], "INCOMPLETE")

    def test_cpu_summary_requires_a_measured_window(self):
        legacy = make_arm(parent_cpu={"mean_cores": 9, "throttled_usec": 900})
        current = make_arm(parent_cpu={"window_ms": 500, "mean_cores": 1.5,
                                       "throttled_usec": 120})
        result = SCORER.observations([{"direct": legacy}, {"direct": current}], ["direct"])
        self.assertEqual(result["arms"]["direct"]["mean_cores"], {"n": 1, "median": 1.5})
        self.assertEqual(result["arms"]["direct"]["throttled_usec"], {"n": 1, "median": 120})

    def test_observations_exclude_seeds_failed_runs_and_reversed_traces(self):
        trace = dict(request_us=10, grant_us=2010, workload_started_us=2600,
                     workload_exited_us=2800, cleanup_finished_us=3100,
                     reclaim_finished_us=2900, reclaim_confirmed=True,
                     cgroup_stats_finish_usec=40, systemd_oom_check_usec=150,
                     client_finished_us=3300, queue_reasons=["cold", "cold"])
        run = make_arm(probe={"samples": 1}, prime=[{"trace": trace}],
                       jobs=[{"trace": trace}, {"trace": dict(trace, grant_us=9)}],
                       aggregate={"throughput": {"jobs_per_sec": 5}}, parent_cpu=None)
        rows = [{"managed": run}, {"managed": dict(run, residual=True)}, {}]
        result = SCORER.observations(rows, ["managed", "direct"])
        self.assertEqual(result["managed"]["request_to_grant_ms"], {"n": 1, "median": 2})
        self.assertEqual(result["managed"]["workload_exited_to_cleanup_finished_ms"]["median"], 0.3)
        self.assertEqual(result["cleanup"]["reclaim_ms"], {"n": 1, "median": 0.1})
        self.assertEqual(result["cleanup"]["cgroup_stats_finish_ms"]["median"], 0.04)
        self.assertEqual(result["cleanup"]["systemd_oom_check_ms"]["median"], 0.15)
        self.assertEqual(result["invalid_traces"], 1)
        self.assertEqual(result["queue_reasons"], {"cold": 1})
        self.assertEqual(result["arms"]["managed"]["jobs_per_sec"]["n"], 1)
        self.assertIsNone(result["arms"]["managed"]["mean_cores"]["median"])
        self.assertEqual(result["arms"]["direct"]["jobs_per_sec"]["n"], 0)

    def test_unrepresentable_aa_ratio_loses_pair(self):
        rows = complete_rounds()
        rows[0]["preset"]["makespan_ms"] = 1e308
        rows[0]["one_slot"]["makespan_ms"] = 0.1
        report = SCORER.score(rows, ALL_ARMS, 5)
        self.assertIn("round 1: preset/one_slot makespan_ms ratio_unrepresentable",
                      report["reasons"])
        self.assertEqual(report["aa_gate"]["makespan_ms"]["pairs"], 4)
        self.assertFalse(report["aa_gate"]["pass"])
        self.assertEqual(report["status"], "INCOMPLETE")
        json.dumps(report, allow_nan=False)

    def test_complete_rounds_report_totals_ratios_and_bootstrap(self):
        rounds = complete_rounds(5, {
            "managed": {"makespan_ms": 500.0, "probe": {"p95_ms": 50.0}},
        })
        report = SCORER.score(rounds, list(ALL_ARMS), 5)

        self.assertEqual(report["status"], "COMPLETE", report["reasons"])
        self.assertEqual(report["reasons"], [])
        self.assertEqual(report["totals"]["managed"]["rounds"], 5)
        self.assertEqual(report["totals"]["managed"]["success_count"], 10)
        self.assertEqual(report["totals"]["managed"]["job_count"], 10)
        self.assertEqual(report["totals"]["managed"]["oom_kills"], 0)
        self.assertEqual(report["totals"]["managed"]["timeouts"], 0)
        self.assertEqual(set(report["comparisons"]), set(COMPARISON_ARMS))
        for arm in COMPARISON_ARMS:
            self.assertEqual(
                report["comparisons"][arm]["makespan_ms"]["median"], 0.5
            )
            self.assertEqual(
                report["comparisons"][arm]["probe_p95_ms"]["median"], 0.5
            )
            self.assertEqual(report["comparisons"][arm]["makespan_ms"]["pairs"], 5)
            self.assertEqual(
                len(report["comparisons"][arm]["makespan_ms"]["bootstrap_median_95"]), 2
            )
        self.assertTrue(report["aa_gate"]["pass"])
        self.assertNotIn("winner", report)
        self.assertNotIn("winner_arm", report)
        json.dumps(report)

    def test_arms_excluding_unavailable_ignore_other_round_keys(self):
        active = ["managed", "preset", "one_slot"]
        rounds = []
        for _ in range(5):
            row = make_round(arms=active)
            row["coreslot"] = None
            rounds.append(row)
        report = SCORER.score(rounds, active, 5)
        self.assertEqual(report["status"], "COMPLETE", report["reasons"])
        self.assertEqual(set(report["totals"]), set(active))
        self.assertEqual(set(report["comparisons"]), {"preset", "one_slot"})
        self.assertNotIn("coreslot", report["totals"])

    def test_missing_arm_field_or_round_entry_is_incomplete(self):
        rounds = complete_rounds(5)
        del rounds[1]["managed"]
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(any("managed" in reason and "missing" in reason
                            for reason in report["reasons"]))

        rounds = complete_rounds(5)
        del rounds[2]["direct"]["verified"]
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(any("verified" in reason for reason in report["reasons"]))

        rounds = complete_rounds(5)
        del rounds[0]["preset"]["probe"]["p99_ms"]
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(any("p99_ms" in reason for reason in report["reasons"]))

        rounds = complete_rounds(5)
        rounds[3]["managed"] = None
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(report["reasons"])

    def test_invalid_values_and_guards_make_incomplete(self):
        cases = [
            ("failed job", {"success_count": 1}, "failed_jobs"),
            ("oom", {"oom_kills": 1}, "oom_kills"),
            ("timeout", {"timeouts": 1}, "timeouts"),
            ("unverified", {"verified": False}, "unverified"),
            ("residual", {"residual": True}, "residual"),
            ("too many successes", {"success_count": 3}, "success_count"),
            ("zero jobs", {"job_count": 0}, "job_count"),
            ("zero makespan", {"makespan_ms": 0}, "makespan_ms"),
            ("nan makespan", {"makespan_ms": float("nan")}, "makespan_ms"),
            ("non-bool verified", {"verified": "yes"}, "verified"),
            ("negative oom", {"oom_kills": -1}, "oom_kills"),
            ("short probe", {"probe": {"samples": 39}}, "samples"),
            ("missed over 10%", {"probe": {"samples": 89, "scheduled": 100,
                                           "missed": 11}}, "missed"),
            ("zero p95", {"probe": {"p95_ms": 0}}, "p95_ms"),
            ("samples over scheduled", {"probe": {"samples": 41, "scheduled": 40}},
             "samples"),
            ("missed over scheduled", {"probe": {"samples": 40, "scheduled": 40,
                                                 "missed": 41}}, "missed"),
        ]
        for label, change, needle in cases:
            with self.subTest(label=label):
                rounds = complete_rounds(5)
                rounds[0]["managed"].update(copy.deepcopy(change))
                report = SCORER.score(rounds, list(ALL_ARMS), 5)
                self.assertEqual(report["status"], "INCOMPLETE", label)
                self.assertTrue(
                    any(needle in reason for reason in report["reasons"]),
                    report["reasons"],
                )

    def test_sample_and_missed_boundaries(self):
        rounds = complete_rounds(5, {
            "managed": {"probe": {"samples": 90, "scheduled": 100, "missed": 10}},
        })
        self.assertEqual(
            SCORER.score(rounds, list(ALL_ARMS), 5)["status"], "COMPLETE"
        )
        rounds = complete_rounds(5, {
            "managed": {"probe": {"samples": 89, "scheduled": 100, "missed": 11}},
        })
        self.assertEqual(
            SCORER.score(rounds, list(ALL_ARMS), 5)["status"], "INCOMPLETE"
        )
        # The 40-sample floor still applies when the caller passes a lower value.
        rounds = complete_rounds(5, {
            "managed": {"probe": {"samples": 39, "scheduled": 39, "missed": 0}},
        })
        self.assertEqual(
            SCORER.score(rounds, list(ALL_ARMS), 5, minimum_samples=10)["status"],
            "INCOMPLETE",
        )
        rounds = complete_rounds(5, {
            "managed": {"probe": {"samples": 40}},
        })
        self.assertEqual(
            SCORER.score(rounds, list(ALL_ARMS), 5, minimum_samples=50)["status"],
            "INCOMPLETE",
        )
        rounds = complete_rounds(5, {
            "managed": {"probe": {"samples": 40, "scheduled": 50, "missed": 0}},
        })
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(any("scheduled" in reason for reason in report["reasons"]), report["reasons"])

    def test_probe_quality_helper_keeps_minimum_and_missed_bounds(self):
        self.assertEqual(SCORER.probe_quality_problems(make_probe()), [])
        self.assertEqual(SCORER.probe_quality_problems(make_probe(), 10), [])
        problems = SCORER.probe_quality_problems(
            {"samples": 30, "scheduled": 49, "missed": 19}
        )
        self.assertIn("insufficient_samples: 30 < 40", problems)
        self.assertIn("probe_missed_over_10pct: 19/49", problems)
        self.assertEqual(
            SCORER.probe_quality_problems(make_probe(), 50),
            ["insufficient_samples: 40 < 50"],
        )
        self.assertEqual(
            SCORER.probe_quality_problems({"samples": 1, "scheduled": 1, "missed": 0}),
            ["insufficient_samples: 1 < 40"],
        )

    def test_probe_p99_must_be_at_least_p95(self):
        rounds = complete_rounds(5, {
            "managed": {"probe": {"p95_ms": 100.0, "p99_ms": 99.0}},
        })
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(any("p99" in reason for reason in report["reasons"]), report["reasons"])

        rounds = complete_rounds(5, {
            "managed": {"probe": {"p95_ms": 100.0, "p99_ms": 100.0}},
        })
        self.assertEqual(SCORER.score(rounds, list(ALL_ARMS), 5)["status"], "COMPLETE")

    def test_huge_integers_do_not_overflow(self):
        huge = 10 ** 400
        rounds = []
        for _ in range(5):
            row = make_round()
            for arm in ALL_ARMS:
                row[arm]["makespan_ms"] = huge
                row[arm]["probe"].update(p95_ms=huge, p99_ms=huge)
            row["managed"]["makespan_ms"] = huge // 2
            row["managed"]["probe"]["p95_ms"] = huge // 2
            rounds.append(row)
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "COMPLETE", report["reasons"])
        self.assertEqual(report["comparisons"]["preset"]["makespan_ms"]["median"], 0.5)
        self.assertEqual(report["comparisons"]["preset"]["probe_p95_ms"]["median"], 0.5)
        json.dumps(report)

        huge_counts = 10 ** 400
        rounds = complete_rounds(5, {
            "managed": {
                "success_count": huge_counts,
                "job_count": huge_counts,
                "probe": {
                    "samples": 9 * (10 ** 399),
                    "scheduled": huge_counts,
                    "missed": 10 ** 399,
                },
            },
        })
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "COMPLETE", report["reasons"])
        self.assertEqual(report["totals"]["managed"]["success_count"], 5 * huge_counts)
        json.dumps(report)

        # A ratio too large for a finite float is incomplete, not an exception.
        rounds = complete_rounds(5, {
            "managed": {"makespan_ms": 10 ** 400},
        })
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(report["reasons"])
        json.dumps(report)

        rounds = complete_rounds(5, {
            "managed": {"probe": {"p95_ms": 10 ** 400, "p99_ms": 10 ** 400}},
        })
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(report["reasons"])
        json.dumps(report)

    def test_missing_extra_and_too_few_rounds_are_incomplete(self):
        valid = complete_rounds(5)
        self.assertEqual(
            SCORER.score(valid, list(ALL_ARMS), 5)["status"], "COMPLETE"
        )
        report = SCORER.score(valid[:4], list(ALL_ARMS), 4)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(any("5" in reason or "fewer" in reason
                            for reason in report["reasons"]))

        report = SCORER.score(valid[:4], list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(any("missing_rounds" in reason for reason in report["reasons"]))

        report = SCORER.score(valid + [make_round()], list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")

        rounds = complete_rounds(5)
        del rounds[2]["preset"]
        report = SCORER.score(rounds, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertIsNone(report["aa_gate"]["probe_p95_ms"]["bootstrap_median_95"])
        self.assertEqual(report["comparisons"]["preset"]["makespan_ms"]["pairs"], 4)

    def test_invalid_inputs_and_tuple_arms(self):
        rows = complete_rounds()
        arms = tuple(ALL_ARMS)
        self.assertEqual(SCORER.score(rows, arms, 5)["status"], "COMPLETE")
        for data, count, minimum in [(rows, 0, 40), (rows, True, 40), (rows, 5, "40"),
                                     (None, 5, 40), ([None] + rows[1:], 5, 40)]:
            with self.subTest(count=count, minimum=minimum):
                report = SCORER.score(data, arms, count, minimum)
                self.assertEqual(report["status"], "INCOMPLETE")
                self.assertTrue(report["reasons"])

    def test_aa_gate_requires_five_pairs_and_full_precision(self):
        for changes in [{"makespan_ms": 1050.04}, {"makespan_ms": 949.96},
                        {"probe": {"p95_ms": 110.004}}, {"probe": {"p95_ms": 89.999}},
                        {"makespan_ms": 10**400}]:
            rows = complete_rounds(5, {"preset": changes})
            report = SCORER.score(rows, ALL_ARMS, 5)
            self.assertFalse(report["aa_gate"]["pass"], changes)
            self.assertEqual(report["status"], "INCOMPLETE")
        self.assertFalse(SCORER.score(complete_rounds(4), ALL_ARMS, 4)["aa_gate"]["pass"])

    def test_aa_gate_thresholds_and_failure_reasons(self):
        at_limit = complete_rounds(5, {
            "preset": {"makespan_ms": 105.0, "probe": {"p95_ms": 110.0}},
            "one_slot": {"makespan_ms": 100.0, "probe": {"p95_ms": 100.0}},
        })
        report = SCORER.score(at_limit, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "COMPLETE", report["reasons"])
        self.assertTrue(report["aa_gate"]["pass"])
        self.assertAlmostEqual(
            report["aa_gate"]["makespan_ms"]["abs_deviation"], 0.05
        )
        self.assertAlmostEqual(
            report["aa_gate"]["probe_p95_ms"]["abs_deviation"], 0.10
        )

        slow_p95 = complete_rounds(5, {
            "preset": {"probe": {"p95_ms": 111.0}},
            "one_slot": {"probe": {"p95_ms": 100.0}},
        })
        report = SCORER.score(slow_p95, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertIn("aa_p95_unstable", report["reasons"])
        self.assertFalse(report["aa_gate"]["pass"])

        slow_makespan = complete_rounds(5, {
            "preset": {"makespan_ms": 106.0},
            "one_slot": {"makespan_ms": 100.0},
        })
        report = SCORER.score(slow_makespan, list(ALL_ARMS), 5)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertIn("aa_makespan_unstable", report["reasons"])
        self.assertFalse(report["aa_gate"]["pass"])

    def test_bootstrap_is_deterministic_with_five_or_more_pairs(self):
        makespans = [800.0, 900.0, 1000.0, 1100.0, 1200.0]
        rounds = []
        for makespan in makespans:
            rounds.append(make_round({
                "managed": {"makespan_ms": makespan, "probe": {"p95_ms": makespan}},
            }))
        first = SCORER.score(rounds, list(ALL_ARMS), 5)
        second = SCORER.score(rounds, list(ALL_ARMS), 5)
        metric = first["comparisons"]["preset"]["makespan_ms"]
        self.assertEqual(
            metric["bootstrap_median_95"],
            second["comparisons"]["preset"]["makespan_ms"]["bootstrap_median_95"],
        )
        self.assertEqual(metric["ratios"], [0.8, 0.9, 1.0, 1.1, 1.2])
        self.assertEqual(metric["median"], 1.0)
        low, high = metric["bootstrap_median_95"]
        self.assertLessEqual(low, metric["median"])
        self.assertLessEqual(metric["median"], high)

    def test_invalid_arms_are_incomplete_and_inputs_unmodified(self):
        rounds = complete_rounds(5)
        snapshot = copy.deepcopy(rounds)
        arms = list(ALL_ARMS)
        report = SCORER.score(rounds, arms, 5)
        self.assertEqual(report["status"], "COMPLETE")
        self.assertEqual(rounds, snapshot)

        for bad_arms, needle in [
            (["managed", "preset", "one_slot", "unknown"], "unknown"),
            (["managed", "preset", "one_slot", "preset"], "duplicate"),
            (["preset", "one_slot"], "managed"),
            (["managed", "preset"], "one_slot"),
            ("not-a-list", "arms"),
        ]:
            with self.subTest(arms=bad_arms):
                report = SCORER.score(rounds, bad_arms, 5)
                self.assertEqual(report["status"], "INCOMPLETE")
                self.assertTrue(
                    any(needle in reason for reason in report["reasons"]),
                    report["reasons"],
                )
                json.dumps(report)


if __name__ == "__main__":
    unittest.main()

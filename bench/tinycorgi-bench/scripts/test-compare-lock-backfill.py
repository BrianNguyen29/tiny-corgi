#!/usr/bin/env python3
"""Focused fixture and decision-step checks for compare-lock-backfill.py."""

import json
import runpy
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("compare-lock-backfill.py")
try:
    MODULE = runpy.run_path(str(SCRIPT))
except Exception as error:
    raise RuntimeError(f"cannot load {SCRIPT}: {error}") from error


def sample_jobs():
    return {
        "A": {"lease_id": "tc_a"},
        "B": {"lease_id": "tc_b"},
        "C": {"lease_id": "tc_c"},
    }


def sample_step():
    return {
        "record": "step",
        "step": 4,
        "now": {"secs": 10, "nanos": 0},
        "state": {
            "running": {
                "tc_a": {
                    "lease_id": "tc_a",
                    "lifecycle": "Running",
                    "locks": ["host:contention"],
                    "granted_at": {"secs": 7, "nanos": 0},
                    "fingerprint": {
                        "repo_id": "",
                        "runner": "cargo",
                        "subcommand": "test",
                        "normalized_target": "",
                    },
                }
            },
            "held_locks": {"host:contention": "tc_a"},
            "session_queues": {
                "lock-study": [
                    {
                        "request_id": 11,
                        "locks": ["host:contention"],
                        "priority": "normal",
                        "fingerprint": {
                            "repo_id": "",
                            "runner": "generic",
                            "subcommand": "",
                            "normalized_target": "",
                        },
                    },
                    {
                        "request_id": 12,
                        "locks": [],
                        "priority": "interactive",
                        "fingerprint": {
                            "repo_id": "",
                            "runner": "generic",
                            "subcommand": "",
                            "normalized_target": "",
                        },
                    },
                ]
            },
        },
        "decisions": [
            {
                "UpdateWait": {
                    "request_id": 11,
                    "position": 1,
                    "reason": "lock 'host:contention' held by session 'lock-study'",
                    "headroom_mb": 9000,
                }
            },
            {
                "UpdateWait": {
                    "request_id": 12,
                    "position": 2,
                    "reason": "queued",
                    "headroom_mb": 9000,
                }
            },
        ],
        "actual_outcomes": [{"request_id": 10, "outcome": "completed"}],
    }


def grant_report():
    return {
        "status": "complete",
        "trace": {
            "shadow": {
                "candidate_observations": 1,
                "grant_observations": 1,
                "wait_observations": 0,
                "hypothetical_grant_workers_total": 1,
                "hypothetical_reserved_mb_total": 147,
            }
        },
    }


def wait_report(reason=None):
    return {
        "status": "complete",
        "trace": {
            "shadow": {
                "candidate_observations": 1,
                "grant_observations": 0,
                "wait_observations": 1,
                "wait_reasons": {
                    reason
                    or MODULE["CONTROL_WAIT_REASON"]: 1,
                },
            }
        },
    }


def candidate_decision():
    request_to_lease = {10: "tc_a", 11: "tc_b", 12: "tc_c"}
    lease_to_request = {value: key for key, value in request_to_lease.items()}
    decision = MODULE["candidate_state"](
        sample_step(), sample_jobs(), request_to_lease, lease_to_request
    )
    if decision is None:
        raise AssertionError("baseline sample step must match")
    return decision


def parse_json_lines(text):
    records = []
    for line in text.splitlines():
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError as error:
            raise AssertionError(f"invalid JSON line {line!r}: {error}") from error
    return records


class LockBackfillFixtureTest(unittest.TestCase):
    def test_arm_config_isolates_probe_and_fits_generic_budget(self):
        control = MODULE["arm_config"](False)
        treatment = MODULE["arm_config"](True)
        self.assertIn("memory_reserve_mb=1024", control)
        self.assertIn("unknown_job_mb=128", control)
        self.assertIn('on_daemon_unavailable="fail"', control)
        self.assertNotIn("interactive_probe", control)
        self.assertIn("memory_reserve_mb=1024", treatment)
        self.assertIn("unknown_job_mb=128", treatment)
        self.assertIn("[policy.interactive_probe]", treatment)
        self.assertIn('runner="generic"', treatment)
        self.assertIn('generic_program="/bin/true"', treatment)
        self.assertIn("max_reservation_mb=256", treatment)

    def test_cargo_fixture_waits_for_release_marker(self):
        source = MODULE["FIXTURE_TEST"]
        manifest = MODULE["FIXTURE_MANIFEST"]
        self.assertIn("LOCK_PROBE_STARTED", source)
        self.assertIn("LOCK_PROBE_RELEASE", source)
        self.assertIn("#[test]", source)
        self.assertIn("while !release.exists()", source)
        self.assertIn("[workspace]", manifest)
        self.assertNotIn("dependencies", manifest)

    def test_candidate_step_requires_all_same_step_predicates(self):
        decision = candidate_decision()
        self.assertEqual(decision["trace_step"], 4)
        self.assertEqual(decision["A"]["lifecycle"], "Running")
        self.assertEqual(decision["A"]["runner"], "cargo")
        self.assertEqual(decision["A"]["subcommand"], "test")
        self.assertEqual(decision["A"]["age_since_grant_ms"], 3000.0)
        self.assertEqual(decision["B"]["queue_position"], 1)
        self.assertTrue(decision["B"]["waiting"])
        self.assertIn("host:contention", decision["B"]["wait_reason"])
        self.assertEqual(decision["C"]["queue_position"], 2)
        self.assertEqual(decision["C"]["priority"], "interactive")
        self.assertEqual(decision["C"]["runner"], "generic")

        request_to_lease = {10: "tc_a", 11: "tc_b", 12: "tc_c"}
        lease_to_request = {value: key for key, value in request_to_lease.items()}
        cases = []
        granted = sample_step()
        granted["state"]["running"]["tc_a"]["lifecycle"] = "Granted"
        cases.append(("A not Running", granted))
        wrong_runner = sample_step()
        wrong_runner["state"]["running"]["tc_a"]["fingerprint"]["runner"] = "generic"
        cases.append(("A not cargo", wrong_runner))
        wrong_subcommand = sample_step()
        wrong_subcommand["state"]["running"]["tc_a"]["fingerprint"]["subcommand"] = "run"
        cases.append(("A not test", wrong_subcommand))
        unlocked = sample_step()
        unlocked["state"]["held_locks"] = {}
        cases.append(("lock not held", unlocked))
        head_not_b = sample_step()
        head_not_b["state"]["session_queues"]["lock-study"][0]["locks"] = []
        cases.append(("B does not wait on lock", head_not_b))
        wrong_c_priority = sample_step()
        wrong_c_priority["state"]["session_queues"]["lock-study"][1]["priority"] = "normal"
        cases.append(("C not interactive", wrong_c_priority))
        wrong_c_runner = sample_step()
        wrong_c_runner["state"]["session_queues"]["lock-study"][1]["fingerprint"]["runner"] = "cargo"
        cases.append(("C not generic probe", wrong_c_runner))
        wrong_position = sample_step()
        wrong_position["decisions"][1]["UpdateWait"]["position"] = 1
        cases.append(("C not queue position 2", wrong_position))
        for label, step in cases:
            with self.subTest(label):
                self.assertIsNone(
                    MODULE["candidate_state"](
                        step, sample_jobs(), request_to_lease, lease_to_request
                    )
                )

    def test_build_candidate_trace_keeps_single_replayable_state(self):
        step = sample_step()
        derived = MODULE["build_candidate_trace"]('{"record":"header"}', step)
        records = parse_json_lines(derived)
        self.assertEqual([record["record"] for record in records], ["header", "step", "end"])
        self.assertEqual(records[1]["step"], 0)
        self.assertNotIn("actual_outcomes", records[1])
        self.assertEqual(records[1]["state"], step["state"])
        self.assertEqual(records[1]["decisions"], step["decisions"])
        self.assertEqual(records[2], {"record": "end", "steps": 1, "actual_outcomes": 0})

    def test_summarize_candidate_records_grant_and_wait_reason(self):
        grant = MODULE["summarize_candidate"](grant_report())
        self.assertEqual(grant["outcome"], "Grant")
        self.assertEqual(grant["reason"], None)
        self.assertEqual(grant["workers"], 1)
        self.assertEqual(grant["reservation_mb"], 147)
        wait = MODULE["summarize_candidate"](wait_report())
        self.assertEqual(wait["outcome"], "Wait")
        self.assertEqual(wait["reason"], MODULE["CONTROL_WAIT_REASON"])
        two_candidates = grant_report()
        two_candidates["trace"]["shadow"]["candidate_observations"] = 2
        with self.assertRaisesRegex(ValueError, "exactly one shadow candidate"):
            MODULE["summarize_candidate"](two_candidates)
        ambiguous = wait_report()
        ambiguous["trace"]["shadow"]["wait_reasons"]["another reason"] = 1
        with self.assertRaisesRegex(ValueError, "exactly one reason"):
            MODULE["summarize_candidate"](ambiguous)

    def test_treatment_must_grant_and_control_must_wait_for_probe_gate(self):
        treatment = candidate_decision()
        treatment["C"].update(MODULE["summarize_candidate"](grant_report()))
        MODULE["validate_decision_time"](treatment, True)
        with self.assertRaisesRegex(ValueError, "control arm unexpectedly observed shadow Grant"):
            MODULE["validate_decision_time"](treatment, False)

        control = candidate_decision()
        control["C"].update(MODULE["summarize_candidate"](wait_report()))
        MODULE["validate_decision_time"](control, False)
        with self.assertRaisesRegex(ValueError, "did not observe the expected shadow Grant"):
            MODULE["validate_decision_time"](control, True)

        other_reason = candidate_decision()
        other_reason["C"].update(MODULE["summarize_candidate"](wait_report("insufficient headroom")))
        with self.assertRaisesRegex(ValueError, "waited for 'insufficient headroom'"):
            MODULE["validate_decision_time"](other_reason, False)

        over_budget = candidate_decision()
        report = grant_report()
        report["trace"]["shadow"]["hypothetical_reserved_mb_total"] = 257
        over_budget["C"].update(MODULE["summarize_candidate"](report))
        with self.assertRaisesRegex(ValueError, "exceeds the probe budget"):
            MODULE["validate_decision_time"](over_budget, True)


if __name__ == "__main__":
    unittest.main()

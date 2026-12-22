#!/usr/bin/env python3
import json
import runpy
import tempfile
import unittest
import subprocess
import sys
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).with_name("actual-backfill.py")
MODULE = runpy.run_path(str(SCRIPT))
GLOBALS = MODULE["native_slice"].__globals__


def write_evidence(root):
    manifest = MODULE["prepare_pilot"](root, SCRIPT, SCRIPT)
    for mode, spec in manifest["arms"].items():
        treatment = mode == "treatment"
        decision = "Grant" if treatment else "Wait"
        jobs = {}
        for index, role in enumerate("ABC"):
            grant = [10, 80, 40 if treatment else 90][index]
            finish = [70, 100, 50 if treatment else 105][index]
            jobs[role] = dict(
                role=role,
                request_id=index,
                lease_id="tc_" + role,
                request_us=[5, 20, 30][index],
                decision_us=40 if role == "C" else grant,
                actual_grant_us=grant,
                process_start_us=grant + 1,
                finish_us=finish,
                lock_acquired_us=None if role == "C" else grant,
                lock_released_us=None if role == "C" else finish,
                exit_code=0,
                outcome="completed",
                reclaim_confirmed=True,
                queue_position=index,
                orphan_processes=0,
                leaked_locks=0,
            )
        header = dict(
            record="header",
            schema=MODULE["SCHEMA"],
            mode=mode,
            lock=MODULE["LOCK"],
            binary_sha256=spec["binary_sha256"],
            config_sha256=spec["config_sha256"],
            makespan_us=120,
            grant_order=list("ACB" if treatment else "ABC"),
            jobs=list("ABC"),
            job_records=jobs,
        )
        step = dict(
            record="step",
            step=0,
            at_us=40,
            a_lifecycle="Running",
            a_held_locks=[MODULE["LOCK"]],
            a_lease_id="tc_A",
            request_ids={"A": 0, "B": 1, "C": 2},
            b_waiting=True,
            b_queue_position=1,
            b_lock_wait=MODULE["LOCK"],
            c_candidate=True,
            c_queue_position=2,
            policy=spec["admission_policy"],
            decision=decision,
            wait_reason="lock 'host:contention' held",
            shadow_outcome=None,
            actual_outcome=decision,
        )
        save(
            root / mode / "actual-trace.jsonl",
            [
                header,
                step,
                dict(record="end", steps=1, cleanup="clean", truncated=False),
            ],
        )

        path = root / mode
        events = [
            dict(
                record="header",
                source="daemon",
                schema="tinycorgi.actual-backfill-events.v1",
                mode=mode,
            )
        ]
        for role in header["grant_order"]:
            j = jobs[role]
            events.extend(
                [
                    dict(
                        record="enqueue",
                        role=role,
                        worktree=str(path / role),
                        request_id=j["request_id"],
                        at_us=j["request_us"],
                    ),
                    dict(
                        record="actual_grant",
                        role=role,
                        request_id=j["request_id"],
                        lease_id=j["lease_id"],
                        at_us=j["actual_grant_us"],
                    ),
                    dict(
                        record="process_start",
                        role=role,
                        lease_id=j["lease_id"],
                        at_us=j["process_start_us"],
                    ),
                    dict(
                        record="finish",
                        role=role,
                        lease_id=j["lease_id"],
                        exit_code=0,
                        at_us=j["finish_us"],
                    ),
                ]
            )
            (path / f"{role}.json").write_text(
                json.dumps(
                    dict(
                        lease_id=j["lease_id"],
                        exit_code=0,
                        workload_started_us=1,
                        workload_exited_us=2,
                        reclaim_confirmed=True,
                        oom_kills=0,
                    )
                )
            )
        events[1:] = sorted(events[1:], key=lambda e: e["at_us"])
        events.append(dict(record="end", truncated=False, cleanup="clean"))
        (path / "actual-events.jsonl").write_text(
            "".join(json.dumps(e) + "\n" for e in events)
        )
        state = dict(
            running={
                "tc_A": dict(
                    lifecycle="Running",
                    fingerprint=dict(runner="cargo", subcommand="test"),
                    locks=[MODULE["LOCK"]],
                )
            },
            held_locks={MODULE["LOCK"]: "tc_A"},
            session_queues={
                "lock-study": [
                    dict(request_id=1, locks=[MODULE["LOCK"]]),
                    dict(
                        request_id=2,
                        locks=[],
                        priority="interactive",
                        fingerprint=dict(runner="generic"),
                    ),
                ]
            },
        )
        shadow = [
            dict(record="header", schema_version=1),
            dict(
                record="step",
                step=0,
                now=dict(secs=0, nanos=40000),
                state=state,
                decisions=[
                    dict(
                        UpdateWait=dict(
                            request_id=i, position=i, reason=step["wait_reason"]
                        )
                    )
                    for i in (1, 2)
                ],
            ),
            dict(record="end", steps=1),
        ]
        (path / "shadow.jsonl").write_text(
            "".join(json.dumps(e) + "\n" for e in shadow)
        )
        (path / "result.json").write_text(
            json.dumps(
                dict(
                    binary_sha256=spec["binary_sha256"],
                    config_sha256=spec["config_sha256"],
                    exit_codes=dict.fromkeys("ABC", 0),
                    orphan_processes=0,
                    leaked_locks=0,
                    makespan_us=120,
                )
            )
        )


def save(path, records):
    records[1]["state_hash"] = MODULE["snapshot_hash"](records[1])
    path.write_text("".join(json.dumps(row) + "\n" for row in records))


class ActualBackfillTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "evidence"
        write_evidence(self.root)
        self.trace = self.root / "control" / "actual-trace.jsonl"

    def score(self):
        return MODULE["score_evidence"](self.root)

    def edit(self, mode, change):
        path = self.root / mode / "actual-trace.jsonl"
        records = [json.loads(line) for line in path.read_text().splitlines()]
        change(records[0]["job_records"], records[1], records[2])
        save(path, records)

    def test_modes_are_explicit_and_treatment_requires_opt_in(self):
        self.assertFalse(MODULE["arm_spec"]("control")["experimental"])
        with self.assertRaises(ValueError):
            MODULE["arm_spec"]("treatment")
        treatment = MODULE["arm_spec"]("treatment", allow_experimental=True)
        self.assertTrue(treatment["experimental"] and treatment["default_off"])

    def test_positive_control_treatment_pilot_scores_complete(self):
        result = self.score()
        self.assertEqual(result["status"], "COMPLETE", result)
        self.assertEqual(result, self.score())
        self.assertEqual(result["backfill_canary"], "no-go")
        self.assertEqual([r["queue_us"]["C"] for r in result["reports"]], [60, 10])

    def test_control_grant_fails(self):
        self.edit(
            "control",
            lambda jobs, step, end: step.update(
                actual_outcome="Grant", decision="Grant"
            ),
        )
        self.assertEqual(self.score()["status"], "FAIL")

    def test_missing_outcome_is_incomplete(self):
        self.edit("treatment", lambda jobs, step, end: jobs["C"].pop("outcome"))
        self.assertEqual(self.score()["status"], "INCOMPLETE")

    def test_bad_decision_time_and_cleanup_fail_closed(self):
        self.edit("treatment", lambda jobs, step, end: step.update(b_waiting=False))
        self.edit(
            "treatment",
            lambda jobs, step, end: jobs["A"].update(reclaim_confirmed=False),
        )
        self.assertEqual(self.score()["status"], "FAIL")
        self.assertEqual(len(self.score()["reasons"]), 2)

    def test_truncated_and_oversized_trace_are_incomplete(self):
        self.edit("control", lambda jobs, step, end: end.update(truncated=True))
        self.assertEqual(self.score()["status"], "INCOMPLETE")
        with self.assertRaisesRegex(MODULE["IncompleteError"], "byte limit"):
            MODULE["_read_trace"](self.trace, MODULE["Limits"](max_bytes=10))
        self.trace.write_bytes(b"x" * 300000)
        self.assertIn("line limit", self.score()["reasons"][0])

    def test_cancelled_control_c_is_not_a_queue_sample(self):
        self.edit(
            "control",
            lambda jobs, step, end: jobs["C"].update(
                outcome="cancelled", actual_grant_us=None
            ),
        )
        self.assertEqual(self.score()["status"], "INCOMPLETE")

    def test_missing_fields(self):
        original = self.trace.read_bytes()
        for field in (
            "lease_id",
            "request_id",
            "lock_acquired_us",
            "lock_released_us",
            "wait_reason",
        ):
            with self.subTest(field=field):
                self.trace.write_bytes(original)
                self.edit(
                    "control",
                    lambda jobs, step, end: (
                        step if field == "wait_reason" else jobs["B"]
                    ).pop(field),
                )
                self.assertEqual(self.score()["status"], "INCOMPLETE")

    def test_wrong_time_or_lock(self):
        self.edit(
            "control", lambda jobs, step, end: jobs["B"].update(lock_acquired_us=50)
        )
        self.assertEqual(self.score()["status"], "FAIL")

    def test_forged_shadow_grant(self):
        self.edit(
            "treatment", lambda jobs, step, end: jobs["C"].update(actual_grant_us=90)
        )
        self.assertEqual(self.score()["status"], "FAIL")

    def test_manifest_and_trace_identity(self):
        (self.root / "control" / "config.toml").write_text("changed")
        self.assertEqual(self.score()["status"], "INCOMPLETE")

    def test_native_provenance_requires_host_receipt(self):
        manifest_path = self.root / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["host"]["kind"] = "native"
        manifest_path.write_text(json.dumps(manifest))
        self.assertEqual(self.score()["status"], "INCOMPLETE")

    def test_native_provenance_rejects_invalid_identity_and_types(self):
        manifest_path = self.root / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["host"] = {
            "kind": "native",
            "source_ref": "x" * 40,
            "source_tree": "0" * 40,
            "rustc": "rustc 1.0",
            "image": "linux",
            "affinity": [0, True],
            "cpu_max": "max 100000",
            "cpuset": "0-3",
            "memory_max": "100",
            "swap_max": "0",
            "meminfo": ["MemTotal: 100 kB"],
        }
        manifest_path.write_text(json.dumps(manifest))
        result = self.score()
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertIn("source_ref", result["reasons"][0])

        manifest["host"]["source_ref"] = "a" * 40
        manifest["host"]["affinity"] = [0, "1"]
        manifest_path.write_text(json.dumps(manifest))
        result = self.score()
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertIn("affinity", result["reasons"][0])

    def test_raw_duplicate_event_is_incomplete(self):
        path = self.root / "control" / "actual-events.jsonl"
        rows = path.read_text().splitlines()
        rows.insert(2, rows[2])
        path.write_text("\n".join(rows) + "\n")
        self.assertEqual(self.score()["status"], "INCOMPLETE")

    def test_raw_malformed_event_is_incomplete(self):
        path = self.root / "control" / "actual-events.jsonl"
        rows = path.read_text().splitlines()
        rows[2] = "[malformed"
        path.write_text("\n".join(rows) + "\n")
        self.assertEqual(self.score()["status"], "INCOMPLETE")

    def test_duplicate_keys(self):
        (self.root / "manifest.json").write_text('{"arms":{},"arms":{}}')
        self.assertIn("duplicate", self.score()["reasons"][0])

    def test_cli(self):
        def invoke(*args):
            result = subprocess.run(
                [sys.executable, "-B", SCRIPT, *args],
                capture_output=True,
                text=True,
                timeout=5,
            )
            return result.returncode, json.loads(result.stdout)["status"]

        other = self.root.parent / "new"
        self.assertEqual(
            invoke(
                "prepare-pilot",
                "--out",
                other,
                "--control-binary",
                SCRIPT,
                "--treatment-binary",
                SCRIPT,
            ),
            (0, "PREPARED"),
        )
        self.assertEqual(invoke("score", other), (3, "INCOMPLETE"))
        self.assertEqual(invoke("score", self.root), (0, "COMPLETE"))
        self.edit(
            "control", lambda jobs, step, end: jobs["A"].update(orphan_processes=1)
        )
        self.assertEqual(invoke("score", self.root), (1, "FAIL"))


def fake_path_type(files):
    class FakePath:
        def __init__(self, value):
            self.path = value.path if isinstance(value, FakePath) else str(value)

        @property
        def name(self):
            return self.path.rstrip("/").rsplit("/", 1)[-1]

        def resolve(self, strict=False):
            return self

        def is_relative_to(self, other):
            other_path = other.path if isinstance(other, FakePath) else str(other)
            return self.path == other_path or self.path.startswith(
                other_path.rstrip("/") + "/"
            )

        def __truediv__(self, child):
            return FakePath(self.path.rstrip("/") + "/" + str(child))

        def read_text(self):
            if self.path not in files:
                raise FileNotFoundError(self.path)
            return files[self.path]

        @property
        def parents(self):
            parts = [part for part in self.path.strip("/").split("/") if part]
            return tuple(
                FakePath("/" + "/".join(parts[:index]))
                for index in range(len(parts) - 1, 0, -1)
            )

        def __eq__(self, other):
            return isinstance(other, FakePath) and self.path == other.path

        def __str__(self):
            return self.path

    return FakePath


class NativeHostTest(unittest.TestCase):
    GROUP = "/sys/fs/cgroup/user.slice/tinycorgi_test.slice"

    def slice_files(self):
        return {
            f"{self.GROUP}/memory.max": "10066329600",
            f"{self.GROUP}/memory.swap.max": "2147483648",
            f"{self.GROUP}/cpu.max": "max 100000",
            "/sys/fs/cgroup/user.slice/cpu.max": "max 100000",
        }

    def native_globals(self, files, affinity, env, release="6.8.0"):
        fake_os = mock.Mock()
        fake_os.environ = env
        fake_os.sched_getaffinity.return_value = set(affinity)
        fake_platform = mock.Mock()
        fake_platform.system.return_value = "Linux"
        fake_platform.release.return_value = release
        return mock.patch.dict(
            GLOBALS,
            {"Path": fake_path_type(files), "os": fake_os, "platform": fake_platform},
        )

    def native_env(self):
        return {
            "TINYCORGI_SLICE": "tinycorgi_test.slice",
            "SHARED_SLICE": self.GROUP,
        }

    def test_native_slice_missing_cpuset_uses_host_affinity(self):
        with self.native_globals(
            self.slice_files(), {0, 1, 2, 3}, self.native_env()
        ):
            group = MODULE["native_slice"]()
            self.assertEqual(str(group), self.GROUP)

    def test_native_slice_missing_cpuset_rejects_low_affinity(self):
        with self.native_globals(self.slice_files(), {0, 1, 2}, self.native_env()):
            with self.assertRaisesRegex(
                MODULE["IncompleteError"], "slice cpuset below four"
            ):
                MODULE["native_slice"]()

    def test_native_slice_present_cpuset_still_limits_effective_cpus(self):
        files = self.slice_files()
        files[f"{self.GROUP}/cpuset.cpus.effective"] = "0-1"
        with self.native_globals(files, {0, 1, 2, 3}, self.native_env()):
            with self.assertRaisesRegex(
                MODULE["IncompleteError"], "slice cpuset below four"
            ):
                MODULE["native_slice"]()

    def test_native_slice_missing_cpuset_keeps_limits_and_wsl_rejection(self):
        env = self.native_env()
        memory_files = self.slice_files()
        memory_files[f"{self.GROUP}/memory.max"] = "100"
        with self.native_globals(memory_files, {0, 1, 2, 3}, env):
            with self.assertRaisesRegex(MODULE["IncompleteError"], "RAM and 2048"):
                MODULE["native_slice"]()

        cpu_files = self.slice_files()
        cpu_files["/sys/fs/cgroup/user.slice/cpu.max"] = "100000 100000"
        with self.native_globals(cpu_files, {0, 1, 2, 3}, env):
            with self.assertRaisesRegex(MODULE["IncompleteError"], "CPU quota below four"):
                MODULE["native_slice"]()

        with self.native_globals(
            self.slice_files(),
            {0, 1, 2, 3},
            env,
            release="6.8.0-microsoft-standard-WSL2",
        ):
            with self.assertRaisesRegex(MODULE["IncompleteError"], "outside WSL"):
                MODULE["native_slice"]()

    def record_host_with(self, cpuset=None):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        root = base / "evidence"
        root.mkdir()
        group = base / "group"
        group.mkdir()
        (group / "cpu.max").write_text("max 100000\n")
        (group / "memory.max").write_text("10066329600\n")
        (group / "memory.swap.max").write_text("2147483648\n")
        if cpuset is not None:
            (group / "cpuset.cpus.effective").write_text(cpuset)
        source = base / "source"
        source.mkdir()
        manifest = {
            "host": {},
            "arms": {
                "control": {"binary": "/fake/control"},
                "treatment": {"binary": "/fake/treatment"},
            },
        }

        def check_output(command, text=True, timeout=10, cwd=None):
            if command == ("git", "rev-parse", "HEAD"):
                return "a" * 40
            if command == ("git", "rev-parse", "HEAD^{tree}"):
                return "b" * 40
            if command[:3] == ("git", "status", "--porcelain"):
                return ""
            if command == ("rustc", "-Vv"):
                return "rustc 1.0\nhost: test"
            if command[1:] == ("--version",):
                return "tinycorgi 1.0"
            if command[1:] == ("daemon", "--help"):
                return "--actual-backfill-trace"
            if command[1:] == ("doctor", "--smoke", "--json"):
                return json.dumps(
                    {
                        "capability_level": "L3 Contain",
                        "status": "passed",
                        "lease_verified": True,
                        "cleanup_verified": True,
                    }
                )
            raise AssertionError(f"unexpected command: {command}")

        fake_os = mock.Mock()
        fake_os.environ = {"ImageVersion": "test-image"}
        fake_os.sched_getaffinity.return_value = {0, 1, 2, 3}
        fake_subprocess = mock.Mock()
        fake_subprocess.check_output.side_effect = check_output
        with mock.patch.dict(
            GLOBALS, {"os": fake_os, "subprocess": fake_subprocess}
        ):
            MODULE["record_host"](root, manifest, group, source)
        return json.loads((root / "manifest.json").read_text())

    def test_record_host_missing_cpuset_records_host_affinity(self):
        saved = self.record_host_with()
        self.assertEqual(saved["host"]["affinity"], [0, 1, 2, 3])
        self.assertEqual(saved["host"]["cpuset"], "0,1,2,3")
        self.assertEqual(saved["host"]["cpu_max"], "max 100000")
        self.assertEqual(saved["host"]["memory_max"], "10066329600")
        self.assertEqual(saved["host"]["swap_max"], "2147483648")

    def test_record_host_present_cpuset_records_file_content(self):
        saved = self.record_host_with("2-5\n")
        self.assertEqual(saved["host"]["cpuset"], "2-5")


if __name__ == "__main__":
    unittest.main()

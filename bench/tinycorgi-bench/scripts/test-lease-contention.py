#!/usr/bin/env python3
"""Mocked unit tests for lease-contention.py: CLI, validation, cleanup and timeout."""

import contextlib
import importlib.util
import io
import json
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).with_name("lease-contention.py")
LOCK = "host:contention85"
NESTED_LOCK = "host:contention85:nested"


def load_module():
    spec = importlib.util.spec_from_file_location("lease_contention", SCRIPT)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {SCRIPT}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


CONTENTION = load_module()


class FakeProcess:
    def __init__(self, returncode=None, terminate_code=-signal.SIGTERM,
                 kill_code=-signal.SIGKILL, exit_on_terminate=True, pid=424242):
        self.returncode = returncode
        self.terminate_code = terminate_code
        self.kill_code = kill_code
        self.exit_on_terminate = exit_on_terminate
        self.pid = pid
        self.terminate_calls = 0
        self.kill_calls = 0
        self.wait_calls = []

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        self.wait_calls.append(timeout)
        if self.returncode is None:
            raise subprocess.TimeoutExpired("fixture", timeout or 0.0)
        return self.returncode

    def terminate(self):
        self.terminate_calls += 1
        if self.exit_on_terminate:
            self.returncode = self.terminate_code

    def kill(self):
        self.kill_calls += 1
        self.returncode = self.kill_code


class FakeLog:
    def __init__(self):
        self.closed = 0

    def close(self):
        self.closed += 1


def read_json(path):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise AssertionError(f"invalid fixture JSON at {path}: {error}") from error


def make_trace(**overrides):
    record = {
        "lease_id": "tc_00000001",
        "exit_code": 0,
        "allocated_workers": 1,
        "request_ms": 1,
        "grant_ms": 5,
        "workload_started_ms": 9,
        "workload_exited_ms": 60,
        "cleanup_finished_ms": 62,
        "client_finished_ms": 63,
        "queue_reasons": [],
    }
    record.update(overrides)
    return record


def make_snapshot(running=(), queued=(), locks=()):
    return {"running": list(running), "queued": list(queued), "locks": list(locks)}


def running_job(lease="tc_1", session="holder"):
    return {"lease_id": lease, "session_id": session, "runner": "generic"}


def queued_job(session="queued", position=1, reason=None):
    return {
        "position": position,
        "session_id": session,
        "runner": "generic",
        "reason": f"lock '{LOCK}' held by session 'holder'" if reason is None else reason,
    }


def lock_entry(lease="tc_1", session="holder", lock=LOCK):
    return {"lock": lock, "lease_id": lease, "session_id": session}


def contention_snapshot():
    return make_snapshot(
        running=[running_job()],
        queued=[queued_job("queued-a", 1), queued_job("queued-b", 2)],
        locks=[lock_entry()],
    )


def after_cancel_snapshot():
    return make_snapshot(
        running=[running_job()],
        queued=[queued_job("remaining", 1)],
        locks=[lock_entry()],
    )


def short_rows(count=10):
    return [
        {
            "index": index + 1,
            "session": f"short-{index + 1}",
            "exit_code": 0,
            "duration_ms": 80.0 + index,
            "lease_id": f"tc_short_{index + 1}",
            "grant_ms": 10 + index,
            "queue_reasons": [],
        }
        for index in range(count)
    ]


class ParserAndEnvironmentTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.binary = self.root / "binary"
        self.binary.write_text("fixture\n", encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def test_parse_args_resolves_paths_and_requires_new_out(self):
        out = self.root / "new-run"
        args = CONTENTION.parse_args(
            ["--binary", str(self.binary), "--out", str(out), "--timeout", "30"]
        )
        self.assertEqual(args.binary, self.binary.resolve())
        self.assertEqual(args.out, out.resolve())
        self.assertEqual(args.timeout, 30)
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                CONTENTION.parse_args(["--binary", str(self.binary), "--out", str(self.root)])
            with self.assertRaises(SystemExit):
                CONTENTION.parse_args(
                    ["--binary", str(self.root / "missing"), "--out", str(out)]
                )
            with self.assertRaises(SystemExit):
                CONTENTION.parse_args(
                    ["--binary", str(self.binary), "--out", str(out), "--timeout", "1"]
                )

    def test_shared_slice_overrides_isolated_default_when_available(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base = {
                "TINYCORGI_SLICE": "tinycorgi_pb_isolated.slice",
                "TINYCORGI_SOCKET": str(root / "ipc"),
            }
            with mock.patch.object(CONTENTION, "isolated_env", return_value=dict(base)):
                with mock.patch.object(
                    CONTENTION, "shared_slice_name", return_value="tinycorgi_shared.slice"
                ):
                    env = CONTENTION.prepare_env(root)
                self.assertEqual(env["TINYCORGI_SLICE"], "tinycorgi_shared.slice")
                with mock.patch.object(CONTENTION, "shared_slice_name", return_value=None):
                    isolated = CONTENTION.prepare_env(root)
                self.assertEqual(isolated["TINYCORGI_SLICE"], "tinycorgi_pb_isolated.slice")
            with mock.patch.object(
                CONTENTION, "isolated_env",
                return_value={"TINYCORGI_SLICE": "not-a-slice"},
            ), mock.patch.object(CONTENTION, "shared_slice_name", return_value=None), \
                    self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.prepare_env(root)

    def test_shared_slice_falls_back_for_old_bench_limits_api(self):
        getter = mock.Mock(return_value="tinycorgi_new.slice")
        with mock.patch.object(CONTENTION.bench_limits, "shared_slice", getter, create=True):
            self.assertEqual(CONTENTION.shared_slice_name(), "tinycorgi_new.slice")
        with mock.patch.object(CONTENTION.bench_limits, "shared_slice", None, create=True):
            self.assertIsNone(CONTENTION.shared_slice_name())
        for value in ("", None, 7):
            with mock.patch.object(
                CONTENTION.bench_limits, "shared_slice", mock.Mock(return_value=value),
                create=True,
            ):
                self.assertIsNone(CONTENTION.shared_slice_name())
        with mock.patch.object(
            CONTENTION.bench_limits, "shared_slice", mock.Mock(side_effect=OSError("no")),
            create=True,
        ):
            self.assertIsNone(CONTENTION.shared_slice_name())

    def test_evidence_write_is_atomic_and_replaces_previous_file(self):
        out = self.root / "out"
        out.mkdir()
        CONTENTION.write_evidence(out, {"status": "FIRST"})
        path = CONTENTION.write_evidence(out, {"status": "SECOND"})
        self.assertEqual(path, out / "evidence.json")
        self.assertEqual(read_json(path), {"status": "SECOND"})
        self.assertFalse((out / ".evidence.json.tmp").exists())


class EvidenceValidationTest(unittest.TestCase):
    def test_trace_validation_accepts_complete_and_rejects_partial(self):
        record = make_trace()
        self.assertIs(CONTENTION.validate_trace_record(record, "fixture"), record)
        bad_cases = [
            {"lease_id": ""},
            {"lease_id": "bad_id"},
            {"exit_code": 1},
            {"exit_code": None},
            {"allocated_workers": 0},
            {"grant_ms": None},
            {"client_finished_ms": 2},
            {"queue_reasons": "lock"},
        ]
        for overrides in bad_cases:
            with self.subTest(overrides=overrides), \
                    self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.validate_trace_record(make_trace(**overrides), "fixture")

    def test_bounded_json_rejects_missing_truncated_oversize_and_non_object(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            missing = root / "missing.json"
            with self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.read_json_bounded(missing, "missing")
            truncated = root / "truncated.json"
            truncated.write_text('{"lease_id":', encoding="utf-8")
            with self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.read_json_bounded(truncated, "truncated")
            oversized = root / "oversized.json"
            oversized.write_text(json.dumps({"value": "x" * 200}), encoding="utf-8")
            with self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.read_json_bounded(oversized, "oversized", limit=64)
            array = root / "array.json"
            array.write_text("[1, 2]", encoding="utf-8")
            with self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.read_json_bounded(array, "array")
            trace = root / "trace.json"
            trace.write_text(json.dumps(make_trace()), encoding="utf-8")
            self.assertEqual(CONTENTION.load_trace(trace, "trace")["lease_id"], "tc_00000001")

    def test_status_shape_rejects_missing_and_partial_payloads(self):
        payload = {"running": [], "queued": [], "locks": []}
        self.assertEqual(CONTENTION.require_status_shape(payload), payload)
        for bad in [
            {"running": [], "queued": []},
            {"running": {}, "queued": [], "locks": []},
            make_snapshot(running=[{"lease_id": "tc_1"}]),
            make_snapshot(queued=[{"session_id": "s", "reason": "x"}]),
            make_snapshot(locks=[{"lock": LOCK, "lease_id": "tc_1"}]),
        ]:
            with self.subTest(bad=bad), self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.require_status_shape(bad)
        with self.assertRaises(CONTENTION.CheckFailure):
            CONTENTION.parse_status_payload('{"running": [', "status")
        with self.assertRaises(CONTENTION.CheckFailure):
            CONTENTION.parse_status_payload(
                json.dumps(make_snapshot()) + " " * (CONTENTION.MAX_JSON_BYTES + 1),
                "status",
            )

    def test_contention_snapshot_requires_three_sessions_one_running_two_queued(self):
        observed = CONTENTION.assert_contention_snapshot(
            contention_snapshot(), LOCK, "holder", {"queued-a", "queued-b"}
        )
        self.assertEqual(observed["running_lease"], "tc_1")
        self.assertEqual(sorted(observed["queued_sessions"]), ["queued-a", "queued-b"])
        self.assertEqual(len(set(observed["distinct_sessions"])), 3)
        bad_cases = {
            "two_running": make_snapshot(
                running=[running_job(), running_job("tc_2", "other")],
                queued=[queued_job("q")],
                locks=[lock_entry()],
            ),
            "one_queued": make_snapshot(
                running=[running_job()], queued=[queued_job("q")], locks=[lock_entry()]
            ),
            "duplicate_sessions": make_snapshot(
                running=[running_job()],
                queued=[queued_job("same", 1), queued_job("same", 2)],
                locks=[lock_entry()],
            ),
            "wrong_holder": make_snapshot(
                running=[running_job(session="other")],
                queued=[queued_job("q1"), queued_job("q2")],
                locks=[lock_entry(session="other")],
            ),
            "wrong_lock": make_snapshot(
                running=[running_job()],
                queued=[queued_job("q1"), queued_job("q2")],
                locks=[lock_entry(lock="host:other")],
            ),
            "reason_not_lock": make_snapshot(
                running=[running_job()],
                queued=[queued_job("q1", reason="queued"), queued_job("q2")],
                locks=[lock_entry()],
            ),
        }
        for label, snapshot in bad_cases.items():
            with self.subTest(label=label), \
                    self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.assert_contention_snapshot(
                    snapshot, LOCK, "holder", {"q1", "q2"}
                )
        CONTENTION.assert_after_cancel_snapshot(
            after_cancel_snapshot(), LOCK, "holder", "remaining"
        )
        with self.assertRaises(CONTENTION.CheckFailure):
            CONTENTION.assert_after_cancel_snapshot(
                make_snapshot(
                    running=[running_job()],
                    queued=[queued_job("remaining"), queued_job("stale", 2)],
                    locks=[lock_entry()],
                ),
                LOCK,
                "holder",
                "remaining",
            )

    def test_short_request_summary_requires_ten_distinct_bounded_leases(self):
        rows = short_rows()
        summary = CONTENTION.summarize_short_requests(rows, 5000)
        self.assertEqual(summary["count"], 10)
        self.assertEqual(summary["distinct_leases"], 10)
        self.assertEqual(summary["max_wait_ms"], 89.0)
        self.assertEqual(summary["max_grant_ms"], 19)
        duplicate = short_rows()
        duplicate[9]["lease_id"] = duplicate[0]["lease_id"]
        for label, bad in [
            ("short_count", short_rows(9)),
            ("duplicate", duplicate),
            ("failed", [{**row, "exit_code": 1} if i == 0 else row
                        for i, row in enumerate(short_rows())]),
            ("over_bound", [{**row, "duration_ms": 6000.0} if i == 0 else row
                            for i, row in enumerate(short_rows())]),
            ("grant_over_bound", [{**row, "grant_ms": 6000} if i == 0 else row
                                  for i, row in enumerate(short_rows())]),
            ("missing_lease", [{**row, "lease_id": None} if i == 0 else row
                               for i, row in enumerate(short_rows())]),
        ]:
            with self.subTest(label=label), \
                    self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.summarize_short_requests(bad, 5000)

    def test_nested_and_cancellation_validators(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            absent = root / "inner.json"
            present = root / "present.json"
            present.write_text("{}", encoding="utf-8")
            marker = {"lease": "tc_outer", "argv": ["pytest", "-q"], "workers": "1"}
            outer = make_trace(lease_id="tc_outer")
            summary = CONTENTION.validate_nested_evidence(marker, outer, absent)
            self.assertEqual(summary["lease"], "tc_outer")
            for bad_marker, path in [
                ({**marker, "lease": None}, absent),
                ({**marker, "lease": "tc_other"}, absent),
                ({**marker, "argv": None}, absent),
                (marker, present),
            ]:
                with self.assertRaises(CONTENTION.CheckFailure):
                    CONTENTION.validate_nested_evidence(bad_marker, outer, path)
            trace = root / "trace.json"
            ran = root / "ran"
            CONTENTION.validate_cancelled_client(-signal.SIGTERM, trace, ran)
            for code, trace_path, marker_path in [
                (0, trace, ran),
                (None, trace, ran),
                (-signal.SIGTERM, present, ran),
            ]:
                with self.assertRaises(CONTENTION.CheckFailure):
                    CONTENTION.validate_cancelled_client(code, trace_path, marker_path)
            ran.write_text("ran", encoding="utf-8")
            with self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.validate_cancelled_client(-signal.SIGTERM, trace, ran)

    def test_residual_status_must_be_empty(self):
        empty = make_snapshot()
        self.assertEqual(CONTENTION.check_residual_status(empty), empty)
        for bad in [
            make_snapshot(running=[running_job()]),
            make_snapshot(queued=[queued_job("q")]),
            make_snapshot(locks=[lock_entry()]),
        ]:
            with self.subTest(bad=bad), self.assertRaises(CONTENTION.CheckFailure):
                CONTENTION.check_residual_status(bad)


class CleanupAndTimeoutTest(unittest.TestCase):
    def test_terminate_process_escalates_and_handles_exited_process(self):
        exited = FakeProcess(returncode=0)
        self.assertEqual(CONTENTION.terminate_process(exited), 0)
        self.assertEqual(exited.terminate_calls, 0)
        graceful = FakeProcess()
        self.assertEqual(CONTENTION.terminate_process(graceful), -signal.SIGTERM)
        self.assertEqual(graceful.terminate_calls, 1)
        self.assertEqual(graceful.kill_calls, 0)
        stubborn = FakeProcess(exit_on_terminate=False)
        self.assertEqual(CONTENTION.terminate_process(stubborn), -signal.SIGKILL)
        self.assertEqual(stubborn.terminate_calls, 1)
        self.assertEqual(stubborn.kill_calls, 1)

    def test_lost_client_requires_guard_before_launch(self):
        with mock.patch.object(CONTENTION, "shared_slice_name", return_value=None), \
                mock.patch.object(CONTENTION, "launch_client") as launch:
            with self.assertRaisesRegex(CONTENTION.CheckFailure, "shared guard"):
                CONTENTION.scenario_lost_client(None, {})
            launch.assert_not_called()

    def test_cleanup_terminates_clients_stops_daemon_and_slice(self):
        client = FakeProcess()
        done = FakeProcess(returncode=0)
        daemon = FakeProcess(terminate_code=0)
        logs = [FakeLog(), FakeLog(), FakeLog()]
        records = [
            {"label": "a", "process": client, "log": logs[0], "client_exit": None},
            {"label": "b", "process": done, "log": logs[1], "client_exit": 0},
        ]
        daemon_data = {"process": daemon, "log": logs[2], "log_path": Path("daemon.log")}
        with mock.patch.object(CONTENTION.bench_limits, "stop_drained_slice") as stop:
            report = CONTENTION.cleanup_resources(records, daemon_data, "tinycorgi_test.slice")
        stop.assert_called_once_with("tinycorgi_test.slice")
        self.assertTrue(report["slice_stopped"])
        self.assertEqual(report["daemon_exit"], 0)
        self.assertEqual(report["errors"], [])
        self.assertEqual(client.terminate_calls, 1)
        self.assertEqual(done.terminate_calls, 0)
        self.assertEqual(daemon.terminate_calls, 1)
        self.assertTrue(all(log.closed == 1 for log in logs))
        self.assertEqual(
            [(row["label"], row["terminated"]) for row in report["clients"]],
            [("a", True), ("b", False)],
        )

    def test_cleanup_records_errors_without_skipping_remaining_work(self):
        client = FakeProcess()
        daemon = FakeProcess(terminate_code=9)
        logs = [FakeLog(), FakeLog()]
        records = [{"label": "a", "process": client, "log": logs[0], "client_exit": None}]
        daemon_data = {"process": daemon, "log": logs[1], "log_path": Path("daemon.log")}
        with mock.patch.object(
            CONTENTION.bench_limits,
            "stop_drained_slice",
            side_effect=CONTENTION.bench_limits.ResourceLimit("still populated"),
        ) as stop:
            report = CONTENTION.cleanup_resources(records, daemon_data, "tinycorgi_test.slice")
        stop.assert_called_once_with("tinycorgi_test.slice")
        self.assertFalse(report["slice_stopped"])
        self.assertEqual(report["daemon_exit"], 9)
        self.assertEqual(client.terminate_calls, 1)
        self.assertTrue(any("daemon shutdown exit 9" in item for item in report["errors"]))
        self.assertTrue(any("still populated" in item for item in report["errors"]))
        self.assertTrue(all(log.closed == 1 for log in logs))

    def test_timeout_writes_partial_evidence_and_cleans_slice(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / "binary"
            binary.write_text("fixture\n", encoding="utf-8")
            out = root / "out"
            daemon_process = FakeProcess(terminate_code=0)
            daemon_log = FakeLog()
            env = {
                "TINYCORGI_SLICE": "tinycorgi_pb_fixture.slice",
                "TINYCORGI_SOCKET": str(root / "ipc"),
            }
            with mock.patch.object(CONTENTION.bench_limits, "guard_harness"), \
                    mock.patch.object(CONTENTION.bench_limits, "guarded", return_value=False), \
                    mock.patch.object(CONTENTION, "shared_slice_name", return_value=None), \
                    mock.patch.object(CONTENTION, "prepare_env", return_value=env), \
                    mock.patch.object(CONTENTION.bench_limits, "guard_slice") as guard, \
                    mock.patch.object(CONTENTION.bench_limits, "stop_drained_slice") as stop, \
                    mock.patch.object(
                        CONTENTION,
                        "start_daemon",
                        return_value={
                            "process": daemon_process,
                            "log": daemon_log,
                            "log_path": out / "daemon.log",
                            "started_at": 0.0,
                        },
                    ), \
                    mock.patch.object(
                        CONTENTION,
                        "scenario_same_lock",
                        side_effect=CONTENTION.SmokeTimeout("fixture deadline"),
                    ):
                code = CONTENTION.main(["--binary", str(binary), "--out", str(out)])
            self.assertEqual(code, 3)
            guard.assert_called_once_with("tinycorgi_pb_fixture.slice")
            stop.assert_called_once_with("tinycorgi_pb_fixture.slice")
            evidence = read_json(out / "evidence.json")
            self.assertEqual(evidence["status"], "INCOMPLETE")
            self.assertTrue(evidence["timed_out"])
            self.assertIn("fixture deadline", evidence["error"])
            self.assertEqual(evidence["error_stage"], "same_lock_and_queued_cancel")
            self.assertEqual(evidence["slice"], "tinycorgi_pb_fixture.slice")
            self.assertFalse(evidence["shared_slice"])
            self.assertTrue(evidence["cleanup"]["slice_stopped"])
            self.assertEqual(evidence["cleanup"]["daemon_exit"], 0)
            self.assertEqual(daemon_process.terminate_calls, 1)
            self.assertEqual(daemon_log.closed, 1)
            self.assertIn("same_lock_and_queued_cancel", evidence["scenarios"])
            self.assertEqual(evidence["checks"], [])
            self.assertFalse((out / ".evidence.json.tmp").exists())

    def test_check_failure_writes_fail_evidence_with_exit_one(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / "binary"
            binary.write_text("fixture\n", encoding="utf-8")
            out = root / "out"
            with mock.patch.object(CONTENTION.bench_limits, "guard_harness"), \
                    mock.patch.object(
                        CONTENTION,
                        "execute_smoke",
                        side_effect=CONTENTION.CheckFailure("assertion failed"),
                    ):
                code = CONTENTION.main(["--binary", str(binary), "--out", str(out)])
            self.assertEqual(code, 1)
            evidence = read_json(out / "evidence.json")
            self.assertEqual(evidence["status"], "FAIL")
            self.assertFalse(evidence["timed_out"])
            self.assertIn("assertion failed", evidence["error"])


if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""Fixture and mock regression tests for bench_limits guarded supervision."""

import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import bench_limits as limits


def healthy_patches(**overrides):
    values = {
        "_read_available_kib": lambda: 4 * 1024 * 1024,
        "_memory_pressure_avg10": lambda: 0.0,
        "_io_pressure_avg10": lambda: 0.0,
        "_read_vmstat_counters": lambda: {"pswpout": 0, "oom_kill": 0},
        "_disk_free_bytes": lambda: 8 * 1024**3,
    }
    values.update(overrides)
    return mock.patch.multiple(limits, **values)


class FakeChild:
    def __init__(self, returncode: int | None = 0, on_poll=None):
        self.returncode = returncode
        self.pid = 424242
        self.on_poll = on_poll
        self.terminate_calls = 0
        self.kill_calls = 0

    def poll(self):
        if self.on_poll is not None:
            self.on_poll(self)
        return self.returncode

    def wait(self, timeout=None):
        return self.returncode

    def terminate(self):
        self.terminate_calls += 1
        self.returncode = -signal.SIGTERM

    def kill(self):
        self.kill_calls += 1
        self.returncode = -signal.SIGKILL


class StubbornChild(FakeChild):
    def __init__(self):
        super().__init__(returncode=None)
        self.wait_timeouts = []

    def wait(self, timeout: float | None = None):
        if self.returncode is None:
            self.wait_timeouts.append(timeout)
            raise subprocess.TimeoutExpired("stubborn", timeout or 0.0)
        return self.returncode


class LimitsTest(unittest.TestCase):
    def test_verify_limits_enforces_aggregate_budget(self):
        good = ("2147483648", "0", "200000 100000")
        with mock.patch.object(Path, "read_text", side_effect=good):
            limits.verify_limits("/fixture")
        for data in [("max", "0", "200000 100000"),
                     ("2147483649", "0", "200000 100000"),
                     ("2147483648", "1", "200000 100000"),
                     ("2147483648", "0", "200001 100000")]:
            with self.subTest(data=data), \
                    mock.patch.object(Path, "read_text", side_effect=data), \
                    self.assertRaises(limits.ResourceLimit):
                limits.verify_limits("/fixture")

    def test_check_host_stop_conditions(self):
        cases = {
            "memory": ({"_read_available_kib": lambda: 2047 * 1024}, {}),
            "memory_psi": ({"_memory_pressure_avg10": lambda: 5.0}, {}),
            "io_psi": ({"_io_pressure_avg10": lambda: 10.0}, {}),
            "disk": ({"_disk_free_bytes": lambda: limits.MIN_FREE_DISK_BYTES - 1}, {}),
            "swap": ({"_read_vmstat_counters": lambda: {"pswpout": 100000, "oom_kill": 0}},
                     {"time": time.monotonic(), "pswpout": 0, "oom_kill": 0}),
            "oom": ({"_read_vmstat_counters": lambda: {"pswpout": 0, "oom_kill": 1}},
                    {"time": time.monotonic(), "pswpout": 0, "oom_kill": 0}),
        }
        for label, (overrides, last) in cases.items():
            with self.subTest(label), healthy_patches(**overrides), \
                    mock.patch.dict(limits._last, last, clear=True), \
                    self.assertRaises(limits.ResourceLimit):
                limits.check_host()

    def test_check_host_healthy_passes(self):
        with healthy_patches(), mock.patch.dict(limits._last, clear=True):
            limits.check_host()
            limits.check_host()

    def test_start_memory_requires_3_gib_and_stop_requires_2_gib(self):
        with healthy_patches(_read_available_kib=lambda: 3071 * 1024), \
                mock.patch.object(limits, "_check_wsl_windows_host"), \
                mock.patch.dict(limits._last, clear=True), \
                self.assertRaises(limits.ResourceLimit):
            limits.check_start_host()
        with healthy_patches(_read_available_kib=lambda: 3072 * 1024), \
                mock.patch.object(limits, "_check_wsl_windows_host"), \
                mock.patch.dict(limits._last, clear=True):
            limits.check_start_host()
        with healthy_patches(_read_available_kib=lambda: 2047 * 1024), \
                mock.patch.dict(limits._last, clear=True), \
                self.assertRaises(limits.ResourceLimit):
            limits.check_host()
        with healthy_patches(_read_available_kib=lambda: 2048 * 1024), \
                mock.patch.dict(limits._last, clear=True):
            limits.check_host()
        self.assertEqual(limits.WATCHDOG_INTERVAL_SEC, 1.0)

    def test_slice_properties_are_aggregate_budget(self):
        with mock.patch.object(limits.subprocess, "run") as run, \
                mock.patch.object(limits, "_show_control_group",
                                  return_value="/user.slice/tinycorgi_guard_x.slice"), \
                mock.patch.object(limits, "verify_limits"):
            limits._start_owned_slice("tinycorgi_guard_x.slice")
        command = run.call_args.args[0]
        self.assertEqual(command[0], "busctl")
        self.assertIn("StartTransientUnit", command)
        for prop, value in [("MemoryMax", "2147483648"), ("MemorySwapMax", "0"),
                            ("CPUQuotaPerSecUSec", "2000000")]:
            index = command.index(prop)
            self.assertEqual(command[index + 2], value)

    def test_slice_start_failure_before_creation_does_not_stop_anything(self):
        error = subprocess.CalledProcessError(1, ["busctl"])
        with mock.patch.object(limits.subprocess, "run", side_effect=error), \
                mock.patch.object(limits, "_stop_owned_slice") as stop, \
                self.assertRaises(subprocess.CalledProcessError):
            limits._start_owned_slice("tinycorgi_guard_x.slice")
        stop.assert_not_called()

    def test_slice_verify_failure_stops_only_owned_slice(self):
        with mock.patch.object(limits.subprocess, "run"), \
                mock.patch.object(limits, "_show_control_group",
                                  return_value="/user.slice/tinycorgi_guard_x.slice"), \
                mock.patch.object(limits, "verify_limits",
                                  side_effect=limits.ResourceLimit("unsafe")), \
                mock.patch.object(limits, "_stop_owned_slice", return_value=[]) as stop, \
                self.assertRaises(limits.ResourceLimit):
            limits._start_owned_slice("tinycorgi_guard_x.slice")
        stop.assert_called_once_with("tinycorgi_guard_x.slice")


class WindowsHostPreflightTest(unittest.TestCase):
    @staticmethod
    def completed(stdout, returncode=0):
        return subprocess.CompletedProcess(
            list(limits.WINDOWS_HOST_MEMORY_COMMAND), returncode, stdout, "")

    def test_non_wsl_and_watchdog_skip_windows_query(self):
        with mock.patch.object(limits, "_is_wsl", return_value=False), \
                mock.patch.object(limits.subprocess, "run",
                                  side_effect=AssertionError("windows query")) as run, \
                mock.patch("sys.stderr", new_callable=io.StringIO) as stderr, \
                healthy_patches(), mock.patch.dict(limits._last, clear=True):
            limits._check_wsl_windows_host()
            limits.check_start_host()
        run.assert_not_called()
        self.assertEqual(stderr.getvalue(), "")
        with healthy_patches(), mock.patch.dict(limits._last, clear=True), \
                mock.patch.object(limits, "_check_wsl_windows_host",
                                  side_effect=AssertionError("windows query in watchdog")):
            limits.check_host()
            limits.check_host()

    def test_check_host_never_queries_windows_on_wsl(self):
        with healthy_patches(), mock.patch.dict(limits._last, clear=True), \
                mock.patch.object(limits, "_is_wsl", return_value=True), \
                mock.patch.object(limits.subprocess, "run",
                                  side_effect=AssertionError("windows query")) as run:
            limits.check_host()
            limits.check_host()
        run.assert_not_called()

    def test_wsl_queries_fixed_absolute_no_shell_with_5s_timeout(self):
        result = self.completed(
            "FreePhysicalMemory=4194304 FreeVirtualMemory=8388608\r\n")
        with mock.patch.object(limits, "_is_wsl", return_value=True), \
                mock.patch.object(limits.subprocess, "run",
                                  return_value=result) as run, \
                mock.patch("sys.stderr", new_callable=io.StringIO) as stderr:
            limits._check_wsl_windows_host()
        command = list(run.call_args.args[0])
        kwargs = run.call_args.kwargs
        self.assertEqual(
            command[0],
            "/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe")
        self.assertEqual(command[1:3], ["-NoProfile", "-NonInteractive"])
        self.assertEqual(command[3], "-Command")
        script = command[4]
        self.assertIn("FreePhysicalMemory", script)
        self.assertIn("FreeVirtualMemory", script)
        self.assertNotIn("TotalVisibleMemorySize", script)
        self.assertEqual(kwargs["timeout"], 5)
        self.assertFalse(kwargs["shell"])
        self.assertTrue(kwargs["capture_output"])
        self.assertTrue(kwargs["text"])
        self.assertEqual(stderr.getvalue(), "")

    def test_wsl_refuses_under_2_gib_on_either_metric(self):
        below = {
            "physical": "FreePhysicalMemory=456704 FreeVirtualMemory=5242880\n",
            "virtual": "FreePhysicalMemory=5242880 FreeVirtualMemory=2097151\n",
        }
        for label, stdout in below.items():
            with self.subTest(label), \
                    mock.patch.object(limits, "_is_wsl", return_value=True), \
                    mock.patch.object(limits.subprocess, "run",
                                      return_value=self.completed(stdout)), \
                    self.assertRaises(limits.ResourceLimit) as caught:
                limits._check_wsl_windows_host()
            self.assertIn("Windows host", str(caught.exception))
        at_limit = (
            "FreePhysicalMemory=2097152 FreeVirtualMemory=2097152\n",
            "FreePhysicalMemory=2097152 FreeVirtualMemory=4194304\n",
            "FreePhysicalMemory=4194304 FreeVirtualMemory=2097152\n",
        )
        for stdout in at_limit:
            with self.subTest(stdout), \
                    mock.patch.object(limits, "_is_wsl", return_value=True), \
                    mock.patch.object(limits.subprocess, "run",
                                      return_value=self.completed(stdout)):
                limits._check_wsl_windows_host()

    def test_start_host_refuses_low_windows_memory_after_guest_passes(self):
        result = self.completed(
            "FreePhysicalMemory=456704 FreeVirtualMemory=5242880\n")
        with healthy_patches(), mock.patch.dict(limits._last, clear=True), \
                mock.patch.object(limits, "_is_wsl", return_value=True), \
                mock.patch.object(limits.subprocess, "run",
                                  return_value=result) as run, \
                self.assertRaises(limits.ResourceLimit):
            limits.check_start_host()
        self.assertEqual(run.call_count, 1)
        below_start = (
            "FreePhysicalMemory=3145727 FreeVirtualMemory=8388608\n",
            "FreePhysicalMemory=8388608 FreeVirtualMemory=3145727\n",
            "FreePhysicalMemory=2097152 FreeVirtualMemory=2097152\n",
        )
        for stdout in below_start:
            with self.subTest(stdout), healthy_patches(), \
                    mock.patch.dict(limits._last, clear=True), \
                    mock.patch.object(limits, "_is_wsl", return_value=True), \
                    mock.patch.object(limits.subprocess, "run",
                                      return_value=self.completed(stdout)) as run, \
                    self.assertRaises(limits.ResourceLimit):
                limits.check_start_host()
            self.assertEqual(run.call_count, 1)
        for stdout in (
                "FreePhysicalMemory=3145728 FreeVirtualMemory=8388608\n",
                "FreePhysicalMemory=8388608 FreeVirtualMemory=3145728\n"):
            with self.subTest(stdout), healthy_patches(), \
                    mock.patch.dict(limits._last, clear=True), \
                    mock.patch.object(limits, "_is_wsl", return_value=True), \
                    mock.patch.object(limits.subprocess, "run",
                                      return_value=self.completed(stdout)):
                limits.check_start_host()
        with healthy_patches(_read_available_kib=lambda: 2047 * 1024), \
                mock.patch.dict(limits._last, clear=True), \
                mock.patch.object(limits, "_is_wsl", return_value=True), \
                mock.patch.object(limits.subprocess, "run",
                                  side_effect=AssertionError("windows query ran")), \
                self.assertRaises(limits.ResourceLimit):
            limits.check_start_host()

    def test_wsl_query_failures_fail_closed(self):
        cases = {
            "timeout": {"side_effect": subprocess.TimeoutExpired("powershell", 5)},
            "no_interop": {"side_effect": OSError(8, "Exec format error")},
            "missing_binary": {"side_effect": FileNotFoundError("powershell.exe")},
            "nonzero": {"return_value": self.completed("", returncode=1)},
            "empty": {"return_value": self.completed("\n")},
            "malformed": {"return_value": self.completed(
                "FreePhysicalMemory=oops FreeVirtualMemory=oops\n")},
            "negative": {"return_value": self.completed(
                "FreePhysicalMemory=-1 FreeVirtualMemory=4194304\n")},
            "only_physical": {"return_value": self.completed(
                "FreePhysicalMemory=8388608\n")},
            "only_virtual": {"return_value": self.completed(
                "FreeVirtualMemory=8388608\n")},
        }
        for label, outcome in cases.items():
            with self.subTest(label):
                with mock.patch.object(limits, "_is_wsl", return_value=True), \
                        mock.patch.object(limits.subprocess, "run", **outcome), \
                        mock.patch("sys.stderr", new_callable=io.StringIO) as stderr, \
                        self.assertRaises(limits.ResourceLimit) as caught:
                    limits._check_wsl_windows_host()
                self.assertIn("Windows host", str(caught.exception))
                self.assertEqual(stderr.getvalue(), "")

    def test_wsl_partial_metrics_fail_closed(self):
        cases = {
            "only_physical": ("FreePhysicalMemory=8388608\n", "FreeVirtualMemory"),
            "only_virtual": ("FreeVirtualMemory=8388608\n", "FreePhysicalMemory"),
            "malformed_virtual": (
                "FreePhysicalMemory=8388608 FreeVirtualMemory=oops\n",
                "FreeVirtualMemory"),
            "malformed_physical": (
                "FreePhysicalMemory=oops FreeVirtualMemory=8388608\n",
                "FreePhysicalMemory"),
        }
        for label, (stdout, missing) in cases.items():
            with self.subTest(label):
                with mock.patch.object(limits, "_is_wsl", return_value=True), \
                        mock.patch.object(limits.subprocess, "run",
                                          return_value=self.completed(stdout)), \
                        mock.patch("sys.stderr", new_callable=io.StringIO) as stderr, \
                        self.assertRaises(limits.ResourceLimit) as caught:
                    limits._check_wsl_windows_host()
                self.assertIn("Windows host", str(caught.exception))
                self.assertIn(missing, str(caught.exception))
                self.assertEqual(stderr.getvalue(), "")
        for label, stdout in {
            "only_physical_low": "FreePhysicalMemory=456704\n",
            "only_virtual_low": "FreeVirtualMemory=456704\n",
        }.items():
            with self.subTest(label), \
                    mock.patch.object(limits, "_is_wsl", return_value=True), \
                    mock.patch.object(limits.subprocess, "run",
                                      return_value=self.completed(stdout)), \
                    self.assertRaises(limits.ResourceLimit):
                limits._check_wsl_windows_host()


class WindowsHostMonitorTest(unittest.TestCase):
    def test_poll_interval_is_five_seconds(self):
        self.assertEqual(limits.WINDOWS_HOST_POLL_INTERVAL_SEC, 5.0)

    def test_error_during_final_poll_invalidates_successful_child(self):
        child = mock.Mock()
        child.poll.return_value = 0
        with mock.patch.object(limits, "_is_wsl", return_value=True), \
                mock.patch.object(limits, "_WindowsHostMonitor") as factory:
            monitor = factory.return_value
            monitor.error.side_effect = lambda: "low commit" if monitor.close.called else None
            failure, code = limits._supervise_child(child, "test.slice", [], None, 3)
        self.assertEqual(code, 3)
        self.assertEqual(failure["reason"], "low commit")

    def test_monitor_polls_without_overlap_and_stops(self):
        monitor = limits._WindowsHostMonitor()
        calls = []
        active = 0
        max_active = 0
        started_first = threading.Event()
        release_first = threading.Event()
        started_second = threading.Event()
        lock = threading.Lock()

        def check():
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
                calls.append(time.monotonic())
                index = len(calls)
            try:
                if index == 1:
                    started_first.set()
                    release_first.wait(timeout=2)
                elif index == 2:
                    started_second.set()
            finally:
                with lock:
                    active -= 1

        with mock.patch.object(limits, "WINDOWS_HOST_POLL_INTERVAL_SEC", 0.01), \
                mock.patch.object(limits, "_check_wsl_windows_host",
                                  side_effect=check):
            monitor.start()
            self.assertTrue(started_first.wait(1))
            time.sleep(0.05)
            self.assertEqual(len(calls), 1)
            self.assertEqual(max_active, 1)
            release_first.set()
            self.assertTrue(started_second.wait(1))
            monitor.close()
        self.assertFalse(monitor.alive())
        self.assertEqual(max_active, 1)
        self.assertGreaterEqual(len(calls), 2)
        count = len(calls)
        time.sleep(0.05)
        self.assertEqual(len(calls), count)
        self.assertIsNone(monitor.error())

    def test_monitor_records_error_once_and_stops_polling(self):
        monitor = limits._WindowsHostMonitor()
        calls = []
        reason = "Windows host FreeVirtualMemory below 2048 MiB: 2097151 KiB"

        def check():
            calls.append(time.monotonic())
            raise limits.ResourceLimit(reason)

        with mock.patch.object(limits, "WINDOWS_HOST_POLL_INTERVAL_SEC", 0.01), \
                mock.patch.object(limits, "_check_wsl_windows_host",
                                  side_effect=check):
            monitor.start()
            deadline = time.monotonic() + 2.0
            while monitor.error() is None and time.monotonic() < deadline:
                time.sleep(0.005)
            self.assertEqual(monitor.error(), reason)
            monitor.close()
        self.assertEqual(len(calls), 1)
        self.assertFalse(monitor.alive())

    def test_monitor_close_waits_for_in_flight_query(self):
        monitor = limits._WindowsHostMonitor()
        started = threading.Event()
        release = threading.Event()
        closed = threading.Event()

        def check():
            started.set()
            release.wait(timeout=2)

        def close():
            monitor.close()
            closed.set()

        with mock.patch.object(limits, "WINDOWS_HOST_POLL_INTERVAL_SEC", 0.01), \
                mock.patch.object(limits, "_check_wsl_windows_host",
                                  side_effect=check):
            monitor.start()
            self.assertTrue(started.wait(1))
            closer = threading.Thread(target=close)
            closer.start()
            self.assertFalse(closed.wait(0.05))
            release.set()
            self.assertTrue(closed.wait(1))
            closer.join(timeout=1)
        self.assertFalse(monitor.alive())


class SharedModeTest(unittest.TestCase):
    SHARED = "tinycorgi_guard_shared.slice"

    def test_shared_slice_reads_valid_parent_environment(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(limits.shared_slice())
        with mock.patch.dict(os.environ, {limits.GUARD_SLICE_ENV: self.SHARED}):
            self.assertEqual(limits.shared_slice(), self.SHARED)
        for invalid in ("", "other.slice", "tinycorgi_x", "tinycorgi_x.slice/evil"):
            with self.subTest(invalid), \
                    mock.patch.dict(os.environ, {limits.GUARD_SLICE_ENV: invalid}):
                self.assertIsNone(limits.shared_slice())

    def test_non_guarded_calls_are_noops(self):
        with mock.patch.object(limits, "guarded", return_value=False), \
                mock.patch.object(limits, "_run_supervisor",
                                  side_effect=AssertionError("supervisor started")):
            self.assertIsNone(limits.guard_harness())
        with mock.patch.object(limits, "guarded", return_value=False), \
                mock.patch.object(limits, "_start_owned_slice") as start:
            self.assertIsNone(limits.guard_slice("tinycorgi_private.slice"))
            start.assert_not_called()
        with mock.patch.object(limits, "guarded", return_value=False), \
                mock.patch.object(limits, "shared_slice", return_value=None), \
                mock.patch.object(limits.subprocess, "check_output", return_value=""):
            self.assertIsNone(limits.stop_drained_slice("tinycorgi_private.slice"))

    def test_shared_guard_slice_validates_and_never_starts_slice(self):
        group = "/user.slice/" + self.SHARED
        with mock.patch.dict(os.environ, {limits.GUARD_SLICE_ENV: self.SHARED}), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "_current_cgroup_path",
                                  return_value=f"/user.slice/{self.SHARED}/run-1.scope"), \
                mock.patch.object(limits, "verify_limits") as verify, \
                mock.patch.object(limits.subprocess, "run",
                                  side_effect=AssertionError("systemd action")), \
                mock.patch.object(limits.subprocess, "check_output",
                                  side_effect=AssertionError("systemd query")):
            self.assertIsNone(limits.guard_slice(self.SHARED))
        verify.assert_called_once_with(group)

    def test_shared_guard_slice_rejects_foreign_or_unanchored_slice(self):
        with mock.patch.dict(os.environ, {limits.GUARD_SLICE_ENV: self.SHARED}), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "_current_cgroup_path",
                                  return_value=f"/user.slice/{self.SHARED}/run-1.scope"), \
                mock.patch.object(limits, "verify_limits"), \
                self.assertRaises(limits.ResourceLimit):
            limits.guard_slice("tinycorgi_other.slice")
        with mock.patch.dict(os.environ, {limits.GUARD_SLICE_ENV: self.SHARED}), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "_current_cgroup_path",
                                  return_value="/user.slice/other.slice/run-1.scope"), \
                self.assertRaises(limits.ResourceLimit):
            limits.guard_slice(self.SHARED)

    def test_shared_stop_drained_defers_to_supervisor(self):
        with mock.patch.dict(os.environ, {limits.GUARD_SLICE_ENV: self.SHARED}), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits.subprocess, "check_output",
                                  side_effect=AssertionError("systemd query")), \
                mock.patch.object(limits.subprocess, "run",
                                  side_effect=AssertionError("systemd stop")):
            self.assertIsNone(limits.stop_drained_slice(self.SHARED))
            with self.assertRaises(limits.ResourceLimit):
                limits.stop_drained_slice("tinycorgi_other.slice")

    def test_legacy_guard_slice_still_creates_private_slice(self):
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "_start_owned_slice",
                                  return_value="/user.slice/tinycorgi_private.slice") as start:
            self.assertIsNone(limits.guard_slice("tinycorgi_private.slice"))
        start.assert_called_once_with("tinycorgi_private.slice")

    def test_legacy_stop_drained_still_checks_and_stops(self):
        name = "tinycorgi_private.slice"
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "_show_control_group",
                                  return_value="/user.slice/" + name), \
                mock.patch.object(Path, "read_text", return_value="populated 1\n"), \
                mock.patch.object(limits.subprocess, "run") as run, \
                self.assertRaises(limits.ResourceLimit):
            limits.stop_drained_slice(name)
        run.assert_called_once_with(["systemctl", "--user", "stop", name],
                                    check=True, timeout=10)

    def test_guard_harness_child_validates_parent_and_returns(self):
        group = "/user.slice/" + self.SHARED
        env = {limits.GUARD_CHILD_ENV: "1", limits.GUARD_SLICE_ENV: self.SHARED}
        with mock.patch.dict(os.environ, env), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "_current_cgroup_path",
                                  return_value=f"/user.slice/{self.SHARED}/run-1.scope"), \
                mock.patch.object(limits, "verify_limits") as verify:
            self.assertIsNone(limits.guard_harness())
        verify.assert_called_once_with(group)
        with mock.patch.dict(os.environ, env), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "_current_cgroup_path",
                                  return_value="/user.slice/other.slice/run-1.scope"), \
                self.assertRaises(SystemExit) as caught:
            limits.guard_harness()
        self.assertEqual(caught.exception.code, 3)
        with mock.patch.dict(os.environ, {limits.GUARD_CHILD_ENV: "1"},
                             clear=True), \
                mock.patch.object(limits, "guarded", return_value=True), \
                self.assertRaises(SystemExit) as caught:
            limits.guard_harness()
        self.assertEqual(caught.exception.code, 3)


class SupervisorTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.out = self.root / "out"
        self.env = {"PATH": os.environ.get("PATH", ""), "XDG_RUNTIME_DIR": str(self.root)}

    def run_supervisor(self, child, **patches):
        started = patches.pop("_start_owned_slice", None)
        if started is None:
            started = mock.patch.object(limits, "_start_owned_slice",
                                        return_value="/user.slice/tinycorgi_guard_x.slice")
        values = {
            "guarded": mock.patch.object(limits, "guarded", return_value=True),
            "start_host": patches.pop("start_host", mock.patch.object(
                limits, "check_start_host")),
            "start": started,
            "launch": patches.pop("launch", mock.patch.object(
                limits, "_launch_harness", return_value=child)),
            "stop": patches.pop("stop", mock.patch.object(
                limits, "_stop_owned_slice", return_value=[])),
            "check": patches.pop("check", mock.patch.object(limits, "check_host")),
            "argv": mock.patch.object(
                sys, "argv", ["fixture.py", "--out", str(self.out)]),
        }
        values.update(patches)
        with mock.patch.dict(os.environ, self.env, clear=True):
            for patcher in values.values():
                patcher.start()
            try:
                with self.assertRaises(SystemExit) as caught:
                    limits.guard_harness()
            finally:
                for patcher in values.values():
                    patcher.stop()
            return caught.exception.code

    def failure_record(self):
        data = (self.out / limits.FAILURE_RECORD).read_bytes()
        self.assertLessEqual(len(data), limits.MAX_FAILURE_BYTES)
        try:
            return json.loads(data)
        except ValueError as error:
            self.fail(f"invalid failure record: {error}")
            raise

    def run_windows_supervision(self, **run_outcome):
        fake = FakeChild(returncode=None)
        stop = mock.Mock(return_value=[])
        start = mock.Mock(return_value="/user.slice/tinycorgi_guard_w.slice")

        def killpg(pid, sig):
            self.assertEqual(pid, fake.pid)
            if sig == signal.SIGTERM:
                fake.returncode = -signal.SIGTERM

        with mock.patch.object(limits.os, "killpg", side_effect=killpg), \
                mock.patch.object(limits, "WINDOWS_HOST_POLL_INTERVAL_SEC", 0.01), \
                mock.patch.object(limits, "WATCHDOG_INTERVAL_SEC", 0.01):
            code = self.run_supervisor(
                fake,
                _start_owned_slice=mock.patch.object(
                    limits, "_start_owned_slice", new=start),
                stop=mock.patch.object(limits, "_stop_owned_slice", new=stop),
                is_wsl=mock.patch.object(limits, "_is_wsl", return_value=True),
                windows_run=mock.patch.object(
                    limits.subprocess, "run", **run_outcome))
        return code, fake, stop

    def test_windows_supervision_failures_stop_child_and_clean_slice(self):
        def completed(stdout, code=0):
            return subprocess.CompletedProcess(
                list(limits.WINDOWS_HOST_MEMORY_COMMAND), code, stdout, "")

        cases = {
            "low_physical": (
                {"return_value": completed(
                    "FreePhysicalMemory=2097151 FreeVirtualMemory=8388608\n")},
                ("Windows host", "FreePhysicalMemory")),
            "low_commit": (
                {"return_value": completed(
                    "FreePhysicalMemory=8388608 FreeVirtualMemory=2097151\n")},
                ("Windows host", "FreeVirtualMemory")),
            "missing_metric": (
                {"return_value": completed("FreePhysicalMemory=8388608\n")},
                ("Windows host", "FreeVirtualMemory")),
            "timeout": (
                {"side_effect": subprocess.TimeoutExpired(
                    list(limits.WINDOWS_HOST_MEMORY_COMMAND),
                    limits.WINDOWS_HOST_QUERY_TIMEOUT_SEC)},
                ("Windows host", "timed out")),
            "query_failed": (
                {"return_value": completed("", code=1)},
                ("Windows host", "exited with code 1")),
        }
        for label, (outcome, fragments) in cases.items():
            with self.subTest(label):
                code, fake, stop = self.run_windows_supervision(**outcome)
                self.assertEqual(code, 3)
                self.assertEqual(fake.returncode, -signal.SIGTERM)
                record = self.failure_record()
                self.assertEqual(record["stage"], "watchdog")
                for fragment in fragments:
                    self.assertIn(fragment, record["reason"])
                stop.assert_called_once_with(record["slice"])
                self.assertNotIn("cleanup_errors", record)
                self.assertFalse(any(
                    thread.name == "windows-host-monitor" and thread.is_alive()
                    for thread in threading.enumerate()))

    def test_signal_interruption_cleans_windows_monitor_and_slice(self):
        fake = FakeChild(returncode=None)
        stop = mock.Mock(return_value=[])
        created = []
        checks = []
        check_started = threading.Event()
        sent = {"done": False}
        fallback = time.monotonic() + 2.0
        original = limits._WindowsHostMonitor

        def monitor_factory():
            monitor = original()
            created.append(monitor)
            return monitor

        def check_windows():
            checks.append(time.monotonic())
            check_started.set()

        def on_poll(_child):
            if (check_started.is_set() or time.monotonic() >= fallback) and not sent["done"]:
                sent["done"] = True
                os.kill(os.getpid(), signal.SIGTERM)

        def killpg(pid, sig):
            self.assertEqual(pid, fake.pid)
            if sig == signal.SIGTERM:
                fake.returncode = -signal.SIGTERM

        fake.on_poll = on_poll
        with mock.patch.object(limits.os, "killpg", side_effect=killpg), \
                mock.patch.object(limits, "WINDOWS_HOST_POLL_INTERVAL_SEC", 0.01), \
                mock.patch.object(limits, "WATCHDOG_INTERVAL_SEC", 0.01):
            code = self.run_supervisor(
                fake,
                _start_owned_slice=mock.patch.object(
                    limits, "_start_owned_slice",
                    new=mock.Mock(return_value="/user.slice/tinycorgi_guard_w.slice")),
                stop=mock.patch.object(limits, "_stop_owned_slice", new=stop),
                is_wsl=mock.patch.object(limits, "_is_wsl", return_value=True),
                monitor_factory=mock.patch.object(
                    limits, "_WindowsHostMonitor", side_effect=monitor_factory),
                windows_check=mock.patch.object(
                    limits, "_check_wsl_windows_host", side_effect=check_windows))
        self.assertEqual(code, 128 + signal.SIGTERM)
        self.assertEqual(fake.returncode, -signal.SIGTERM)
        record = self.failure_record()
        self.assertEqual(record["stage"], "signal")
        stop.assert_called_once_with(record["slice"])
        self.assertEqual(len(created), 1)
        self.assertFalse(created[0].alive())
        self.assertTrue(checks)
    def test_non_wsl_supervision_never_starts_windows_monitor(self):
        fake = FakeChild(returncode=None)
        deadline = time.monotonic() + 0.05

        def on_poll(child):
            if time.monotonic() >= deadline:
                child.returncode = 0

        fake.on_poll = on_poll
        with mock.patch.object(limits, "WINDOWS_HOST_POLL_INTERVAL_SEC", 0.01), \
                mock.patch.object(limits, "WATCHDOG_INTERVAL_SEC", 0.001):
            code = self.run_supervisor(
                fake,
                is_wsl=mock.patch.object(limits, "_is_wsl", return_value=False),
                monitor=mock.patch.object(
                    limits, "_WindowsHostMonitor",
                    side_effect=AssertionError("monitor started")),
                windows_run=mock.patch.object(
                    limits.subprocess, "run",
                    side_effect=AssertionError("windows query")))
        self.assertEqual(code, 0)

    def test_successful_run_launches_child_under_shared_slice_and_stops_it(self):
        fake = FakeChild(returncode=0)
        captured = {}

        def popen(command, **kwargs):
            captured["command"] = command
            captured["kwargs"] = kwargs
            return fake

        with mock.patch.dict(os.environ, self.env, clear=True), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "check_start_host") as start_host, \
                mock.patch.object(limits, "_start_owned_slice",
                                  return_value="/user.slice/tinycorgi_guard_x.slice") as start, \
                mock.patch.object(limits, "_stop_owned_slice", return_value=[]) as stop, \
                mock.patch.object(limits.subprocess, "Popen", side_effect=popen) as spawn, \
                mock.patch.object(sys, "argv",
                                  ["fixture.py", "--out", str(self.out)]), \
                self.assertRaises(SystemExit) as caught:
            limits.guard_harness()
        self.assertEqual(caught.exception.code, 0)
        start_host.assert_called_once_with()
        parent = start.call_args.args[0]
        self.assertTrue(parent.startswith("tinycorgi_"))
        self.assertTrue(parent.endswith(".slice"))
        command = captured["command"]
        self.assertEqual(command[:4], ["systemd-run", "--user", "--scope", "--quiet"])
        self.assertEqual(command[4], f"--slice={parent}")
        self.assertIn("--slice=" + parent, command)
        self.assertEqual(captured["kwargs"]["env"][limits.GUARD_SLICE_ENV], parent)
        self.assertEqual(captured["kwargs"]["env"][limits.GUARD_CHILD_ENV], "1")
        self.assertTrue(captured["kwargs"]["start_new_session"])
        spawn.assert_called_once()
        stop.assert_called_once_with(parent)
        self.assertFalse((self.out / limits.FAILURE_RECORD).exists())
        with mock.patch.dict(os.environ, self.env, clear=True):
            fd = limits._acquire_guard_lock()
            limits._release_guard_lock(fd)

    def test_parent_slice_names_are_unique(self):
        first = limits._new_parent_slice_name()
        second = limits._new_parent_slice_name()
        self.assertNotEqual(first, second)
        for name in (first, second):
            self.assertTrue(name.startswith("tinycorgi_"))
            self.assertTrue(name.endswith(".slice"))

    def test_start_memory_failure_records_bounded_failure_before_ownership(self):
        error = limits.ResourceLimit("host available memory below 3072 MiB")
        with mock.patch.object(limits, "_start_owned_slice") as start, \
                mock.patch.object(limits, "_stop_owned_slice") as stop, \
                mock.patch.dict(os.environ, self.env, clear=True), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "check_start_host", side_effect=error), \
                mock.patch.object(sys, "argv",
                                  ["fixture.py", "--out", str(self.out)]), \
                self.assertRaises(SystemExit) as caught:
            limits.guard_harness()
        self.assertEqual(caught.exception.code, 3)
        start.assert_not_called()
        stop.assert_not_called()
        record = self.failure_record()
        self.assertEqual(record["stage"], "host-start")
        self.assertIn("3072", record["reason"])
        self.assertIsNone(record["slice"])
        with mock.patch.dict(os.environ, self.env, clear=True):
            fd = limits._acquire_guard_lock()
            limits._release_guard_lock(fd)

    def test_competing_supervisor_fails_without_touching_active_slice(self):
        with mock.patch.dict(os.environ, self.env, clear=True):
            held = limits._acquire_guard_lock()
            try:
                with mock.patch.object(limits, "guarded", return_value=True), \
                        mock.patch.object(limits, "check_start_host") as start_host, \
                        mock.patch.object(limits, "_start_owned_slice") as start, \
                        mock.patch.object(limits, "_stop_owned_slice") as stop, \
                        mock.patch.object(sys, "argv",
                                          ["fixture.py", "--out", str(self.out)]), \
                        self.assertRaises(SystemExit) as caught:
                    limits.guard_harness()
                self.assertEqual(caught.exception.code, 3)
                start_host.assert_not_called()
                start.assert_not_called()
                stop.assert_not_called()
                with self.assertRaises(limits.ResourceLimit):
                    limits._acquire_guard_lock()
            finally:
                limits._release_guard_lock(held)
        record = self.failure_record()
        self.assertEqual(record["stage"], "lock")
        self.assertIsNone(record["slice"])

    def test_watchdog_stops_child_and_records_bounded_failure(self):
        fake = FakeChild(returncode=None)

        def killpg(pid, sig):
            self.assertEqual(pid, fake.pid)
            if sig == signal.SIGTERM:
                fake.returncode = -signal.SIGTERM

        with mock.patch.object(limits.os, "killpg", side_effect=killpg), \
                mock.patch.object(limits, "WATCHDOG_INTERVAL_SEC", 0.0):
            code = self.run_supervisor(
                fake,
                check=mock.patch.object(limits, "check_host",
                                        side_effect=limits.ResourceLimit("host OOM kill observed")))
        self.assertEqual(code, 3)
        self.assertEqual(fake.returncode, -signal.SIGTERM)
        record = self.failure_record()
        self.assertEqual(record["stage"], "watchdog")
        self.assertIn("OOM", record["reason"])
        self.assertTrue(record["slice"].startswith("tinycorgi_"))
        self.assertTrue(record["slice"].endswith(".slice"))

    def test_signal_interruption_terminates_child_cleans_slice_and_exits(self):
        fake = FakeChild(returncode=None)
        sent = {"done": False}

        def on_poll(_child):
            if not sent["done"]:
                sent["done"] = True
                os.kill(os.getpid(), signal.SIGTERM)

        fake.on_poll = on_poll
        old_handler = signal.getsignal(signal.SIGTERM)

        def killpg(pid, sig):
            if sig == signal.SIGTERM:
                fake.returncode = -signal.SIGTERM

        with mock.patch.object(limits.os, "killpg", side_effect=killpg), \
                mock.patch.object(limits, "WATCHDOG_INTERVAL_SEC", 10.0):
            code = self.run_supervisor(
                fake,
                check=mock.patch.object(limits, "check_host",
                                        side_effect=AssertionError("watchdog ran")))
        self.assertEqual(code, 128 + signal.SIGTERM)
        self.assertEqual(fake.returncode, -signal.SIGTERM)
        self.assertEqual(signal.getsignal(signal.SIGTERM), old_handler)
        record = self.failure_record()
        self.assertEqual(record["stage"], "signal")
        self.assertEqual(record["signal"], signal.SIGTERM)

    def test_signal_during_slice_start_cleans_without_launching(self):
        launch = mock.Mock()
        stop = mock.Mock(return_value=[])
        code = self.run_supervisor(
            None,
            _start_owned_slice=mock.patch.object(
                limits, "_start_owned_slice", side_effect=lambda name: signal.raise_signal(signal.SIGTERM)),
            launch=mock.patch.object(limits, "_launch_harness", launch),
            stop=mock.patch.object(limits, "_stop_owned_slice", stop))
        self.assertEqual(code, 128 + signal.SIGTERM)
        launch.assert_not_called()
        stop.assert_called_once_with(self.failure_record()["slice"])

    def test_start_timeout_cleans_only_unique_parent(self):
        name = limits._new_parent_slice_name()
        with mock.patch.object(limits.subprocess, "run",
                               side_effect=limits.subprocess.TimeoutExpired("busctl", 5)), \
                mock.patch.object(limits, "_stop_owned_slice", return_value=[]) as stop:
            for unit in (name, "other.slice"):
                with self.assertRaises(limits.subprocess.TimeoutExpired):
                    limits._start_owned_slice(unit)
            stop.assert_called_once_with(name)

    def test_child_nonzero_exit_preserves_code_and_records_failure(self):
        fake = FakeChild(returncode=7)
        code = self.run_supervisor(fake)
        self.assertEqual(code, 7)
        record = self.failure_record()
        self.assertEqual(record["stage"], "child")
        self.assertEqual(record["exit_code"], 7)

    def test_slice_start_failure_records_failure_without_spawning(self):
        error = limits.ResourceLimit("guarded slice did not start")
        with mock.patch.object(limits, "_launch_harness") as launch, \
                mock.patch.dict(os.environ, self.env, clear=True), \
                mock.patch.object(limits, "guarded", return_value=True), \
                mock.patch.object(limits, "check_start_host"), \
                mock.patch.object(limits, "_start_owned_slice", side_effect=error), \
                mock.patch.object(limits, "_stop_owned_slice") as stop, \
                mock.patch.object(sys, "argv",
                                  ["fixture.py", "--out", str(self.out)]), \
                self.assertRaises(SystemExit) as caught:
            limits.guard_harness()
        self.assertEqual(caught.exception.code, 3)
        launch.assert_not_called()
        stop.assert_not_called()
        record = self.failure_record()
        self.assertEqual(record["stage"], "slice-start")

    def test_cleanup_failure_fails_successful_child_exit(self):
        fake = FakeChild(returncode=0)
        code = self.run_supervisor(
            fake,
            stop=mock.patch.object(limits, "_stop_owned_slice",
                                   return_value=["owned slice still populated"]))
        self.assertEqual(code, 3)
        record = self.failure_record()
        self.assertEqual(record["stage"], "cleanup")
        self.assertIn("still populated", record["cleanup_errors"])

    def test_terminate_child_escalates_to_sigkill(self):
        fake = StubbornChild()
        signals = []

        def killpg(_pid, sig):
            signals.append(sig)
            if sig == signal.SIGKILL:
                fake.returncode = -signal.SIGKILL

        with mock.patch.object(limits.os, "killpg", side_effect=killpg):
            limits._terminate_child(fake, grace=0.01)
        self.assertEqual(signals, [signal.SIGTERM, signal.SIGKILL])
        self.assertEqual(fake.returncode, -signal.SIGKILL)

    def test_stop_owned_slice_only_names_own_slice(self):
        calls = []

        def run(command, **kwargs):
            calls.append(command)

        with mock.patch.object(limits.subprocess, "run", side_effect=run), \
                mock.patch.object(limits, "_show_control_group", return_value=""):
            self.assertEqual(limits._stop_owned_slice("tinycorgi_guard_mine.slice"), [])
        self.assertTrue(calls)
        self.assertTrue(all("tinycorgi_guard_mine.slice" in call for call in calls))
        self.assertTrue(any("stop" in call for call in calls))

    def test_stop_owned_slice_handles_disappeared_systemctl_show(self):
        calls = []
        with mock.patch.object(limits.subprocess, "run",
                               side_effect=lambda command, **kwargs: calls.append(command)), \
                mock.patch.object(limits, "_show_control_group", return_value=""):
            errors = limits._stop_owned_slice("tinycorgi_guard_gone.slice")
        self.assertEqual(errors, [])
        self.assertEqual(len(calls), 1)
        self.assertIn("stop", calls[0])

    def test_stop_owned_slice_systemctl_error_is_not_gone(self):
        calls = []
        missing = subprocess.CalledProcessError(1, ["systemctl"])
        with mock.patch.object(limits.subprocess, "run",
                               side_effect=lambda command, **kwargs: calls.append(command)), \
                mock.patch.object(limits, "_show_control_group", side_effect=missing):
            errors = limits._stop_owned_slice("tinycorgi_guard_error.slice")
        self.assertTrue(errors)
        self.assertTrue(any("cannot inspect" in error for error in errors))
        self.assertTrue(calls)
        self.assertTrue(all("tinycorgi_guard_error.slice" in " ".join(call) for call in calls))

    def test_stop_owned_slice_reports_pre_stop_leaked_work(self):
        calls = []
        with mock.patch.object(limits.subprocess, "run",
                               side_effect=lambda command, **kwargs: calls.append(command)), \
                mock.patch.object(limits, "_slice_state", return_value="populated"), \
                mock.patch.object(limits, "_wait_slice_clear", return_value=None):
            errors = limits._stop_owned_slice("tinycorgi_guard_leaked.slice")
        self.assertTrue(any("leaked work" in error for error in errors))
        self.assertEqual(len(calls), 1)
        self.assertIn("stop", calls[0])

    def test_slice_state_treats_systemctl_error_as_unknown(self):
        missing = subprocess.CalledProcessError(1, ["systemctl"])
        with mock.patch.object(limits, "_show_control_group", side_effect=missing):
            self.assertEqual(limits._slice_state("tinycorgi_guard_x.slice"), "unknown")
        with mock.patch.object(limits, "_show_control_group", return_value=""):
            self.assertEqual(limits._slice_state("tinycorgi_guard_x.slice"), "gone")

    def test_stop_owned_slice_verifies_drain_after_escalation(self):
        calls = []
        commands = ["owned slice still populated", "owned slice still populated"]
        with mock.patch.object(limits.subprocess, "run",
                               side_effect=lambda command, **kwargs: calls.append(command)), \
                mock.patch.object(limits, "_slice_state", return_value="drained"), \
                mock.patch.object(limits, "_wait_slice_clear", side_effect=commands):
            errors = limits._stop_owned_slice("tinycorgi_guard_leak.slice")
        self.assertIn("owned slice still populated", errors)
        self.assertEqual(len(calls), 3)
        self.assertTrue(any("SIGKILL" in " ".join(call) for call in calls))
        calls.clear()
        with mock.patch.object(limits.subprocess, "run",
                               side_effect=lambda command, **kwargs: calls.append(command)), \
                mock.patch.object(limits, "_slice_state", return_value="drained"), \
                mock.patch.object(limits, "_wait_slice_clear",
                                  side_effect=["owned slice still populated", None]):
            errors = limits._stop_owned_slice("tinycorgi_guard_drained.slice")
        self.assertEqual(errors, [])
        self.assertEqual(len(calls), 3)


class FailureAndLogBoundsTest(unittest.TestCase):
    def test_failure_record_is_bounded_and_valid_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "nested" / "out"
            limits.write_failure_record(
                out, {"stage": "watchdog", "reason": "x" * 200000, "exit_code": 3})
            data = (out / limits.FAILURE_RECORD).read_bytes()
            self.assertLessEqual(len(data), limits.MAX_FAILURE_BYTES)
            try:
                record = json.loads(data)
            except ValueError as error:
                self.fail(f"invalid failure record: {error}")
                raise
            self.assertEqual(record["stage"], "watchdog")
            self.assertLessEqual(len(record["reason"]), limits.MAX_REASON_CHARS)

    def test_daemon_log_is_bounded_and_keeps_tail(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "daemon.log"
            with limits.bounded_log(path, limit=4096) as log:
                os.write(log.fileno(), b"start-" + b"x" * 20000 + b"-END")
            data = path.read_bytes()
            self.assertLessEqual(len(data), 4096)
            self.assertTrue(data.endswith(b"-END"))

    def test_daemon_log_bounds_across_appends(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "daemon.log"
            with limits.bounded_log(path, limit=1024) as log:
                os.write(log.fileno(), b"a" * 3000)
            with limits.bounded_log(path, limit=1024) as log:
                os.write(log.fileno(), b"b" * 3000)
            data = path.read_bytes()
            self.assertLessEqual(len(data), 1024)
            self.assertTrue(data.endswith(b"b" * 100))

    def test_daemon_log_reads_old_tail_with_bounded_seek_and_read(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "daemon.log"
            path.write_bytes(b"old" * 5000)
            with mock.patch.object(Path, "read_bytes",
                                   side_effect=AssertionError("full read")), \
                    limits.bounded_log(path, limit=1024) as log:
                os.write(log.fileno(), b"-END")
            data = path.read_bytes()
            self.assertLessEqual(len(data), 1024)
            self.assertTrue(data.endswith(b"-END"))

    def test_late_pipe_writer_flushes_last_bytes_on_eof(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "daemon.log"
            log = limits.BoundedLog(path, limit=4)
            with os.fdopen(os.dup(log.fileno()), "wb") as writer:
                with mock.patch.object(log._thread, "join"):
                    log.close()
                writer.write(b"late")
            log._thread.join(timeout=2)
            self.assertFalse(log._thread.is_alive())
            self.assertEqual(path.read_bytes(), b"late")

    def test_daemon_log_flushes_tail_on_close_not_per_chunk(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "daemon.log"
            with limits.bounded_log(path, limit=1024) as log:
                os.write(log.fileno(), b"b" * 20000)
                self.assertTrue(not path.exists() or path.stat().st_size <= 1024)
            data = path.read_bytes()
            self.assertLessEqual(len(data), 1024)
            self.assertTrue(data.endswith(b"b" * 100))


if __name__ == "__main__":
    unittest.main(verbosity=2)

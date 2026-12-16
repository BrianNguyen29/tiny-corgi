#!/usr/bin/env python3
"""Offline synthetic tests for top-overhead.py (no live daemon or build)."""

import contextlib
import copy
import hashlib
import importlib.util
import io
import json
import os
import pty
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).with_name("top-overhead.py")


def load_module():
    spec = importlib.util.spec_from_file_location("top_overhead", SCRIPT)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {SCRIPT}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


TOP = load_module()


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


class ScriptedProcess(FakeProcess):
    def __init__(self, script=(), pid=424243):
        super().__init__(pid=pid)
        self.script = list(script)

    def wait(self, timeout=None):
        self.wait_calls.append(timeout)
        if self.returncode is not None:
            return self.returncode
        outcome = self.script.pop(0) if self.script else "timeout"
        if outcome == "timeout":
            raise subprocess.TimeoutExpired("fixture", timeout or 0.0)
        self.returncode = outcome
        return outcome

    def terminate(self):
        self.terminate_calls += 1
        if self.exit_on_terminate and self.returncode is None:
            self.returncode = self.terminate_code

    def kill(self):
        self.kill_calls += 1
        if self.returncode is None:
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


def parse_json_text(text):
    try:
        return json.loads(text)
    except ValueError as error:
        raise AssertionError(f"invalid JSON text: {error}") from error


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


def make_ctx(root, out=None):
    out = Path(out) if out is not None else root / "out"
    out.mkdir(parents=True, exist_ok=True)
    binary = root / "binary"
    if not binary.exists():
        binary.write_text("fixture\n", encoding="utf-8")
    config = root / "host.toml"
    config.write_text("fixture\n", encoding="utf-8")
    return TOP.Context(
        binary, root, out, {"PATH": os.environ.get("PATH", "")}, config,
        TOP.Deadline(30),
    )


def make_arm_rows(prefix, latencies, source="trace"):
    return [
        {
            "index": index + 1,
            "label": f"{prefix}-{index + 1:02d}",
            "session": f"top-overhead-{prefix}-{index + 1}",
            "exit_code": 0,
            "elapsed_ms": float(value) + 1000.0,
            "latency_ms": float(value),
            "timing_source": source,
            "lease_id": f"tc_{prefix}_{index}",
            "admission_us": 875,
            "trace_file": f"traces/{prefix}-{index + 1:02d}.json",
            "log_file": f"logs/{prefix}-{index + 1:02d}.log",
        }
        for index, value in enumerate(latencies)
    ]


def valid_report():
    off_rows = make_arm_rows("off", [100.0 + index for index in range(TOP.PAIRS)])
    on_rows = make_arm_rows("on", [100.0 + index for index in range(TOP.PAIRS)])
    return {
        "daemon": {"pid": 123, "log_file": "daemon.log"},
        "arms": {
            "off": {"samples": off_rows, "summary": TOP.summarize_arm(off_rows)},
            "on": {"samples": on_rows, "summary": TOP.summarize_arm(on_rows)},
        },
        "comparison": TOP.compare_arms(off_rows, on_rows),
        "tui": {
            "output_bytes": 123,
            "output_retained_bytes": 123,
            "output_sha256": "fixture",
            "rss_peak_mib": 8.0,
            "cpu_pct": 2.5,
            "stop": {"mode": "ctrl-c", "exit_code": 0},
            "metrics_error": None,
        },
        "cleanup": {"errors": []},
    }


def fill_report(report, data=None):
    data = data or valid_report()
    for key in ("daemon", "arms", "comparison", "tui", "cleanup"):
        report[key] = copy.deepcopy(data[key])
    return report


def configured_report(pairs, order):
    base = valid_report()
    if order == "off-off":
        off_rows = make_arm_rows("off", [100.0 + index for index in range(pairs)])
        off2_rows = make_arm_rows("off2", [101.0 + index for index in range(pairs)])
        arms = {
            "off": {"samples": off_rows, "summary": TOP.summarize_arm(off_rows)},
            "off2": {"samples": off2_rows, "summary": TOP.summarize_arm(off2_rows)},
        }
        comparison = TOP.compare_arms(off_rows, off2_rows)
        tui = None
    else:
        off_rows = make_arm_rows("off", [100.0 + index for index in range(pairs)])
        on_rows = make_arm_rows("on", [100.0 + index for index in range(pairs)])
        arms = {
            "off": {"samples": off_rows, "summary": TOP.summarize_arm(off_rows)},
            "on": {"samples": on_rows, "summary": TOP.summarize_arm(on_rows)},
        }
        comparison = TOP.compare_arms(off_rows, on_rows)
        tui = copy.deepcopy(base["tui"])
    return {
        "order": order,
        "limits": TOP.limits(pairs, order),
        "daemon": copy.deepcopy(base["daemon"]),
        "arms": arms,
        "comparison": comparison,
        "tui": tui,
        "cleanup": {"errors": []},
    }


class ParserAndDrainTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.binary = self.root / "binary"
        self.binary.write_text("fixture\n", encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def test_parse_args_pairs_order_defaults_boundaries_and_thirty_pairs(self):
        defaults = TOP.parse_args(
            ["--binary", str(self.binary), "--out", str(self.root / "defaults")]
        )
        self.assertEqual(defaults.pairs, 5)
        self.assertEqual(defaults.order, "off-on")
        thirty = TOP.parse_args(
            [
                "--binary",
                str(self.binary),
                "--out",
                str(self.root / "thirty"),
                "--pairs",
                "30",
                "--order",
                "on-off",
            ]
        )
        self.assertEqual(thirty.pairs, 30)
        self.assertEqual(thirty.order, "on-off")
        for count in (1, 50):
            with self.subTest(count=count):
                args = TOP.parse_args(
                    [
                        "--binary",
                        str(self.binary),
                        "--out",
                        str(self.root / f"pairs-{count}"),
                        "--pairs",
                        str(count),
                    ]
                )
                self.assertEqual(args.pairs, count)
        for extra in (
            ["--pairs", "0"],
            ["--pairs", "51"],
            ["--pairs", "-1"],
            ["--pairs", "abc"],
            ["--order", "on-on"],
        ):
            with self.subTest(extra=extra):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    TOP.parse_args(
                        [
                            "--binary",
                            str(self.binary),
                            "--out",
                            str(self.root / "invalid"),
                            *extra,
                        ]
                    )

    def test_new_report_records_requested_order_pairs_and_arm_order(self):
        args = TOP.parse_args(
            [
                "--binary",
                str(self.binary),
                "--out",
                str(self.root / "thirty"),
                "--pairs",
                "30",
                "--order",
                "on-off",
            ]
        )
        report = TOP.new_report(args, "digest")
        self.assertEqual(report["order"], "on-off")
        self.assertEqual(report["arm_order"], ["on", "off"])
        self.assertEqual(report["limits"]["sample_pairs"], 30)
        self.assertEqual(report["limits"]["order"], "on-off")
        self.assertEqual(report["arms"]["off"]["samples"], [])
        self.assertEqual(report["arms"]["on"]["samples"], [])

    def test_parse_args_accepts_off_off_aa_order_and_thirty_pairs(self):
        args = TOP.parse_args(
            [
                "--binary",
                str(self.binary),
                "--out",
                str(self.root / "aa-thirty"),
                "--pairs",
                "30",
                "--order",
                "off-off",
            ]
        )
        self.assertEqual(args.pairs, 30)
        self.assertEqual(args.order, "off-off")
        for count in (TOP.MIN_PAIRS, TOP.MAX_PAIRS):
            with self.subTest(count=count):
                bounded = TOP.parse_args(
                    [
                        "--binary",
                        str(self.binary),
                        "--out",
                        str(self.root / f"aa-{count}"),
                        "--pairs",
                        str(count),
                        "--order",
                        "off-off",
                    ]
                )
                self.assertEqual(bounded.pairs, count)
                self.assertEqual(bounded.order, "off-off")

    def test_new_report_off_off_records_off_and_off2_arms_without_on_tui(self):
        args = TOP.parse_args(
            [
                "--binary",
                str(self.binary),
                "--out",
                str(self.root / "aa-report"),
                "--pairs",
                "30",
                "--order",
                "off-off",
            ]
        )
        report = TOP.new_report(args, "digest")
        self.assertEqual(report["order"], "off-off")
        self.assertEqual(report["arm_order"], ["off", "off2"])
        self.assertEqual(report["limits"]["sample_pairs"], 30)
        self.assertEqual(report["limits"]["order"], "off-off")
        self.assertEqual(set(report["arms"]), {"off", "off2"})
        for arm in ("off", "off2"):
            self.assertEqual(report["arms"][arm]["samples"], [])
            self.assertIsNone(report["arms"][arm]["summary"])
        self.assertIsNone(report["tui"])

    def test_parse_args_resolves_paths_and_requires_new_out(self):
        out = self.root / "new-run"
        args = TOP.parse_args(
            ["--binary", str(self.binary), "--out", str(out), "--timeout", "30"]
        )
        self.assertEqual(args.binary, self.binary.resolve())
        self.assertEqual(args.out, out.resolve())
        self.assertEqual(args.timeout, 30)
        with contextlib.redirect_stderr(io.StringIO()):
            for argv in (
                ["--binary", str(self.binary), "--out", str(self.root)],
                ["--binary", str(self.root / "missing"), "--out", str(out)],
                ["--binary", str(self.binary), "--out", str(out), "--timeout", "9"],
                ["--binary", str(self.binary), "--out", str(out), "--timeout", "301"],
            ):
                with self.subTest(argv=argv), self.assertRaises(SystemExit):
                    TOP.parse_args(argv)

    def test_new_report_declares_schema_and_limits(self):
        args = TOP.parse_args(["--binary", str(self.binary), "--out", str(self.root / "out")])
        report = TOP.new_report(args, "digest")
        self.assertEqual(report["schema"], TOP.SCHEMA)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertEqual(report["limits"], TOP.limits())
        self.assertEqual(report["limits"]["sample_pairs"], TOP.PAIRS)
        self.assertEqual(report["limits"]["order"], "off-on")
        self.assertEqual(report["order"], "off-on")
        self.assertEqual(report["arm_order"], ["off", "on"])
        self.assertEqual(report["arms"]["off"]["samples"], [])
        self.assertEqual(report["arms"]["on"]["samples"], [])

    def test_bounded_drain_caps_tail_and_keeps_full_digest(self):
        drain = TOP.BoundedDrain(limit=16)
        first = b"a" * 10
        second = b"b" * 10
        drain.feed(first)
        drain.feed(second)
        stats = drain.stats()
        self.assertEqual(stats["output_bytes"], 20)
        self.assertEqual(stats["output_retained_bytes"], 16)
        self.assertEqual(drain.tail(), b"a" * 6 + b"b" * 10)
        self.assertEqual(stats["output_sha256"], hashlib.sha256(first + second).hexdigest())
        with self.assertRaises(ValueError):
            TOP.BoundedDrain(limit=0)

    def test_pump_fd_drains_bounded_and_stops_on_eof(self):
        read_fd, write_fd = os.pipe()
        os.set_blocking(read_fd, False)
        drain = TOP.BoundedDrain(limit=8)
        stop_event = threading.Event()
        thread = threading.Thread(
            target=TOP.pump_fd, args=(read_fd, drain, stop_event), daemon=True
        )
        thread.start()
        try:
            os.write(write_fd, b"x" * 100)
            os.close(write_fd)
            write_fd = None
            deadline = time.monotonic() + 2.0
            while drain.stats()["output_bytes"] < 100 and time.monotonic() < deadline:
                time.sleep(0.01)
            thread.join(timeout=1.0)
            stats = drain.stats()
            self.assertEqual(stats["output_bytes"], 100)
            self.assertEqual(stats["output_retained_bytes"], 8)
            self.assertEqual(drain.tail(), b"x" * 8)
            self.assertFalse(thread.is_alive())
        finally:
            stop_event.set()
            if write_fd is not None:
                os.close(write_fd)
            os.close(read_fd)


@unittest.skipUnless(hasattr(pty, "openpty"), "PTY support is required")
class TuiPtyTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _context_with_script(self, body):
        script = self.root / "fake-top"
        script.write_text(f"#!{sys.executable}\n{body}", encoding="utf-8")
        script.chmod(0o755)
        out = self.root / "out"
        out.mkdir()
        env = {"PATH": os.environ.get("PATH", "")}
        ctx = TOP.Context(
            script, self.root, out, env, self.root / "host.toml", TOP.Deadline(10)
        )
        return ctx

    def _finish(self, top):
        TOP.close_tui_pty(top)
        if top["process"].poll() is None:
            top["process"].kill()
            top["process"].wait(timeout=2)
        top["log"].close()

    def test_start_tui_uses_pty_slave_for_stdin_and_stdout_and_stops_with_ctrl_c(self):
        ctx = self._context_with_script(
            "import os, signal, sys, time\n"
            "if not (os.isatty(0) and os.isatty(1)):\n"
            "    sys.exit(9)\n"
            "signal.signal(signal.SIGINT, lambda *a: sys.exit(0))\n"
            "sys.stdout.write('Memory available fixture\\n')\n"
            "sys.stdout.flush()\n"
            "while True:\n"
            "    time.sleep(0.05)\n"
        )
        top = TOP.start_tui(ctx)
        try:
            TOP.wait_for_tui_output(ctx, top)
            self.assertIn(b"Memory available fixture", top["drain"].tail())
            self.assertGreater(top["drain"].stats()["output_bytes"], 0)
            stop = TOP.stop_tui(top)
            self.assertEqual(stop, {"mode": "ctrl-c", "exit_code": 0})
            self.assertEqual(top["client_exit"], 0)
        finally:
            self._finish(top)

    def test_stop_tui_falls_back_to_q_when_ctrl_c_is_ignored(self):
        ctx = self._context_with_script(
            "import os, signal, sys, termios\n"
            "signal.signal(signal.SIGINT, lambda *a: None)\n"
            "attrs = termios.tcgetattr(0)\n"
            "attrs[3] &= ~(termios.ICANON | termios.ECHO)\n"
            "termios.tcsetattr(0, termios.TCSANOW, attrs)\n"
            "sys.stdout.write('ready\\n')\n"
            "sys.stdout.flush()\n"
            "while True:\n"
            "    data = os.read(0, 1)\n"
            "    if not data or b'q' in data:\n"
            "        sys.exit(0)\n"
        )
        top = TOP.start_tui(ctx)
        try:
            TOP.wait_for_tui_output(ctx, top)
            with mock.patch.object(TOP, "TOP_STOP_GRACE_SECS", 0.2):
                stop = TOP.stop_tui(top)
            self.assertEqual(stop, {"mode": "q", "exit_code": 0})
        finally:
            self._finish(top)


class MetricsAndSummaryTest(unittest.TestCase):
    def test_proc_usage_reads_ticks_and_rss_from_stat(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc_root = Path(tmp)
            pid_dir = proc_root / "4242"
            pid_dir.mkdir()
            fields = ["0"] * 52
            fields[0] = "S"
            fields[11] = "7"
            fields[12] = "3"
            fields[21] = "100"
            (pid_dir / "stat").write_text(
                "4242 (fake (top) name) " + " ".join(fields) + "\n", encoding="utf-8"
            )
            usage = TOP.proc_usage(4242, proc_root)
            self.assertEqual(usage["cpu_ticks"], 10)
            self.assertEqual(
                usage["rss_kib"], 100 * os.sysconf("SC_PAGE_SIZE") // 1024
            )
            with self.assertRaises(TOP.ContentionError):
                TOP.proc_usage(9999, proc_root)
            (pid_dir / "stat").write_text("malformed\n", encoding="utf-8")
            with self.assertRaises(TOP.ContentionError):
                TOP.proc_usage(4242, proc_root)
            fields[21] = "-1"
            (pid_dir / "stat").write_text(
                "4242 (fake) " + " ".join(fields) + "\n", encoding="utf-8"
            )
            with self.assertRaises(TOP.ContentionError):
                TOP.proc_usage(4242, proc_root)

    def test_read_tui_usage_reports_error_without_raising(self):
        with tempfile.TemporaryDirectory() as tmp:
            stamp, usage, error = TOP.read_tui_usage(9999, Path(tmp))
            self.assertIsNone(stamp)
            self.assertIsNone(usage)
            self.assertIn("cannot read", error)

    def test_summarize_readings_reports_peak_rss_and_cpu_percent(self):
        readings = [
            (0.0, {"cpu_ticks": 10, "rss_kib": 1024}),
            (1.0, {"cpu_ticks": 20, "rss_kib": 4096}),
            (2.0, {"cpu_ticks": 30, "rss_kib": 2048}),
        ]
        summary = TOP.summarize_readings(readings, 100)
        self.assertEqual(summary["rss_peak_kib"], 4096)
        self.assertEqual(summary["rss_peak_mib"], 4.0)
        self.assertEqual(summary["cpu_time_ms"], 200.0)
        self.assertEqual(summary["cpu_pct"], 10.0)
        self.assertEqual(summary["samples"], 3)
        self.assertIsNone(summary["error"])
        for bad in (
            [(0.0, {"cpu_ticks": 1, "rss_kib": 1})],
            [(1.0, {"cpu_ticks": 1, "rss_kib": 1}), (1.0, {"cpu_ticks": 2, "rss_kib": 1})],
            [(0.0, {"cpu_ticks": 5, "rss_kib": 1}), (1.0, {"cpu_ticks": 4, "rss_kib": 1})],
        ):
            with self.subTest(bad=bad):
                result = TOP.summarize_readings(bad, 100)
                self.assertIsNone(result["rss_peak_mib"])
                self.assertIsNone(result["cpu_pct"])
                self.assertTrue(result["error"])
        invalid_clock = TOP.summarize_readings(readings, 0)
        self.assertIsNone(invalid_clock["cpu_pct"])
        self.assertTrue(invalid_clock["error"])

    def test_summarize_tui_combines_metrics_error_and_output(self):
        top = {
            "process": mock.Mock(pid=77),
            "argv": ["bin", "top"],
            "log_file": "tui-stderr.log",
            "drain": TOP.BoundedDrain(),
        }
        top["drain"].feed(b"snapshot\n")
        tui = TOP.summarize_tui(
            top,
            [(0.0, {"cpu_ticks": 1, "rss_kib": 1024})],
            {"mode": "ctrl-c", "exit_code": 0},
            "proc read failed",
        )
        self.assertEqual(tui["pid"], 77)
        self.assertEqual(tui["output_bytes"], 9)
        self.assertEqual(tui["output_retained_bytes"], 9)
        self.assertIn("insufficient TUI proc samples", tui["metrics_error"])
        self.assertIn("proc read failed", tui["metrics_error"])
        self.assertIsNone(tui["rss_peak_mib"])

    def test_percentile_is_nearest_rank_and_empty_is_none(self):
        self.assertEqual(TOP.percentile([1, 2, 3], 0.95), 3)
        self.assertEqual(TOP.percentile(list(range(1, 21)), 0.95), 19)
        self.assertEqual(TOP.percentile([1, 2, 3], 0.5), 2)
        self.assertEqual(TOP.percentile([5.0], 0.95), 5.0)
        self.assertIsNone(TOP.percentile([], 0.95))

    def test_summarize_arm_labels_sources_and_distinct_sessions(self):
        rows = make_arm_rows("off", [10.0, 20.0], source="trace")
        rows[1]["timing_source"] = "elapsed"
        summary = TOP.summarize_arm(rows)
        self.assertEqual(summary["count"], 2)
        self.assertEqual(summary["timing_sources"], {"trace": 1, "elapsed": 1})
        self.assertTrue(summary["sessions_distinct"])
        self.assertEqual(summary["p95_ms"], 20.0)
        rows[1]["session"] = rows[0]["session"]
        duplicate = TOP.summarize_arm(rows)
        self.assertFalse(duplicate["sessions_distinct"])
        empty = TOP.summarize_arm([])
        self.assertEqual(empty["count"], 0)
        self.assertIsNone(empty["p95_ms"])
        self.assertIsNone(empty["min_ms"])

    def test_compare_arms_pairs_by_index_and_reports_overhead(self):
        off = make_arm_rows("off", [10, 20, 30, 40, 50])
        on = make_arm_rows("on", [15, 20, 30, 40, 70])
        comparison = TOP.compare_arms(off, on)
        self.assertEqual(comparison["pairs"], 5)
        self.assertEqual(comparison["off_p95_ms"], 50.0)
        self.assertEqual(comparison["on_p95_ms"], 70.0)
        self.assertEqual(comparison["p95_overhead_ms"], 20.0)
        self.assertEqual(comparison["paired_deltas_ms"], [5.0, 0.0, 0.0, 0.0, 20.0])
        self.assertEqual(comparison["paired_delta_p95_ms"], 20.0)
        self.assertEqual(comparison["paired_delta_p50_ms"], 0.0)
        self.assertEqual(comparison["off_admission_p95_us"], 875)
        self.assertEqual(comparison["on_admission_p95_us"], 875)
        self.assertEqual(comparison["admission_p95_change_us"], 0)
        self.assertEqual(comparison["missing_pairs"], [])
        mismatched = TOP.compare_arms(off[:2], on[1:3])
        self.assertEqual(mismatched["pairs"], 1)
        self.assertEqual(mismatched["missing_pairs"], [1, 3])
        self.assertIsNone(TOP.compare_arms([], on))
        self.assertIsNone(TOP.compare_arms(off, []))

    def test_compare_arms_aa_reports_truthful_keys_deltas_and_admission_p95(self):
        off = make_arm_rows("off", [10.0, 20.0, 30.0, 40.0, 50.0])
        off2 = make_arm_rows("off2", [12.0, 18.0, 33.0, 40.0, 55.0])
        for row, admission in zip(off, (100, 150, 200, 250, 900), strict=True):
            row["admission_us"] = admission
        for row, admission in zip(off2, (120, 140, 220, 260, 1000), strict=True):
            row["admission_us"] = admission
        comparison = TOP.compare_arms(off, off2)
        self.assertEqual(comparison["arm_a"], "off")
        self.assertEqual(comparison["arm_b"], "off2")
        self.assertEqual(comparison["pairs"], 5)
        self.assertEqual(comparison["off_p95_ms"], 50.0)
        self.assertEqual(comparison["off2_p95_ms"], 55.0)
        self.assertEqual(comparison["p95_overhead_ms"], 5.0)
        self.assertEqual(comparison["p95_delta_ms"], 5.0)
        self.assertEqual(
            comparison["paired_deltas_ms"], [2.0, -2.0, 3.0, 0.0, 5.0]
        )
        self.assertEqual(comparison["off_admission_p95_us"], 900)
        self.assertEqual(comparison["off2_admission_p95_us"], 1000)
        self.assertEqual(comparison["admission_p95_change_us"], 100)
        self.assertEqual(comparison["admission_p95_delta_us"], 100)
        self.assertNotIn("on_p95_ms", comparison)

    def test_all_orders_report_both_arm_admission_p95_values(self):
        for order, pairs in (("off-on", 5), ("on-off", 5), ("off-off", 30)):
            with self.subTest(order=order, pairs=pairs):
                report = configured_report(pairs, order)
                self.assertEqual(TOP.missing_evidence(report), [])
                comparison = report["comparison"]
                names = ("off", "off2") if order == "off-off" else ("off", "on")
                for name in names:
                    self.assertEqual(
                        comparison[f"{name}_admission_p95_us"],
                        report["arms"][name]["summary"]["admission_p95_us"],
                    )
                self.assertEqual(
                    comparison["admission_p95_change_us"],
                    comparison[f"{names[1]}_admission_p95_us"]
                    - comparison[f"{names[0]}_admission_p95_us"],
                )

    def test_requires_unique_leases_and_admission_measurements(self):
        report = valid_report()
        rows = report["arms"]["on"]["samples"]
        self.assertEqual(TOP.summarize_arm(rows)["admission_p95_us"], 875)
        rows[1]["lease_id"] = rows[0]["lease_id"]
        del rows[1]["admission_us"]
        self.assertIn("distinct_managed_leases", TOP.missing_evidence(report))
        self.assertIn("admission_timing", TOP.missing_evidence(report))

    def test_missing_evidence_and_limits_detect_each_contract(self):
        self.assertEqual(TOP.missing_evidence(valid_report()), [])
        self.assertEqual(TOP.limit_failures(valid_report()), [])
        mutations = {
            "off_missing": (lambda r: r["arms"]["off"]["samples"].pop(), "off_samples"),
            "on_missing": (lambda r: r["arms"]["on"]["samples"].pop(), "on_samples"),
            "duplicate_session": (
                lambda r: r["arms"]["on"]["samples"][0].__setitem__(
                    "session", r["arms"]["off"]["samples"][0]["session"]
                ),
                "sessions_not_distinct",
            ),
            "comparison_missing": (lambda r: r.__setitem__("comparison", None), "comparison"),
            "comparison_nan": (
                lambda r: r["comparison"].__setitem__("p95_overhead_ms", float("nan")),
                "comparison",
            ),
            "tui_missing": (lambda r: r.__setitem__("tui", None), "tui"),
            "tui_output_zero": (
                lambda r: r["tui"].__setitem__("output_bytes", 0), "tui_output"
            ),
            "tui_rss_missing": (lambda r: r["tui"].__setitem__("rss_peak_mib", None), "tui_rss"),
            "tui_cpu_missing": (lambda r: r["tui"].__setitem__("cpu_pct", None), "tui_cpu"),
            "tui_stop_terminated": (
                lambda r: r["tui"]["stop"].__setitem__("mode", "terminated"), "tui_stop"
            ),
            "tui_stop_code": (
                lambda r: r["tui"]["stop"].__setitem__("exit_code", 9), "tui_stop"
            ),
            "cleanup_missing": (lambda r: r.__setitem__("cleanup", None), "cleanup"),
            "cleanup_errors": (
                lambda r: r["cleanup"].__setitem__("errors", ["boom"]), "cleanup_errors"
            ),
            "daemon_missing": (lambda r: r.__setitem__("daemon", None), "daemon"),
        }
        for label, (mutate, expected) in mutations.items():
            with self.subTest(label=label):
                report = copy.deepcopy(valid_report())
                mutate(report)
                missing = TOP.missing_evidence(report)
                self.assertTrue(
                    any(item == expected or item.startswith(expected + ":") for item in missing),
                    f"{expected!r} not in {missing!r}",
                )

    def test_missing_each_arm_remains_detected_after_fixing_the_other(self):
        report = copy.deepcopy(valid_report())
        report["arms"]["off"]["samples"].pop()
        missing = TOP.missing_evidence(report)
        self.assertTrue(any(item.startswith("off_samples") for item in missing))
        self.assertFalse(any(item.startswith("on_samples") for item in missing))
        fill_report(report)
        report["arms"]["on"]["samples"].pop()
        missing = TOP.missing_evidence(report)
        self.assertTrue(any(item.startswith("on_samples") for item in missing))
        self.assertFalse(any(item.startswith("off_samples") for item in missing))

    def test_compare_arms_reports_per_arm_missing_and_duplicate_indices(self):
        off = make_arm_rows("off", [10, 20, 30])
        on = make_arm_rows("on", [11, 21, 31])
        off[2]["index"] = 1
        comparison = TOP.compare_arms(off, on)
        self.assertEqual(comparison["off_duplicate_indices"], [1])
        self.assertEqual(comparison["on_duplicate_indices"], [])
        self.assertEqual(comparison["off_missing_indices"], [3])
        self.assertEqual(comparison["on_missing_indices"], [])
        self.assertEqual(comparison["missing_pairs"], [3])
        off = make_arm_rows("off", [10, 20, 30])
        on = make_arm_rows("on", [11, 21, 31])
        on[2]["index"] = 1
        comparison = TOP.compare_arms(off, on)
        self.assertEqual(comparison["off_duplicate_indices"], [])
        self.assertEqual(comparison["on_duplicate_indices"], [1])
        self.assertEqual(comparison["off_missing_indices"], [])
        self.assertEqual(comparison["on_missing_indices"], [3])
        self.assertEqual(comparison["missing_pairs"], [3])

    def test_missing_evidence_detects_missing_indices_per_arm_independently(self):
        base = configured_report(3, "on-off")
        self.assertEqual(TOP.missing_evidence(base), [])
        off_missing = copy.deepcopy(base)
        off_missing["arms"]["off"]["samples"].pop(1)
        missing = TOP.missing_evidence(off_missing)
        self.assertIn("off_samples:2/3", missing)
        self.assertIn("off_indices:missing=[2],extra=[],invalid=0", missing)
        self.assertFalse(any(item.startswith("on_") for item in missing))
        on_missing = copy.deepcopy(base)
        on_missing["arms"]["on"]["samples"].pop(1)
        missing = TOP.missing_evidence(on_missing)
        self.assertIn("on_samples:2/3", missing)
        self.assertIn("on_indices:missing=[2],extra=[],invalid=0", missing)
        self.assertFalse(any(item.startswith("off_") for item in missing))
        shifted = copy.deepcopy(base)
        shifted["arms"]["off"]["samples"][2]["index"] = 4
        missing = TOP.missing_evidence(shifted)
        self.assertIn("off_indices:missing=[3],extra=[4],invalid=0", missing)
        self.assertNotIn("off_samples:3/3", missing)

    def test_missing_evidence_detects_duplicate_indices_per_arm_independently(self):
        base = configured_report(3, "on-off")
        for arm in ("off", "on"):
            with self.subTest(arm=arm):
                report = copy.deepcopy(base)
                rows = report["arms"][arm]["samples"]
                rows[2]["index"] = rows[0]["index"]
                missing = TOP.missing_evidence(report)
                self.assertIn(f"{arm}_duplicate_indices:[1]", missing)
                self.assertIn(f"{arm}_indices:missing=[3],extra=[],invalid=0", missing)
                self.assertEqual(TOP.summarize_arm(rows)["duplicate_indices"], [1])
                other = "on" if arm == "off" else "off"
                self.assertFalse(any(item.startswith(f"{other}_") for item in missing))

    def test_off_off_missing_and_malformed_evidence_fails_closed(self):
        base = configured_report(3, "off-off")
        self.assertEqual(TOP.missing_evidence(base), [])
        self.assertEqual(TOP.limit_failures(base), [])
        with_tui = copy.deepcopy(base)
        with_tui["tui"] = copy.deepcopy(valid_report()["tui"])
        self.assertEqual(TOP.missing_evidence(with_tui), [])

        cases = {
            "missing_off2_sample": (
                lambda r: r["arms"]["off2"]["samples"].pop(),
                "off2_samples",
            ),
            "missing_off2_arm": (
                lambda r: r["arms"].pop("off2"),
                "off2_samples",
            ),
            "malformed_off2_samples": (
                lambda r: r["arms"]["off2"].__setitem__("samples", "bad"),
                "off2_samples",
            ),
            "malformed_arms": (
                lambda r: r.__setitem__("arms", None),
                "arms",
            ),
            "non_dict_sample_row": (
                lambda r: r["arms"]["off2"]["samples"].append("bad"),
                "malformed_rows",
            ),
            "malformed_off2_summary": (
                lambda r: r["arms"]["off2"].__setitem__("summary", None),
                "off2_summary",
            ),
            "malformed_admission": (
                lambda r: r["arms"]["off2"]["samples"][0].__setitem__(
                    "admission_us", "bad"
                ),
                "admission_timing",
            ),
            "duplicate_lease": (
                lambda r: r["arms"]["off2"]["samples"][0].__setitem__(
                    "lease_id", r["arms"]["off"]["samples"][0]["lease_id"]
                ),
                "distinct_managed_leases",
            ),
            "elapsed_timing_source": (
                lambda r: r["arms"]["off2"]["samples"][0].__setitem__(
                    "timing_source", "elapsed"
                ),
                "distinct_managed_leases",
            ),
            "duplicate_session": (
                lambda r: r["arms"]["off2"]["samples"][0].__setitem__(
                    "session", r["arms"]["off"]["samples"][0]["session"]
                ),
                "sessions_not_distinct",
            ),
            "duplicate_label": (
                lambda r: r["arms"]["off2"]["samples"][0].__setitem__(
                    "label", r["arms"]["off"]["samples"][0]["label"]
                ),
                "labels_not_distinct",
            ),
            "malformed_latency": (
                lambda r: r["arms"]["off2"]["samples"][0].__setitem__(
                    "latency_ms", None
                ),
                "latency_timing",
            ),
            "comparison_missing_off2_admission": (
                lambda r: r["comparison"].pop("off2_admission_p95_us"),
                "comparison:",
            ),
            "comparison_nan_admission": (
                lambda r: r["comparison"].__setitem__(
                    "off_admission_p95_us", float("nan")
                ),
                "comparison:",
            ),
            "comparison_missing_admission_change": (
                lambda r: r["comparison"].pop("admission_p95_change_us"),
                "comparison:",
            ),
            "comparison_bad_pairs": (
                lambda r: r["comparison"].__setitem__("pairs", 2),
                "comparison:",
            ),
            "comparison_malformed_deltas": (
                lambda r: r["comparison"].__setitem__("paired_deltas_ms", "bad"),
                "comparison:",
            ),
            "comparison_missing": (
                lambda r: r.__setitem__("comparison", None),
                "comparison",
            ),
            "malformed_limits": (
                lambda r: r["limits"].__setitem__("sample_pairs", "3"),
                "limits:",
            ),
            "mismatched_limits_order": (
                lambda r: r["limits"].__setitem__("order", "off-on"),
                "limits:",
            ),
            "mismatched_arm_order": (
                lambda r: r.__setitem__("arm_order", ["off2", "off"]),
                "arm_order",
            ),
            "malformed_tui": (
                lambda r: r.__setitem__("tui", "bad"),
                "tui",
            ),
            "malformed_cleanup": (
                lambda r: r.__setitem__("cleanup", {}),
                "cleanup_errors",
            ),
            "malformed_daemon": (
                lambda r: r.__setitem__("daemon", "bad"),
                "daemon",
            ),
        }
        for label, (mutate, expected) in cases.items():
            with self.subTest(label=label):
                report = copy.deepcopy(base)
                mutate(report)
                missing = TOP.missing_evidence(report)
                self.assertTrue(
                    any(
                        item == expected or item.startswith(expected)
                        for item in missing
                    ),
                    f"{expected!r} not in {missing!r}",
                )
                if label.startswith(("missing_off2", "malformed_off2")):
                    self.assertFalse(any(item.startswith("on_") for item in missing))

    def test_off_off_missing_each_arm_reported_independently(self):
        base = configured_report(3, "off-off")
        for arm in ("off", "off2"):
            with self.subTest(arm=arm):
                report = copy.deepcopy(base)
                report["arms"][arm]["samples"].pop()
                missing = TOP.missing_evidence(report)
                self.assertIn(f"{arm}_samples:2/3", missing)
                other = "off2" if arm == "off" else "off"
                self.assertFalse(any(item.startswith(f"{other}_") for item in missing))

    def test_missing_evidence_accepts_thirty_pairs(self):
        report = configured_report(30, "on-off")
        self.assertEqual(report["limits"]["sample_pairs"], 30)
        self.assertEqual(len(report["arms"]["off"]["samples"]), 30)
        self.assertEqual(len(report["arms"]["on"]["samples"]), 30)
        self.assertEqual(TOP.missing_evidence(report), [])

    def test_limits_boundary_passes_and_excess_fails_independently(self):
        report = valid_report()
        report["comparison"]["p95_overhead_ms"] = TOP.LIMIT_P95_OVERHEAD_MS
        report["tui"]["rss_peak_mib"] = TOP.LIMIT_TUI_RSS_MIB
        report["tui"]["cpu_pct"] = TOP.LIMIT_TUI_CPU_PCT
        self.assertEqual(TOP.limit_failures(report), [])
        cases = {
            "p95": (
                lambda r: r["comparison"].__setitem__(
                    "p95_overhead_ms", TOP.LIMIT_P95_OVERHEAD_MS + 0.1
                ),
                "p95_overhead_ms",
            ),
            "rss": (
                lambda r: r["tui"].__setitem__("rss_peak_mib", TOP.LIMIT_TUI_RSS_MIB + 0.1),
                "rss_peak_mib",
            ),
            "cpu": (
                lambda r: r["tui"].__setitem__("cpu_pct", TOP.LIMIT_TUI_CPU_PCT + 0.1),
                "cpu_pct",
            ),
        }
        for label, (mutate, expected) in cases.items():
            with self.subTest(label=label):
                bad = copy.deepcopy(report)
                mutate(bad)
                failures = TOP.limit_failures(bad)
                self.assertEqual(len(failures), 1)
                self.assertIn(expected, failures[0])
        missing = copy.deepcopy(valid_report())
        missing["comparison"]["p95_overhead_ms"] = None
        missing["tui"]["rss_peak_mib"] = None
        missing["tui"]["cpu_pct"] = None
        self.assertEqual(TOP.limit_failures(missing), [])


class SamplingTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_sample_job_prefers_valid_trace(self):
        ctx = make_ctx(self.root)
        calls = []

        def launch(ctx_arg, label, session, lock, workload, trace_file):
            calls.append((label, session, lock, workload, trace_file))
            trace_file.write_text(
                json.dumps(make_trace(lease_id="tc_trace01", client_finished_ms=87)),
                encoding="utf-8",
            )
            return {
                "label": label,
                "started_at": 10.0,
                "finished_at": 10.5,
                "log_path": ctx_arg.out / "logs" / f"{label}.log",
            }

        with mock.patch.object(TOP, "launch_client", side_effect=launch), \
                mock.patch.object(TOP, "wait_client", return_value=0) as wait:
            sample = TOP.sample_job(ctx, "off", 1)
        wait.assert_called_once()
        label, session, lock, workload, _ = calls[0]
        self.assertEqual(label, "off-01")
        self.assertEqual(session, "top-overhead-off-1")
        self.assertIsNone(lock)
        self.assertIn("time.sleep", " ".join(workload))
        self.assertEqual(sample["timing_source"], "trace")
        self.assertEqual(sample["latency_ms"], 87.0)
        self.assertEqual(sample["lease_id"], "tc_trace01")
        self.assertEqual(sample["elapsed_ms"], 500.0)
        self.assertNotIn("trace_error", sample)

    def test_sample_job_records_distinct_off_and_off2_labels_sessions_traces(self):
        ctx = make_ctx(self.root)
        calls = []

        def launch(ctx_arg, label, session, lock, workload, trace_file):
            calls.append((label, session, trace_file))
            trace_file.write_text(
                json.dumps(
                    make_trace(
                        lease_id=f"tc_{len(calls):08d}",
                        client_finished_ms=80 + len(calls),
                    )
                ),
                encoding="utf-8",
            )
            return {
                "label": label,
                "started_at": 10.0,
                "finished_at": 10.5,
                "log_path": ctx_arg.out / "logs" / f"{label}.log",
            }

        with mock.patch.object(TOP, "launch_client", side_effect=launch), \
                mock.patch.object(TOP, "wait_client", return_value=0):
            first = TOP.sample_job(ctx, "off", 1)
            second = TOP.sample_job(ctx, "off2", 1)
        self.assertEqual(first["label"], "off-01")
        self.assertEqual(second["label"], "off2-01")
        self.assertEqual(first["session"], "top-overhead-off-1")
        self.assertEqual(second["session"], "top-overhead-off2-1")
        self.assertNotEqual(first["session"], second["session"])
        self.assertNotEqual(first["trace_file"], second["trace_file"])
        self.assertEqual(first["timing_source"], "trace")
        self.assertEqual(second["timing_source"], "trace")
        self.assertNotEqual(first["lease_id"], second["lease_id"])
        self.assertEqual(len({call[2] for call in calls}), 2)

    def test_sample_job_labels_elapsed_when_trace_missing_or_invalid(self):
        for write_contents in (None, "{}"):
            with self.subTest(write_contents=write_contents), \
                    tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                ctx = make_ctx(root)

                def launch(ctx_arg, label, session, lock, workload, trace_file,
                           contents=write_contents):
                    if contents is not None:
                        trace_file.write_text(contents, encoding="utf-8")
                    return {
                        "label": label,
                        "started_at": 10.0,
                        "finished_at": 10.25,
                        "log_path": ctx_arg.out / "logs" / f"{label}.log",
                    }

                with mock.patch.object(TOP, "launch_client", side_effect=launch), \
                        mock.patch.object(TOP, "wait_client", return_value=0):
                    sample = TOP.sample_job(ctx, "on", 2)
                self.assertEqual(sample["timing_source"], "elapsed")
                self.assertEqual(sample["latency_ms"], 250.0)
                self.assertEqual(sample["elapsed_ms"], 250.0)
                self.assertNotIn("lease_id", sample)
                self.assertTrue(sample["trace_error"])

    def test_sample_job_requires_zero_exit(self):
        ctx = make_ctx(self.root)
        record = {
            "label": "off-01",
            "started_at": 1.0,
            "finished_at": 1.2,
            "log_path": ctx.out / "logs" / "off-01.log",
        }
        with mock.patch.object(TOP, "launch_client", return_value=record), \
                mock.patch.object(TOP, "wait_client", return_value=7), \
                self.assertRaises(TOP.CheckFailure):
            TOP.sample_job(ctx, "off", 1)

    def test_sample_on_arm_records_partial_rows_and_closes_pty_on_error(self):
        ctx = make_ctx(self.root)
        report = {
            "arms": {
                "off": {"samples": [], "summary": None},
                "on": {"samples": [], "summary": None},
            },
            "tui": None,
        }
        drain = TOP.BoundedDrain()
        drain.feed(b"snapshot\n")
        top = {
            "process": FakeProcess(pid=99),
            "argv": ["binary", "top"],
            "log_path": self.root / "tui-stderr.log",
            "log_file": "tui-stderr.log",
            "drain": drain,
        }
        readings = iter([
            (1.0, {"cpu_ticks": 10, "rss_kib": 1024}, None),
            (2.0, {"cpu_ticks": 20, "rss_kib": 2048}, None),
        ])
        rows = make_arm_rows("on", [10.0])
        with mock.patch.object(TOP, "start_tui", return_value=top), \
                mock.patch.object(TOP, "wait_for_tui_output"), \
                mock.patch.object(TOP, "read_tui_usage", side_effect=lambda pid: next(readings)), \
                mock.patch.object(TOP, "sample_job", side_effect=[rows[0], TOP.SmokeTimeout("boom")]), \
                mock.patch.object(TOP, "stop_tui", return_value={"mode": "ctrl-c", "exit_code": 0}) as stop, \
                mock.patch.object(TOP, "close_tui_pty") as close, \
                self.assertRaises(TOP.SmokeTimeout):
            TOP.sample_on_arm(ctx, report)
        stop.assert_called_once_with(top)
        close.assert_called_once_with(top)
        self.assertEqual(len(report["arms"]["on"]["samples"]), 1)
        self.assertEqual(report["arms"]["on"]["summary"]["count"], 1)
        self.assertIsNotNone(report["tui"])
        self.assertEqual(report["tui"]["output_bytes"], 9)
        self.assertEqual(report["tui"]["rss_peak_mib"], 2.0)
        self.assertEqual(report["tui"]["stop"]["mode"], "ctrl-c")

    def test_sample_on_arm_uses_configured_pairs_and_closes_pty(self):
        ctx = make_ctx(self.root)
        pairs = 3
        report = {
            "order": "on-off",
            "limits": TOP.limits(pairs, "on-off"),
            "arms": {
                "off": {"samples": [], "summary": None},
                "on": {"samples": [], "summary": None},
            },
            "tui": None,
        }
        drain = TOP.BoundedDrain()
        drain.feed(b"snapshot\n")
        top = {
            "process": FakeProcess(pid=99),
            "argv": ["binary", "top"],
            "log_path": self.root / "tui-stderr.log",
            "log_file": "tui-stderr.log",
            "drain": drain,
        }
        rows = make_arm_rows("on", [10.0, 11.0, 12.0])
        readings = [
            (float(index), {"cpu_ticks": 10 * index, "rss_kib": 1024 * index}, None)
            for index in range(1, pairs + 2)
        ]
        with mock.patch.object(TOP, "start_tui", return_value=top), \
                mock.patch.object(TOP, "wait_for_tui_output"), \
                mock.patch.object(TOP, "read_tui_usage", side_effect=readings), \
                mock.patch.object(TOP, "sample_job", side_effect=rows) as sample, \
                mock.patch.object(
                    TOP, "stop_tui", return_value={"mode": "ctrl-c", "exit_code": 0}
                ) as stop, \
                mock.patch.object(TOP, "close_tui_pty") as close:
            result = TOP.sample_on_arm(ctx, report)
        self.assertEqual(
            [call.args for call in sample.call_args_list],
            [(ctx, "on", 1), (ctx, "on", 2), (ctx, "on", 3)],
        )
        self.assertEqual(result, rows)
        self.assertEqual(report["arms"]["on"]["summary"]["count"], 3)
        self.assertEqual(report["tui"]["output_bytes"], 9)
        self.assertEqual(report["tui"]["samples"], 4)
        stop.assert_called_once_with(top)
        close.assert_called_once_with(top)

    def test_stop_tui_paths_for_ctrl_c_q_terminate_and_already_exited(self):
        top = {
            "process": ScriptedProcess([0]),
            "master_fd": 7,
        }
        with mock.patch.object(TOP.os, "write", side_effect=lambda fd, data: len(data)) as write:
            stop = TOP.stop_tui(top)
        self.assertEqual(stop, {"mode": "ctrl-c", "exit_code": 0})
        self.assertEqual([call.args[1] for call in write.call_args_list], [b"\x03"])

        top = {"process": ScriptedProcess(["timeout", 0]), "master_fd": 7}
        with mock.patch.object(TOP.os, "write", side_effect=lambda fd, data: len(data)) as write:
            stop = TOP.stop_tui(top)
        self.assertEqual(stop, {"mode": "q", "exit_code": 0})
        self.assertEqual(
            [call.args[1] for call in write.call_args_list], [b"\x03", b"q"]
        )

        top = {"process": ScriptedProcess(["timeout", "timeout"]), "master_fd": 7}
        with mock.patch.object(TOP.os, "write", side_effect=lambda fd, data: len(data)), \
                mock.patch.object(TOP, "terminate_process", return_value=-signal.SIGKILL) as term:
            stop = TOP.stop_tui(top)
        self.assertEqual(stop, {"mode": "terminated", "exit_code": -signal.SIGKILL})
        term.assert_called_once()
        self.assertEqual(top["client_exit"], -signal.SIGKILL)

        top = {"process": FakeProcess(returncode=4), "master_fd": 7}
        with mock.patch.object(TOP.os, "write") as write:
            stop = TOP.stop_tui(top)
        self.assertEqual(stop, {"mode": "already-exited", "exit_code": 4})
        write.assert_not_called()

    def test_wait_for_tui_output_rejects_early_exit_and_timeout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ctx = make_ctx(root)
            log = root / "tui-stderr.log"
            log.write_text("startup error\n", encoding="utf-8")
            dead = {
                "process": FakeProcess(returncode=4),
                "log_path": log,
                "drain": TOP.BoundedDrain(),
            }
            with self.assertRaises(TOP.ContentionError):
                TOP.wait_for_tui_output(ctx, dead)
            silent = {
                "process": FakeProcess(),
                "log_path": log,
                "drain": TOP.BoundedDrain(),
            }
            with mock.patch.object(TOP, "TOP_STARTUP_SECS", 0.05), \
                    self.assertRaises(TOP.ContentionError):
                TOP.wait_for_tui_output(ctx, silent)


class MainIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.binary = self.root / "binary"
        self.binary.write_text("fixture\n", encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def test_main_guards_before_load_and_writes_pass_evidence(self):
        out = self.root / "pass-out"
        events = []

        def guard():
            events.append("guard")

        def fake_smoke(args, report):
            events.append("load")
            fill_report(report)

        with mock.patch.object(TOP.bench_limits, "guard_harness", side_effect=guard), \
                mock.patch.object(TOP.bench_limits, "guarded", return_value=False), \
                mock.patch.object(TOP, "execute_smoke", side_effect=fake_smoke), \
                mock.patch.object(TOP.signal, "signal"), \
                contextlib.redirect_stdout(io.StringIO()) as output:
            code = TOP.main(["--binary", str(self.binary), "--out", str(out)])
        self.assertEqual(events, ["guard", "load"])
        self.assertEqual(code, 0)
        evidence = read_json(out / "evidence.json")
        self.assertEqual(evidence["status"], "PASS")
        self.assertEqual(evidence["missing_evidence"], [])
        self.assertEqual(evidence["limit_failures"], [])
        self.assertIn("limits", evidence)
        self.assertIsNone(evidence["error"])
        summary = parse_json_text(output.getvalue().strip().splitlines()[-1])
        self.assertEqual(summary["status"], "PASS")
        self.assertFalse((out / ".evidence.json.tmp").exists())

    def test_main_maps_check_failure_limit_and_missing_evidence(self):
        cases = [
            (
                "check",
                TOP.CheckFailure("assertion failed"),
                None,
                1,
                "FAIL",
            ),
            (
                "limit",
                None,
                "mutate_limit",
                1,
                "FAIL",
            ),
            (
                "missing",
                None,
                "mutate_missing",
                3,
                "INCOMPLETE",
            ),
        ]

        def mutate_limit(report):
            fill_report(report)
            report["tui"]["rss_peak_mib"] = TOP.LIMIT_TUI_RSS_MIB + 1.0

        def mutate_missing(report):
            fill_report(report)
            report["tui"]["output_bytes"] = 0

        mutations = {"mutate_limit": mutate_limit, "mutate_missing": mutate_missing}
        for label, exception, mutate, expected_code, expected_status in cases:
            if isinstance(mutate, str):
                mutate = mutations[mutate]
            with self.subTest(label=label):
                out = self.root / f"{label}-out"

                def fake_smoke(args, report, exception=exception, mutate=mutate):
                    if exception is not None:
                        raise exception
                    mutate(report)

                with mock.patch.object(TOP.bench_limits, "guard_harness"), \
                        mock.patch.object(TOP.bench_limits, "guarded", return_value=False), \
                        mock.patch.object(TOP, "execute_smoke", side_effect=fake_smoke), \
                        mock.patch.object(TOP.signal, "signal"), \
                        contextlib.redirect_stdout(io.StringIO()):
                    code = TOP.main(["--binary", str(self.binary), "--out", str(out)])
                self.assertEqual(code, expected_code)
                evidence = read_json(out / "evidence.json")
                self.assertEqual(evidence["status"], expected_status)
                if label == "check":
                    self.assertIn("assertion failed", evidence["error"])
                elif label == "limit":
                    self.assertTrue(evidence["limit_failures"])
                    self.assertEqual(evidence["missing_evidence"], [])
                else:
                    self.assertIn("tui_output", evidence["missing_evidence"])

    def test_timeout_writes_incomplete_evidence_and_cleans_private_or_shared_slice(self):
        for shared in (None, "tinycorgi_shared.slice"):
            with self.subTest(shared=shared):
                out = self.root / f"timeout-{shared or 'private'}"
                slice_name = shared or "tinycorgi_pb_fixture.slice"
                env = {
                    "TINYCORGI_SLICE": slice_name,
                    "TINYCORGI_SOCKET": str(self.root / "ipc"),
                }
                daemon_process = FakeProcess(terminate_code=0)
                daemon_log = FakeLog()
                with mock.patch.object(TOP.bench_limits, "guard_harness"), \
                        mock.patch.object(TOP.bench_limits, "guarded", return_value=False), \
                        mock.patch.object(TOP, "shared_slice_name", return_value=shared), \
                        mock.patch.object(TOP, "prepare_env", return_value=env), \
                        mock.patch.object(TOP.bench_limits, "guard_slice") as guard, \
                        mock.patch.object(TOP.bench_limits, "stop_drained_slice") as stop, \
                        mock.patch.object(
                            TOP,
                            "start_daemon",
                            return_value={
                                "process": daemon_process,
                                "log": daemon_log,
                                "log_path": out / "daemon.log",
                                "started_at": 0.0,
                            },
                        ), \
                        mock.patch.object(
                            TOP, "sample_job", side_effect=TOP.SmokeTimeout("fixture deadline")
                        ), \
                        mock.patch.object(TOP.signal, "signal"), \
                        contextlib.redirect_stdout(io.StringIO()):
                    code = TOP.main(["--binary", str(self.binary), "--out", str(out)])
                self.assertEqual(code, 3)
                guard.assert_called_once_with(slice_name)
                stop.assert_called_once_with(slice_name)
                evidence = read_json(out / "evidence.json")
                self.assertEqual(evidence["status"], "INCOMPLETE")
                self.assertTrue(evidence["timed_out"])
                self.assertIn("fixture deadline", evidence["error"])
                self.assertEqual(evidence["error_stage"], "off_arm")
                self.assertEqual(evidence["slice"], slice_name)
                self.assertEqual(evidence["shared_slice"], shared is not None)
                self.assertTrue(evidence["cleanup"]["slice_stopped"])
                self.assertEqual(evidence["cleanup"]["daemon_exit"], 0)
                self.assertEqual(evidence["cleanup"]["errors"], [])
                self.assertEqual(daemon_process.terminate_calls, 1)
                self.assertEqual(daemon_log.closed, 1)
                self.assertFalse((out / ".evidence.json.tmp").exists())

    def test_execute_smoke_sets_comparison_when_both_arms_complete(self):
        out = self.root / "smoke-out"
        args = TOP.parse_args(["--binary", str(self.binary), "--out", str(out)])
        out.mkdir()
        report = TOP.new_report(args, "digest")
        env = {"TINYCORGI_SLICE": "tinycorgi_pb_fixture.slice"}
        off_rows = make_arm_rows("off", [10.0] * TOP.PAIRS)
        on_rows = make_arm_rows("on", [12.0] * TOP.PAIRS)
        with mock.patch.object(TOP, "shared_slice_name", return_value=None), \
                mock.patch.object(TOP, "prepare_env", return_value=env), \
                mock.patch.object(TOP.bench_limits, "guard_slice") as guard, \
                mock.patch.object(TOP.bench_limits, "stop_drained_slice") as stop, \
                mock.patch.object(
                    TOP,
                    "start_daemon",
                    return_value={
                        "process": FakeProcess(terminate_code=0),
                        "log": FakeLog(),
                        "log_path": out / "daemon.log",
                        "started_at": 0.0,
                    },
                ), \
                mock.patch.object(TOP, "sample_job", side_effect=off_rows), \
                mock.patch.object(TOP, "sample_on_arm") as on_arm:
            def run_on_arm(ctx, current):
                current["arms"]["on"]["samples"].extend(on_rows)
                current["arms"]["on"]["summary"] = TOP.summarize_arm(on_rows)

            on_arm.side_effect = run_on_arm
            TOP.execute_smoke(args, report)
        guard.assert_called_once_with(env["TINYCORGI_SLICE"])
        stop.assert_called_once_with(env["TINYCORGI_SLICE"])
        self.assertEqual(report["stage"], "cleanup")
        self.assertEqual(report["arms"]["off"]["summary"]["count"], TOP.PAIRS)
        self.assertEqual(report["arms"]["on"]["summary"]["count"], TOP.PAIRS)
        self.assertEqual(report["comparison"]["p95_overhead_ms"], 2.0)
        self.assertEqual(report["cleanup"]["daemon_exit"], 0)
        self.assertTrue(report["cleanup"]["slice_stopped"])
    def test_execute_smoke_honors_order_pairs_trace_and_cleanup(self):
        cases = (("off-on", 5), ("on-off", 30), ("on-off", 1), ("off-on", 50))
        for order, pairs in cases:
            with self.subTest(order=order, pairs=pairs):
                out = self.root / f"smoke-{order}-{pairs}"
                args = TOP.parse_args(
                    [
                        "--binary",
                        str(self.binary),
                        "--out",
                        str(out),
                        "--pairs",
                        str(pairs),
                        "--order",
                        order,
                    ]
                )
                out.mkdir()
                report = TOP.new_report(args, "digest")
                env = {"TINYCORGI_SLICE": "tinycorgi_pb_fixture.slice"}
                off_rows = make_arm_rows(
                    "off", [10.0 + index for index in range(pairs)]
                )
                on_rows = make_arm_rows("on", [12.0 + index for index in range(pairs)])
                events = []

                def fake_job(ctx, arm, index, off_rows=off_rows, events=events):
                    events.append((arm, index))
                    return dict(off_rows[index - 1])

                def fake_on_arm(ctx, current, on_rows=on_rows, events=events):
                    for index, row in enumerate(on_rows, start=1):
                        events.append(("on", index))
                        current["arms"]["on"]["samples"].append(dict(row))
                        current["arms"]["on"]["summary"] = TOP.summarize_arm(
                            current["arms"]["on"]["samples"]
                        )
                    current["tui"] = copy.deepcopy(valid_report()["tui"])

                expected = [
                    (arm, index)
                    for arm in order.split("-")
                    for index in range(1, pairs + 1)
                ]
                with mock.patch.object(TOP, "shared_slice_name", return_value=None), \
                        mock.patch.object(TOP, "prepare_env", return_value=env), \
                        mock.patch.object(TOP.bench_limits, "guard_slice") as guard, \
                        mock.patch.object(TOP.bench_limits, "stop_drained_slice") as stop, \
                        mock.patch.object(
                            TOP,
                            "start_daemon",
                            return_value={
                                "process": FakeProcess(terminate_code=0),
                                "log": FakeLog(),
                                "log_path": out / "daemon.log",
                                "started_at": 0.0,
                            },
                        ), \
                        mock.patch.object(TOP, "sample_job", side_effect=fake_job), \
                        mock.patch.object(TOP, "sample_on_arm", side_effect=fake_on_arm):
                    TOP.execute_smoke(args, report)
                self.assertEqual(events, expected)
                self.assertEqual(report["order"], order)
                self.assertEqual(report["limits"]["sample_pairs"], pairs)
                self.assertEqual(report["arms"]["off"]["summary"]["count"], pairs)
                self.assertEqual(report["arms"]["on"]["summary"]["count"], pairs)
                self.assertEqual(report["comparison"]["pairs"], pairs)
                self.assertEqual(report["comparison"]["p95_overhead_ms"], 2.0)
                self.assertEqual(report["comparison"]["paired_deltas_ms"], [2.0] * pairs)
                self.assertEqual(report["comparison"]["missing_pairs"], [])
                self.assertEqual(TOP.missing_evidence(report), [])
                guard.assert_called_once_with(env["TINYCORGI_SLICE"])
                stop.assert_called_once_with(env["TINYCORGI_SLICE"])
                self.assertEqual(report["cleanup"]["errors"], [])

    def test_execute_smoke_off_off_runs_equal_blocks_without_tui_and_cleans(self):
        out = self.root / "aa-smoke"
        args = TOP.parse_args(
            [
                "--binary",
                str(self.binary),
                "--out",
                str(out),
                "--pairs",
                "3",
                "--order",
                "off-off",
            ]
        )
        out.mkdir()
        report = TOP.new_report(args, "digest")
        env = {"TINYCORGI_SLICE": "tinycorgi_pb_fixture.slice"}
        off_rows = make_arm_rows("off", [10.0, 11.0, 12.0])
        off2_rows = make_arm_rows("off2", [11.0, 12.0, 14.0])
        events = []

        def fake_job(ctx, arm, index):
            events.append((arm, index))
            rows = off_rows if arm == "off" else off2_rows
            return dict(rows[index - 1])

        daemon_process = FakeProcess(terminate_code=0)
        daemon_log = FakeLog()
        with mock.patch.object(TOP, "shared_slice_name", return_value=None), \
                mock.patch.object(TOP, "prepare_env", return_value=env), \
                mock.patch.object(TOP.bench_limits, "guard_slice") as guard, \
                mock.patch.object(TOP.bench_limits, "stop_drained_slice") as stop, \
                mock.patch.object(
                    TOP,
                    "start_daemon",
                    return_value={
                        "process": daemon_process,
                        "log": daemon_log,
                        "log_path": out / "daemon.log",
                        "started_at": 0.0,
                    },
                ), \
                mock.patch.object(TOP, "sample_job", side_effect=fake_job), \
                mock.patch.object(TOP, "start_tui") as start_tui, \
                mock.patch.object(TOP, "sample_on_arm") as sample_on_arm:
            TOP.execute_smoke(args, report)
        start_tui.assert_not_called()
        sample_on_arm.assert_not_called()
        self.assertEqual(
            events,
            [
                ("off", 1),
                ("off", 2),
                ("off", 3),
                ("off2", 1),
                ("off2", 2),
                ("off2", 3),
            ],
        )
        self.assertEqual(set(report["arms"]), {"off", "off2"})
        self.assertEqual(report["arms"]["off"]["summary"]["count"], 3)
        self.assertEqual(report["arms"]["off2"]["summary"]["count"], 3)
        self.assertEqual(report["arms"]["off2"]["samples"][0]["label"], "off2-01")
        self.assertEqual(
            report["arms"]["off2"]["samples"][0]["session"],
            "top-overhead-off2-1",
        )
        self.assertIsNone(report["tui"])
        comparison = report["comparison"]
        self.assertEqual(comparison["arm_a"], "off")
        self.assertEqual(comparison["arm_b"], "off2")
        self.assertEqual(comparison["pairs"], 3)
        self.assertEqual(comparison["off_p95_ms"], 12.0)
        self.assertEqual(comparison["off2_p95_ms"], 14.0)
        self.assertEqual(comparison["p95_overhead_ms"], 2.0)
        self.assertEqual(comparison["paired_deltas_ms"], [1.0, 1.0, 2.0])
        self.assertEqual(comparison["admission_p95_change_us"], 0)
        self.assertEqual(report["order"], "off-off")
        self.assertEqual(TOP.missing_evidence(report), [])
        self.assertEqual(TOP.limit_failures(report), [])
        self.assertEqual(report["cleanup"]["errors"], [])
        self.assertEqual(daemon_process.terminate_calls, 1)
        self.assertEqual(daemon_log.closed, 1)
        guard.assert_called_once_with(env["TINYCORGI_SLICE"])
        stop.assert_called_once_with(env["TINYCORGI_SLICE"])

    def test_main_off_off_aa_passes_without_tui_metrics(self):
        out = self.root / "aa-main-pass"
        data = configured_report(30, "off-off")

        def fake_smoke(args, report):
            report.update(copy.deepcopy(data))

        with mock.patch.object(TOP.bench_limits, "guard_harness"), \
                mock.patch.object(TOP.bench_limits, "guarded", return_value=False), \
                mock.patch.object(TOP, "execute_smoke", side_effect=fake_smoke), \
                mock.patch.object(TOP.signal, "signal"), \
                contextlib.redirect_stdout(io.StringIO()) as output:
            code = TOP.main(
                [
                    "--binary",
                    str(self.binary),
                    "--out",
                    str(out),
                    "--pairs",
                    "30",
                    "--order",
                    "off-off",
                ]
            )
        self.assertEqual(code, 0)
        evidence = read_json(out / "evidence.json")
        self.assertEqual(evidence["status"], "PASS")
        self.assertEqual(evidence["order"], "off-off")
        self.assertEqual(evidence["arm_order"], ["off", "off2"])
        self.assertEqual(evidence["limits"]["sample_pairs"], 30)
        self.assertEqual(evidence["limits"]["order"], "off-off")
        self.assertIsNone(evidence["tui"])
        self.assertEqual(evidence["missing_evidence"], [])
        self.assertEqual(evidence["limit_failures"], [])
        self.assertEqual(len(evidence["arms"]["off"]["samples"]), 30)
        self.assertEqual(len(evidence["arms"]["off2"]["samples"]), 30)
        self.assertEqual(evidence["comparison"]["off_admission_p95_us"], 875)
        self.assertEqual(evidence["comparison"]["off2_admission_p95_us"], 875)
        self.assertEqual(evidence["comparison"]["admission_p95_change_us"], 0)
        summary = parse_json_text(output.getvalue().strip().splitlines()[-1])
        self.assertEqual(summary["status"], "PASS")
        self.assertEqual(summary["order"], "off-off")
        self.assertIsNone(summary["tui_rss_peak_mib"])
        self.assertIsNone(summary["tui_cpu_pct"])

    def test_main_off_off_rejects_missing_or_malformed_evidence(self):
        cases = {
            "missing_off2_sample": lambda data: data["arms"]["off2"]["samples"].pop(),
            "missing_admission_comparison": lambda data: data["comparison"].pop(
                "off2_admission_p95_us"
            ),
            "malformed_comparison": lambda data: data.__setitem__(
                "comparison", "bad"
            ),
            "malformed_tui": lambda data: data.__setitem__("tui", "bad"),
            "malformed_arms": lambda data: data.__setitem__("arms", None),
        }
        for label, mutate in cases.items():
            with self.subTest(label=label):
                data = configured_report(3, "off-off")
                mutate(data)
                out = self.root / f"aa-bad-{label}"

                def fake_smoke(args, report, data=data):
                    report.update(copy.deepcopy(data))

                with mock.patch.object(TOP.bench_limits, "guard_harness"), \
                        mock.patch.object(
                            TOP.bench_limits, "guarded", return_value=False
                        ), \
                        mock.patch.object(TOP, "execute_smoke", side_effect=fake_smoke), \
                        mock.patch.object(TOP.signal, "signal"), \
                        contextlib.redirect_stdout(io.StringIO()):
                    code = TOP.main(
                        [
                            "--binary",
                            str(self.binary),
                            "--out",
                            str(out),
                            "--pairs",
                            "3",
                            "--order",
                            "off-off",
                        ]
                    )
                self.assertEqual(code, 3)
                evidence = read_json(out / "evidence.json")
                self.assertEqual(evidence["status"], "INCOMPLETE")
                self.assertTrue(evidence["missing_evidence"])
                self.assertIsNotNone(evidence["error"])

    def test_reversed_order_timeout_cleans_and_preserves_report_config(self):
        out = self.root / "reverse-timeout"
        args = [
            "--binary",
            str(self.binary),
            "--out",
            str(out),
            "--pairs",
            "2",
            "--order",
            "on-off",
        ]
        env = {"TINYCORGI_SLICE": "tinycorgi_pb_fixture.slice"}
        daemon_process = FakeProcess(terminate_code=0)
        daemon_log = FakeLog()
        with mock.patch.object(TOP.bench_limits, "guard_harness"), \
                mock.patch.object(TOP.bench_limits, "guarded", return_value=False), \
                mock.patch.object(TOP, "shared_slice_name", return_value=None), \
                mock.patch.object(TOP, "prepare_env", return_value=env), \
                mock.patch.object(TOP.bench_limits, "guard_slice") as guard, \
                mock.patch.object(TOP.bench_limits, "stop_drained_slice") as stop, \
                mock.patch.object(
                    TOP,
                    "start_daemon",
                    return_value={
                        "process": daemon_process,
                        "log": daemon_log,
                        "log_path": out / "daemon.log",
                        "started_at": 0.0,
                    },
                ), \
                mock.patch.object(
                    TOP, "sample_on_arm", side_effect=TOP.SmokeTimeout("reverse deadline")
                ), \
                mock.patch.object(TOP.signal, "signal"), \
                contextlib.redirect_stdout(io.StringIO()):
            code = TOP.main(args)
        self.assertEqual(code, 3)
        guard.assert_called_once_with(env["TINYCORGI_SLICE"])
        stop.assert_called_once_with(env["TINYCORGI_SLICE"])
        evidence = read_json(out / "evidence.json")
        self.assertEqual(evidence["status"], "INCOMPLETE")
        self.assertTrue(evidence["timed_out"])
        self.assertIn("reverse deadline", evidence["error"])
        self.assertEqual(evidence["error_stage"], "on_arm")
        self.assertEqual(evidence["order"], "on-off")
        self.assertEqual(evidence["arm_order"], ["on", "off"])
        self.assertEqual(evidence["limits"]["sample_pairs"], 2)
        self.assertEqual(evidence["limits"]["order"], "on-off")
        self.assertEqual(evidence["cleanup"]["errors"], [])
        self.assertEqual(daemon_process.terminate_calls, 1)
        self.assertEqual(daemon_log.closed, 1)
        self.assertFalse((out / ".evidence.json.tmp").exists())


if __name__ == "__main__":
    unittest.main()

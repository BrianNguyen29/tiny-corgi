#!/usr/bin/env python3
"""Tiny fake-fixture tests for soak-stages.py."""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("soak-stages.py")
SOAK_STATS = Path(__file__).with_name("soak-stats.py")
DRIVER_NAME = "soak-stages.py"

BENCH_LIMITS_STUB = '''\
import json
import os
from pathlib import Path


class ResourceLimit(RuntimeError):
    pass


def _log(event, **extra):
    path = os.environ.get("FAKE_GUARD_LOG")
    if path:
        with open(path, "a", encoding="utf-8") as stream:
            stream.write(json.dumps({"event": event, **extra}) + "\\n")


def guarded():
    return True


def guard_harness():
    _log("guard_harness")


def check_start_host():
    _log("check_start_host")
    if os.environ.get("FAKE_START_FAIL") == "1":
        raise ResourceLimit("fake 3 GiB preflight failed")


def check_host():
    path = os.environ.get("FAKE_HOST_COUNT")
    count = 0
    if path:
        try:
            count = int(Path(path).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            count = 0
        count += 1
        Path(path).write_text(str(count), encoding="utf-8")
    else:
        count = 1
    _log("check_host", count=count)
    limit = os.environ.get("FAKE_HOST_FAIL_AFTER")
    if limit and count >= int(limit):
        raise ResourceLimit("fake 2 GiB pressure stop")


def shared_slice():
    return None


def guard_slice(name):
    _log("guard_slice", name=name)


def stop_drained_slice(name):
    _log("stop_drained_slice", name=name)
'''

FAKE_LEASE_SOAK = '''\
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--seconds", required=True, type=int)
    parser.add_argument("--previous", type=Path)
    args = parser.parse_args()
    config = {}
    config_path = os.environ.get("FAKE_LEASE_SOAK_CONFIG")
    if config_path:
        config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    log_path = os.environ.get("FAKE_LEASE_SOAK_LOG")
    if log_path:
        with open(log_path, "a", encoding="utf-8") as stream:
            stream.write(json.dumps({
                "binary": str(args.binary.resolve()),
                "out": str(args.out),
                "seconds": args.seconds,
                "previous": str(args.previous.resolve()) if args.previous else None,
            }) + "\\n")
    if args.out.exists():
        print("out exists", file=os.sys.stderr)
        raise SystemExit(2)
    args.out.mkdir(mode=0o700)
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    reported_digest = config.get("digest_override", digest)
    requested = config.get("requested_override", args.seconds)
    guarded = config.get("guard", True)
    previous_checked = config.get("previous_checked", args.previous is not None)
    start = {
        "binary_sha256": reported_digest,
        "requested_seconds": requested,
        "guarded": guarded,
    }
    (args.out / "start.json").write_text(json.dumps(start), encoding="utf-8")
    delay = float(config.get("sleep_after_start", 0))
    if delay:
        time.sleep(delay)
    if config.get("exit_after_start") not in (None, 0):
        raise SystemExit(int(config["exit_after_start"]))
    if config.get("write_summary") is False:
        return
    count = int(config.get("cycle_count", 3))
    elapsed_last = float(config.get("last_cycle_elapsed", args.seconds + 0.5))
    elapsed_start = float(config.get("cycle_elapsed_start",
                                     max(0.1, elapsed_last - 2.0)))
    rows = []
    statuses = [5.0, 10.0, 20.0]
    for index in range(count):
        fraction = index / (count - 1) if count > 1 else 1.0
        elapsed = elapsed_start + (elapsed_last - elapsed_start) * fraction
        row = {
            "cycle": index + 1,
            "pid": 101 if index < 2 else 202,
            "client": "tinycorgi",
            "server": "tinycorgi",
            "elapsed_s": elapsed,
            "lease": f"tc_fixture_{args.seconds}_{index + 1:04x}",
            "status_ms": statuses[index % len(statuses)],
            "rss_kib": 4000 + index * 100,
            "fds": 12 + index,
        }
        mode = config.get("pid_mode", "all")
        if mode == "none":
            row.pop("pid")
        elif mode == "partial" and index == count - 1:
            row.pop("pid")
        rows.append(row)
    if config.get("corrupt_cycles"):
        text = "".join(json.dumps(row) + "\\n" for row in rows[:-1]) + "{truncated\\n"
        (args.out / "cycles.jsonl").write_text(text, encoding="utf-8")
        valid_rows = len(rows) - 1
    else:
        (args.out / "cycles.jsonl").write_text(
            "".join(json.dumps(row) + "\\n" for row in rows), encoding="utf-8")
        valid_rows = len(rows)
    ordered = sorted(row["status_ms"] for row in rows)
    rank = math.ceil(0.95 * len(ordered))
    p95 = ordered[max(1, rank) - 1] if ordered else 0.0
    summary = {
        "cycles": valid_rows,
        "elapsed_s": float(elapsed_last) + 0.25,
        "clock_ticks_per_sec": 100,
        "status_cli_p95_ms": config.get("p95_override", p95),
        "previous_binary_checked": previous_checked,
        "requested_seconds": requested,
        "binary_sha256": reported_digest,
        "guarded": guarded,
    }
    if config.get("summary_elapsed") is not None:
        summary["elapsed_s"] = config["summary_elapsed"]
    if config.get("summary_cycles") is not None:
        summary["cycles"] = config["summary_cycles"]
    (args.out / "summary.json").write_text(json.dumps(summary), encoding="utf-8")


if __name__ == "__main__":
    main()
'''


class SoakStagesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.class_scratch = tempfile.TemporaryDirectory()
        cls.class_root = Path(cls.class_scratch.name)
        cls.scripts = cls.class_root / "scripts"
        cls.scripts.mkdir(mode=0o700)
        shutil.copyfile(SCRIPT, cls.scripts / DRIVER_NAME)
        shutil.copyfile(SOAK_STATS, cls.scripts / "soak-stats.py")
        (cls.scripts / "bench_limits.py").write_text(BENCH_LIMITS_STUB, encoding="utf-8")
        (cls.scripts / "lease-soak.py").write_text(FAKE_LEASE_SOAK, encoding="utf-8")
        cls.driver = cls.scripts / DRIVER_NAME
        cls.binary = cls.class_root / "binary"
        cls.binary.write_bytes(b"tiny staged soak candidate fixture\n")
        cls.previous = cls.class_root / "previous"
        cls.previous.write_bytes(b"tiny previous binary fixture\n")
        cls.module = cls._load_driver_module()
        cls.templates = cls._build_templates()

    @classmethod
    def tearDownClass(cls):
        cls.class_scratch.cleanup()

    @classmethod
    def _load_driver_module(cls):
        sys.path.insert(0, str(cls.scripts))
        previous_limits = sys.modules.get("bench_limits")
        try:
            spec = importlib.util.spec_from_file_location("soak_stages_under_test",
                                                          cls.scripts / DRIVER_NAME)
            if spec is None or spec.loader is None:
                raise RuntimeError("cannot load soak-stages.py")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
        finally:
            sys.path.remove(str(cls.scripts))
            if previous_limits is None:
                sys.modules.pop("bench_limits", None)
            else:
                sys.modules["bench_limits"] = previous_limits
        return module

    @classmethod
    def _driver_env(cls, config_path=None, lease_log=None, guard_log=None, extra=None):
        env = os.environ.copy()
        for key in list(env):
            if key.startswith(("FAKE_", "TC_BENCH_")):
                env.pop(key)
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        if lease_log is not None:
            env["FAKE_LEASE_SOAK_LOG"] = str(lease_log)
        if guard_log is not None:
            env["FAKE_GUARD_LOG"] = str(guard_log)
        if config_path is not None:
            env["FAKE_LEASE_SOAK_CONFIG"] = str(config_path)
        if extra:
            env.update(extra)
        return env

    @classmethod
    def _build_templates(cls):
        log = cls.class_root / "template-lease.log"
        guard = cls.class_root / "template-guard.log"
        template60 = cls.class_root / "template60"
        result = subprocess.run(
            [sys.executable, "-B", str(cls.driver), "--binary", str(cls.binary),
             "--out", str(template60), "--through", "60"],
            capture_output=True, text=True, check=False, timeout=10,
            env=cls._driver_env(lease_log=log, guard_log=guard))
        if result.returncode != 0:
            raise RuntimeError(f"template build failed: {result.stdout} {result.stderr}")
        return {"60": template60}

    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.root = Path(self.scratch.name)
        self.out = self.root / "out"
        self.lease_log = self.root / "lease.log"
        self.guard_log = self.root / "guard.log"
        self.config_path = self.root / "lease-config.json"
        self.pid_digest = hashlib.sha256(self.binary.read_bytes()).hexdigest()
        self.previous_digest = hashlib.sha256(self.previous.read_bytes()).hexdigest()

    def tearDown(self):
        self.scratch.cleanup()

    def copy_template(self, name, destination=None):
        destination = self.out if destination is None else destination
        shutil.copytree(self.templates[name], destination)
        return destination

    def set_config(self, **values):
        self.config_path.write_text(json.dumps(values), encoding="utf-8")

    def invoke(self, *arguments, env_extra=None, timeout=10):
        del timeout
        updates = {
            "FAKE_LEASE_SOAK_LOG": str(self.lease_log),
            "FAKE_GUARD_LOG": str(self.guard_log),
        }
        if self.config_path.exists():
            updates["FAKE_LEASE_SOAK_CONFIG"] = str(self.config_path)
        if env_extra:
            updates.update(env_extra)
        stdout = io.StringIO()
        stderr = io.StringIO()
        with self.patched_env(updates), contextlib.redirect_stdout(stdout), \
                contextlib.redirect_stderr(stderr):
            try:
                code = self.module.main([str(argument) for argument in arguments])
            except SystemExit as error:
                code = error.code if isinstance(error.code, int) else 1
        return subprocess.CompletedProcess(
            [str(argument) for argument in arguments], code,
            stdout.getvalue(), stderr.getvalue())

    def invoke_proc(self, *arguments, env_extra=None, timeout=10):
        command = [sys.executable, "-B", str(self.driver), *arguments]
        return subprocess.run(
            command, capture_output=True, text=True, check=False, timeout=timeout,
            env=self._driver_env(self.config_path if self.config_path.exists() else None,
                                 self.lease_log, self.guard_log, env_extra))

    @contextlib.contextmanager
    def patched_env(self, updates):
        previous = dict(os.environ)
        try:
            for key in list(os.environ):
                if key.startswith(("FAKE_", "TC_BENCH_")):
                    del os.environ[key]
            os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
            os.environ.update(updates)
            yield
        finally:
            os.environ.clear()
            os.environ.update(previous)

    def read_text(self, path):
        try:
            return Path(path).read_text(encoding="utf-8")
        except OSError as error:
            self.fail(f"cannot read {path}: {error}")

    def read_json(self, path):
        try:
            return json.loads(self.read_text(path))
        except json.JSONDecodeError as error:
            self.fail(f"invalid JSON at {path}: {error}")

    def read_int(self, path):
        try:
            return int(self.read_text(path))
        except ValueError as error:
            self.fail(f"invalid integer at {path}: {error}")

    def read_log(self, path):
        if not path.exists():
            return []
        values = []
        for line in self.read_text(path).splitlines():
            if line.strip():
                try:
                    values.append(json.loads(line))
                except json.JSONDecodeError as error:
                    self.fail(f"invalid log JSON at {path}: {error}")
        return values

    def report(self, result):
        self.assertNotIn("Traceback", result.stderr, result.stderr)
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as error:
            self.fail(f"invalid driver JSON: {error}: stdout={result.stdout!r} "
                      f"stderr={result.stderr!r}")

    def assert_ok(self, result):
        report = self.report(result)
        self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
        self.assertEqual(report["status"], "COMPLETE")
        self.assertEqual(report["binary_sha256"], self.pid_digest)
        return report

    def assert_failed(self, result, needle=None):
        report = self.report(result)
        self.assertEqual(result.returncode, 3, (result.stdout, result.stderr))
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(report["reasons"], report)
        if needle is not None:
            self.assertTrue(any(needle in reason for reason in report["reasons"]),
                            report["reasons"])
        return report

    def lease_invocations(self):
        return self.read_log(self.lease_log)

    def guard_events(self):
        return [item["event"] for item in self.read_log(self.guard_log)]

    def clear_logs(self):
        for path in (self.lease_log, self.guard_log):
            if path.exists():
                path.unlink()

    def progress(self):
        return self.read_json(self.out / "progress.json")

    def test_default_through_runs_single_verified_stage(self):
        result = self.invoke_proc("--binary", str(self.binary), "--out", str(self.out))
        report = self.assert_ok(result)
        self.assertEqual(report["through"], 60)
        self.assertEqual([stage["seconds"] for stage in report["stages"]], [60])
        self.assertIsNone(report["compat"])
        stage = report["stages"][0]
        self.assertEqual(stage["cycles"], 3)
        self.assertEqual(stage["p95_ms"], 20.0)
        self.assertEqual(stage["monitored_pids"], 2)
        self.assertGreater(stage["pressure_checks"], 0)
        self.assertEqual(self.lease_invocations(), [{
            "binary": str(self.binary.resolve()),
            "out": str((self.out / "stage-60").resolve()),
            "seconds": 60,
            "previous": None,
        }])
        events = self.guard_events()
        self.assertIn("guard_harness", events)
        self.assertIn("check_start_host", events)
        self.assertGreaterEqual(events.count("check_host"), 2)
        progress = self.progress()
        self.assertEqual(progress["stages"], report["stages"])
        self.assertTrue((self.out / "stage-60" / "start.json").is_file())
        self.assertTrue((self.out / "stage-60" / "summary.json").is_file())
        self.assertEqual(list(self.out.glob(".progress.json.*")), [])
        self.assertTrue(stage["rss_peak_kib"] > 0)
        self.assertTrue(stage["fds_peak"] > 0)

    def test_through_300_runs_both_stages_and_resume_rechecks_without_rerun(self):
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             "--through", "300")
        report = self.assert_ok(result)
        self.assertEqual([stage["seconds"] for stage in report["stages"]], [60, 300])
        self.assertEqual([item["seconds"] for item in self.lease_invocations()], [60, 300])
        progress_path = self.out / "progress.json"
        before_progress = progress_path.read_bytes()
        before_stage = (self.out / "stage-60" / "summary.json").read_bytes()
        self.clear_logs()
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             "--through", "300")
        report = self.assert_ok(result)
        self.assertEqual([stage["seconds"] for stage in report["stages"]], [60, 300])
        self.assertEqual(self.lease_invocations(), [])
        self.assertEqual(progress_path.read_bytes(), before_progress)
        self.assertEqual((self.out / "stage-60" / "summary.json").read_bytes(), before_stage)
        self.assertIn("check_host", self.guard_events())

    def test_extending_existing_progress_runs_only_next_stage(self):
        self.copy_template("60")
        before_stage = (self.out / "stage-60" / "cycles.jsonl").read_bytes()
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             "--through", "300")
        report = self.assert_ok(result)
        self.assertEqual([stage["seconds"] for stage in report["stages"]], [60, 300])
        self.assertEqual([item["seconds"] for item in self.lease_invocations()], [300])
        self.assertEqual((self.out / "stage-60" / "cycles.jsonl").read_bytes(), before_stage)

    def test_corrupt_recorded_stage_fails_closed_without_overwrite(self):
        self.copy_template("60")
        summary_path = self.out / "stage-60" / "summary.json"
        summary = self.read_json(summary_path)
        summary["status_cli_p95_ms"] = 999.0
        summary_path.write_text(json.dumps(summary), encoding="utf-8")
        corrupt_bytes = summary_path.read_bytes()
        progress_bytes = (self.out / "progress.json").read_bytes()
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             "--through", "300")
        self.assert_failed(result, "p95")
        self.assertEqual(self.lease_invocations(), [])
        self.assertEqual(summary_path.read_bytes(), corrupt_bytes)
        self.assertEqual((self.out / "progress.json").read_bytes(), progress_bytes)
        self.assertFalse((self.out / "stage-300").exists())

    def test_partial_unrecorded_stage_is_never_overwritten(self):
        self.copy_template("60")
        partial = self.out / "stage-300" / "cycles.jsonl"
        partial.parent.mkdir(mode=0o700)
        partial.write_text('{"cycle": 1', encoding="utf-8")
        partial_bytes = partial.read_bytes()
        progress_bytes = (self.out / "progress.json").read_bytes()
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             "--through", "300")
        self.assert_failed(result, "refusing to overwrite")
        self.assertEqual(partial.read_bytes(), partial_bytes)
        self.assertEqual((self.out / "progress.json").read_bytes(), progress_bytes)
        self.assertEqual(self.lease_invocations(), [])

    def test_out_without_progress_and_missing_summary_fail_closed(self):
        self.out.mkdir()
        stale = self.out / "stage-60"
        stale.mkdir()
        marker = stale / "start.json"
        marker.write_text('{"partial": true}', encoding="utf-8")
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out))
        self.assert_failed(result, "without progress.json")
        self.assertEqual(marker.read_text(encoding="utf-8"), '{"partial": true}')
        self.assertFalse((self.out / "progress.json").exists())
        self.assertEqual(self.lease_invocations(), [])

        fresh_out = self.root / "fresh"
        self.copy_template("60", fresh_out)
        summary_path = fresh_out / "stage-60" / "summary.json"
        summary_path.unlink()
        progress_bytes = (fresh_out / "progress.json").read_bytes()
        stage_bytes = (fresh_out / "stage-60" / "start.json").read_bytes()
        self.clear_logs()
        result = self.invoke("--binary", str(self.binary), "--out", str(fresh_out))
        self.assert_failed(result, "summary.json")
        self.assertEqual((fresh_out / "progress.json").read_bytes(), progress_bytes)
        self.assertEqual((fresh_out / "stage-60" / "start.json").read_bytes(), stage_bytes)
        self.assertFalse(summary_path.exists())
        self.assertEqual(self.lease_invocations(), [])

    def test_invalid_progress_and_guard_failure_fail_closed(self):
        self.out.mkdir()
        progress_path = self.out / "progress.json"
        progress_path.write_text("{broken", encoding="utf-8")
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out))
        self.assert_failed(result, "invalid JSON")
        self.assertEqual(progress_path.read_text(encoding="utf-8"), "{broken")
        self.assertEqual(self.lease_invocations(), [])

        clean_out = self.root / "clean"
        self.copy_template("60", clean_out)
        progress_bytes = (clean_out / "progress.json").read_bytes()
        guard_failure = clean_out / "guard-failure.json"
        guard_failure.write_text('{"stage": "watchdog"}\n', encoding="utf-8")
        guard_bytes = guard_failure.read_bytes()
        self.clear_logs()
        result = self.invoke("--binary", str(self.binary), "--out", str(clean_out),
                             "--through", "300")
        self.assert_failed(result, "guard-failure.json")
        self.assertEqual(guard_failure.read_bytes(), guard_bytes)
        self.assertEqual((clean_out / "progress.json").read_bytes(), progress_bytes)
        self.assertEqual(self.lease_invocations(), [])

    def test_binary_mismatch_fails_closed_without_overwrite(self):
        self.copy_template("60")
        progress_bytes = (self.out / "progress.json").read_bytes()
        stage_bytes = (self.out / "stage-60" / "summary.json").read_bytes()
        replacement = self.root / "other-binary"
        replacement.write_bytes(self.binary.read_bytes() + b"different")
        result = self.invoke("--binary", str(replacement), "--out", str(self.out))
        self.assert_failed(result, "does not match --binary")
        self.assertEqual((self.out / "progress.json").read_bytes(), progress_bytes)
        self.assertEqual((self.out / "stage-60" / "summary.json").read_bytes(), stage_bytes)
        self.assertEqual(self.lease_invocations(), [])

    def test_stage_verification_rejects_bad_fields_and_partial_evidence(self):
        cases = [
            ("guard", "guard", "guarded must be true"),
            ("p95", "p95", "p95"),
            ("duration", "duration", "last cycle elapsed_s"),
            ("no-pid", "no-pid", "per-PID RSS/FD"),
            ("partial-pid", "partial-pid", "do not cover all"),
            ("corrupt-cycles", "corrupt-cycles", "soak-stats exited 3"),
            ("missing-summary", "missing-summary", "summary.json"),
            ("digest", "digest", "does not match --binary"),
        ]
        for label, mutation, needle in cases:
            with self.subTest(label):
                case_root = self.root / f"case-{label}"
                directory = case_root / "stage-60"
                shutil.copytree(self.templates["60"] / "stage-60", directory)
                start_path = directory / "start.json"
                summary_path = directory / "summary.json"
                cycles_path = directory / "cycles.jsonl"
                if mutation == "guard":
                    for path in (start_path, summary_path):
                        data = self.read_json(path)
                        data["guarded"] = False
                        path.write_text(json.dumps(data), encoding="utf-8")
                elif mutation == "p95":
                    data = self.read_json(summary_path)
                    data["status_cli_p95_ms"] = 999.0
                    summary_path.write_text(json.dumps(data), encoding="utf-8")
                elif mutation == "duration":
                    rows = self.read_log(cycles_path)
                    for index, row in enumerate(rows):
                        row["elapsed_s"] = index + 8.0
                    cycles_path.write_text(
                        "".join(json.dumps(row) + "\n" for row in rows),
                        encoding="utf-8")
                elif mutation in ("no-pid", "partial-pid"):
                    rows = self.read_log(cycles_path)
                    for index, row in enumerate(rows):
                        if mutation == "no-pid" or index == len(rows) - 1:
                            row.pop("pid", None)
                    cycles_path.write_text(
                        "".join(json.dumps(row) + "\n" for row in rows),
                        encoding="utf-8")
                elif mutation == "corrupt-cycles":
                    self.read_text(cycles_path)
                    cycles_path.write_text('{"cycle": 1\n', encoding="utf-8")
                elif mutation == "missing-summary":
                    summary_path.unlink()
                elif mutation == "digest":
                    for path in (start_path, summary_path):
                        data = self.read_json(path)
                        data["binary_sha256"] = "0" * 64
                        path.write_text(json.dumps(data), encoding="utf-8")
                with self.assertRaises(self.module.StageError) as raised:
                    self.module.verify_run_directory(
                        directory, self.pid_digest, 60, False,
                        self.module.PressureMonitor())
                self.assertIn(needle, str(raised.exception))

    def test_previous_runs_separate_compat_precheck_and_resumes(self):
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             "--through", "60", "--previous", str(self.previous))
        report = self.assert_ok(result)
        invocations = self.lease_invocations()
        self.assertEqual([item["seconds"] for item in invocations], [20, 60])
        self.assertEqual(invocations[0]["previous"], str(self.previous.resolve()))
        self.assertEqual(invocations[0]["out"], str((self.out / "compat").resolve()))
        self.assertIsNone(invocations[1]["previous"])
        compat = report["compat"]
        self.assertEqual(compat["seconds"], 20)
        self.assertEqual(compat["directory"], "compat")
        self.assertEqual(compat["previous_sha256"], self.previous_digest)
        self.assertTrue(compat["previous_binary_checked"])
        self.assertEqual([stage["seconds"] for stage in report["stages"]], [60])
        self.assertTrue((self.out / "compat" / "summary.json").is_file())
        progress_path = self.out / "progress.json"
        progress_bytes = progress_path.read_bytes()
        compat_bytes = (self.out / "compat" / "summary.json").read_bytes()
        self.clear_logs()
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             "--through", "60", "--previous", str(self.previous))
        report = self.assert_ok(result)
        self.assertEqual(self.lease_invocations(), [])
        self.assertEqual(progress_path.read_bytes(), progress_bytes)
        self.assertEqual((self.out / "compat" / "summary.json").read_bytes(), compat_bytes)
        self.assertEqual(report["compat"]["seconds"], 20)

        other_previous = self.root / "other-previous"
        other_previous.write_bytes(self.previous.read_bytes() + b"other")
        self.clear_logs()
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             "--through", "60", "--previous", str(other_previous))
        self.assert_failed(result, "previous_sha256")
        self.assertEqual(progress_path.read_bytes(), progress_bytes)
        self.assertEqual(self.lease_invocations(), [])

    def test_invalid_compat_fails_before_stages(self):
        self.set_config(previous_checked=False)
        out = self.root / "bad-compat"
        result = self.invoke("--binary", str(self.binary), "--out", str(out),
                             "--through", "60", "--previous", str(self.previous))
        self.assert_failed(result, "previous_binary_checked must be true")
        invocations = self.lease_invocations()
        self.assertEqual(len(invocations), 1)
        self.assertEqual(invocations[0]["seconds"], 20)
        self.assertFalse((out / "stage-60").exists())
        progress = self.read_json(out / "progress.json")
        self.assertIsNone(progress["compat"])
        self.assertEqual(progress["stages"], [])
        self.assertTrue((out / "compat" / "summary.json").is_file())

    def test_pressure_watchdog_kills_stage_and_preserves_partial_evidence(self):
        self.set_config(sleep_after_start=3)
        host_count = self.root / "host-count"
        started = time.monotonic()
        result = self.invoke(
            "--binary", str(self.binary), "--out", str(self.out), "--through", "60",
            env_extra={"FAKE_HOST_COUNT": str(host_count), "FAKE_HOST_FAIL_AFTER": "3"},
            timeout=8)
        elapsed = time.monotonic() - started
        self.assert_failed(result, "pressure guard")
        self.assertLess(elapsed, 5.0)
        self.assertEqual(len(self.lease_invocations()), 1)
        self.assertTrue((self.out / "stage-60" / "start.json").is_file())
        self.assertFalse((self.out / "stage-60" / "summary.json").exists())
        progress = self.progress()
        self.assertEqual(progress["stages"], [])
        self.assertGreaterEqual(self.read_int(host_count), 3)

    def test_start_preflight_failure_stops_before_progress(self):
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             env_extra={"FAKE_START_FAIL": "1"})
        self.assert_failed(result, "preflight guard")
        self.assertFalse(self.out.exists())
        self.assertEqual(self.lease_invocations(), [])
        events = self.guard_events()
        self.assertIn("guard_harness", events)
        self.assertIn("check_start_host", events)

    def test_internal_watchdog_timeout_kills_hung_child(self):
        pid_file = self.root / "child.pid"
        code = ("import os, time; "
                f"open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(5)")
        started = time.monotonic()
        with self.assertRaises(self.module.StageError) as raised:
            self.module.run_watchdog([sys.executable, "-c", code], 0.25,
                                     lambda: None, "timeout-fixture")
        elapsed = time.monotonic() - started
        self.assertIn("watchdog timeout", str(raised.exception))
        self.assertLess(elapsed, 3.0)
        pid = self.read_int(pid_file)
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        self.fail("watchdog left the hung child alive")

    def test_cli_rejects_invalid_through_and_missing_binary(self):
        result = self.invoke("--binary", str(self.binary), "--out", str(self.out),
                             "--through", "42")
        self.assertEqual(result.returncode, 2)
        self.assertIn("invalid choice", result.stderr)
        self.assertFalse(self.out.exists())
        result = self.invoke("--binary", str(self.root / "missing"), "--out", str(self.out))
        self.assert_failed(result, "--binary unreadable")
        self.assertFalse(self.out.exists())


if __name__ == "__main__":
    unittest.main()

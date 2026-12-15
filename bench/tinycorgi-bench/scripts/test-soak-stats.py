#!/usr/bin/env python3
"""Offline tests for soak-stats.py against lease-soak-style fixtures."""

import json
import runpy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("soak-stats.py")
DEFAULT = object()


def fixture_rows(count=20):
    return [
        {
            "cycle": index + 1,
            "pid": 101 if index < 5 else (202 if index < 12 else 303),
            "client": "tinycorgi",
            "server": "tinycorgi",
            "elapsed_s": 1.0 + index,
            "lease": f"tc_fixture_{index + 1:06x}",
            "status_ms": 20.0 - index,
            "idle_ticks": 0,
            "cpu_ticks": index,
            "rss_kib": 4000 + index * 10,
            "fds": 12 + index % 4,
        }
        for index in range(count)
    ]


def summary_for(rows, **overrides):
    summary = {
        "cycles": len(rows),
        "elapsed_s": (rows[-1]["elapsed_s"] + 0.25) if rows else 0.0,
        "clock_ticks_per_sec": 100,
        "status_cli_p95_ms": 2.0,
        "previous_binary_checked": False,
        "requested_seconds": 5,
    }
    summary.update(overrides)
    return summary


class SoakStatsTest(unittest.TestCase):
    def write_fixture(self, root: Path, rows: list, summary: object = DEFAULT,
                      cycles_text: str | None = None):
        if cycles_text is not None:
            (root / "cycles.jsonl").write_text(cycles_text, encoding="utf-8")
        else:
            (root / "cycles.jsonl").write_text(
                "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
        if summary is DEFAULT:
            summary = summary_for(rows)
        if summary is not None:
            (root / "summary.json").write_text(json.dumps(summary), encoding="utf-8")

    def invoke(self, directory):
        return subprocess.run(
            [sys.executable, "-B", str(SCRIPT), str(directory)],
            capture_output=True, text=True, check=False, timeout=5)

    def stats(self, result):
        self.assertNotIn("Traceback", result.stderr)
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as error:
            self.fail(f"invalid JSON output: {error}: {result.stdout!r}")

    def test_complete_fixture_reports_percentiles_and_per_pid(self):
        rows = fixture_rows()
        for row, rss, fds in zip(rows[:5], [500, 900, 700, 710, 650], [12, 18, 15, 16, 14],
                                 strict=True):
            row["rss_kib"], row["fds"] = rss, fds
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            before = {path.name: path.read_bytes() for path in root.iterdir()}
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(report["status"], "COMPLETE")
            self.assertEqual(report["cycles"], 20)
            self.assertEqual(report["status_ms"],
                             {"p50": 10.0, "p95": 19.0, "p99": 20.0, "max": 20.0})
            self.assertEqual(report["duplicate_leases"], [])
            self.assertEqual(report["missing_cycles"], [])
            self.assertEqual(report["reasons"], [])
            self.assertEqual(list(report["by_pid"]), ["101", "202", "303"])
            self.assertEqual(report["by_pid"]["101"], {
                "cycles": 5,
                "rss_kib": {"first": 500, "last": 650, "max": 900},
                "fds": {"first": 12, "last": 14, "max": 18},
            })
            self.assertEqual(report["by_pid"]["202"]["cycles"], 7)
            self.assertEqual(report["by_pid"]["303"]["cycles"], 8)
            self.assertEqual(report["by_pid"]["202"]["rss_kib"]["first"], rows[5]["rss_kib"])
            self.assertEqual(report["by_pid"]["202"]["rss_kib"]["last"], rows[11]["rss_kib"])
            self.assertEqual({path.name: path.read_bytes() for path in root.iterdir()}, before)

    def test_compat_fixture_without_pid_is_complete(self):
        rows = fixture_rows()
        for row in rows:
            row.pop("pid")
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(report["status"], "COMPLETE")
            self.assertEqual(report["cycles"], 20)
            self.assertEqual(report["by_pid"], {})
            self.assertEqual(report["status_ms"]["p95"], 19.0)

    def test_duplicate_cycle_is_incomplete(self):
        rows = fixture_rows(3)
        rows[2]["cycle"] = 2
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3)
            self.assertIn("duplicate cycles: 2", report["reasons"])

    def test_out_of_order_rows_are_incomplete(self):
        rows = fixture_rows(3)
        rows[0], rows[1] = rows[1], rows[0]
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3)
            self.assertIn("cycle rows are out of order", report["reasons"])

    def test_non_object_summary_is_incomplete(self):
        rows = fixture_rows(2)
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows, summary=[])
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3)
            self.assertIn("summary.json: expected an object", report["reasons"])

    def test_huge_summary_cycle_count_is_bounded(self):
        rows = fixture_rows(2)
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            # Keep regressions safe even if the implementation materializes every gap.
            claimed = 10_000
            self.write_fixture(root, rows, summary=summary_for(rows, cycles=claimed))
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3)
            self.assertEqual(report["missing_cycles"], list(range(3, 103)))
            self.assertEqual(report["missing_cycle_count"], claimed - 2)
            self.assertEqual(report["status_ms"]["p95"], 20.0)

    def test_sparse_cycle_scan_is_bounded_before_iteration(self):
        def checked_range(*args):
            span = range(*args)
            self.assertLessEqual(len(span), 102)
            return span

        analyze = runpy.run_path(str(SCRIPT), init_globals={"range": checked_range})["analyze"]
        rows = fixture_rows(2)
        rows[1]["cycle"] = 10_000
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            report = analyze(root)
            self.assertEqual(report["missing_cycle_count"], 9998)
            self.assertEqual(report["missing_cycles"], list(range(2, 102)))

    def test_truncated_cycles_line_is_incomplete(self):
        rows = fixture_rows()
        lines = [json.dumps(row) for row in rows]
        truncated = "".join(line + "\n" for line in lines[:-1]) + lines[-1][:30]
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows, cycles_text=truncated)
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 19)
            self.assertTrue(any("line 20" in reason for reason in report["reasons"]),
                            report["reasons"])

    def test_missing_summary_is_incomplete(self):
        rows = fixture_rows()
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows, summary=None)
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 20)
            self.assertEqual(report["status_ms"]["p95"], 19.0)
            self.assertTrue(any("summary" in reason for reason in report["reasons"]),
                            report["reasons"])

    def test_missing_cycle_is_incomplete(self):
        rows = [row for row in fixture_rows() if row["cycle"] != 10]
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 19)
            self.assertEqual(report["missing_cycles"], [10])
            self.assertEqual(report["duplicate_leases"], [])

    def test_summary_count_mismatch_is_incomplete(self):
        rows = fixture_rows()
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows, summary_for(rows, cycles=19))
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertTrue(any("cycles" in reason and "match" in reason
                                for reason in report["reasons"]), report["reasons"])

    def test_summary_duration_mismatch_is_incomplete(self):
        rows = fixture_rows()
        cases = {
            "shorter than requested": summary_for(rows, requested_seconds=100),
            "earlier than cycles": summary_for(rows, elapsed_s=15.0),
            "negative elapsed": summary_for(rows, elapsed_s=-1.0),
        }
        for label, summary in cases.items():
            with self.subTest(label), tempfile.TemporaryDirectory() as scratch:
                root = Path(scratch)
                self.write_fixture(root, rows, summary)
                result = self.invoke(root)
                report = self.stats(result)
                self.assertEqual(result.returncode, 3, result.stderr)
                self.assertEqual(report["status"], "INCOMPLETE")
                self.assertTrue(any("elapsed_s" in reason or "requested_seconds" in reason
                                    for reason in report["reasons"]), report["reasons"])

    def test_duplicate_lease_is_incomplete(self):
        rows = fixture_rows()
        duplicated = rows[2]["lease"]
        rows[7]["lease"] = duplicated
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["duplicate_leases"], [duplicated])
            self.assertTrue(any("duplicate lease" in reason for reason in report["reasons"]),
                            report["reasons"])

    def test_missing_cycles_file_is_incomplete(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            (root / "summary.json").write_text(
                json.dumps(summary_for([], requested_seconds=0)), encoding="utf-8")
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 0)
            self.assertEqual(report["status_ms"], {"p50": None, "p95": None, "p99": None, "max": None})
            self.assertTrue(any("cycles.jsonl" in reason for reason in report["reasons"]),
                            report["reasons"])

    def test_oversized_cycle_line_is_skipped_and_incomplete(self):
        rows = fixture_rows(3)
        lines = [json.dumps(row) for row in rows]
        oversized = json.dumps({**rows[1], "padding": "x" * 2000})
        cycles_text = lines[0] + "\n" + oversized + "\n" + lines[2] + "\n"
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows, cycles_text=cycles_text)
            analyze = runpy.run_path(str(SCRIPT))["analyze"]
            report = analyze(root, max_line_bytes=1024)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 2)
            self.assertTrue(any("line 2" in reason and "exceeds" in reason
                                for reason in report["reasons"]), report["reasons"])

    def test_cycle_total_input_is_bounded_and_incomplete(self):
        rows = fixture_rows()
        lines = [json.dumps(row) + "\n" for row in rows]
        first_two = sum(len(line.encode()) for line in lines[:2])
        limit = first_two + 50
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            analyze = runpy.run_path(str(SCRIPT))["analyze"]
            report = analyze(root, max_total_bytes=limit)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 2)
            self.assertTrue(any("exceeds" in reason and str(limit) in reason
                                for reason in report["reasons"]), report["reasons"])

    def test_oversized_summary_is_incomplete(self):
        rows = fixture_rows(2)
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows, summary_for(rows, padding="x" * 200))
            analyze = runpy.run_path(str(SCRIPT))["analyze"]
            report = analyze(root, max_summary_bytes=128)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 2)
            self.assertTrue(any("summary.json" in reason and "exceeds" in reason
                                for reason in report["reasons"]), report["reasons"])

    def test_huge_numeric_literals_are_incomplete_without_traceback(self):
        rows = fixture_rows(2)
        huge = "9" * 5000
        valid = json.dumps(rows[0])
        huge_row = ("{\"cycle\": " + huge
                    + ", \"lease\": \"tc_huge\", \"status_ms\": 1, \"elapsed_s\": 1,"
                    + " \"rss_kib\": 1, \"fds\": 1}")
        cycles_text = valid + "\n" + huge_row + "\n"
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows, cycles_text=cycles_text)
            (root / "summary.json").write_text(
                '{"cycles": ' + huge + ', "elapsed_s": 1.0, "requested_seconds": 0}',
                encoding="utf-8")
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertTrue(any("line 2" in reason for reason in report["reasons"]),
                            report["reasons"])
            self.assertTrue(any("summary.json" in reason for reason in report["reasons"]),
                            report["reasons"])

    def test_large_integer_fields_are_incomplete_without_traceback(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            rows = fixture_rows(2)
            rows[0]["status_ms"] = 10 ** 400
            self.write_fixture(root, rows)
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 1)
            self.assertTrue(any("status_ms" in reason for reason in report["reasons"]),
                            report["reasons"])
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            rows = fixture_rows(2)
            self.write_fixture(root, rows, summary_for(rows, elapsed_s=10 ** 400))
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 2)
            self.assertTrue(any("elapsed_s" in reason for reason in report["reasons"]),
                            report["reasons"])

    def test_reasons_are_bounded_for_many_invalid_lines(self):
        module = runpy.run_path(str(SCRIPT))
        max_reasons = module["MAX_REASONS"]
        max_reason_chars = module["MAX_REASON_CHARS"]
        self.assertGreater(max_reasons, 0)
        cycles_text = "x\n" * (max_reasons + 20)
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, [], summary=summary_for([], requested_seconds=0),
                               cycles_text=cycles_text)
            report = module["analyze"](root)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 0)
            self.assertLessEqual(len(report["reasons"]), max_reasons)
            self.assertTrue(all(len(reason) <= max_reason_chars
                                for reason in report["reasons"]), report["reasons"])

    def test_long_reason_is_truncated(self):
        module = runpy.run_path(str(SCRIPT))
        max_reason_chars = module["MAX_REASON_CHARS"]
        rows = fixture_rows(20)
        leases = [f"tc_{index:02d}_" + "a" * 240 for index in range(10)]
        for index, row in enumerate(rows):
            row["lease"] = leases[index % len(leases)]
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            report = module["analyze"](root)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertTrue(any("duplicate leases" in reason for reason in report["reasons"]),
                            report["reasons"])
            self.assertTrue(all(len(reason) <= max_reason_chars
                                for reason in report["reasons"]), report["reasons"])

    def test_retained_rows_only_keep_validated_fields(self):
        module = runpy.run_path(str(SCRIPT))
        rows = fixture_rows(1)
        rows[0]["extra"] = [[1, {"nested": [2, 3]}], "ignored"]
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            reasons = []
            loaded = module["load_cycles"](root / "cycles.jsonl", reasons)
            self.assertEqual(reasons, [])
            self.assertEqual(len(loaded), 1)
            self.assertEqual(set(loaded[0]), {
                "cycle", "lease", "status_ms", "elapsed_s", "rss_kib", "fds", "pid"})
            self.assertNotIn("extra", loaded[0])
            self.assertTrue(all(not isinstance(value, (list, dict))
                                for value in loaded[0].values()))

    def test_lease_and_integer_lengths_are_capped(self):
        cases = []
        rows = fixture_rows(1)
        rows[0]["lease"] = "tc_" + "a" * 300
        cases.append(("lease", rows, None, 0, "lease"))
        rows = fixture_rows(1)
        rows[0]["cycle"] = 10 ** 100
        cases.append(("cycle", rows, None, 0, "cycle"))
        rows = fixture_rows(1)
        rows[0]["pid"] = 10 ** 100
        cases.append(("pid", rows, None, 0, "pid"))
        rows = fixture_rows(2)
        cases.append(("summary cycles", rows, summary_for(rows, cycles=10 ** 100),
                      2, "cycles must be"))
        for label, rows, summary, expected_cycles, needle in cases:
            with self.subTest(label), tempfile.TemporaryDirectory() as scratch:
                root = Path(scratch)
                self.write_fixture(root, rows,
                                   summary=summary if summary is not None else DEFAULT)
                result = self.invoke(root)
                report = self.stats(result)
                self.assertEqual(result.returncode, 3, result.stderr)
                self.assertEqual(report["cycles"], expected_cycles)
                self.assertTrue(any(needle in reason for reason in report["reasons"]),
                                report["reasons"])

    def test_max_cycles_bound_is_incomplete(self):
        module = runpy.run_path(str(SCRIPT))
        self.assertEqual(module["MAX_CYCLES"], 50_000)
        rows = fixture_rows(3)
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            self.write_fixture(root, rows)
            report = module["analyze"](root, max_cycles=2)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 2)
            self.assertTrue(any("exceed" in reason and "2" in reason
                                for reason in report["reasons"]), report["reasons"])

    def test_oserror_paths_are_incomplete(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            (root / "cycles.jsonl").mkdir()
            (root / "summary.json").write_text(
                json.dumps(summary_for([], requested_seconds=0)), encoding="utf-8")
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 0)
            self.assertTrue(any("cycles.jsonl" in reason for reason in report["reasons"]),
                            report["reasons"])
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            rows = fixture_rows(2)
            self.write_fixture(root, rows)
            (root / "summary.json").unlink()
            (root / "summary.json").mkdir()
            result = self.invoke(root)
            report = self.stats(result)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertEqual(report["status"], "INCOMPLETE")
            self.assertEqual(report["cycles"], 2)
            self.assertTrue(any("summary.json" in reason for reason in report["reasons"]),
                            report["reasons"])


if __name__ == "__main__":
    unittest.main()

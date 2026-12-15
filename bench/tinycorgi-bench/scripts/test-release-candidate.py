#!/usr/bin/env python3
"""Bounded offline tests for verify-release-candidate.py with tiny fixtures."""

import copy
import hashlib
import json
import math
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("verify-release-candidate.py")
OMIT = object()
USE_DEFAULT = object()


def fixture_rows(count=20, status_start=None, elapsed_end=None):
    if status_start is None:
        status_start = count
    if elapsed_end is None:
        elapsed_end = float(count)
    elapsed_start = elapsed_end - (count - 1)
    return [
        {
            "cycle": index + 1,
            "pid": 100 + index // 5,
            "client": "tinycorgi",
            "server": "tinycorgi",
            "elapsed_s": float(elapsed_start + index),
            "lease": f"tc_release_{index + 1:06x}",
            "status_ms": float(status_start - index),
            "rss_kib": 4000 + index * 10,
            "fds": 12 + index % 4,
        }
        for index in range(count)
    ]


def nearest_p95(values):
    ordered = sorted(values)
    rank = math.ceil(95 * len(ordered) / 100)
    return ordered[max(1, rank) - 1]


def write_json(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")


def load_json(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise AssertionError(f"fixture JSON unreadable at {path}: {error}") from error


def write_run(root, rows, requested, elapsed, digest, guarded=True,
              previous=False, summary=None, start=None, cycles_text=None):
    root.mkdir(parents=True, exist_ok=True)
    if cycles_text is None:
        cycles_text = "".join(json.dumps(row) + "\n" for row in rows)
    (root / "cycles.jsonl").write_text(cycles_text, encoding="utf-8")
    summary_data = {
        "cycles": len(rows),
        "elapsed_s": elapsed,
        "clock_ticks_per_sec": 100,
        "status_cli_p95_ms": nearest_p95([row["status_ms"] for row in rows]),
        "previous_binary_checked": previous,
        "requested_seconds": requested,
        "binary_sha256": digest,
        "guarded": guarded,
    }
    if summary is not None:
        summary_data.update(summary)
    write_json(root / "summary.json", summary_data)
    start_data = {
        "binary_sha256": digest,
        "requested_seconds": requested,
        "guarded": guarded,
    }
    if start is not None:
        start_data.update(start)
    write_json(root / "start.json", start_data)


def build_fixture(root):
    root = Path(root)
    binary = root / "candidate"
    binary.write_bytes(b"tiny release candidate fixture binary\n")
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    soak = root / "soak"
    soak_rows = fixture_rows(20, elapsed_end=28800)
    write_run(soak, soak_rows, 28800, 28800.5, digest)
    compat = root / "compat"
    compat_rows = fixture_rows(10, elapsed_end=20)
    write_run(compat, compat_rows, 20, 20.1, digest, previous=True)
    platform_sha256 = {
        "linux": digest,
        "windows": hashlib.sha256(b"fixture windows candidate").hexdigest(),
        "macos": hashlib.sha256(b"fixture macos candidate").hexdigest(),
    }
    source = {
        "version": "0.3.1",
        "ref": "a" * 40,
        "tree": "b" * 40,
        "platform_sha256": platform_sha256,
    }
    evidence = {
        "schema": "tinycorgi.rc-evidence",
        "schema_version": 1,
        "source": source,
        "native_platforms": [
            {
                "platform": platform,
                "native": True,
                "version": source["version"],
                "ref": source["ref"],
                "tree": source["tree"],
                "binary_sha256": platform_sha256[platform],
                "checks": {
                    "cancel": True,
                    "reclaim_after_client_loss": True,
                    "lock_release": True,
                    "upgrade_compat": True,
                },
            }
            for platform in ("linux", "windows", "macos")
        ],
        "soak": {
            "binary_sha256": digest,
            "cycles": len(soak_rows),
            "oom_kills": 0,
            "residual_work": False,
        },
    }
    evidence_path = root / "evidence.json"
    write_json(evidence_path, evidence)
    return {
        "root": root,
        "binary": binary,
        "sha": digest,
        "soak": soak,
        "soak_rows": soak_rows,
        "compat": compat,
        "compat_rows": compat_rows,
        "evidence": evidence_path,
        "evidence_data": evidence,
    }


class ReleaseCandidateVerifierTest(unittest.TestCase):
    def invoke(self, binary, soak, evidence=OMIT, compat=OMIT):
        command = [sys.executable, "-B", str(SCRIPT),
                   "--binary", str(binary), "--soak", str(soak)]
        if evidence is not OMIT:
            command.extend(["--evidence", str(evidence)])
        if compat is not OMIT:
            command.extend(["--compat", str(compat)])
        return subprocess.run(command, capture_output=True, text=True,
                              check=False, timeout=5)

    def report(self, result):
        self.assertNotIn("Traceback", result.stderr)
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as error:
            self.fail(f"invalid JSON output: {error}: {result.stdout!r}")

    def assert_incomplete(self, fixture, *, evidence=USE_DEFAULT, compat=USE_DEFAULT,
                          binary=None, soak=None, needle=None):
        result = self.invoke(
            fixture["binary"] if binary is None else binary,
            fixture["soak"] if soak is None else soak,
            evidence=fixture["evidence"] if evidence is USE_DEFAULT else evidence,
            compat=fixture["compat"] if compat is USE_DEFAULT else compat,
        )
        report = self.report(result)
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertTrue(report["reasons"], report)
        if needle is not None:
            self.assertTrue(any(needle in reason for reason in report["reasons"]),
                            report["reasons"])
        return report

    def assert_complete(self, fixture):
        result = self.invoke(fixture["binary"], fixture["soak"],
                             evidence=fixture["evidence"], compat=fixture["compat"])
        report = self.report(result)
        self.assertEqual(result.returncode, 0, report)
        self.assertEqual(report["status"], "COMPLETE")
        self.assertEqual(report["reasons"], [])
        return report

    def test_complete_fixture_passes_and_does_not_modify_inputs(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            before = {}
            for name in ("binary", "evidence"):
                before[fixture[name]] = fixture[name].read_bytes()
            for directory in ("soak", "compat"):
                for path in fixture[directory].iterdir():
                    before[path] = path.read_bytes()
            report = self.assert_complete(fixture)
            self.assertEqual(report["binary_sha256"], fixture["sha"])
            self.assertEqual(report["soak"]["cycles"], 20)
            self.assertEqual(report["soak"]["p95_ms"], 19.0)
            self.assertEqual(report["soak"]["summary_p95_ms"], 19.0)
            self.assertEqual(report["soak"]["requested_seconds"], 28800)
            self.assertTrue(report["soak"]["guarded"])
            self.assertEqual(report["compat"]["cycles"], 10)
            self.assertEqual(report["compat"]["p95_ms"], 10.0)
            self.assertTrue(report["compat"]["previous_binary_checked"])
            self.assertEqual(report["evidence"]["platforms"],
                             ["linux", "macos", "windows"])
            self.assertEqual(report["evidence"]["source"]["version"], "0.3.1")
            digests = report["evidence"]["source"]["platform_sha256"]
            self.assertEqual(digests["linux"], fixture["sha"])
            self.assertEqual(len(set(digests.values())), 3)
            for path, data in before.items():
                self.assertEqual(path.read_bytes(), data, path)

    def test_zero_p95_and_rows_without_pid_are_complete(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            rows = fixture_rows(20, status_start=0, elapsed_end=28800)
            for row in rows:
                row.pop("pid")
                row["status_ms"] = 0.0
            write_run(fixture["soak"], rows, 28800, 28800.5, fixture["sha"])
            report = self.assert_complete(fixture)
            self.assertEqual(report["soak"]["p95_ms"], 0.0)
            self.assertEqual(report["soak"]["summary_p95_ms"], 0.0)

    def test_short_and_interrupted_runs_never_pass(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            root = fixture["root"]
            # A complete 20 second compatibility run must be rejected as soak,
            # even when the evidence receipt and --binary agree with it.
            short_soak = root / "short-soak"
            write_run(short_soak, fixture["compat_rows"], 20, 20.1,
                      fixture["sha"], previous=True)
            evidence = copy.deepcopy(fixture["evidence_data"])
            evidence["soak"]["cycles"] = len(fixture["compat_rows"])
            short_evidence = root / "short-evidence.json"
            write_json(short_evidence, evidence)
            report = self.assert_incomplete(
                fixture, soak=short_soak, evidence=short_evidence,
                needle="requested_seconds 20 must be 28800")
            self.assertTrue(any("shorter than 28800" in reason
                                for reason in report["reasons"]), report["reasons"])

            # Shorter elapsed time alone is also rejected.
            summary_path = fixture["soak"] / "summary.json"
            summary = load_json(summary_path)
            summary["elapsed_s"] = 20.0
            write_json(summary_path, summary)
            self.assert_incomplete(fixture, needle="shorter than")

            # An interrupted soak lacks summary.json.
            summary_path.unlink()
            report = self.assert_incomplete(fixture, needle="missing summary.json")
            self.assertEqual(report["soak"]["status"], "INCOMPLETE")

    def test_forged_elapsed_cannot_hide_early_last_cycle(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            # The summary claims a complete 8 hour run, but the last recorded
            # cycle is far earlier (like the interrupted soak-8h fixture).
            rows = fixture_rows(20, elapsed_end=2893)
            write_run(fixture["soak"], rows, 28800, 28800.5, fixture["sha"])
            self.assert_incomplete(fixture, needle="last cycle elapsed_s")
            write_run(fixture["soak"], fixture["soak_rows"], 28800,
                      28800.5, fixture["sha"])
            self.assert_complete(fixture)

    def test_dependent_start_and_summary_fixed_one_side_at_a_time(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            start_path = fixture["soak"] / "start.json"
            summary_path = fixture["soak"] / "summary.json"
            original_start = start_path.read_text(encoding="utf-8")
            original_summary = summary_path.read_text(encoding="utf-8")

            bad_digest = "0" * 64
            start = load_json(start_path)
            start["binary_sha256"] = bad_digest
            write_json(start_path, start)
            self.assert_incomplete(fixture, needle="does not match --binary")
            start_path.write_text(original_start, encoding="utf-8")
            self.assert_complete(fixture)

            summary = load_json(summary_path)
            summary["binary_sha256"] = bad_digest
            write_json(summary_path, summary)
            self.assert_incomplete(fixture, needle="does not match --binary")
            summary_path.write_text(original_summary, encoding="utf-8")
            self.assert_complete(fixture)

            for side in ("start", "summary"):
                for guarded in (False, 1, "true"):
                    path = start_path if side == "start" else summary_path
                    original = original_start if side == "start" else original_summary
                    data = load_json(path)
                    data["guarded"] = guarded
                    write_json(path, data)
                    self.assert_incomplete(fixture, needle="guarded must be true")
                    path.write_text(original, encoding="utf-8")
            self.assert_complete(fixture)

    def test_corrupt_start_summary_and_binary_inputs_are_incomplete(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            root = fixture["root"]
            start_path = fixture["soak"] / "start.json"
            summary_path = fixture["soak"] / "summary.json"
            original_start = start_path.read_bytes()
            original_summary = summary_path.read_bytes()

            for label, mutate, needle in (
                ("missing start", lambda: start_path.unlink(), "missing"),
                ("invalid start JSON", lambda: start_path.write_text("{", encoding="utf-8"),
                 "invalid JSON"),
                ("list start", lambda: write_json(start_path, []), "expected an object"),
                ("missing summary", lambda: summary_path.unlink(), "missing summary.json"),
                ("invalid summary JSON", lambda: summary_path.write_text("x", encoding="utf-8"),
                 "invalid JSON"),
                ("list summary", lambda: write_json(summary_path, []), "expected an object"),
                ("null start", lambda: write_json(start_path, None), "got null"),
                ("null summary", lambda: write_json(summary_path, None), "got null"),
            ):
                with self.subTest(label):
                    start_path.write_bytes(original_start)
                    summary_path.write_bytes(original_summary)
                    mutate()
                    self.assert_incomplete(fixture, needle=needle)

            mutations = {
                "start requested mismatch": (
                    start_path, {"requested_seconds": 28801}, "requested_seconds"),
                "summary requested mismatch": (
                    summary_path, {"requested_seconds": 20}, "requested_seconds"),
                "summary elapsed mismatch": (
                    summary_path, {"elapsed_s": 100.0}, "elapsed_s"),
                "summary p95 mismatch": (
                    summary_path, {"status_cli_p95_ms": 18.0}, "does not match cycles p95"),
                "summary p95 negative": (
                    summary_path, {"status_cli_p95_ms": -1}, "nonnegative number"),
                "summary p95 bool": (
                    summary_path, {"status_cli_p95_ms": True}, "nonnegative number"),
                "summary p95 string": (
                    summary_path, {"status_cli_p95_ms": "19.0"}, "nonnegative number"),
                "summary previous type": (
                    summary_path, {"previous_binary_checked": "false"}, "must be a boolean"),
                "start requested type": (
                    start_path, {"requested_seconds": True}, "nonnegative integer"),
            }
            for label, (path, fields, needle) in mutations.items():
                with self.subTest(label):
                    start_path.write_bytes(original_start)
                    summary_path.write_bytes(original_summary)
                    data = load_json(path)
                    data.update(fields)
                    write_json(path, data)
                    self.assert_incomplete(fixture, needle=needle)

            start_path.write_bytes(original_start)
            summary_path.write_bytes(original_summary)
            self.assert_complete(fixture)

            summary = load_json(summary_path)
            summary.pop("previous_binary_checked", None)
            write_json(summary_path, summary)
            self.assert_incomplete(fixture, needle="previous_binary_checked must be a boolean")
            summary_path.write_bytes(original_summary)

            # Missing binary and changed binary bytes are both rejected.
            self.assert_incomplete(fixture, binary=root / "missing-binary",
                                   needle="binary unreadable")
            fixture["binary"].write_bytes(b"different bytes")
            self.assert_incomplete(fixture, needle="does not match --binary")

    def test_nan_p95_and_oversized_json_are_incomplete(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            summary_path = fixture["soak"] / "summary.json"
            original = summary_path.read_text(encoding="utf-8")
            summary = load_json(summary_path)
            summary["status_cli_p95_ms"] = float("nan")
            write_json(summary_path, summary)
            self.assert_incomplete(fixture, needle="nonnegative number")
            summary_path.write_text(original, encoding="utf-8")

            start_path = fixture["soak"] / "start.json"
            start_path.write_bytes(b"{" + b" " * (64 * 1024 + 1) + b"}")
            self.assert_incomplete(fixture, needle="exceeds")

            summary_path.write_bytes(b"{" + b" " * (1024 * 1024 + 1) + b"}")
            self.assert_incomplete(fixture, needle="exceeds")

    def test_missing_or_corrupt_evidence_is_incomplete(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            root = fixture["root"]
            self.assert_incomplete(fixture, evidence=OMIT, needle="missing receipt")
            self.assert_incomplete(fixture, evidence=root / "missing-evidence.json",
                                   needle="missing")
            bad = root / "bad-evidence.json"
            bad.write_text("{", encoding="utf-8")
            self.assert_incomplete(fixture, evidence=bad, needle="invalid JSON")
            write_json(bad, [])
            self.assert_incomplete(fixture, evidence=bad, needle="expected an object")
            write_json(bad, None)
            self.assert_incomplete(fixture, evidence=bad, needle="got null")
            bad.write_bytes(b"{" + b" " * (1024 * 1024 + 1) + b"}")
            self.assert_incomplete(fixture, evidence=bad, needle="exceeds")
            for label, fields, needle in (
                ("schema", {"schema": "other"}, "schema must be"),
                ("schema_version", {"schema_version": 2}, "schema_version must be"),
                ("schema_version bool", {"schema_version": True}, "schema_version must be"),
            ):
                with self.subTest(label):
                    data = copy.deepcopy(fixture["evidence_data"])
                    data.update(fields)
                    write_json(bad, data)
                    self.assert_incomplete(fixture, evidence=bad, needle=needle)

    def test_evidence_source_platform_and_soak_receipts_are_checked(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            root = fixture["root"]
            bad = root / "mutated-evidence.json"
            base = fixture["evidence_data"]

            def check(mutate, needle):
                data = copy.deepcopy(base)
                mutate(data)
                write_json(bad, data)
                self.assert_incomplete(fixture, evidence=bad, needle=needle)

            check(lambda d: d["source"].update(version=""), "version must be")
            check(lambda d: d["source"].update(version="x" * 65), "version must be")
            check(lambda d: d["source"].update(ref="A" * 40), "ref must be 40")
            check(lambda d: d["source"].update(tree="short"), "tree must be 40")
            check(lambda d: d["source"].pop("platform_sha256"),
                  "platform_sha256 must be an object")
            check(lambda d: d["source"].update(platform_sha256=[]),
                  "platform_sha256 must be an object")
            check(lambda d: d["source"].update(platform_sha256=None),
                  "platform_sha256 must be an object")
            check(lambda d: d["source"]["platform_sha256"].pop("windows"),
                  "platform_sha256.windows")
            check(lambda d: d["source"]["platform_sha256"].update(windows=None),
                  "platform_sha256.windows")
            check(lambda d: d["source"]["platform_sha256"].update(macos=None),
                  "platform_sha256.macos")
            check(lambda d: d["source"]["platform_sha256"].update(extra=None),
                  "unknown platform entry")
            check(lambda d: d["source"]["platform_sha256"].update(linux="A" * 64),
                  "must be 64 lowercase hex")
            check(lambda d: d["source"]["platform_sha256"].update(
                windows=d["source"]["platform_sha256"]["linux"]),
                "platform digests must be distinct")
            check(lambda d: d["source"]["platform_sha256"].update(linux="0" * 64),
                  "linux platform_sha256 does not match --binary")

            check(lambda d: d.pop("native_platforms"), "native_platforms")
            check(lambda d: d.update(native_platforms={}), "expected an array")
            check(lambda d: d["native_platforms"].pop(), "missing macos receipt")
            check(lambda d: d["native_platforms"].append(copy.deepcopy(d["native_platforms"][0])),
                  "duplicate native receipt")
            check(lambda d: d["native_platforms"][0].update(platform="other"),
                  "platform must be one of")
            check(lambda d: d["native_platforms"][0].update(native=False),
                  "native must be true")
            check(lambda d: d["native_platforms"][0].update(version="0.3.2"),
                  "version does not match source")
            check(lambda d: d["native_platforms"][0].update(ref="c" * 40),
                  "ref does not match source")
            check(lambda d: d["native_platforms"][0].update(tree="d" * 40),
                  "tree does not match source")
            check(lambda d: d["native_platforms"][0].update(binary_sha256="0" * 64),
                  "does not match --binary")
            check(lambda d: d["native_platforms"][1].update(binary_sha256="0" * 64),
                  "does not match source.platform_sha256[windows]")
            check(lambda d: d["native_platforms"][2].update(
                binary_sha256=d["source"]["platform_sha256"]["linux"]),
                "does not match source.platform_sha256[macos]")
            check(lambda d: d["native_platforms"][0].update(checks=[]),
                  "checks must be an object")
            for name in ("cancel", "reclaim_after_client_loss", "lock_release",
                         "upgrade_compat"):
                check(lambda d, name=name: d["native_platforms"][0]["checks"].update({name: False}),
                      "checks must be true")
            check(lambda d: d["native_platforms"][0]["checks"].pop("cancel"),
                  "checks must be true")
            check(lambda d: d.update(native_platforms=[
                copy.deepcopy(d["native_platforms"][0]) for _ in range(9)]),
                "exceeds")

            check(lambda d: d.pop("soak"), "evidence soak: expected an object")
            check(lambda d: d["soak"].update(binary_sha256="0" * 64),
                  "does not match --binary")
            check(lambda d: d["soak"].update(cycles=21), "does not match soak cycles")
            check(lambda d: d["soak"].update(cycles=-1), "nonnegative integer")
            check(lambda d: d["soak"].update(cycles=True), "nonnegative integer")
            check(lambda d: d["soak"].update(oom_kills=1), "oom_kills must be 0")
            check(lambda d: d["soak"].update(oom_kills=-1), "nonnegative integer")
            check(lambda d: d["soak"].update(oom_kills="0"), "nonnegative integer")
            check(lambda d: d["soak"].update(residual_work=True),
                  "residual_work must be false")
            check(lambda d: d["soak"].update(residual_work=0),
                  "residual_work must be a boolean")

    def test_compat_receipt_is_required_and_checked(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            root = fixture["root"]
            self.assert_incomplete(fixture, compat=OMIT, needle="missing compatibility run")
            self.assert_incomplete(fixture, compat=root / "missing-compat",
                                   needle="cycles.jsonl")
            self.assert_incomplete(fixture, compat=fixture["soak"],
                                   needle="previous_binary_checked must be true")
            compat = fixture["compat"]
            start_path = compat / "start.json"
            summary_path = compat / "summary.json"
            original_start = start_path.read_bytes()
            original_summary = summary_path.read_bytes()
            mutations = {
                "previous false": (summary_path, {"previous_binary_checked": False},
                                   "previous_binary_checked must be true"),
                "previous missing": (summary_path, "pop:previous_binary_checked",
                                     "previous_binary_checked must be true"),
                "requested zero": (start_path, {"requested_seconds": 0},
                                   "requested_seconds must be positive"),
                "requested short": (summary_path, {"requested_seconds": 21},
                                    "elapsed_s"),
                "guard false": (summary_path, {"guarded": False}, "guarded must be true"),
                "p95 mismatch": (summary_path, {"status_cli_p95_ms": 9.0},
                                 "does not match cycles p95"),
                "binary mismatch": (summary_path, {"binary_sha256": "0" * 64},
                                    "does not match --binary"),
                "cycles mismatch": (summary_path, {"cycles": 9}, "cycles 9 does not match"),
            }
            for label, (path, change, needle) in mutations.items():
                with self.subTest(label):
                    start_path.write_bytes(original_start)
                    summary_path.write_bytes(original_summary)
                    data = load_json(path)
                    if isinstance(change, str) and change.startswith("pop:"):
                        data.pop(change.split(":", 1)[1], None)
                    else:
                        data.update(change)
                    write_json(path, data)
                    self.assert_incomplete(fixture, needle=needle)

            start_path.write_bytes(original_start)
            summary_path.write_bytes(original_summary)
            summary_path.unlink()
            self.assert_incomplete(fixture, needle="missing summary.json")
            summary_path.write_bytes(original_summary)
            (compat / "cycles.jsonl").write_text("not json\n", encoding="utf-8")
            self.assert_incomplete(fixture, needle="invalid JSON")

    def test_same_artifact_for_compat_and_soak_is_rejected(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            summary_path = fixture["soak"] / "summary.json"
            summary = load_json(summary_path)
            summary["previous_binary_checked"] = True
            write_json(summary_path, summary)
            self.assert_incomplete(fixture, compat=fixture["soak"],
                                   needle="must be different artifacts")
            copied = fixture["root"] / "copied-soak"
            shutil.copytree(fixture["soak"], copied)
            self.assert_incomplete(fixture, compat=copied,
                                   needle="must be different artifacts")
            self.assert_complete(fixture)

    def test_bounded_cycle_parser_rejects_oversized_and_sparse_inputs(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            rows = fixture["soak_rows"]
            oversized = json.dumps({**rows[1], "padding": "x" * 70_000})
            text = json.dumps(rows[0]) + "\n" + oversized + "\n" + "".join(
                json.dumps(row) + "\n" for row in rows[2:])
            write_run(fixture["soak"], rows, 28800, 28800.5, fixture["sha"],
                      cycles_text=text)
            self.assert_incomplete(fixture, needle="exceeds 65536 bytes")

            # A corrupt summary claiming a huge cycle count is bounded and
            # reported as missing cycles without materializing the gap.
            summary_path = fixture["soak"] / "summary.json"
            write_run(fixture["soak"], rows, 28800, 28800.5, fixture["sha"])
            summary = load_json(summary_path)
            summary["cycles"] = 100_000
            write_json(summary_path, summary)
            report = self.assert_incomplete(fixture, needle="missing cycles")
            self.assertEqual(report["soak"]["p95_ms"], 19.0)
            self.assertEqual(report["soak"]["cycles"], 20)

    def test_truncated_cycle_line_is_incomplete(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(scratch)
            rows = fixture["soak_rows"]
            lines = [json.dumps(row) for row in rows]
            truncated = "".join(line + "\n" for line in lines[:-1]) + lines[-1][:30]
            write_run(fixture["soak"], rows, 28800, 28800.5, fixture["sha"],
                      cycles_text=truncated)
            self.assert_incomplete(fixture, needle="invalid JSON")


if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""Offline tests for release-evidence.py."""

import hashlib
import json
import math
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("release-evidence.py")
RC_SCRIPT = Path(__file__).with_name("verify-release-candidate.py")
STAGES = (60, 300, 900, 1800, 3600, 7200, 28800)
VERSION = "0.3.1"
REF = "a" * 40
TREE = "b" * 40
PREVIOUS_SHA = "c" * 64


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def nearest_p95(values):
    ordered = sorted(values)
    rank = math.ceil(95 * len(ordered) / 100)
    return ordered[max(1, rank) - 1]


def checks(**overrides):
    values = {
        "cancel": True,
        "reclaim_after_client_loss": True,
        "lock_release": True,
        "preset_profiles": True,
        "working_directory": True,
        "upgrade_compat": True,
    }
    values.update(overrides)
    return values


def receipt(platform, version, ref, tree, binary_sha, previous_sha, **overrides):
    record = {
        "schema": "tinycorgi.native-verification",
        "native": True,
        "platform": platform,
        "version": version,
        "ref": ref,
        "tree": tree,
        "binary_sha256": binary_sha,
        "previous_sha256": previous_sha,
        "checks": checks(),
        "cleanup": {
            "daemons_stopped": True,
            "temp_removed": True,
            "residual_work": False,
        },
        "previous_version": "0.3.0-beta",
    }
    record.update(overrides)
    return record


def fixture_rows(count, seconds, name):
    last = float(seconds) + 0.5
    first = max(0.1, last - count + 1)
    statuses = [5.0 + index * 5.0 for index in range(count)]
    return [
        {
            "cycle": index + 1,
            "pid": 101 if index < max(1, count - 1) else 202,
            "client": "tinycorgi",
            "server": "tinycorgi",
            "elapsed_s": float(first + index),
            "lease": f"tc_{name}_{index + 1:06x}",
            "status_ms": statuses[index],
            "rss_kib": 4000 + index * 10,
            "fds": 12 + index,
        }
        for index in range(count)
    ]


def monitor_metrics(rows):
    groups = {}
    for row in rows:
        entry = groups.setdefault(row["pid"], {"rss": [], "fds": []})
        entry["rss"].append(row["rss_kib"])
        entry["fds"].append(row["fds"])
    return {
        "monitored_pids": len(groups),
        "rss_peak_kib": max(max(entry["rss"]) for entry in groups.values()),
        "fds_peak": max(max(entry["fds"]) for entry in groups.values()),
    }


def write_run(directory, rows, seconds, binary_sha, previous=False):
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "cycles.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    elapsed = rows[-1]["elapsed_s"] + 0.25
    summary = {
        "cycles": len(rows),
        "elapsed_s": elapsed,
        "clock_ticks_per_sec": 100,
        "status_cli_p95_ms": nearest_p95([row["status_ms"] for row in rows]),
        "previous_binary_checked": previous,
        "requested_seconds": seconds,
        "binary_sha256": binary_sha,
        "guarded": True,
    }
    (directory / "summary.json").write_text(
        json.dumps(summary), encoding="utf-8")
    start = {
        "binary_sha256": binary_sha,
        "requested_seconds": seconds,
        "guarded": True,
    }
    (directory / "start.json").write_text(
        json.dumps(start), encoding="utf-8")
    return summary


def progress_entry(name, seconds, rows, summary, previous=False):
    entry = {
        "seconds": seconds,
        "directory": name,
        "cycles": len(rows),
        "p95_ms": summary["status_cli_p95_ms"],
        "guarded": True,
        "previous_binary_checked": previous,
        "elapsed_s": summary["elapsed_s"],
        "pressure_checks": 2,
        **monitor_metrics(rows),
    }
    if previous:
        entry.update({
            "previous": "/private/baseline/tinycorgi",
            "previous_sha256": PREVIOUS_SHA,
        })
    return entry


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


class ReleaseEvidenceTest(unittest.TestCase):
    def invoke(self, *args):
        return subprocess.run(
            [sys.executable, "-B", str(SCRIPT), *map(str, args)],
            capture_output=True, text=True, check=False, timeout=10,
        )

    def report(self, result):
        self.assertNotIn("Traceback", result.stderr)
        return json.loads(result.stdout)

    def build_fixture(self, root, through=28800, count=3):
        root = Path(root)
        binary = root / "tinycorgi"
        binary.write_bytes(b"candidate\n")
        binary_sha = digest(binary)
        manifest = root / "manifest.json"
        write_json(manifest, {
            "schema": "tinycorgi.release-benchmark-manifest",
            "schema_version": 1,
            "campaign": "release-readiness",
            "binary": {
                "version": VERSION,
                "ref": REF,
                "tree": TREE,
                "platform": "linux",
                "sha256": binary_sha,
            },
            "h09": {"stages_seconds": list(STAGES), "native_linux_required": True},
            "admission": {
                "backfill_canary": "No-Go",
                "production_admission_changed": False,
            },
        })
        staged = root / "staged"
        entries = []
        for seconds in STAGES:
            if seconds > through:
                break
            name = f"stage-{seconds}"
            rows = fixture_rows(count, seconds, name)
            summary = write_run(staged / name, rows, seconds, binary_sha)
            entries.append(progress_entry(name, seconds, rows, summary))
        compat_dir = staged / "compat"
        compat_rows = fixture_rows(count, 20, "compat")
        compat_summary = write_run(
            compat_dir, compat_rows, 20, binary_sha, previous=True)
        compatibility = progress_entry(
            "compat", 20, compat_rows, compat_summary, previous=True)
        write_json(staged / "progress.json", {
            "schema": "tinycorgi.soak-stages",
            "schema_version": 1,
            "binary_sha256": binary_sha,
            "through": through,
            "stages": entries,
            "compat": compatibility,
        })
        receipts = root / "receipts"
        platform_shas = {
            "linux": binary_sha,
            "windows": hashlib.sha256(b"windows candidate").hexdigest(),
            "macos": hashlib.sha256(b"macos candidate").hexdigest(),
        }
        paths = {}
        for platform in ("linux", "windows", "macos"):
            path = receipts / platform / "native.json"
            write_json(path, receipt(
                platform, VERSION, REF, TREE, platform_shas[platform],
                PREVIOUS_SHA, archive="tinycorgi.tar.gz",
                target="x86_64-unknown-linux-gnu", toolchain="rustc test"))
            paths[platform] = path
        return {
            "root": root,
            "binary": binary,
            "sha": binary_sha,
            "manifest": manifest,
            "staged": staged,
            "compat": compat_dir,
            "progress": staged / "progress.json",
            "receipts": receipts,
            "receipt_paths": paths,
            "evidence": root / "evidence.json",
        }

    def assert_complete(self, result):
        report = self.report(result)
        self.assertEqual(result.returncode, 0, report)
        self.assertEqual(report["status"], "COMPLETE")
        return report

    def assert_incomplete(self, result, needle=None):
        report = self.report(result)
        self.assertEqual(result.returncode, 3, report)
        self.assertEqual(report["status"], "INCOMPLETE")
        if needle is not None:
            self.assertIn(needle, " ".join(report["reasons"]))
        return report

    def test_manifest_binds_binary_and_preserves_no_go(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            binary = root / "tinycorgi"
            binary.write_bytes(b"candidate\n")
            output = root / "manifest.json"
            result = self.invoke(
                "manifest", "--binary", binary, "--version", VERSION,
                "--ref", REF, "--tree", TREE, "--platform", "linux",
                "--out", output,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            manifest = json.loads(output.read_text())
            self.assertEqual(manifest["binary"]["sha256"], digest(binary))
            self.assertEqual(manifest["h09"]["stages_seconds"],
                             [60, 300, 900, 1800, 3600, 7200, 28800])
            self.assertEqual(manifest["admission"], {
                "backfill_canary": "No-Go",
                "production_admission_changed": False,
            })
            self.assertNotIn(str(root), json.dumps(manifest))

    def test_native_matrix_requires_all_platforms(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            receipts = root / "receipts"
            receipts.mkdir()
            previous = PREVIOUS_SHA
            for platform in ("linux", "windows"):
                path = receipts / f"{platform}.json"
                path.write_text(json.dumps(
                    receipt(platform, VERSION, REF, TREE, "1" * 64, previous)))
            result = self.invoke(
                "native-matrix", "--receipts", receipts, "--version", VERSION,
                "--ref", REF, "--tree", TREE, "--out", root / "matrix.json",
            )
            self.assertEqual(result.returncode, 3)
            self.assertIn("missing macos", result.stdout)

    def test_native_matrix_is_path_free_and_binds_receipt_hashes(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            receipts = root / "receipts"
            receipts.mkdir()
            paths = []
            for platform, digest_value in zip(
                    ("linux", "windows", "macos"),
                    ("1" * 64, "2" * 64, "3" * 64), strict=True):
                path = receipts / platform / "native.json"
                path.parent.mkdir()
                path.write_text(json.dumps(
                    receipt(platform, VERSION, REF, TREE, digest_value,
                            PREVIOUS_SHA)))
                paths.append(path)
            output = root / "matrix.json"
            result = self.invoke(
                "native-matrix", "--receipts", receipts, "--version", VERSION,
                "--ref", REF, "--tree", TREE, "--out", output,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            matrix = json.loads(output.read_text())
            self.assertEqual(matrix["status"], "COMPLETE")
            self.assertEqual([item["platform"] for item in matrix["platforms"]],
                             ["linux", "windows", "macos"])
            for item, path in zip(matrix["platforms"], paths, strict=True):
                self.assertEqual(item["receipt_sha256"], digest(path))
            self.assertNotIn(str(root), json.dumps(matrix))
            self.assertEqual(matrix["release_gate"], "BLOCKED_ON_H09")

    def test_native_matrix_requires_package_release_checks(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            receipts = root / "receipts"
            receipts.mkdir()
            for platform, digest_value in zip(
                    ("linux", "windows", "macos"),
                    ("1" * 64, "2" * 64, "3" * 64), strict=True):
                path = receipts / platform / "native.json"
                write_json(path, receipt(
                    platform, VERSION, REF, TREE, digest_value,
                    PREVIOUS_SHA, checks=checks(preset_profiles=False)))
            result = self.invoke(
                "native-matrix", "--receipts", receipts, "--version", VERSION,
                "--ref", REF, "--tree", TREE, "--out", root / "matrix.json",
            )
            self.assert_incomplete(result, "checks.preset_profiles")

    def test_verify_complete_fixture_passes_and_feeds_rc_verifier(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = self.build_fixture(scratch)
            result = self.invoke(
                "verify",
                "--binary", fixture["binary"],
                "--manifest", fixture["manifest"],
                "--staged", fixture["staged"],
                "--compat", fixture["compat"],
                "--receipts", fixture["receipts"],
                "--out", fixture["evidence"],
            )
            report = self.assert_complete(result)
            evidence = json.loads(fixture["evidence"].read_text())
            self.assertEqual(evidence["soak"]["cycles"], 3)
            self.assertEqual(
                evidence["source"]["platform_sha256"]["linux"], fixture["sha"])
            text = fixture["evidence"].read_text()
            self.assertNotIn(str(fixture["root"]), text)
            self.assertNotIn("/private/baseline", text)
            rc = subprocess.run(
                [sys.executable, "-B", str(RC_SCRIPT),
                 "--binary", str(fixture["binary"]),
                 "--soak", str(fixture["staged"] / "stage-28800"),
                 "--compat", str(fixture["compat"]),
                 "--evidence", str(fixture["evidence"])],
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertEqual(rc.returncode, 0, rc.stdout + rc.stderr)
            self.assertEqual(json.loads(rc.stdout)["status"], "COMPLETE")
            self.assertEqual(report["evidence_sha256"],
                             digest(fixture["evidence"]))

    def test_h09_accepts_soak_stages_progress(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = self.build_fixture(scratch, through=300)
            result = self.invoke(
                "h09",
                "--binary", fixture["binary"],
                "--manifest", fixture["manifest"],
                "--staged", fixture["staged"],
                "--through", "300",
            )
            report = self.assert_complete(result)
            self.assertEqual(report["through"], 300)

    def test_verify_enforces_linux_receipt_digest(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = self.build_fixture(scratch)
            path = fixture["receipt_paths"]["linux"]
            record = json.loads(path.read_text())
            record["binary_sha256"] = "d" * 64
            path.write_text(json.dumps(record))
            result = self.invoke(
                "verify",
                "--binary", fixture["binary"],
                "--manifest", fixture["manifest"],
                "--staged", fixture["staged"],
                "--compat", fixture["compat"],
                "--receipts", fixture["receipts"],
                "--out", fixture["evidence"],
            )
            self.assert_incomplete(result, "linux binary_sha256")
            self.assertFalse(fixture["evidence"].exists())

    def test_verify_rejects_progress_cycle_mismatch(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = self.build_fixture(scratch)
            progress = json.loads(fixture["progress"].read_text())
            progress["stages"][-1]["cycles"] += 1
            fixture["progress"].write_text(json.dumps(progress))
            result = self.invoke(
                "verify",
                "--binary", fixture["binary"],
                "--manifest", fixture["manifest"],
                "--staged", fixture["staged"],
                "--compat", fixture["compat"],
                "--receipts", fixture["receipts"],
                "--out", fixture["evidence"],
            )
            self.assert_incomplete(result, "cycles")
            self.assertFalse(fixture["evidence"].exists())

    def test_verify_requires_distinct_valid_compat_artifact(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = self.build_fixture(scratch)
            common = [
                "verify",
                "--binary", fixture["binary"],
                "--manifest", fixture["manifest"],
                "--staged", fixture["staged"],
                "--receipts", fixture["receipts"],
                "--out", fixture["evidence"],
            ]
            missing = self.invoke(*common, "--compat", fixture["root"] / "absent")
            self.assert_incomplete(missing, "compat")
            same = self.invoke(
                *common, "--compat", fixture["staged"] / "stage-28800")
            self.assert_incomplete(same, "different artifacts")
            summary_path = fixture["compat"] / "summary.json"
            summary = json.loads(summary_path.read_text())
            summary["previous_binary_checked"] = False
            summary_path.write_text(json.dumps(summary))
            not_previous = self.invoke(*common, "--compat", fixture["compat"])
            self.assert_incomplete(not_previous, "previous_binary_checked")
            self.assertFalse(fixture["evidence"].exists())

    def test_malformed_inputs_fail_closed_without_output(self):
        with tempfile.TemporaryDirectory() as scratch:
            fixture = self.build_fixture(scratch)
            common = [
                "verify",
                "--binary", fixture["binary"],
                "--manifest", fixture["manifest"],
                "--staged", fixture["staged"],
                "--compat", fixture["compat"],
                "--receipts", fixture["receipts"],
                "--out", fixture["evidence"],
            ]
            fixture["progress"].write_text("{broken")
            self.assert_incomplete(self.invoke(*common))
            self.assertFalse(fixture["evidence"].exists())
            progress = json.loads((fixture["staged"] / "stage-60" / "start.json").read_text())
            self.assertIn("binary_sha256", progress)
            fixture["progress"].write_text(json.dumps({
                "schema": "tinycorgi.soak-stages",
                "schema_version": True,
                "binary_sha256": fixture["sha"],
                "through": 28800,
                "stages": [],
            }))
            broken = self.assert_incomplete(self.invoke(*common))
            self.assertTrue(any("schema_version" in reason or "stage" in reason
                                for reason in broken["reasons"]))
            fixture["manifest"].write_text("[]")
            self.assert_incomplete(self.invoke(*common))
            self.assertFalse(fixture["evidence"].exists())


if __name__ == "__main__":
    unittest.main()

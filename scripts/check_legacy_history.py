"""Verify that efficiency stats tolerate pre-telemetry history records."""

import argparse
import json
import sqlite3
import subprocess
import tempfile
from pathlib import Path


SCHEMA = """
CREATE TABLE run_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    lease_id TEXT NOT NULL,
    fingerprint_key TEXT NOT NULL,
    repo_id TEXT NOT NULL,
    runner TEXT NOT NULL,
    subcommand TEXT NOT NULL,
    normalized_target TEXT NOT NULL,
    session_id TEXT NOT NULL,
    allocated_workers INTEGER NOT NULL,
    peak_mb INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL,
    outcome_class TEXT NOT NULL,
    recorded_at_unix_s INTEGER NOT NULL
);
CREATE TABLE job_diagnostics (
    job_id TEXT PRIMARY KEY,
    fingerprint_key TEXT NOT NULL,
    session_id TEXT NOT NULL,
    outcome_class TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    recorded_at_unix_s INTEGER NOT NULL
);
"""


def create_legacy_db(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        connection.executescript(SCHEMA)
        connection.execute(
            """
            INSERT INTO run_history (
                lease_id, fingerprint_key, repo_id, runner, subcommand,
                normalized_target, session_id, allocated_workers, peak_mb,
                duration_ms, outcome_class, recorded_at_unix_s
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "tc_legacy_1",
                "fp-legacy",
                "repo",
                "cargo",
                "test",
                "all",
                "session",
                2,
                384,
                1200,
                "Passed",
                1,
            ),
        )
        connection.execute(
            """
            INSERT INTO job_diagnostics (
                job_id, fingerprint_key, session_id, outcome_class,
                payload_json, recorded_at_unix_s
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "tc_legacy_1",
                "fp-legacy",
                "session",
                "Passed",
                json.dumps(
                    {
                        "execution": {
                            "queue_ms": 17,
                            "queue_reason": "",
                            "reservation_mb": 512,
                        }
                    }
                ),
                1,
            ),
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        db = Path(directory) / "history.db"
        create_legacy_db(db)
        result = subprocess.run(
            [str(binary), "stats", "--db", str(db), "--efficiency", "--json"],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"legacy stats failed with {result.returncode}: {result.stderr}"
            )
        report = json.loads(result.stdout)
        efficiency = report["efficiency"]
        expected = {
            "runs": 1,
            "queue_samples": 1,
            "queue_p50_ms": 17,
            "queue_p95_ms": 17,
            "queue_p99_ms": 17,
            "forecast_samples": 0,
            "cpu_samples": 0,
            "worker_samples": 1,
            "reclaim_samples": 0,
        }
        for key, value in expected.items():
            actual = report.get(key, efficiency.get(key))
            if actual != value:
                raise RuntimeError(f"{key}: expected {value}, got {actual}")
        for key in (
            "mean_absolute_grant_error_mb",
            "mean_cpu_usage_usec",
            "reclaim_confirmed",
        ):
            if efficiency[key] is not None:
                raise RuntimeError(f"{key} should remain null for legacy data")
        print(json.dumps({"status": "COMPLETE", "runs": report["runs"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

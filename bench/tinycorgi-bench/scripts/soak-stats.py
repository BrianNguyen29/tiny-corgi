#!/usr/bin/env python3
"""Summarize lease-soak.py output offline without running the soak."""

import argparse
import json
import math
from pathlib import Path

MAX_REPORTED_MISSING_CYCLES = 100
# Conservative bounds for a normal 8h soak (roughly a few MB of cycles.jsonl).
MAX_SUMMARY_BYTES = 1024 * 1024
MAX_LINE_BYTES = 64 * 1024
MAX_TOTAL_BYTES = 16 * 1024 * 1024
MAX_CYCLES = 50_000
MAX_LINES = 100_000
MAX_REASONS = 200
MAX_REASON_CHARS = 512
MAX_LEASE_CHARS = 256
MAX_INT_BITS = 64


def add_reason(reasons, message):
    if len(reasons) >= MAX_REASONS:
        return False
    text = str(message)
    if len(text) > MAX_REASON_CHARS:
        text = text[:MAX_REASON_CHARS - 3] + "..."
    reasons.append(text)
    return True


def join_bounded(items, limit=MAX_REASON_CHARS):
    parts = []
    used = 0
    for index, item in enumerate(items):
        part = str(item)
        if len(part) > limit:
            part = part[:limit]
        separator = ", " if index else ""
        if used + len(separator) + len(part) > limit:
            parts.append("...")
            break
        parts.append(separator + part)
        used += len(separator) + len(part)
    return "".join(parts)


def nonnegative_number(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        if value.bit_length() > MAX_INT_BITS or value < 0:
            return None
        return value
    if isinstance(value, float) and math.isfinite(value) and value >= 0:
        return value
    return None


def nonnegative_int(value):
    if (isinstance(value, int) and not isinstance(value, bool)
            and value >= 0 and value.bit_length() <= MAX_INT_BITS):
        return value
    return None


def percentile(values, percent):
    if not values:
        return None
    rank = math.ceil(percent * len(values) / 100)
    return values[min(len(values), max(1, rank)) - 1]


def row_error(row):
    if not isinstance(row, dict):
        return "row is not an object"
    cycle = row.get("cycle")
    if not isinstance(cycle, int) or isinstance(cycle, bool) or cycle < 1:
        return "cycle must be a positive integer"
    if cycle.bit_length() > MAX_INT_BITS:
        return "cycle integer exceeds limit"
    lease = row.get("lease")
    if not isinstance(lease, str) or not lease:
        return "lease must be a nonempty string"
    if len(lease) > MAX_LEASE_CHARS:
        return f"lease exceeds {MAX_LEASE_CHARS} characters"
    for field in ("status_ms", "elapsed_s", "rss_kib", "fds"):
        if nonnegative_number(row.get(field)) is None:
            return f"{field} must be a nonnegative number"
    if "pid" in row:
        pid = row["pid"]
        if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
            return "pid must be a positive integer"
        if pid.bit_length() > MAX_INT_BITS:
            return "pid integer exceeds limit"
    return None


def clean_row(row):
    clean = {
        "cycle": row["cycle"],
        "lease": row["lease"],
        "status_ms": row["status_ms"],
        "elapsed_s": row["elapsed_s"],
        "rss_kib": row["rss_kib"],
        "fds": row["fds"],
    }
    if "pid" in row:
        clean["pid"] = row["pid"]
    return clean


def load_cycles(path, reasons, max_line_bytes=MAX_LINE_BYTES,
                max_total_bytes=MAX_TOTAL_BYTES, max_cycles=MAX_CYCLES):
    rows = []
    try:
        stream = path.open("rb")
    except OSError as error:
        add_reason(reasons, f"cycles.jsonl unreadable: {error}")
        return rows
    total_bytes = 0
    line_number = 0
    try:
        with stream:
            while True:
                remaining = max_total_bytes - total_bytes
                read_limit = min(max_line_bytes + 1, max(1, remaining + 1))
                line = stream.readline(read_limit)
                if not line:
                    break
                line_number += 1
                total_bytes += len(line)
                if line_number > MAX_LINES:
                    add_reason(reasons, f"cycles.jsonl exceeds {MAX_LINES} lines")
                    break
                if total_bytes > max_total_bytes:
                    add_reason(reasons, f"cycles.jsonl exceeds {max_total_bytes} bytes total")
                    break
                if len(line) > max_line_bytes:
                    if not add_reason(
                            reasons,
                            f"cycles.jsonl line {line_number}: exceeds {max_line_bytes} bytes"):
                        break
                    # Drain the rest of an oversized line in bounded chunks.
                    exceeded_total = False
                    while not line.endswith(b"\n"):
                        remaining = max_total_bytes - total_bytes
                        read_limit = min(8192, max(1, remaining + 1))
                        line = stream.readline(read_limit)
                        if not line:
                            break
                        total_bytes += len(line)
                        if total_bytes > max_total_bytes:
                            add_reason(
                                reasons,
                                f"cycles.jsonl exceeds {max_total_bytes} bytes total")
                            exceeded_total = True
                            break
                    if exceeded_total:
                        break
                    continue
                try:
                    text = line.decode("utf-8")
                except UnicodeDecodeError as error:
                    if not add_reason(
                            reasons,
                            f"cycles.jsonl line {line_number}: unreadable UTF-8 ({error})"):
                        break
                    continue
                if not text.strip():
                    continue
                try:
                    row = json.loads(text)
                except json.JSONDecodeError as error:
                    if not add_reason(
                            reasons,
                            f"cycles.jsonl line {line_number}: invalid JSON ({error.msg})"):
                        break
                    continue
                except (ValueError, RecursionError) as error:
                    if not add_reason(
                            reasons,
                            f"cycles.jsonl line {line_number}: invalid JSON ({error})"):
                        break
                    continue
                problem = row_error(row)
                if problem:
                    if not add_reason(reasons, f"cycles.jsonl line {line_number}: {problem}"):
                        break
                    continue
                if len(rows) >= max_cycles:
                    add_reason(reasons, f"cycles.jsonl exceeds {max_cycles} cycles")
                    break
                rows.append(clean_row(row))
    except OSError as error:
        add_reason(reasons, f"cycles.jsonl unreadable: {error}")
    return rows


def load_summary(path, reasons, max_bytes=MAX_SUMMARY_BYTES):
    try:
        with path.open("rb") as stream:
            data = stream.read(max_bytes + 1)
    except FileNotFoundError:
        add_reason(reasons, "missing summary.json")
        return None
    except OSError as error:
        add_reason(reasons, f"summary.json unreadable: {error}")
        return None
    if len(data) > max_bytes:
        add_reason(reasons, f"summary.json: exceeds {max_bytes} bytes")
        return None
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as error:
        add_reason(reasons, f"summary.json unreadable: {error}")
        return None
    try:
        summary = json.loads(text)
    except json.JSONDecodeError as error:
        add_reason(reasons, f"summary.json: invalid JSON ({error.msg})")
        return None
    except (ValueError, RecursionError) as error:
        add_reason(reasons, f"summary.json: invalid JSON ({error})")
        return None
    if not isinstance(summary, dict):
        add_reason(reasons, "summary.json: expected an object")
        return None
    return summary


def analyze(directory, max_line_bytes=MAX_LINE_BYTES, max_total_bytes=MAX_TOTAL_BYTES,
            max_summary_bytes=MAX_SUMMARY_BYTES, max_cycles=MAX_CYCLES):
    reasons = []
    rows = load_cycles(directory / "cycles.jsonl", reasons,
                       max_line_bytes=max_line_bytes, max_total_bytes=max_total_bytes,
                       max_cycles=max_cycles)
    summary = load_summary(directory / "summary.json", reasons, max_bytes=max_summary_bytes)
    if not rows:
        add_reason(reasons, "no completed cycles recorded")

    lease_counts = {}
    for row in rows:
        lease_counts[row["lease"]] = lease_counts.get(row["lease"], 0) + 1
    duplicate_leases = sorted(lease for lease, count in lease_counts.items() if count > 1)
    if duplicate_leases:
        add_reason(reasons, "duplicate leases: " + join_bounded(duplicate_leases))

    cycle_counts = {}
    for row in rows:
        cycle_counts[row["cycle"]] = cycle_counts.get(row["cycle"], 0) + 1
    duplicate_cycles = sorted(cycle for cycle, count in cycle_counts.items() if count > 1)
    if duplicate_cycles:
        add_reason(reasons, "duplicate cycles: " + join_bounded(duplicate_cycles))
    observed_cycles = [row["cycle"] for row in rows]
    if observed_cycles != sorted(observed_cycles):
        add_reason(reasons, "cycle rows are out of order")
    if any(later["elapsed_s"] < earlier["elapsed_s"]
           for earlier, later in zip(rows[:-1], rows[1:], strict=True)):
        add_reason(reasons, "cycle elapsed_s decreases")

    summary_cycles = None
    if summary is not None:
        raw_cycles = nonnegative_int(summary.get("cycles"))
        if raw_cycles is not None:
            summary_cycles = raw_cycles
            if raw_cycles != len(rows):
                add_reason(reasons,
                           f"summary cycles {raw_cycles} does not match {len(rows)} cycle rows")
        else:
            add_reason(reasons, "summary.json: cycles must be a nonnegative integer")
        elapsed = nonnegative_number(summary.get("elapsed_s"))
        if elapsed is None:
            add_reason(reasons, "summary.json: elapsed_s must be a nonnegative number")
        requested = nonnegative_int(summary.get("requested_seconds"))
        if requested is None:
            add_reason(reasons, "summary.json: requested_seconds must be a nonnegative integer")
        elif elapsed is not None and elapsed < requested:
            add_reason(
                reasons,
                f"summary.json: elapsed_s {elapsed} is shorter than requested_seconds {requested}")
        if elapsed is not None and rows:
            last_elapsed = max(row["elapsed_s"] for row in rows)
            if elapsed < last_elapsed:
                add_reason(
                    reasons,
                    f"summary.json: elapsed_s {elapsed} is earlier than last cycle elapsed_s {last_elapsed}")

    present_cycles = set(cycle_counts)
    expected = present_cycles | ({summary_cycles} if summary_cycles is not None else set())
    upper = max(expected, default=0)
    missing_count = upper - len(present_cycles)
    # At most len(present_cycles) entries can be present in any prefix.
    # Bound the scan itself even when a corrupt file claims billions of cycles.
    scan_end = min(upper, len(present_cycles) + MAX_REPORTED_MISSING_CYCLES)
    missing_cycles = []
    for cycle in range(1, scan_end + 1):
        if cycle not in present_cycles:
            missing_cycles.append(cycle)
            if len(missing_cycles) == MAX_REPORTED_MISSING_CYCLES:
                break
    if missing_count:
        shown = join_bounded(missing_cycles, limit=MAX_REASON_CHARS - 64)
        remaining = missing_count - len(missing_cycles)
        suffix = f" ... (+{remaining} more)" if remaining else ""
        add_reason(reasons, "missing cycles: " + shown + suffix)
    status_values = sorted(row["status_ms"] for row in rows)
    status_ms = {
        "p50": percentile(status_values, 50),
        "p95": percentile(status_values, 95),
        "p99": percentile(status_values, 99),
        "max": status_values[-1] if status_values else None,
    }

    pids = {}
    for row in rows:
        if "pid" not in row:
            continue
        pid = row["pid"]
        entry = pids.get(pid)
        if entry is None:
            entry = {
                "cycles": 0,
                "rss_kib": {"first": row["rss_kib"], "last": row["rss_kib"], "max": row["rss_kib"]},
                "fds": {"first": row["fds"], "last": row["fds"], "max": row["fds"]},
            }
            pids[pid] = entry
        entry["cycles"] += 1
        for field in ("rss_kib", "fds"):
            metric = entry[field]
            value = row[field]
            metric["last"] = value
            if value > metric["max"]:
                metric["max"] = value
    by_pid = {str(pid): pids[pid] for pid in sorted(pids)}

    return {
        "status": "INCOMPLETE" if reasons else "COMPLETE",
        "cycles": len(rows),
        "status_ms": status_ms,
        "by_pid": by_pid,
        "duplicate_leases": duplicate_leases,
        "missing_cycles": missing_cycles,
        "missing_cycle_count": missing_count,
        "reasons": reasons,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    report = analyze(args.directory)
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "COMPLETE" else 3


if __name__ == "__main__":
    raise SystemExit(main())

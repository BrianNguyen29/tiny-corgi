#!/usr/bin/env python3
"""Measure the low-core admission trade-off between presets and a private daemon.

Five arms run the same two commands. The default uses two generated Cargo fixtures.
Workspace mode uses checkout tests. Mixed modes pair Cargo with generated Python or Go tests.

  direct           runner defaults, both commands released together (unmanaged baseline)
  preset           worker count and command slots taken from `tinycorgi preset --json`
  preset_one_slot  the preset worker count, one command at a time (cheap static cap)
  preset_two_slot  the preset worker count, at most two commands at a time
  managed          two `tinycorgi run` clients on a private daemon whose socket, database,
                   job registry and cgroup slice all live under `<out>/daemon`

A fresh probe thread ticks for each arm and runs `git status --porcelain` over a
generated 10,000-file repository, reads 64 KiB and writes 4 KiB with `fsync`. Both fixture
commands run once before the first round so a cold compile is never charged to the first arm.
Per-arm JSONL files keep every raw tick. report.json includes per-job exits and durations, the batch makespan, lease
evidence from the client trace, and the paired ratios against the preset arm.

A round is only usable when every arm finished all jobs with exit 0 and collected at least
`--min-samples` successful probe ticks; a managed round also needs a lease id for every job.
Missing data yields `INCOMPLETE` instead of a fabricated ratio. Only the private daemon is
used: inherited `TINYCORGI_*` variables are removed, autostart is disabled and every
non-managed arm points at an unused socket so a user daemon is never contacted.

Exit codes: 0 PASS (or PLAN for `--dry-run`), 1 FAIL, 3 INCOMPLETE (2 is reserved for
invalid arguments).
"""

import argparse
import contextlib
import copy
import dataclasses
import hashlib
import json
import math
import os
import platform
import random
import re
import select
import shutil
import signal
import stat
import statistics
import subprocess
import threading
import time
import typing
from pathlib import Path

import bench_limits

ARMS = ("direct", "preset", "preset_one_slot", "preset_two_slot", "managed")
PRESET_PROFILE = "test"
JOB_COUNT = 2
PROBE_README_BYTES = 64 * 1024
PROBE_WRITE_BYTES = 4 * 1024
LATENCY_RATIO_LIMIT = 1.05
MAKESPAN_RATIO_LIMIT = 0.95
QUIET_PSI_SOME_AVG10 = 1.0
MAX_TICKS = 10000
MAX_MISSED = 0.10
AA_LIMITS = {"p95": 0.10, "makespan": 0.05}
CONFIRM_SAMPLES = 40
DEFAULT_MIN_SAMPLES = CONFIRM_SAMPLES
PROBE_STAGES = {
    "git": ("git",),
    "filesystem": ("read", "write"),
    "fsync": ("write", "fsync"),
    "combined": ("git", "read", "write", "fsync"),
}
PROBE_MODES = tuple(PROBE_STAGES)
PROBE_STAGE_ORDER = ("git", "read", "write", "fsync")
PRESSURE_KINDS = ("cpu", "memory", "io")
IO_COUNTERS = ("pswpin", "pswpout", "pgpgin", "pgpgout", "pgscan", "pgsteal")
SHARED_DRAIN_WAIT_SEC = 2.0
VERDICT_EXIT = {"PASS": 0, "FAIL": 1, "INCOMPLETE": 3, "PLAN": 0}

FIXTURE_MANIFEST = """[package]
name = "low-core-{name}"
version = "0.1.0"
edition = "2021"
publish = false

[workspace]
"""

FIXTURE_LIB = """//! Wall-clock bounded CPU demand for the low-core benchmark fixture.

/// Keeps every core busy for `millis` and returns the number of completed windows.
pub fn burn(millis: u64) -> u64 {
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(millis);
    let mut word = 0x9e37_79b9_7f4a_7c15_u64;
    let mut windows = 0_u64;
    while std::time::Instant::now() < deadline {
        for _ in 0..4096 {
            word = word
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
        }
        windows += 1;
    }
    std::hint::black_box(word);
    windows
}
"""

FIXTURE_TEST = """use low_core_{module}::burn;

fn millis() -> u64 {{
    std::env::var("LOW_CORE_WORK_MS")
        .ok()
        .and_then(|raw| raw.parse().ok())
        .unwrap_or({default_ms})
        .max(1)
}}

#[test]
fn work_one() {{
    assert!(burn(std::hint::black_box(millis())) > 0);
}}

#[test]
fn work_two() {{
    assert!(burn(std::hint::black_box(millis())) > 0);
}}

#[test]
fn work_three() {{
    assert!(burn(std::hint::black_box(millis())) > 0);
}}

#[test]
fn work_four() {{
    assert!(burn(std::hint::black_box(millis())) > 0);
}}

#[test]
fn work_five() {{
    assert!(burn(std::hint::black_box(millis())) > 0);
}}
"""

HOST_CONFIG = """schema_version = 1

[host]
memory_reserve_mb = {reserve}
unknown_job_mb = 1024
default_max_workers = 2

[policy]
on_daemon_unavailable = "fail"
"""


def _python_fixture_test(iterations):
    """Builds a deterministic Python checksum test for the mixed workload."""
    units = max(10_000, min(1_000_000, (iterations or 10_000_000) // 100))
    state = 1
    mask = (1 << 64) - 1
    for _ in range(units):
        state = (state * 6364136223846793005 + 1442695040888963407) & mask
    return f"""def test_checksum():
    state = 1
    mask = (1 << 64) - 1
    for _ in range({units}):
        state = (state * 6364136223846793005 + 1442695040888963407) & mask
    assert state == {state}
"""


TEST_RESULT = re.compile(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed")


class HarnessError(RuntimeError):
    """Raised when the measurement cannot start or must stop."""


@dataclasses.dataclass(frozen=True)
class ArmContext:
    """Inputs every arm shares inside one round."""

    binary: Path
    out: Path
    round_index: int
    workers: int
    preset_slots: int
    fixture: dict
    env: dict
    probe: "Probe"
    timeout_s: float


def percentile(values, fraction):
    """Nearest-rank percentile, `None` for an empty sample."""
    ordered = sorted(values)
    if not ordered:
        return None
    rank = max(1, math.ceil(fraction * len(ordered)))
    return ordered[rank - 1]


def order_for_round(index, arms=ARMS):
    """Rotates the arm order so every arm occupies every position over five rounds."""
    arms = tuple(arms)
    if not arms:
        return []
    shift = index % len(arms)
    return list(arms[shift:]) + list(arms[:shift])


def logical_cores():
    try:
        return len(os.sched_getaffinity(0))
    except AttributeError:
        return os.cpu_count() or 1


def read_meminfo():
    try:
        raw = Path("/proc/meminfo").read_text(encoding="utf-8")
    except OSError:
        return {"total_mb": None, "available_mb": None}
    fields = {}
    for line in raw.splitlines():
        name, _, rest = line.partition(":")
        fields[name] = rest.split()
    def kib(name):
        values = fields.get(name)
        if not values:
            return None
        try:
            return int(values[0]) // 1024
        except ValueError:
            return None
    return {"total_mb": kib("MemTotal"), "available_mb": kib("MemAvailable")}


def read_psi(kind):
    try:
        raw = Path(f"/proc/pressure/{kind}").read_text(encoding="utf-8")
    except OSError:
        return None
    sample = {}
    for line in raw.splitlines():
        parts = line.split()
        if not parts or parts[0] != "some":
            continue
        for item in parts[1:]:
            name, _, value = item.partition("=")
            try:
                sample[name] = float(value)
            except ValueError:
                return None
    return sample or None


def parse_pressure(text):
    """Parses both `some` and `full` PSI lines, keeping total microseconds integral."""
    parsed = {}
    for line in text.splitlines():
        parts = line.split()
        if not parts or parts[0] not in ("some", "full"):
            continue
        values = {}
        for item in parts[1:]:
            name, _, value = item.partition("=")
            try:
                values[name] = int(float(value)) if name == "total" else float(value)
            except ValueError:
                return None
        parsed[parts[0]] = values
    return parsed or None


def read_pressure(kind):
    try:
        raw = Path(f"/proc/pressure/{kind}").read_text(encoding="utf-8")
    except OSError:
        return None
    return parse_pressure(raw)


def read_pressure_all():
    return {kind: read_pressure(kind) for kind in PRESSURE_KINDS}


def parse_io_counters(text):
    counters = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) != 2 or parts[0] not in IO_COUNTERS:
            continue
        try:
            counters[parts[0]] = int(parts[1])
        except ValueError:
            return None
    return counters or None


def read_io_counters():
    try:
        raw = Path("/proc/vmstat").read_text(encoding="utf-8")
    except OSError:
        return None
    return parse_io_counters(raw)


def _page_size():
    try:
        return os.sysconf("SC_PAGE_SIZE")
    except (AttributeError, OSError, ValueError):
        return 4096


def host_snapshot():
    """Captures bounded host evidence at an arm boundary without raising on missing files."""
    return {
        "cpu": cpu_snapshot(),
        "memory": read_meminfo(),
        "psi": read_pressure_all(),
        "io": read_io_counters(),
    }


def cpu_snapshot():
    """Linux host counters. Busy time includes other applications and the probe."""
    try:
        counters = Path('/proc/stat').read_text().splitlines()[0].split()[1:9]
        values = list(map(int, counters))
        group = next(line[3:] for line in Path('/proc/self/cgroup').read_text().splitlines()
                     if line.startswith('0::'))
        root = Path('/sys/fs/cgroup')
        current = root / group.lstrip('/')
        effective = float(logical_cores())
        quotas = []
        while current.is_relative_to(root):
            limit = current / 'cpu.max'
            if limit.exists():
                quota, period = limit.read_text().split()
                if quota != 'max':
                    quotas.append(int(quota) / int(period))
                    effective = min(effective, quotas[-1])
            current = current.parent
        return {'total': sum(values), 'idle': sum(values[3:5]), 'host_cores': os.cpu_count(),
                'effective_cores': effective, 'quotas': quotas, 'psi': read_psi('cpu')}
    except (OSError, StopIteration, ValueError, IndexError, ZeroDivisionError):
        return None


def cpu_shadow(before, after, cap, workers):
    if not before or not after or before['effective_cores'] != after['effective_cores']:
        return None
    total = after['total'] - before['total']
    if total <= 0:
        return None
    busy = before['host_cores'] * (1 - (after['idle'] - before['idle']) / total)
    demand = cap * workers if workers else None
    budgets = {}
    for name, reserve in [('interactive', 2), ('balanced', 1), ('throughput', 0)]:
        budget = max(0, before['effective_cores'] - reserve)
        budgets[name] = {'cores': budget, 'fits': demand <= budget if demand else None}
    return {'host_busy_cores': round(busy, 3), 'peak_worker_slots': demand,
            'budgets': budgets, 'before': before, 'after': after}


def counter_deltas(before, after, keys):
    if not before or not after:
        return dict.fromkeys(keys)
    result = {}
    for key in keys:
        left, right = before.get(key), after.get(key)
        if (isinstance(left, (int, float)) and not isinstance(left, bool)
                and isinstance(right, (int, float)) and not isinstance(right, bool)
                and right >= left):
            result[key] = right - left
        else:
            result[key] = None
    return result


def cpu_aggregate(before, after, parent_cpu=None):
    host = None
    if before and after and before.get("effective_cores") == after.get("effective_cores"):
        total = after.get("total", 0) - before.get("total", 0)
        idle = after.get("idle", 0) - before.get("idle", 0)
        if total > 0 and 0 <= idle <= total:
            host_cores = before.get("host_cores") or 0
            busy = host_cores * (1 - idle / total)
            host = {
                "busy_cores": round(busy, 3),
                "busy_pct": round((1 - idle / total) * 100, 3),
                "total_ticks": total,
                "idle_ticks": idle,
                "busy_ticks": total - idle,
                "host_cores": host_cores,
                "effective_cores": before.get("effective_cores"),
            }
    if host is None and parent_cpu is None:
        return None
    if host is None:
        return {
            "busy_cores": None, "busy_pct": None, "total_ticks": None,
            "idle_ticks": None, "busy_ticks": None, "host_cores": None,
            "effective_cores": None, "parent_slice": parent_cpu,
        }
    return {**host, "parent_slice": parent_cpu}


def memory_aggregate(before, after, probe_host=None):
    memory_before = before or {}
    memory_after = after or {}
    before_available = memory_before.get("available_mb")
    after_available = memory_after.get("available_mb")
    total = memory_after.get("total_mb")
    if total is None:
        total = memory_before.get("total_mb")
    probe_min = (probe_host or {}).get("min_available_mb")
    values = [value for value in (before_available, after_available, probe_min)
              if isinstance(value, (int, float)) and not isinstance(value, bool)]
    if total is None and not values:
        return None
    return {
        "total_mb": total,
        "available_before_mb": before_available,
        "available_after_mb": after_available,
        "available_delta_mb": (after_available - before_available
                               if isinstance(before_available, (int, float))
                               and isinstance(after_available, (int, float)) else None),
        "min_available_mb": min(values) if values else None,
        "probe_min_available_mb": probe_min,
    }


def psi_aggregate(before, after, probe_host=None):
    if not before and not after:
        return None
    peaks = (probe_host or {}).get("psi_peak") or {}
    result = {}
    for kind in PRESSURE_KINDS:
        before_kind = (before or {}).get(kind)
        after_kind = (after or {}).get(kind)
        if not before_kind and not after_kind:
            result[kind] = None
            continue
        entry = {}
        for line in ("some", "full"):
            before_line = (before_kind or {}).get(line) or {}
            after_line = (after_kind or {}).get(line) or {}
            before_total = before_line.get("total")
            after_total = after_line.get("total")
            entry[f"{line}_total_us"] = (after_total - before_total
                                          if isinstance(before_total, (int, float))
                                          and isinstance(after_total, (int, float))
                                          and after_total >= before_total else None)
            entry[f"{line}_avg10_before"] = before_line.get("avg10")
            entry[f"{line}_avg10_after"] = after_line.get("avg10")
            observed = [entry[f"{line}_avg10_before"], entry[f"{line}_avg10_after"],
                        ((peaks.get(kind) or {}).get(f"{line}_avg10"))]
            observed = [value for value in observed
                        if isinstance(value, (int, float)) and not isinstance(value, bool)]
            entry[f"{line}_avg10_peak"] = max(observed) if observed else None
        result[kind] = entry
    return result if any(value is not None for value in result.values()) else None


def io_aggregate(before, after, elapsed_ms):
    if before is None and after is None:
        return None
    deltas = counter_deltas(before, after, IO_COUNTERS)
    seconds = elapsed_ms / 1000 if isinstance(elapsed_ms, (int, float)) and elapsed_ms > 0 else None
    page_size = _page_size()
    swap_in_mib = (round(deltas["pswpin"] * page_size / (1024 * 1024), 3)
                   if deltas["pswpin"] is not None else None)
    swap_out_mib = (round(deltas["pswpout"] * page_size / (1024 * 1024), 3)
                    if deltas["pswpout"] is not None else None)
    result = dict(deltas)
    result.update({
        "swap_in_mib": swap_in_mib,
        "swap_out_mib": swap_out_mib,
        "swap_in_mib_per_sec": round(swap_in_mib / seconds, 3)
        if swap_in_mib is not None and seconds else None,
        "swap_out_mib_per_sec": round(swap_out_mib / seconds, 3)
        if swap_out_mib is not None and seconds else None,
    })
    return result


def throughput_aggregate(elapsed_ms, successes, job_count, jobs, ticks):
    seconds = elapsed_ms / 1000 if isinstance(elapsed_ms, (int, float)) and elapsed_ms > 0 else None
    ticks = ticks or []
    ok_ticks = [tick for tick in ticks if tick.get("ok") is True]
    stage_counts = dict.fromkeys(PROBE_STAGE_ORDER, 0)
    for tick in ok_ticks:
        stages = tick.get("stages_ms") or {}
        if not isinstance(stages, dict):
            continue
        for stage in PROBE_STAGE_ORDER:
            if stage in stages:
                stage_counts[stage] += 1
    tests_passed = sum(
        ((job.get("tests") or {}).get("passed", 0) if isinstance(job.get("tests"), dict) else 0)
        for job in (jobs or [])
    )
    read_bytes = stage_counts["read"] * PROBE_README_BYTES
    write_bytes = stage_counts["write"] * PROBE_WRITE_BYTES
    total_bytes = read_bytes + write_bytes

    def rate(value):
        return round(value / seconds, 3) if seconds and value is not None else None

    return {
        "elapsed_ms": elapsed_ms,
        "jobs_completed": successes,
        "job_count": job_count,
        "jobs_per_sec": rate(successes) if isinstance(successes, (int, float)) else None,
        "tests_passed": tests_passed,
        "tests_per_sec": rate(tests_passed),
        "probe_ticks_ok": len(ok_ticks),
        "probe_ticks_per_sec": rate(len(ok_ticks)),
        "probe_stage_counts": stage_counts,
        "probe_stages_per_sec": {stage: rate(count) for stage, count in stage_counts.items()},
        "probe_read_bytes": read_bytes,
        "probe_write_bytes": write_bytes,
        "probe_bytes_per_sec": rate(total_bytes),
    }


def build_aggregate(before, after, elapsed_ms, ticks, jobs, successes, job_count,
                    probe_host=None, parent_cpu=None):
    before = before or {}
    after = after or {}
    return {
        "elapsed_ms": elapsed_ms,
        "cpu": cpu_aggregate(before.get("cpu"), after.get("cpu"), parent_cpu),
        "io": io_aggregate(before.get("io"), after.get("io"), elapsed_ms),
        "memory": memory_aggregate(before.get("memory"), after.get("memory"), probe_host),
        "psi": psi_aggregate(before.get("psi"), after.get("psi"), probe_host),
        "throughput": throughput_aggregate(elapsed_ms, successes, job_count, jobs, ticks),
    }


def read_swap_io():
    try:
        raw = Path("/proc/vmstat").read_text(encoding="utf-8")
    except OSError:
        return None
    counters = {}
    for line in raw.splitlines():
        parts = line.split(maxsplit=1)
        if len(parts) == 2 and parts[0] in ("pswpin", "pswpout"):
            try:
                counters[parts[0]] = int(parts[1])
            except ValueError:
                return None
    return counters if len(counters) == 2 else None


def wait_for_quiet(seconds):
    """Waits for memory pressure and swap traffic to fall back to idle between arms."""
    deadline = time.monotonic() + max(0.0, seconds)
    started = time.monotonic()
    before = read_swap_io()
    settled = False
    while True:
        time.sleep(min(0.3, max(0.0, deadline - time.monotonic())))
        psi = read_psi("memory")
        after = read_swap_io()
        swap_quiet = before is None or after is None or after == before
        pressure_quiet = psi is None or psi.get("avg10", 0.0) < QUIET_PSI_SOME_AVG10
        settled = swap_quiet and pressure_quiet
        if settled or time.monotonic() >= deadline:
            return {
                "waited_ms": round((time.monotonic() - started) * 1000, 1),
                "settled": settled,
                "psi_memory_some": psi,
                "swap_io": after,
            }
        before = after


def base_env():
    """Removes inherited control-plane state so no arm can reach a user daemon."""
    env = {
        key: value for key, value in os.environ.items()
        if not key.startswith("TINYCORGI_")
        and key not in ("CARGO_TARGET_DIR", "CARGO_BUILD_JOBS", "RUST_TEST_THREADS")
    }
    env.update(
        TINYCORGI_DISABLE_AUTOSTART="1",
        PYTHONDONTWRITEBYTECODE="1",
        CARGO_TERM_COLOR="never",
    )
    return env


def private_paths(root):
    """Points the unused-socket fallback at paths inside the output directory."""
    return {
        "TINYCORGI_SOCKET": str(root / "unused" / "sock"),
        "TINYCORGI_DB": str(root / "unused" / "history.db"),
        "TINYCORGI_JOBS_DIR": str(root / "unused" / "jobs"),
    }


class Probe(threading.Thread):
    """Measures interactive latency with one staged probe tick per interval."""

    def __init__(self, repo, scratch, interval_s, env, mode="combined"):
        super().__init__(name="low-core-probe", daemon=True)
        if mode not in PROBE_STAGES:
            raise ValueError(f"unsupported probe mode: {mode}")
        self.repo = repo
        self.scratch = scratch
        self.interval_s = max(0.01, interval_s)
        self.env = env
        self.mode = mode
        self._lock = threading.Lock()
        self._halt = threading.Event()
        self._ticks = []
        self.origin = time.monotonic()
        self._min_available_mb: int | float | None = None
        self._psi_peak: dict[str, dict[str, float | None]] = {
            kind: {"some_avg10": None, "full_avg10": None}
            for kind in PRESSURE_KINDS
        }

    def begin(self, origin):
        self.origin = origin
        self._sample_host()
        self.start()

    def run(self):
        due = self.origin
        while not self._halt.is_set() and len(self._ticks) < MAX_TICKS:
            self._tick(due)
            # Advance to the first future slot. A stalled probe never produces a burst.
            due += next_slot(due, time.monotonic(), self.interval_s) * self.interval_s
            self._halt.wait(max(0.0, due - time.monotonic()))

    def _sample_host(self):
        available = read_meminfo().get("available_mb")
        pressures = read_pressure_all()
        with self._lock:
            if (isinstance(available, (int, float)) and not isinstance(available, bool)
                    and (self._min_available_mb is None
                         or available < self._min_available_mb)):
                self._min_available_mb = available
            for kind, parsed in pressures.items():
                if not parsed:
                    continue
                for line in ("some", "full"):
                    value = (parsed.get(line) or {}).get("avg10")
                    if not isinstance(value, (int, float)) or isinstance(value, bool):
                        continue
                    key = f"{line}_avg10"
                    current = self._psi_peak[kind].get(key)
                    if current is None or value > current:
                        self._psi_peak[kind][key] = value

    def host_summary(self):
        with self._lock:
            return {
                "min_available_mb": self._min_available_mb,
                "psi_peak": {kind: dict(values) for kind, values in self._psi_peak.items()},
            }

    def _tick(self, due):
        started = time.monotonic()
        stages_ms = {}
        errors = []
        handle = None
        try:
            for stage in PROBE_STAGES[self.mode]:
                stage_start = time.monotonic()
                try:
                    if stage == "git":
                        if self.repo is None:
                            raise OSError("probe repository is not configured")
                        subprocess.run(
                            ["git", "status", "--porcelain"],
                            cwd=self.repo,
                            env=self.env,
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                            timeout=30,
                            check=True,
                        )
                    elif stage == "read":
                        with (self.scratch / "read.bin").open("rb") as reader:
                            reader.read(PROBE_README_BYTES)
                    elif stage == "write":
                        handle = (self.scratch / "write.tmp").open("wb")
                        handle.write(b"\0" * PROBE_WRITE_BYTES)
                        if "fsync" not in PROBE_STAGES[self.mode]:
                            handle.close()
                            handle = None
                    elif stage == "fsync":
                        if handle is None:
                            with (self.scratch / "write.tmp").open("r+b") as sync_handle:
                                os.fsync(sync_handle.fileno())
                        else:
                            handle.flush()
                            os.fsync(handle.fileno())
                            handle.close()
                            handle = None
                except (OSError, subprocess.SubprocessError) as failure:
                    errors.append(f"{stage}: {type(failure).__name__}: {failure}")
                finally:
                    stages_ms[stage] = round((time.monotonic() - stage_start) * 1000, 3)
        finally:
            if handle is not None:
                with contextlib.suppress(OSError):
                    handle.close()
        finished = time.monotonic()
        error = "; ".join(errors) if errors else None
        tick = {
            "due": due,
            "start": started,
            "end": finished,
            "response_ms": round((finished - due) * 1000, 3),
            "lateness_ms": round((started - due) * 1000, 3),
            "duration_ms": round((finished - started) * 1000, 3),
            "ok": error is None,
            "error": error,
            "mode": self.mode,
            "stages_ms": stages_ms,
        }
        self._sample_host()
        with self._lock:
            self._ticks.append(tick)

    def window(self, start, end):
        with self._lock:
            return [tick for tick in self._ticks if start <= tick["due"] < end]

    def stop(self):
        self._halt.set()
        self.join(timeout=32)
        if self.is_alive():
            raise HarnessError("probe still active after arm")


def next_slot(due, finished, interval):
    return max(1, math.floor((finished - due) / interval) + 1)


def stage_values(ticks):
    values = {stage: [] for stage in PROBE_STAGE_ORDER}
    for tick in ticks:
        if tick.get("ok") is not True:
            continue
        stages = tick.get("stages_ms")
        if not isinstance(stages, dict):
            continue
        for stage in PROBE_STAGE_ORDER:
            value = stages.get(stage)
            if (isinstance(value, (int, float)) and not isinstance(value, bool)
                    and math.isfinite(value) and value >= 0):
                values[stage].append(value)
    return values


def summarize_ticks(ticks, scheduled=None):
    """Summarizes probe ticks, keeping failures and partial stages visible."""
    ok = [tick["response_ms"] for tick in ticks if tick["ok"]]
    if scheduled is None:
        scheduled = len(ticks)
    stages = stage_values(ticks)
    return {
        "ticks": len(ticks),
        "scheduled": scheduled,
        "missed": max(0, scheduled - len(ticks)),
        "service_p95_ms": percentile([t["duration_ms"] for t in ticks if t["ok"]], 0.95),
        "p99_ms": percentile(ok, 0.99),
        "successful": len(ok),
        "p50_ms": percentile(ok, 0.50),
        "p95_ms": percentile(ok, 0.95),
        "max_ms": max(ok) if ok else None,
        "lateness_p95_ms": percentile([tick["lateness_ms"] for tick in ticks], 0.95),
        "errors": sorted({tick["error"] for tick in ticks if not tick["ok"]}),
        "stage_p95_ms": {stage: percentile(samples, 0.95)
                         for stage, samples in stages.items()},
        "stage_samples": {stage: len(samples) for stage, samples in stages.items()},
    }


def make_probe_inputs(root, files, mode="combined"):
    """Creates the Git repository and the read/write files the selected probe mode needs."""
    if mode not in PROBE_STAGES:
        raise ValueError(f"unsupported probe mode: {mode}")
    needs_git = "git" in PROBE_STAGES[mode]
    repo = None
    if needs_git:
        if shutil.which("git") is None:
            raise HarnessError("git is required for the interactive latency probe")
        repo = root / "probe" / "repo"
        repo.mkdir(parents=True, exist_ok=True)
        for index in range(files):
            (repo / f"file-{index:05d}.rs").write_text(
                f"// probe fixture {index}\n", encoding="utf-8"
            )
        subprocess.run(["git", "init", "-q"], cwd=repo, check=True, timeout=60)
    scratch = root / "probe"
    scratch.mkdir(parents=True, exist_ok=True)
    (scratch / "read.bin").write_bytes(b"x" * PROBE_README_BYTES)
    return repo, scratch


def fixture_digest(root):
    digest = hashlib.sha256()
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        digest.update(str(path.relative_to(root)).encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
    return digest.hexdigest()


def fixed_source(iterations):
    # Independently evaluate the affine recurrence modulo 2^64 by repeated squaring.
    if iterations >= 2**64:
        raise HarnessError("iteration count exceeds u64")
    word = 1
    a, b = 6364136223846793005, 1442695040888963407
    mask = 2**64 - 1
    remaining = iterations
    while remaining:
        if remaining & 1:
            word = (word * a + b) & mask
        a, b = a * a & mask, b * (a + 1) & mask
        remaining >>= 1
    return f"""pub fn burn(_: u64) -> u64 {{
    let mut word = 1u64;
    for _ in 0..{iterations}u64 {{
        word = std::hint::black_box(word.wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407));
    }}
    assert_eq!(word, {word}u64);
    1
}}
"""


def workspace_fixture(out):
    root = Path(__file__).resolve().parents[3]
    crates = []
    for package, suite in [("tinycorgi-protocol", "protocol_contracts"),
                           ("tinycorgi-core", "adapter_contracts")]:
        args = ["--locked", "--offline", "-p", package, "--test", suite,
                "--target-dir", str(out / "cargo" / package)]
        crates.append({"name": suite, "cwd": str(root), "args": args})
    return {"root": str(root), "work_ms": 0, "crates": crates, "workspace": True}


def write_fixture(root, work_ms, iterations=None, mixed=False, mixed_go=False):
    """Generate separate projects so the two commands never share a target lock."""
    fixture = root / "fixture"
    crates = []
    for name in (("alpha",) if mixed or mixed_go else ("alpha", "beta")):
        crate = fixture / name
        (crate / "src").mkdir(parents=True)
        (crate / "tests").mkdir()
        (crate / "Cargo.toml").write_text(
            FIXTURE_MANIFEST.format(name=name), encoding="utf-8"
        )
        source = FIXTURE_LIB if iterations is None else fixed_source(iterations)
        (crate / "src" / "lib.rs").write_text(source, encoding="utf-8")
        (crate / "tests" / f"{name}.rs").write_text(
            FIXTURE_TEST.format(module=name, default_ms=work_ms), encoding="utf-8"
        )
        crates.append({"name": f"low-core-{name}", "cwd": str(crate)})
    if mixed_go:
        module = fixture / 'go'
        module.mkdir()
        (module / 'go.mod').write_text('module example.org/lowcore\n\ngo 1.20\n')
        (module / 'work_test.go').write_text("""package lowcore

import "testing"

func TestChecksum(t *testing.T) {
    var sum uint64
    for i := uint64(1); i <= 10000000; i++ {
        sum += i
    }
    if sum != 50000005000000 {
        t.Fatal(sum)
    }
}
""")
        crates.append({'name': 'go-checksum', 'cwd': str(module), 'runner': 'go'})
    if mixed:
        module = fixture / "python"
        module.mkdir()
        (module / "test_checksum.py").write_text(
            _python_fixture_test(iterations), encoding="utf-8"
        )
        crates.append({"name": "python-checksum", "cwd": str(module),
                       "runner": "pytest", "args": ["test_checksum.py"]})
    return {"root": str(fixture), "work_ms": work_ms,
            "digest": fixture_digest(fixture), "iterations": iterations, "crates": crates}


def write_host_config(root, override, host):
    """Writes a fail-closed host policy sized for the measured machine."""
    if override:
        raw = Path(override).read_text(encoding="utf-8")
        path = root / "host.toml"
        path.write_text(raw, encoding="utf-8")
        return path
    total = host.get("total_mb") or 8192
    reserve = max(256, min(3072, total // 4))
    path = root / "host.toml"
    path.write_text(HOST_CONFIG.format(reserve=reserve), encoding="utf-8")
    return path


def read_preset(binary, config):
    result = subprocess.run(
        [str(binary), "preset", "--json", "--config", str(config)],
        capture_output=True,
        env=base_env(),
        text=True,
        timeout=180,
        check=False,
    )
    if result.returncode != 0:
        raise HarnessError(
            f"preset --json failed with exit {result.returncode}: {_tail_text(result.stderr)}"
        )
    try:
        return json.loads(result.stdout)
    except ValueError as error:
        raise HarnessError(f"preset --json returned invalid JSON: {error}") from error


def preset_settings(report):
    """Extracts the measured worker count and command slots from the preset report."""
    profiles = report.get("profiles")
    if not isinstance(profiles, list):
        raise HarnessError("preset report has no profiles list")
    profile = next(
        (item for item in profiles if isinstance(item, dict)
         and item.get("profile") == PRESET_PROFILE),
        None,
    )
    if profile is None:
        raise HarnessError(f"preset report has no {PRESET_PROFILE} profile")
    workers = profile.get("workers_per_command")
    slots = profile.get("command_slots")
    if not isinstance(workers, int) or workers < 1:
        raise HarnessError(
            f"preset {PRESET_PROFILE} profile has no worker count; the memory budget excluded it"
        )
    if not isinstance(slots, int) or slots < 1:
        raise HarnessError(f"preset {PRESET_PROFILE} profile has no command slot")
    return workers, min(slots, JOB_COUNT), profile


def job_commands(fixture, workers):
    """Apply Cargo worker flags only to Cargo commands."""
    commands = []
    for crate in fixture["crates"]:
        if crate.get('runner') == 'go':
            limit = ['-p', str(workers)] if workers else []
            commands.append({'label': crate['name'], 'cwd': crate['cwd'],
                             'argv': ['go', 'test', *limit, '-count=1', '-v', './...']})
            continue
        if crate.get("runner") == "pytest":
            commands.append({"label": crate["name"], "cwd": crate["cwd"],
                             "argv": ["pytest", "-q", "-p", "no:cacheprovider",
                                      "--color=no", *crate.get("args", [])]})
            continue
        argv = ["cargo", "test", *crate.get("args", [])]
        if workers:
            argv += ["-j", str(workers), "--", f"--test-threads={workers}"]
        commands.append({"label": crate["name"], "cwd": crate["cwd"], "argv": argv})
    return commands


def arm_cap(name, preset_slots):
    return {"direct": JOB_COUNT, "preset": preset_slots, "preset_one_slot": 1,
            "preset_two_slot": min(2, JOB_COUNT), "managed": JOB_COUNT}[name]


def aa_reference_name(slots):
    return "preset_one_slot" if slots == 1 else "preset_two_slot"


def arms_for_run(aa_only, slots):
    if aa_only:
        return ("preset", aa_reference_name(slots))
    return ARMS


def arm_spec(name, context):
    """Builds the jobs, slot cap and per-job environment for one arm."""
    workers = None if name == "direct" else context.workers
    jobs = []
    automatic = name == "managed" and context.fixture["auto_workers"]
    for index, command in enumerate(job_commands(context.fixture, None if automatic else workers)):
        spec = dict(command)
        spec["env"] = dict(context.env)
        spec["env"]["LOW_CORE_WORK_MS"] = str(context.fixture["work_ms"])
        if name == "managed":
            spec["env"].update(managed_env(context))
            spec["env"]["TINYCORGI_SESSION"] = f"low-core-{context.round_index}-{index}"
            trace = (
                context.out / "daemon" / f"round-{context.round_index}" / f"job-{index}.trace.json"
            )
            spec["env"]["TINYCORGI_BENCH_JOB_TRACE"] = str(trace)
            spec["trace"] = str(trace)
            spec["argv"] = managed_argv(context, spec["argv"])
        jobs.append(spec)
    return {"name": name, "cap": arm_cap(name, context.preset_slots),
            "workers": workers, "jobs": jobs}


def managed_env(context):
    round_dir = context.out / "daemon" / f"round-{context.round_index}"
    return {
        "TINYCORGI_SOCKET": str(round_dir / "sock"),
        "TINYCORGI_DB": str(round_dir / "history.db"),
        "TINYCORGI_JOBS_DIR": str(round_dir / "jobs"),
        "TINYCORGI_SLICE": active_slice_name(context.out),
    }


def managed_argv(context, cargo_argv):
    return managed_command(context.binary, context.out, context.round_index,
                           None if context.fixture["auto_workers"] else context.workers,
                           cargo_argv)


def managed_command(binary, out, round_index, workers, cargo_argv):
    """Wraps one cargo argv in the fail-closed managed client path."""
    round_dir = out / "daemon" / f"round-{round_index}"
    return [
        str(binary), "run", "--no-autostart",
        "--socket", str(round_dir / "sock"),
        "--config", str(out / "host.toml"),
        *(["--max-workers", str(workers)] if workers else []),
        "--", *cargo_argv,
    ]


def slice_name(out):
    stem = hashlib.sha256(str(out.resolve()).encode()).hexdigest()[:24]
    return f"tinycorgi_lowcore_{stem}.slice"


def shared_slice_name():
    getter = getattr(bench_limits, "shared_slice", None)
    if not callable(getter):
        return None
    try:
        value = getter()
    except (OSError, subprocess.SubprocessError, RuntimeError):
        return None
    return value if isinstance(value, str) and value else None


def active_slice_name(out):
    shared = shared_slice_name()
    return shared if shared else slice_name(out)


def current_cgroup_path(proc_root=Path("/proc")):
    try:
        text = (Path(proc_root) / "self" / "cgroup").read_text(encoding="utf-8")
    except OSError:
        return None
    for line in text.splitlines():
        if line.startswith("0::"):
            value = line[3:].strip()
            return value or None
    return None


def parent_group_for_shared(current_path, shared_name):
    if not current_path or not shared_name:
        return None
    parts = Path(current_path).parts
    try:
        index = parts.index(shared_name)
    except ValueError:
        return None
    if index == 0:
        return None
    return "/" + "/".join(parts[1:index + 1])


def workload_children(shared_name, proc_root=Path("/proc"), current_path=None,
                      wait_seconds=0.0, interval_s=0.05):
    """Finds workload processes under the shared parent, excluding this harness scope."""
    proc_root = Path(proc_root)
    if current_path is None:
        current_path = current_cgroup_path(proc_root)
    state = {
        "shared": shared_name,
        "control_group": None,
        "current_cgroup": current_path,
        "workload_children": None,
        "drained": None,
        "error": None,
    }
    if not current_path:
        state["error"] = "current cgroup unavailable"
        return state
    parent = parent_group_for_shared(current_path, shared_name)
    if not parent:
        state["error"] = "shared parent not in current cgroup"
        return state
    state["control_group"] = parent

    def scan():
        children = set()
        try:
            entries = list(proc_root.iterdir())
        except OSError as error:
            return None, f"{type(error).__name__}: {error}"
        for entry in entries:
            if not entry.name.isdigit():
                continue
            try:
                text = (entry / "cgroup").read_text(encoding="utf-8", errors="replace")
            except OSError:
                continue
            path = None
            for line in text.splitlines():
                if line.startswith("0::"):
                    path = line[3:].strip()
                    break
            if not path or (path != parent and not path.startswith(parent + "/")):
                continue
            if path == current_path or path.startswith(current_path + "/"):
                continue
            children.add(int(entry.name))
        return sorted(children), None

    deadline = time.monotonic() + max(0.0, wait_seconds)
    while True:
        children, error = scan()
        if error:
            state["error"] = error
            return state
        state["workload_children"] = children
        state["drained"] = not children
        if not children or time.monotonic() >= deadline:
            return state
        time.sleep(min(interval_s, max(0.0, deadline - time.monotonic())) or 0.01)


def guard_slice_snapshot(name):
    """Optional bench_limits snapshot API with a getattr fallback to local inspection."""
    for attr in ("snapshot", "slice_snapshot"):
        api = getattr(bench_limits, attr, None)
        if not callable(api):
            continue
        try:
            result = api(name)
        except TypeError:
            try:
                result = api()
            except (OSError, subprocess.SubprocessError, RuntimeError, ValueError):
                return None
        except (OSError, subprocess.SubprocessError, RuntimeError, ValueError):
            return None
        if isinstance(result, dict):
            return result
    return None


def shared_slice_state(name, wait_seconds=0.0):
    drain = workload_children(name, wait_seconds=wait_seconds)
    state = {
        "name": name,
        "shared": True,
        "control_group": drain.get("control_group"),
        "populated": None,
        "current_cgroup": drain.get("current_cgroup"),
        "workload_children": drain.get("workload_children"),
        "drained": drain.get("drained"),
        "error": drain.get("error"),
    }
    group = state["control_group"]
    if group:
        state["cpu_stat"] = slice_cpu(group)
        events = Path("/sys/fs/cgroup") / group.lstrip("/") / "cgroup.events"
        try:
            text = events.read_text(encoding="utf-8", errors="replace")
            state["populated"] = next(
                (line.split()[1] for line in text.splitlines() if line.startswith("populated")),
                None,
            )
        except OSError:
            pass
    snapshot = guard_slice_snapshot(name)
    if snapshot is not None:
        for key, value in snapshot.items():
            if key not in state or state.get(key) is None:
                state[key] = value
        if snapshot.get("workload_children") and not state.get("workload_children"):
            state["workload_children"] = list(snapshot["workload_children"])
            state["drained"] = False
    return state


def shared_parent_group(shared_name):
    if not shared_name:
        return None
    group = parent_group_for_shared(current_cgroup_path(), shared_name)
    if group:
        return group
    try:
        return control_group(shared_name) or None
    except (OSError, subprocess.SubprocessError):
        return None


def drain_summary(state):
    if not state or not state.get("shared"):
        return None
    return {
        "shared": state.get("name"),
        "control_group": state.get("control_group"),
        "current_cgroup": state.get("current_cgroup"),
        "workload_children": state.get("workload_children"),
        "drained": state.get("drained"),
        "error": state.get("error"),
    }


def open_daemon_log(path) -> typing.Any:
    factory = getattr(bench_limits, "bounded_log", None)
    if callable(factory):
        return factory(path)
    return Path(path).open("ab")


def wait_for_pressure(context, socket_path, deadline):
    attempts = 0
    delay = 0.05
    while (remaining := deadline - time.monotonic()) > 0:
        attempts += 1
        try:
            result = subprocess.run(
                [str(context.binary), "status", "--json", "--socket", str(socket_path)],
                env=context.env, cwd=context.out, capture_output=True, timeout=min(2, remaining),
                check=True,
            )
            status = json.loads(result.stdout)
        except (ValueError, subprocess.SubprocessError) as error:
            raise HarnessError(f"private daemon status unavailable: {error}") from error
        if not isinstance(status, dict) or type(status.get("pressure_throttled")) is not bool:
            raise HarnessError("private daemon missing pressure state")
        if not status["pressure_throttled"] and time.monotonic() <= deadline:
            return attempts
        # Avoid spawning a status client every 50 ms during a multi-second hold.
        time.sleep(min(delay, max(0, deadline - time.monotonic())))
        delay = min(0.5, delay * 2)
    raise HarnessError("private daemon pressure readiness timed out")


def start_daemon(context):
    round_dir = context.out / "daemon" / f"round-{context.round_index}"
    round_dir.mkdir(parents=True, exist_ok=True)
    argv = [str(context.binary), "daemon", "--socket", str(round_dir / "sock"),
            "--config", str(context.out / "host.toml"), "--db", str(round_dir / "history.db")]
    if context.fixture.get("trace_grants"):
        argv.extend(["--scheduler-trace", str(round_dir / "scheduler.jsonl")])
    log = open_daemon_log(round_dir / "daemon.log")
    env = dict(context.env)
    env.update(managed_env(context))
    started = time.monotonic()
    process = subprocess.Popen(
        argv,
        cwd=context.out,
        env=env,
        stdout=log,
        stderr=log,
        start_new_session=True,
    )
    try:
        ready_by = time.monotonic() + 15
        socket_path = round_dir / "sock"
        while time.monotonic() < ready_by:
            if process.poll() is not None:
                raise HarnessError(
                    f"private daemon exited before its socket was ready; see {round_dir}/daemon.log"
                )
            try:
                if stat.S_ISSOCK(socket_path.stat().st_mode):
                    socket_at = time.monotonic()
                    attempts = 0
                    if context.fixture.get("daemon_start") == "ready":
                        attempts = wait_for_pressure(context, socket_path, ready_by)
                    startup = {"socket_ms": (socket_at - started) * 1000,
                               "status_checks": attempts,
                               "startup_ms": (time.monotonic() - started) * 1000}
                    return {"process": process, "log": log, "dir": round_dir, "startup": startup}
            except FileNotFoundError:
                pass
            time.sleep(0.05)
        raise HarnessError(f"private daemon socket did not appear: {socket_path}")
    except BaseException:
        terminate_process(process)
        process.wait(timeout=10)
        log.close()
        raise


def stop_daemon(daemon):
    """Stops the private daemon and records how it exited."""
    code = None
    try:
        terminate_process(daemon["process"])
        code = daemon["process"].wait(timeout=15)
    except (OSError, subprocess.SubprocessError) as error:
        return {"exit": code, "error": f"{type(error).__name__}: {error}"}
    finally:
        daemon["log"].close()
    return {"exit": code}


def control_group(name):
    group = subprocess.run(
        ["systemctl", "--user", "show", "--property=ControlGroup", "--value", name],
        capture_output=True, text=True, timeout=15, check=True,
    ).stdout.strip()
    if group and Path(group).name != name:
        raise OSError("unexpected control group")
    return group or None


def slice_cpu(group):
    if not group:
        return None
    try:
        path = Path("/sys/fs/cgroup") / group.lstrip("/") / "cpu.stat"
        counters = {key: int(value) for key, value in
                    (line.split() for line in path.read_text().splitlines())
                    if key in ("usage_usec", "nr_throttled", "throttled_usec")}
    except (OSError, ValueError):
        return None
    for resource in ("cpu", "io", "memory"):
        try:
            lines = path.with_name(resource + ".pressure").read_text().splitlines()
            for line in lines:
                if line.startswith("some "):
                    fields = dict(field.split("=") for field in line.split()[1:])
                    counters[resource + "_stall_usec"] = int(fields["total"])
        except (OSError, ValueError, KeyError):
            continue
    return counters


def cpu_budget(group):
    """Intersect CPU quota along the hierarchy with the harness affinity."""
    root = Path("/sys/fs/cgroup")
    current = root / group.lstrip("/")
    try:
        cores = len(os.sched_getaffinity(0))
        while current != root and root in current.parents:
            quota, period = (current / "cpu.max").read_text().split()
            if quota != "max":
                cores = min(cores, int(quota) / int(period))
            current = current.parent
        return cores if cores > 0 else None
    except (OSError, ValueError, ZeroDivisionError, AttributeError):
        return None


def measured_cpu(before, after, elapsed_ms):
    if not before or not after or not elapsed_ms or elapsed_ms < 0:
        return None
    delta = {key: value - before[key] for key, value in after.items() if key in before}
    if "usage_usec" not in delta or min(delta.values()) < 0:
        return None
    delta["mean_cores"] = round(delta["usage_usec"] / (1000 * elapsed_ms), 3)
    return delta


def cleanup_slice(name, wait_seconds=0.0):
    """Reads the slice state and stops only a private slice owned by this run."""
    shared = shared_slice_name()
    if shared is not None:
        if name != shared:
            return {"name": name, "shared": True, "control_group": None,
                    "populated": None, "workload_children": None, "drained": False,
                    "error": f"shared mode requires {shared}"}
        return shared_slice_state(name, wait_seconds=wait_seconds)
    state = {"name": name, "control_group": None, "populated": None}
    try:
        state["control_group"] = control_group(name)
        group = state["control_group"]
        if not group and bench_limits.guarded():
            state['error'] = 'guarded slice disappeared'
        if group:
            state["cpu_stat"] = slice_cpu(group)
            events = Path("/sys/fs/cgroup") / group.lstrip("/") / "cgroup.events"
            text = events.read_text(encoding="utf-8", errors="replace")
            state["populated"] = next(
                (line.split()[1] for line in text.splitlines() if line.startswith("populated")),
                None,
            )
            subprocess.run(["systemctl", "--user", "stop", name],
                           capture_output=True, timeout=30, check=True)
    except (OSError, subprocess.SubprocessError) as error:
        state["error"] = f"{type(error).__name__}: {error}"
    return state


def terminate_process(process):
    """Terminates a job's whole process group, escalating to SIGKILL."""
    if process.poll() is not None:
        return
    _signal_group(process, signal.SIGTERM)
    try:
        process.wait(timeout=5)
        return
    except subprocess.TimeoutExpired:
        pass
    _signal_group(process, signal.SIGKILL)
    with contextlib.suppress(subprocess.TimeoutExpired):
        process.wait(timeout=5)


def _signal_group(process, sig):
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(os.getpgid(process.pid), sig)


def count_tests(text):
    """Count libtest results or the final pytest success summary."""
    passed = failed = 0
    for line in text.splitlines():
        if line.startswith('--- PASS: TestChecksum '):
            passed += 1
            continue
        match = TEST_RESULT.search(line)
        if not match:
            pytest = re.fullmatch(r"(\d+) passed(?:, .*)? in .+", line.strip())
            if pytest:
                passed += int(pytest.group(1))
            continue
        try:
            passed += int(match.group(2))
            failed += int(match.group(3))
        except ValueError:
            continue
    return {"passed": passed, "failed": failed}


def _tail_text(text, lines=20):
    return "\n".join(text.strip().splitlines()[-lines:])


def _digest(path):
    try:
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for block in iter(lambda: stream.read(65536), b''):
                digest.update(block)
        return digest.hexdigest()
    except OSError:
        return None


def _read_json(path):
    try:
        return json.loads(read_output(Path(path), 16384))
    except (OSError, ValueError):
        return None


def read_output(path, limit=1024 * 1024):
    with path.open('rb') as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise HarnessError(f'output exceeds {limit} bytes: {path}')
    return data.decode('utf-8', errors='replace')


def wait_for_job(running, timeout_ms=20):
    # Wait on Linux process descriptors to avoid rounding short jobs to 20 ms.
    if not hasattr(os, "pidfd_open"):
        time.sleep(min(2, timeout_ms) / 1000)
        return
    descriptors = []
    try:
        for job in running:
            descriptors.append(os.pidfd_open(job["process"].pid))
        poll = select.poll()
        for descriptor in descriptors:
            poll.register(descriptor, select.POLLIN)
        poll.poll(timeout_ms)
    except OSError:
        time.sleep(min(2, timeout_ms) / 1000)
    finally:
        for descriptor in descriptors:
            os.close(descriptor)


def launch_jobs(spec, log_dir, timeout_s, probe=None):
    """Releases jobs under a slot cap and reaps every child, including on exceptions."""
    log_dir.mkdir(parents=True, exist_ok=True)
    origin = time.monotonic()
    if probe:
        probe.begin(origin)
    pending = list(enumerate(spec["jobs"]))
    next_check = origin + 1
    running = []
    results = []
    try:
        while pending or running:
            if time.monotonic() >= next_check:
                bench_limits.check_host()
                next_check = time.monotonic() + 1
            while pending and len(running) < spec["cap"]:
                delay = pending[0][1].get("arrival_ms", 0) / 1000
                remaining = origin + delay - time.monotonic()
                if remaining > 0:
                    if not running:
                        time.sleep(min(remaining, 0.02))
                    break
                index, command = pending.pop(0)
                running.append(_spawn(index, command, log_dir, origin))
            progressed = False
            for job in list(running):
                code = job["process"].poll()
                if code is None and time.monotonic() - job["started"] >= timeout_s:
                    job["timeout"] = True
                    terminate_process(job["process"])
                    code = job["process"].wait()
                if code is None:
                    continue
                running.remove(job)
                results.append(_finish(job, code))
                progressed = True
            if not progressed and running:
                timeout_ms = 20
                if pending and len(running) < spec["cap"]:
                    arrival = origin + pending[0][1].get("arrival_ms", 0) / 1000
                    timeout_ms = max(0, min(20, math.ceil((arrival - time.monotonic()) * 1000)))
                wait_for_job(running, timeout_ms)
    finally:
        for job in running:
            terminate_process(job["process"])
            job["stdout"].close()
            job["stderr"].close()
    return {"origin": origin, "end": time.monotonic(),
            "jobs": sorted(results, key=lambda job: job["index"])}


def _spawn(index, command, log_dir, origin):
    if command.get("trace"):
        Path(command["trace"]).parent.mkdir(parents=True, exist_ok=True)
    stdout_path = log_dir / f"{index}-{command['label']}.stdout"
    stderr_path = log_dir / f"{index}-{command['label']}.stderr"
    stdout = stdout_path.open("wb")
    stderr = stderr_path.open("wb")
    try:
        process = subprocess.Popen(
            command["argv"],
            cwd=command["cwd"],
            env=command["env"],
            stdout=stdout,
            stderr=stderr,
            start_new_session=True,
        )
    except OSError:
        stdout.close()
        stderr.close()
        raise
    return {
        "index": index, "command": command, "process": process, "started": time.monotonic(),
        "origin": origin, "stdout": stdout, "stderr": stderr,
        "stdout_path": stdout_path, "stderr_path": stderr_path, "timeout": False,
    }


def _finish(job, code):
    job["stdout"].close()
    job["stderr"].close()
    ended = time.monotonic()
    stderr_text = _tail_text(read_output(job["stderr_path"], 16384))
    stdout_text = read_output(job["stdout_path"])
    return {
        "index": job["index"],
        "label": job["command"]["label"],
        "argv": job["command"]["argv"],
        "exit": code,
        "timeout": job["timeout"],
        "started_ms": round((job["started"] - job["origin"]) * 1000, 1),
        "arrival_ms": job["command"].get("arrival_ms", 0),
        "finished_ms": round((ended - job["origin"]) * 1000, 1),
        "duration_ms": round((ended - job["started"]) * 1000, 1),
        "tests": count_tests(stdout_text),
        "stdout_sha256": _digest(job["stdout_path"]),
        "stderr_tail": stderr_text,
        "trace": _read_json(job["command"].get("trace")) if job["command"].get("trace") else None,
    }


def measure(spec, context):
    """Runs one arm and returns its evidence, including the probe window."""
    if context.fixture.get("source_change"):
        for crate in context.fixture["crates"]:
            (Path(crate["cwd"]) / "src" / "lib.rs").write_text(
                fixed_source(context.fixture["changed_iterations"]), encoding="utf-8")
    if context.fixture.get('rebuild'):
        for crate in context.fixture['crates']:
            if 'runner' not in crate:
                (Path(crate['cwd']) / 'src' / 'lib.rs').touch(exist_ok=True)
    started = time.time()
    log_dir = context.out / "logs" / f"round-{context.round_index}" / spec["name"]
    shared = shared_slice_name()
    parent_group = shared_parent_group(shared) if shared else None
    before = host_snapshot()
    try:
        # Keep host snapshot I/O out of the parent CPU interval, especially for short jobs.
        parent_before = slice_cpu(parent_group) if parent_group else None
        cpu_start = time.monotonic_ns()
        launched = launch_jobs(spec, log_dir, context.timeout_s, context.probe)
        parent_after = slice_cpu(parent_group) if parent_group else None
        cpu_window_ms = (time.monotonic_ns() - cpu_start) / 1_000_000
        after = host_snapshot()
    finally:
        if context.probe.ident is not None:
            context.probe.stop()
    scheduled = math.ceil((launched["end"] - launched["origin"]) / context.probe.interval_s)
    jobs = launched["jobs"]
    successes = sum(1 for job in jobs if job["exit"] == 0 and not job["timeout"])
    elapsed_ms = round((launched["end"] - launched["origin"]) * 1000, 1)
    complete = len(jobs) == JOB_COUNT and successes == JOB_COUNT
    fail_open = any(job_fail_open(job) for job in jobs)
    workers = spec['workers']
    if spec['name'] == 'managed' and context.fixture['auto_workers']:
        allocations = auto_worker_allocations(jobs)
        workers = allocations[0] if allocations and len(set(allocations)) == 1 else None
    ticks = context.probe.window(launched["origin"], launched["end"])
    probe_host = (context.probe.host_summary()
                  if hasattr(context.probe, "host_summary") else None)
    parent_cpu = (measured_cpu(parent_before, parent_after, cpu_window_ms)
                  if shared and parent_group else None)
    if parent_cpu is not None:
        parent_cpu["window_ms"] = cpu_window_ms
        budget = cpu_budget(parent_group)
        parent_cpu["budget_cores"] = budget
        if budget:
            used = parent_cpu["usage_usec"] / (1000 * cpu_window_ms)
            parent_cpu["utilization_pct"] = round(100 * used / budget, 2)
            parent_cpu["idle_budget_cores"] = round(max(0, budget - used), 3)
        if complete:
            parent_cpu["cpu_ms_per_job"] = parent_cpu["usage_usec"] / (1000 * successes)
    aggregate = build_aggregate(before, after, elapsed_ms, ticks, jobs, successes, JOB_COUNT,
                                probe_host, parent_cpu)
    return {
        "cap": spec["cap"],
        "workers": workers,
        "started_unix_s": round(started, 3),
        "auto_workers": context.fixture["auto_workers"] and spec["name"] == "managed",
        "elapsed_ms": elapsed_ms,
        "makespan_ms": elapsed_ms if complete else None,
        "success_count": successes,
        "job_count": JOB_COUNT,
        "fail_open": fail_open,
        "lease_verified": (distinct_managed_leases(jobs)
                           if spec["name"] == "managed" else None),
        "jobs": jobs,
        "probe": summarize_ticks(ticks, scheduled),
        "cpu_shadow": cpu_shadow(before.get("cpu"), after.get("cpu"), spec["cap"], workers),
        "parent_cpu": parent_cpu,
        "aggregate": aggregate,
        "ticks": ticks,
        "error": None,
    }


def run_warmup(out, fixture, workers, env, timeout_s):
    """Runs both fixture commands once, unmeasured, so measured arms start warm."""
    commands = job_commands(fixture, workers)
    for command in commands:
        command["env"] = dict(env)
        command["env"]["LOW_CORE_WORK_MS"] = str(fixture["work_ms"])
    spec = {"name": "warmup", "cap": 1, "workers": workers, "jobs": commands}
    launched = launch_jobs(spec, out / "logs" / "warmup", timeout_s)
    jobs = launched["jobs"]
    failed = [job for job in jobs if job["timeout"] or job["exit"] != 0]
    if len(jobs) != JOB_COUNT or failed:
        detail = ", ".join(
            f"{job['label']}=timeout" if job["timeout"] else f"{job['label']}={job['exit']}"
            for job in jobs
        ) or "no job reached the runner"
        raise HarnessError(f"fixture warmup failed: {detail}")
    return {
        "argv": [job["argv"] for job in jobs],
        "durations_ms": [job["duration_ms"] for job in jobs],
        "tests": [job["tests"] for job in jobs],
    }


def failed_arm(spec, error):
    return {
        "cap": spec["cap"], "workers": spec["workers"], "started_unix_s": round(time.time(), 3),
        "elapsed_ms": None, "makespan_ms": None, "success_count": 0, "job_count": JOB_COUNT,
        "fail_open": False, "lease_verified": None if spec["name"] != "managed" else False,
        "jobs": [], "probe": summarize_ticks([]), "parent_cpu": None, "aggregate": None,
        "drain": None, "slice": None, "error": error,
    }


def prime_spec(spec):
    """Deep-copies the measured spec for history priming with separate traces and targets."""
    seed = copy.deepcopy(spec)
    for job in seed["jobs"]:
        env = job.setdefault("env", {})
        env.update(job.pop("prime_env", {}))
        trace = job.get("trace") or env.get("TINYCORGI_BENCH_JOB_TRACE")
        if trace:
            trace = f"{trace}.seed"
            job["trace"] = trace
            env["TINYCORGI_BENCH_JOB_TRACE"] = trace
    return seed


def execute_arm(name, context, *, spec=None):
    """Runs one arm; a private daemon lives only around the managed arm."""
    if spec is None:
        spec = arm_spec(name, context)
    shared = shared_slice_name()
    active_slice = active_slice_name(context.out)
    if name != "managed":
        try:
            arm = measure(spec, context)
        except (OSError, HarnessError) as error:
            arm = failed_arm(spec, f"{type(error).__name__}: {error}")
        if shared is not None:
            state = cleanup_slice(active_slice, wait_seconds=SHARED_DRAIN_WAIT_SEC)
            arm["slice"] = state
            arm["drain"] = drain_summary(state)
        return arm
    bench_limits.guard_slice(active_slice)
    daemon = None
    arm = None
    prime = None
    baseline = {}
    try:
        daemon = start_daemon(context)
        history = context.fixture["history"]
        if history != "cold":
            seed = prime_spec(spec)
            prime = launch_jobs(seed, daemon["dir"] / "seed", context.timeout_s)["jobs"]
            if (len(prime) != JOB_COUNT or any(job_fail_open(job) for job in prime)
                    or not distinct_managed_leases(prime)
                    or any(j["exit"] or j["timeout"] for j in prime)):
                raise HarnessError("history priming failed")
            if history == "restart":
                stopped = stop_daemon(daemon)
                daemon = None
                if stopped["exit"] != 0:
                    raise HarnessError("restart shutdown failed")
                if context.fixture.get("trace_grants"):
                    directory = context.out / "daemon" / f"round-{context.round_index}"
                    (directory / "scheduler.jsonl").rename(directory / "seed.jsonl")
                daemon = start_daemon(context)
            if shared is None:
                try:
                    baseline = slice_cpu(control_group(active_slice)) or None
                except (OSError, subprocess.SubprocessError):
                    baseline = None
        arm = measure(spec, context)
    except (OSError, HarnessError) as error:
        arm = failed_arm(spec, f"{type(error).__name__}: {error}")
    finally:
        shutdown = stop_daemon(daemon) if daemon else {"exit": None}
        slice_state = cleanup_slice(
            active_slice, wait_seconds=SHARED_DRAIN_WAIT_SEC if shared else 0.0)
        if arm is not None:
            arm["prime"] = prime
            arm["daemon"] = shutdown
            if daemon and "startup" in daemon:
                arm["daemon_startup"] = daemon["startup"]
            arm["slice"] = slice_state
            if shared is not None:
                arm["drain"] = drain_summary(slice_state)
                arm["managed_cpu"] = None
            else:
                arm["managed_cpu"] = measured_cpu(
                    baseline, slice_state.get("cpu_stat"), arm.get("makespan_ms"))
    return arm


def _is_tc_lease(lease):
    return isinstance(lease, str) and lease.startswith("tc_")


def job_lease_ids(jobs):
    """Returns the lease id the managed client recorded for each job, if any."""
    return [(job.get("trace") or {}).get("lease_id") for job in jobs or []]


def distinct_managed_leases(jobs):
    """True when every job holds its own `tc_` lease id."""
    leases = job_lease_ids(jobs)
    return (bool(leases) and all(_is_tc_lease(lease) for lease in leases)
            and len(set(leases)) == len(leases))


def job_fail_open(job):
    return "unmanaged fail-open" in (job.get("stderr_tail") or "")


def auto_worker_allocations(jobs):
    """Returns each job's positive trace allocation, or None when any is invalid."""
    allocations = []
    for job in jobs or []:
        trace = job.get("trace")
        value = trace.get("allocated_workers") if isinstance(trace, dict) else None
        if type(value) is not int or value <= 0:
            return None
        allocations.append(value)
    return allocations or None


def managed_problems(arm):
    """A managed arm needs a fresh `tc_` lease per job, a clean daemon and a drained slice."""
    problems = []
    if arm.get("fail_open"):
        problems.append("managed_fail_open")
    jobs = arm.get("jobs") or []
    leases = job_lease_ids(jobs)
    if not leases or any(not _is_tc_lease(lease) for lease in leases):
        problems.append("managed_lease_missing")
    elif len(set(leases)) != len(leases):
        problems.append("managed_lease_duplicate")
    if arm.get("prime") and set(leases).intersection(job_lease_ids(arm["prime"])):
        problems.append("reused_seed_lease")
    if arm.get("auto_workers") and auto_worker_allocations(jobs) is None:
        problems.append("managed_auto_workers_invalid")
    if jobs:
        daemon = arm.get("daemon")
        if not daemon:
            problems.append("managed_daemon_missing")
        elif daemon.get("exit") != 0:
            problems.append(f"managed_daemon_exit: {daemon.get('exit')}")
        state = arm.get("slice") or {}
        if state.get("shared"):
            if state.get("error"):
                problems.append("managed_slice_unconfirmed")
            elif state.get("drained") is not True:
                if state.get("workload_children"):
                    problems.append("workload_children_present")
                else:
                    problems.append("managed_slice_unconfirmed")
        else:
            if state.get("error") or (state.get("control_group")
                                       and state.get("populated") is None):
                problems.append("managed_slice_unconfirmed")
            if state.get("populated") == "1":
                problems.append("managed_slice_populated")
    return problems


def arm_problems(name, arm, min_samples):
    """Lists the reasons an arm cannot support a ratio; empty means valid."""
    problems = []
    jobs = arm.get("jobs") or []
    if any("tests" in j and (not j["tests"]["passed"] or j["tests"]["failed"]) for j in jobs):
        problems.append("missing_or_failed_tests")
    if arm.get("error"):
        problems.append(f"arm_error: {arm['error']}")
    if len(jobs) != arm.get("job_count", JOB_COUNT):
        problems.append("missing_jobs")
    if any(job.get("timeout") for job in jobs):
        problems.append("job_timeout")
    if arm.get("success_count") != arm.get("job_count", JOB_COUNT):
        problems.append(f"job_failed: {arm.get('success_count')}/{arm.get('job_count')} exit 0")
    probe = arm["probe"]
    if probe.get("scheduled") and probe["missed"] / probe["scheduled"] > MAX_MISSED:
        problems.append("probe_missed_over_10pct")
    if probe.get("ticks", 0) >= MAX_TICKS:
        problems.append("probe_limit_reached")
    if not arm.get("settle", {}).get("settled", True):
        problems.append("host_did_not_settle")
    if arm["probe"].get("errors"):
        problems.append("probe_error")
    if arm["probe"]["successful"] < min_samples:
        problems.append(
            f"insufficient_probe_samples: {arm['probe']['successful']} < {min_samples}"
        )
    drain = arm.get("drain")
    if drain:
        if drain.get("error"):
            problems.append(f"drain_unconfirmed: {drain['error']}")
        elif drain.get("workload_children"):
            problems.append("workload_children_present")
        elif drain.get("drained") is not True:
            problems.append("drain_unconfirmed")
    if name == "managed":
        problems.extend(managed_problems(arm))
    if name != "direct" and not arm.get("workers") and not arm.get("auto_workers"):
        problems.append("missing_preset_workers")
    return problems


def _arm_metric(arm, field):
    return arm["probe"][field] if field == "p95_ms" else arm[field]


def paired_ratios(rounds, numerator, denominator, field):
    """Median of per-round ratios over rounds where both arms are valid."""
    ratios = []
    for round_report in rounds:
        left = round_report["arms"].get(numerator)
        right = round_report["arms"].get(denominator)
        if not left or not right or left.get("problems") or right.get("problems"):
            continue
        top = _arm_metric(left, field)
        bottom = _arm_metric(right, field)
        if top is None or not bottom:
            continue
        ratios.append(round(top / bottom, 4))
    interval = None
    if len(ratios) >= 5:
        rng = random.Random(82)
        samples = [statistics.median(rng.choices(ratios, k=len(ratios))) for _ in range(1000)]
        interval = [percentile(samples, 0.025), percentile(samples, 0.975)]
    return {"rounds": len(ratios), "ratios": ratios, "bootstrap_median_95": interval,
            "median": round(statistics.median(ratios), 4) if ratios else None}


def score(rounds, requested_rounds, min_samples, aa_only=False, raw_checks=None):
    """Scores valid paired rounds; any missing data yields INCOMPLETE."""
    reasons = []
    if requested_rounds < len(ARMS):
        reasons.append("smoke_only_less_than_five_rounds")
    if len(rounds) != requested_rounds:
        reasons.append(f"measured_rounds: {len(rounds)} of {requested_rounds}")
    reference = None
    if aa_only:
        caps = {row.get("arms", {}).get("preset", {}).get("cap") for row in rounds
                if row.get("arms", {}).get("preset")}
        if caps == {1}:
            reference = "preset_one_slot"
        elif caps == {2}:
            reference = "preset_two_slot"
        else:
            reasons.append("aa_reference_missing")
        expected = ("preset", reference) if reference else ("preset",)
    else:
        expected = ARMS
    for round_report in rounds:
        if round_report.get("error"):
            reasons.append(f"round {round_report['round']}: {round_report['error']}")
        arms = round_report.get("arms") or {}
        for name, arm in arms.items():
            if aa_only and name not in expected:
                continue
            for problem in arm.get("problems") or []:
                reasons.append(f"round {round_report['round']} {name}: {problem}")
        for name in expected:
            if name not in arms:
                reasons.append(f"round {round_report['round']} {name}: arm_missing")
                continue
            successful = (arms[name].get("probe") or {}).get("successful")
            if not isinstance(successful, int) or successful < CONFIRM_SAMPLES:
                reasons.append(
                    f"round {round_report['round']} {name}: "
                    f"insufficient_confirmation_samples: {successful} < {CONFIRM_SAMPLES}"
                )
    if raw_checks is not None and not raw_checks.get("ok", True):
        raw_problems = raw_checks.get("problems") or []
        if raw_problems:
            reasons.extend(f"raw_ticks: {problem}" for problem in raw_problems)
        else:
            reasons.append("raw_ticks: verification_failed")
    thresholds = {
        "max_missed": MAX_MISSED,
        "aa_tolerance": AA_LIMITS,
        "latency_ratio": LATENCY_RATIO_LIMIT,
        "makespan_ratio": MAKESPAN_RATIO_LIMIT,
        "confirmation_samples": CONFIRM_SAMPLES,
    }
    if aa_only:
        comparisons = {}
        if reference is not None:
            control = {
                "p95": paired_ratios(rounds, "preset", reference, "p95_ms"),
                "makespan": paired_ratios(rounds, "preset", reference, "makespan_ms"),
            }
            comparisons["aa_preset_vs_" + reference.removeprefix("preset_")] = control
            for metric, tolerance in AA_LIMITS.items():
                value = control[metric]["median"]
                if value is None or not 1 - tolerance <= value <= 1 + tolerance:
                    reasons.append(f"aa_{metric}_unstable")
        reasons.append("aa_only_no_managed_win")
        return {
            "verdict": "INCOMPLETE",
            "reasons": reasons,
            "gates": {},
            "thresholds": thresholds,
            "comparisons": comparisons,
            "aa_only": True,
            "managed_win": False,
            "confirmation_samples": CONFIRM_SAMPLES,
        }
    comparisons = {}
    for numerator, denominator in (("managed", "preset"), ("managed", "preset_one_slot"),
                                   ("preset", "direct"), ("preset_two_slot", "preset_one_slot")):
        comparisons[f"{numerator}_vs_{denominator}"] = {
            "p95": paired_ratios(rounds, numerator, denominator, "p95_ms"),
            "makespan": paired_ratios(rounds, numerator, denominator, "makespan_ms"),
        }
    caps = {row.get("arms", {}).get("preset", {}).get("cap") for row in rounds}
    if caps in ({1}, {2}):
        reference = "preset_one_slot" if caps == {1} else "preset_two_slot"
        control = {
            "p95": paired_ratios(rounds, "preset", reference, "p95_ms"),
            "makespan": paired_ratios(rounds, "preset", reference, "makespan_ms"),
        }
        comparisons["aa_preset_vs_" + reference.removeprefix("preset_")] = control
        for metric, tolerance in AA_LIMITS.items():
            value = control[metric]["median"]
            if value is None or not 1 - tolerance <= value <= 1 + tolerance:
                reasons.append(f"aa_{metric}_unstable")
    primary = comparisons["managed_vs_preset"]
    gates = {}
    latency = primary["p95"]["median"]
    makespan = primary["makespan"]["median"]
    if latency is None or makespan is None:
        reasons.append("managed_vs_preset_pair_missing")
    else:
        gates["latency"] = latency <= LATENCY_RATIO_LIMIT
        gates["makespan"] = makespan <= MAKESPAN_RATIO_LIMIT
    verdict = "INCOMPLETE" if reasons else ("PASS" if all(gates.values()) else "FAIL")
    if verdict == "FAIL":
        reasons.extend(f"managed_vs_preset_{metric}_limit" for metric, ok in gates.items() if not ok)
    return {
        "verdict": verdict,
        "reasons": reasons,
        "gates": gates,
        "thresholds": thresholds,
        "comparisons": comparisons,
        "aa_only": False,
        "managed_win": verdict == "PASS",
        "confirmation_samples": CONFIRM_SAMPLES,
    }


def plan(args, fixture, workers, slots):
    """Describes the arms without launching them (`--dry-run`)."""
    active_arms = arms_for_run(args.aa_only, slots)
    warmup = [command["argv"] for command in job_commands(fixture, workers)]
    arms = {}
    for name in active_arms:
        arm_workers = None if name == "direct" or (name == "managed" and args.auto_workers) else workers
        argv = [command["argv"] for command in job_commands(fixture, arm_workers)]
        if name == "managed":
            argv = [managed_command(args.binary, args.out, 1, arm_workers, command)
                    for command in argv]
        arms[name] = {"cap": arm_cap(name, slots), "workers": arm_workers, "argv": argv}
    return {
        "rounds": args.rounds,
        "orders": [order_for_round(index, active_arms) for index in range(args.rounds)],
        "warmup": warmup,
        "min_samples": args.min_samples,
        "confirmation_samples": CONFIRM_SAMPLES,
        "probe_interval_ms": args.probe_interval_ms,
        "probe_mode": args.probe_mode,
        "probe_stages": list(PROBE_STAGES[args.probe_mode]),
        "aa_only": args.aa_only,
        "shared_slice": shared_slice_name(),
        "slice_name": active_slice_name(args.out),
        "timeout_secs": args.timeout_secs,
        "work_ms": args.work_ms,
        "probe_files": args.probe_files,
        "workers": workers,
        "preset_slots": slots,
        "arms": arms,
    }


def write_report(out, report):
    path = out / "report.json"
    temporary = out / "report.tmp"
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    temporary.replace(path)
    return path


def _is_number(value):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value))


def _validate_raw_tick(tick):
    if not isinstance(tick, dict):
        return "tick_not_object"
    for field in ("due", "start", "end", "response_ms", "lateness_ms", "duration_ms"):
        if field not in tick or not _is_number(tick[field]):
            return f"tick_{field}_invalid"
    if tick["end"] < tick["start"]:
        return "tick_end_before_start"
    if not isinstance(tick.get("ok"), bool) or "error" not in tick:
        return "tick_status_invalid"
    if tick["error"] is not None and not isinstance(tick["error"], str):
        return "tick_error_invalid"
    if "mode" in tick and tick["mode"] not in PROBE_STAGES:
        return "tick_mode_invalid"
    if "stages_ms" in tick:
        stages = tick["stages_ms"]
        if not isinstance(stages, dict):
            return "tick_stages_invalid"
        for stage, value in stages.items():
            if stage not in PROBE_STAGE_ORDER:
                return "tick_stage_unknown"
            if not _is_number(value) or value < 0:
                return "tick_stage_invalid"
    return None


def verify_raw_ticks(out, report):
    """Rechecks raw tick digests, schema, counts and recomputed summaries."""
    out = Path(out)
    problems = []
    checked = 0
    for round_report in report.get("rounds") or []:
        round_number = round_report.get("round")
        for name, arm in (round_report.get("arms") or {}).items():
            label = f"round {round_number} {name}"
            filename = arm.get("ticks_file")
            if not filename:
                problems.append(f"{label}: ticks_file_missing")
                continue
            if not isinstance(filename, str) or Path(filename).name != filename:
                problems.append(f"{label}: ticks_file_invalid")
                continue
            path = out / filename
            try:
                raw = path.read_bytes()
            except OSError:
                problems.append(f"{label}: ticks_file_unreadable")
                continue
            checked += 1
            if hashlib.sha256(raw).hexdigest() != arm.get("ticks_sha256"):
                problems.append(f"{label}: ticks_sha256_mismatch")
            ticks = []
            try:
                text = raw.decode("utf-8")
                for line_number, line in enumerate(text.splitlines(), 1):
                    if not line.strip():
                        problems.append(f"{label}: blank_line_{line_number}")
                        continue
                    tick = json.loads(line)
                    issue = _validate_raw_tick(tick)
                    if issue:
                        problems.append(f"{label}: {issue}_line_{line_number}")
                    else:
                        ticks.append(tick)
            except (UnicodeDecodeError, ValueError) as error:
                problems.append(f"{label}: ticks_invalid_json: {error}")
                continue
            probe = arm.get("probe") or {}
            if probe.get("ticks") != len(ticks):
                problems.append(
                    f"{label}: ticks_count_mismatch: {len(ticks)} != {probe.get('ticks')}")
            ok_ticks = [tick for tick in ticks if tick.get("ok") is True]
            if probe.get("successful") != len(ok_ticks):
                problems.append(
                    f"{label}: successful_mismatch: {len(ok_ticks)} != {probe.get('successful')}")
            expected_p95 = (percentile([tick["response_ms"] for tick in ok_ticks], 0.95)
                            if ok_ticks else None)
            if probe.get("p95_ms") != expected_p95:
                problems.append(f"{label}: p95_mismatch: {expected_p95} != {probe.get('p95_ms')}")
            expected_p99 = percentile([tick["response_ms"] for tick in ok_ticks], 0.99)
            if "p99_ms" in probe and probe["p99_ms"] != expected_p99:
                problems.append(f"{label}: p99_mismatch")
            for field, samples, source in (
                ("service_p95_ms", ok_ticks, "duration_ms"),
                ("lateness_p95_ms", ticks, "lateness_ms"),
            ):
                if field in probe and probe[field] != percentile([t[source] for t in samples], 0.95):
                    problems.append(f"{label}: {field}_mismatch")
            stages = stage_values(ticks)
            if "stage_p95_ms" in probe:
                expected_stages = {stage: percentile(values, 0.95)
                                   for stage, values in stages.items()}
                if probe.get("stage_p95_ms") != expected_stages:
                    problems.append(f"{label}: stage_p95_mismatch")
            if "stage_samples" in probe:
                expected_counts = {stage: len(values) for stage, values in stages.items()}
                if probe.get("stage_samples") != expected_counts:
                    problems.append(f"{label}: stage_samples_mismatch")
    return {"checked": checked, "problems": problems, "ok": not problems}


def new_report(binary, args):
    return {
        "schema": "tinycorgi.low-core",
        "schema_version": 3,
        "started_unix_s": round(time.time(), 3),
        "binary": {"path": str(binary), "sha256": _digest(binary)},
        "host": {},
        "host_config": {},
        "preset": {},
        "settings": {
            "latency": "scheduled_to_completion",
            "history": args.history,
            "auto_workers": args.auto_workers,
            "rounds": args.rounds,
            "min_samples": args.min_samples,
            "confirmation_samples": CONFIRM_SAMPLES,
            "probe_interval_ms": args.probe_interval_ms,
            "probe_mode": args.probe_mode,
            "aa_only": args.aa_only,
            "timeout_secs": args.timeout_secs,
            "settle_secs": args.settle_secs,
            "work_ms": args.work_ms,
            "probe_files": args.probe_files,
            "job_count": JOB_COUNT,
            "dry_run": args.dry_run,
            "guarded": bench_limits.guarded() and not args.dry_run,
        },
        "fixture": {},
        "warmup": {},
        "rounds": [],
        "raw_checks": {},
        "score": {},
        "verdict": "INCOMPLETE",
        "reasons": [],
    }


def execute(args, binary, out, report):
    report["host"] = {
        "os": platform.system(),
        "release": platform.release(),
        "machine": platform.machine(),
        "python": platform.python_version(),
        "logical_cores": logical_cores(),
        **read_meminfo(),
        "psi_memory": read_psi("memory"),
    }
    config = write_host_config(out, args.config, report["host"])
    report["host_config"] = {"path": str(config),
                             "text": config.read_text(encoding="utf-8")}
    preset = read_preset(binary, config)
    report["preset"] = preset
    workers, slots, profile = preset_settings(preset)
    active_arms = arms_for_run(args.aa_only, slots)
    report["settings"].update({"workers": workers, "preset_slots": slots,
                               "preset_profile": profile,
                               "arms": list(active_arms),
                               "shared_slice": shared_slice_name(),
                               "slice_name": active_slice_name(out),
                               "bounded_log": callable(getattr(bench_limits, "bounded_log", None))})
    if args.workspace_tests:
        fixture = workspace_fixture(out)
    else:
        fixture = write_fixture(out, args.work_ms, args.fixed_iterations, args.mixed, args.mixed_go)
    fixture.update(history=args.history, auto_workers=args.auto_workers, rebuild=args.rebuild)
    report["fixture"] = fixture
    if args.dry_run:
        report["plan"] = plan(args, fixture, workers, slots)
        return
    env = base_env()
    env.update(private_paths(out))
    if args.mixed_go:
        env.update(GOPROXY='off', GOTOOLCHAIN='local', GOWORK='off')
    bench_limits.check_host()
    repo, scratch = make_probe_inputs(out, args.probe_files, mode=args.probe_mode)
    report["warmup"] = run_warmup(out, fixture, workers, env, args.timeout_secs)
    if args.calibrate:
        calibration = Probe(repo, scratch, args.probe_interval_ms / 1000, base_env(),
                            mode=args.probe_mode)
        for _ in range(12):
            calibration._tick(time.monotonic())
        baseline = summarize_ticks(calibration.window(0, time.monotonic()))
        if baseline["errors"]:
            raise HarnessError("probe calibration failed")
        args.probe_interval_ms = max(args.probe_interval_ms, math.ceil(2 * baseline["p95_ms"]))
        report["settings"].update(calibration=baseline, probe_interval_ms=args.probe_interval_ms)
    for index in range(args.rounds):
        row = {"round": index + 1, "order": order_for_round(index, active_arms), "arms": {}}
        report["rounds"].append(row)
        for name in row["order"]:
            probe = Probe(repo, scratch, args.probe_interval_ms / 1000, base_env(),
                          mode=args.probe_mode)
            context = ArmContext(binary, out, index + 1, workers, slots, fixture, env, probe,
                                 args.timeout_secs)
            settle = wait_for_quiet(args.settle_secs)
            bench_limits.check_host()
            arm = execute_arm(name, context)
            ticks = arm.pop("ticks", [])
            raw = out / f"round-{index+1}-{name}.jsonl"
            with raw.open("x", encoding="utf-8") as stream:
                for tick in ticks:
                    print(json.dumps(tick), file=stream)
            arm["ticks_file"] = raw.name
            arm["ticks_sha256"] = _digest(raw)
            arm["settle"] = settle
            arm["problems"] = arm_problems(name, arm, args.min_samples)
            row["arms"][name] = arm
            write_report(out, report)
            bench_limits.check_host()
            if arm.get('error') or arm.get('success_count') != JOB_COUNT:
                raise HarnessError('stopping after failed arm or timeout')
            if name == 'managed' and managed_problems(arm):
                raise HarnessError('managed lifecycle could not be verified')


def finalize(report, args, out=None):
    raw_checks = verify_raw_ticks(out, report) if out is not None else None
    if raw_checks is not None:
        report["raw_checks"] = raw_checks
    report["score"] = score(report["rounds"], args.rounds, args.min_samples,
                            aa_only=args.aa_only, raw_checks=raw_checks)
    report["verdict"] = report["score"]["verdict"]
    report["reasons"] = list(report["score"]["reasons"])
    report["finished_unix_s"] = round(time.time(), 3)
    return report


def summarize(report, report_path):
    cells = {}
    for round_report in report["rounds"]:
        for name, arm in round_report["arms"].items():
            cell = cells.setdefault(name, {"p95_ms": [], "makespan_ms": [], "success": 0})
            cell["p95_ms"].append(arm["probe"]["p95_ms"])
            cell["makespan_ms"].append(arm["makespan_ms"])
            cell["success"] += arm["success_count"]
    return {
        "verdict": report["verdict"],
        "reasons": report["reasons"],
        "rounds": len(report["rounds"]),
        "workers": report["settings"].get("workers"),
        "preset_slots": report["settings"].get("preset_slots"),
        "aa_only": report["settings"].get("aa_only"),
        "probe_mode": report["settings"].get("probe_mode"),
        "cells": cells,
        "comparisons": {
            key: {"p95_median": value["p95"]["median"],
                  "makespan_median": value["makespan"]["median"],
                  "rounds": value["p95"]["rounds"]}
            for key, value in (report["score"].get("comparisons") or {}).items()
        },
        "report": str(report_path),
    }


def build_parser():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Exit codes: 0 PASS or PLAN, 1 FAIL, 2 invalid arguments, 3 INCOMPLETE,\n"
               "130 SIGINT. Five fixture tests per crate keep a short arm long enough to\n"
               "sample; raise --work-ms and --min-samples for a reference-grade run.",
    )
    parser.add_argument("--binary", type=Path, required=True, help="tinycorgi binary to measure")
    parser.add_argument("--out", type=Path, required=True, help="new output directory")
    parser.add_argument("--rounds", type=int, required=True, help="measured rounds, one per order")
    parser.add_argument("--config", type=Path, help="host policy TOML; defaults to fail-closed")
    parser.add_argument("--work-ms", type=int, default=2000,
                        help="busy time per fixture test (default 2000)")
    parser.add_argument("--probe-interval-ms", type=int, default=200,
                        help="interactive probe cadence (default 200)")
    parser.add_argument("--calibrate", action="store_true", help="raise probe interval to at least twice idle p95")
    parser.add_argument("--min-samples", type=int, default=DEFAULT_MIN_SAMPLES,
                        help="successful probe ticks required per arm (default 40; "
                             "confirmation always requires at least 40)")
    parser.add_argument("--probe-mode", choices=PROBE_MODES, default="combined",
                        help="probe stages to run: git, filesystem, fsync or combined")
    parser.add_argument("--aa-only", action="store_true",
                        help="run only the identical preset A/A pair; never claims a managed win")
    parser.add_argument("--probe-files", type=int, default=10000,
                        help="files in the probe Git repository (default 10000)")
    parser.add_argument("--timeout-secs", type=float, default=600.0,
                        help="per-command timeout (default 600)")
    parser.add_argument("--settle-secs", type=float, default=30.0,
                        help="maximum wait for idle pressure between arms (default 30)")
    parser.add_argument("--history", choices=("cold", "warm", "restart"), default="cold",
                        help="prime managed history before timing, optionally restarting the daemon")
    parser.add_argument("--auto-workers", action="store_true", help="let managed choose workers")
    parser.add_argument("--fixed-iterations", type=int, help="fixed CPU work per test instead of a timer")
    parser.add_argument('--rebuild', action='store_true', help='invalidate generated Cargo sources before every measured arm')
    workloads = parser.add_mutually_exclusive_group()
    workloads.add_argument('--mixed-go', action='store_true', help='run Cargo alongside an offline Go checksum test')
    workloads.add_argument("--workspace-tests", action="store_true", help="run two real TinyCorgi test suites")
    workloads.add_argument("--mixed", action="store_true", help="run Cargo alongside a generated deterministic pytest checksum")
    parser.add_argument("--dry-run", action="store_true",
                        help="write the fixture and plan without launching jobs")
    return parser


def parse_args(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.rebuild and args.workspace_tests:
        parser.error('--rebuild requires generated Cargo fixtures')
    if args.fixed_iterations is not None and (args.fixed_iterations < 1 or args.workspace_tests):
        parser.error("--fixed-iterations needs a positive count and the generated fixture")
    if args.probe_interval_ms < 10:
        parser.error("probe interval must be at least 10 ms")
    if args.rounds > 100 or args.probe_files > 50000:
        parser.error("at most 100 rounds and 50000 probe files")
    if args.rounds < 1:
        parser.error("--rounds must be at least 1")
    if args.min_samples < 1:
        parser.error("--min-samples must be positive")
    if args.work_ms < 1 or args.probe_interval_ms < 1 or args.probe_files < 1:
        parser.error("--work-ms, --probe-interval-ms and --probe-files must be positive")
    if not (0 < args.timeout_secs <= 3600 and 0 <= args.settle_secs <= 600):
        parser.error("timeout range (0, 3600], settle range [0, 600]")
    if not args.binary.is_file():
        parser.error(f"--binary is not a file: {args.binary}")
    if args.config is not None and not args.config.is_file():
        parser.error(f"--config is not a file: {args.config}")
    if args.config is not None:
        args.config = args.config.resolve()
    if args.out.exists():
        parser.error(f"--out must be a new directory: {args.out}")
    args.binary = args.binary.resolve()
    args.out = args.out.resolve()
    return args


def _terminate_on_signal(signum, _frame):
    raise SystemExit(128 + signum)


def main(argv=None):
    args = parse_args(argv)
    if not args.dry_run:
        bench_limits.guard_harness()
    try:
        args.out.mkdir(parents=True)
    except OSError as error:
        build_parser().error(f"cannot create --out {args.out}: {error}")
    report = new_report(args.binary, args)
    signal.signal(signal.SIGTERM, _terminate_on_signal)
    aborted = None
    exit_code = 3
    try:
        execute(args, args.binary, args.out, report)
    except KeyboardInterrupt:
        aborted, exit_code = "interrupted by SIGINT", 130
    except (HarnessError, bench_limits.ResourceLimit, OSError, subprocess.SubprocessError) as error:
        aborted = f"harness error: {error}"
    except SystemExit as error:
        code = error.code if isinstance(error.code, int) else 1
        aborted, exit_code = f"terminated by signal ({code})", code
    finalize(report, args, args.out)
    if aborted:
        report["reasons"].append(aborted)
        report["verdict"] = "INCOMPLETE"
        report["score"]["verdict"] = "INCOMPLETE"
        report["score"]["reasons"].append(aborted)
    elif args.dry_run:
        report["score"] = {}
        report["verdict"] = "PLAN"
        report["reasons"] = []
    report_path = write_report(args.out, report)
    print(json.dumps(summarize(report, report_path), indent=2))
    if aborted:
        return exit_code
    return VERDICT_EXIT[report["verdict"]]


if __name__ == "__main__":
    raise SystemExit(main())

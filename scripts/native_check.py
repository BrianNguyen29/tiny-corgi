#!/usr/bin/env python3
"""Run an isolated native lifecycle and upgrade-rollback check on tinycorgi binaries.

The check accepts a new packaged binary and a previous binary, copies each into a
private temporary install directory, and exercises:

- seed with the previous binary, upgrade with the new binary reading old history,
  rollback with the previous binary reading new history, backup restore, and
  SQLite integrity;
- managed lease cancellation, client loss reclamation, exclusive lock release,
  and a drained daemon status.

Every socket, SQLite DB, config file, job directory, and workload stays under a
private temporary directory. A JSON receipt is written atomically only after
all checks pass; it records both binary SHA-256 digests, the check booleans,
phase details, and a canonical receipt SHA-256.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

SCHEMA = "tinycorgi.native-check"
SCHEMA_VERSION = 1

COMMAND_TIMEOUT = 25.0
DAEMON_READY_TIMEOUT = 15.0
DAEMON_STOP_TIMEOUT = 10.0
MARKER_TIMEOUT = 20.0
JOB_EXIT_TIMEOUT = 20.0
DRAIN_TIMEOUT = 15.0
PID_EXIT_TIMEOUT = 10.0
POLL_INTERVAL = 0.05

DAEMON_HEARTBEAT_TIMEOUT_MS = "1500"
CLIENT_HEARTBEAT_MS = "200"
HASH_CHUNK = 1024 * 1024

VERSION_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z0-9.+-]{0,63}")
LEASE_RE = re.compile(r"tc_[A-Za-z0-9_-]{1,61}")

HOST_CONFIG = """schema_version = 1
[host]
memory_reserve_mb = 128
unknown_job_mb = 128
default_max_workers = 1
[policy]
default_deadline_sec = 120
kill_grace_sec = 1
stagger_sec = 0
max_wait_heavy_sec = 0
on_daemon_unavailable = "fail"
capture_logs = false
"""

WORKLOAD_SCRIPT = (
    "import os, subprocess, sys, time\n"
    "marker = sys.argv[1]\n"
    "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'])\n"
    "record = '%s %s %s\\n' % (os.environ.get('TINYCORGI_LEASE', ''), os.getpid(), child.pid)\n"
    "temporary = marker + '.tmp'\n"
    "with open(temporary, 'w', encoding='utf-8') as stream:\n"
    "    stream.write(record)\n"
    "os.replace(temporary, marker)\n"
    "try:\n"
    "    time.sleep(120)\n"
    "finally:\n"
    "    try:\n"
    "        child.terminate()\n"
    "    except OSError:\n"
    "        pass\n"
)


class CheckError(RuntimeError):
    """Raised when an input, command, daemon, or native check fails."""


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as stream:
            while chunk := stream.read(HASH_CHUNK):
                digest.update(chunk)
    except OSError as error:
        raise CheckError(f"cannot read {path.name}: {error}") from error
    return digest.hexdigest()


def platform_name(value: str | None = None) -> str:
    raw = sys.platform if value is None else value
    mapping = {"linux": "linux", "win32": "windows", "cygwin": "windows", "darwin": "macos"}
    name = mapping.get(raw)
    if name is None:
        raise CheckError(f"unsupported platform: {raw}")
    return name


def binary_name(platform: str) -> str:
    return "tinycorgi.exe" if platform == "windows" else "tinycorgi"


def parse_version(output: str) -> str:
    lines = output.strip().splitlines()
    if not lines:
        raise CheckError("binary --version produced no output")
    line = lines[0].strip()
    prefix = "tinycorgi "
    if not line.startswith(prefix):
        raise CheckError(f"unexpected --version output: {line[:120]!r}")
    version = line[len(prefix) :]
    if not VERSION_RE.fullmatch(version):
        raise CheckError(f"invalid --version output: {line[:120]!r}")
    return version


def isolated_env(
    root: Path,
    *,
    socket: Path,
    db: Path,
    session: str = "native-check",
    extra: dict[str, str] | None = None,
) -> dict[str, str]:
    home = root / "home"
    temporary = root / "tmp"
    home.mkdir(parents=True, exist_ok=True)
    temporary.mkdir(parents=True, exist_ok=True)
    env: dict[str, str] = {}
    for key, value in os.environ.items():
        if key.startswith("TINYCORGI_"):
            if key == "TINYCORGI_SLICE" and value.strip():
                env[key] = value
            continue
        env[key] = value
    env.update(
        {
            "HOME": str(home),
            "USERPROFILE": str(home),
            "APPDATA": str(home / "AppData" / "Roaming"),
            "LOCALAPPDATA": str(home / "AppData" / "Local"),
            "XDG_CONFIG_HOME": str(home / ".config"),
            "XDG_DATA_HOME": str(home / ".local" / "share"),
            "XDG_STATE_HOME": str(home / ".local" / "state"),
            "TMPDIR": str(temporary),
            "TMP": str(temporary),
            "TEMP": str(temporary),
            "TINYCORGI_SOCKET": str(socket),
            "TINYCORGI_DB": str(db),
            "TINYCORGI_JOBS_DIR": str(root / "jobs"),
            "TINYCORGI_SESSION": session,
            "TINYCORGI_DISABLE_AUTOSTART": "1",
            "TINYCORGI_CLIENT_HEARTBEAT_MS": CLIENT_HEARTBEAT_MS,
            "PYTHONDONTWRITEBYTECODE": "1",
        }
    )
    if extra:
        env.update({key: str(value) for key, value in extra.items()})
    return env


def _popen_extra(*, new_session: bool = True) -> dict[str, Any]:
    if os.name == "nt":
        return {"creationflags": getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)}
    if new_session:
        return {"start_new_session": True}
    return {}


def pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        from ctypes import wintypes

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        kernel.WaitForSingleObject.restype = wintypes.DWORD
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.CloseHandle.restype = wintypes.BOOL
        handle = kernel.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
        if not handle:
            error = ctypes.get_last_error()
            if error == 87:  # ERROR_INVALID_PARAMETER for a PID that no longer exists
                return False
            raise ctypes.WinError(error)
        try:
            result = kernel.WaitForSingleObject(handle, 0)
            if result == 0xFFFFFFFF:
                raise ctypes.WinError(ctypes.get_last_error())
            return result != 0
        finally:
            kernel.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    if Path("/proc").is_dir():
        try:
            fields = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8").rsplit(")", 1)[1].split()
        except (OSError, IndexError):
            return False
        if fields and fields[0] == "Z":
            return False
    return True


def kill_process_tree(pid: int, *, group: bool = True) -> None:
    if pid <= 0:
        return
    if os.name == "nt":
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(pid)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=5,
            )
        return
    if group:
        with contextlib.suppress(OSError):
            os.killpg(pid, signal.SIGKILL)
    with contextlib.suppress(OSError):
        os.kill(pid, signal.SIGKILL)


def _terminate_process(proc: subprocess.Popen[Any], *, tree: bool = True) -> None:
    if proc.poll() is not None:
        return
    if tree:
        kill_process_tree(proc.pid)
    else:
        with contextlib.suppress(OSError):
            proc.kill()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        with contextlib.suppress(OSError, subprocess.TimeoutExpired):
            proc.kill()
            proc.wait(timeout=5)


def _bounded_detail(text: str, limit: int = 300) -> str:
    return " ".join(text.split())[:limit]


def _log_tail(path: Path, limit: int = 400) -> str:
    try:
        with path.open("rb") as stream:
            stream.seek(0, os.SEEK_END)
            size = stream.tell()
            stream.seek(max(0, size - limit))
            data = stream.read(limit).decode("utf-8", "replace")
    except OSError:
        return "no log output"
    return _bounded_detail(data, limit) or "no log output"


def run_cli(
    binary: Path,
    args: list[str],
    *,
    env: dict[str, str],
    cwd: Path,
    label: str,
    timeout: float | None = None,
    expect: int | tuple[int, ...] | None = 0,
) -> subprocess.CompletedProcess[str]:
    budget = COMMAND_TIMEOUT if timeout is None else timeout
    argv = [str(binary), *[str(arg) for arg in args]]
    proc = subprocess.Popen(
        argv,
        cwd=str(cwd),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        **_popen_extra(),
    )
    try:
        stdout, stderr = proc.communicate(timeout=budget)
    except subprocess.TimeoutExpired:
        _terminate_process(proc)
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            proc.communicate(timeout=3)
        raise CheckError(f"{label} timed out after {budget:g}s") from None
    completed = subprocess.CompletedProcess(argv, proc.returncode, stdout, stderr)
    if expect is not None:
        allowed = expect if isinstance(expect, tuple) else (expect,)
        if completed.returncode not in allowed:
            detail = _bounded_detail(completed.stderr.strip() or completed.stdout.strip())
            raise CheckError(
                f"{label} exited {completed.returncode}: {detail or 'no output'}"
            )
    return completed


def status_snapshot(
    binary: Path,
    socket: Path,
    env: dict[str, str],
    work: Path,
    *,
    timeout: float | None = None,
) -> dict[str, Any]:
    result = run_cli(
        binary,
        ["status", "--json", "--socket", str(socket)],
        env=env,
        cwd=work,
        label="status",
        timeout=timeout,
    )
    try:
        data = json.loads(result.stdout)
    except ValueError as error:
        raise CheckError(f"status JSON is invalid: {error}") from error
    if not isinstance(data, dict) or not all(
        isinstance(data.get(key), list) for key in ("running", "queued", "locks")
    ):
        raise CheckError("status JSON is missing running/queued/locks")
    return data


def wait_drained(
    binary: Path,
    socket: Path,
    work: Path,
    env: dict[str, str],
    label: str,
    *,
    timeout: float | None = None,
) -> dict[str, Any]:
    budget = DRAIN_TIMEOUT if timeout is None else timeout
    deadline = time.monotonic() + budget
    last: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        try:
            last = status_snapshot(binary, socket, env, work)
        except CheckError:
            last = None
        if last is not None and not any(last[key] for key in ("running", "queued", "locks")):
            return last
        time.sleep(POLL_INTERVAL)
    summary = (
        {key: len(last[key]) for key in ("running", "queued", "locks")}
        if last is not None
        else "status unavailable"
    )
    raise CheckError(f"{label} did not drain within {budget:g}s: {summary}")


def explain_lease(
    binary: Path,
    db: Path,
    lease: str,
    env: dict[str, str],
    work: Path,
    *,
    expect_class: str | None = None,
) -> dict[str, Any]:
    result = run_cli(
        binary,
        ["explain", lease, "--json", "--db", str(db)],
        env=env,
        cwd=work,
        label=f"explain {lease}",
    )
    try:
        data = json.loads(result.stdout)
    except ValueError as error:
        raise CheckError(f"explain JSON is invalid: {error}") from error
    if not isinstance(data, dict) or data.get("job_id") != lease:
        raise CheckError(f"explain returned a different job than {lease}")
    if expect_class is not None and data.get("classification") != expect_class:
        raise CheckError(
            f"explain {lease} classified {data.get('classification')!r}, "
            f"expected {expect_class!r}"
        )
    return data


def explain_absent(
    binary: Path,
    db: Path,
    lease: str,
    env: dict[str, str],
    work: Path,
) -> None:
    result = run_cli(
        binary,
        ["explain", lease, "--json", "--db", str(db)],
        env=env,
        cwd=work,
        label=f"explain absent {lease}",
        expect=None,
    )
    if result.returncode == 0:
        raise CheckError(f"restore backup still contains {lease}")
    detail = (result.stderr + result.stdout).lower()
    if f"no diagnosis recorded for {lease.lower()}" not in detail:
        raise CheckError(
            f"explain {lease} failed for an unexpected reason: {_bounded_detail(detail)}"
        )


def sqlite_integrity(path: Path) -> str:
    if not path.is_file() or path.stat().st_size == 0:
        raise CheckError("SQLite history is missing or empty")
    try:
        with contextlib.closing(sqlite3.connect(str(path), timeout=5)) as connection:
            row = connection.execute("PRAGMA integrity_check").fetchone()
    except sqlite3.Error as error:
        raise CheckError(f"SQLite integrity check failed: {error}") from error
    if not row or row[0] != "ok":
        raise CheckError(f"SQLite integrity check failed: {row}")
    return "ok"


def sqlite_backup(source: Path, destination: Path) -> None:
    try:
        destination.unlink(missing_ok=True)
        with (
            contextlib.closing(sqlite3.connect(str(source), timeout=5)) as original,
            contextlib.closing(sqlite3.connect(str(destination), timeout=5)) as backup,
        ):
            original.backup(backup)
    except sqlite3.Error as error:
        raise CheckError(f"SQLite backup failed: {error}") from error
    sqlite_integrity(destination)


def remove_db_sidecars(db: Path) -> None:
    for suffix in ("-wal", "-shm"):
        Path(str(db) + suffix).unlink(missing_ok=True)


def copy_file_verified(source: Path, destination: Path, expected_sha: str, label: str) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        shutil.copyfile(source, destination)
        if os.name != "nt":
            os.chmod(destination, 0o700)
    except OSError as error:
        raise CheckError(f"cannot install {label}: {error}") from error
    if sha256_file(destination) != expected_sha:
        raise CheckError(f"{label} SHA-256 mismatch after install")


class ProcessRegistry:
    """Tracks spawned processes and workload markers for failure cleanup."""

    def __init__(self) -> None:
        self.processes: list[tuple[subprocess.Popen[Any], str]] = []
        self.markers: set[Path] = set()

    def spawn(
        self,
        argv: list[object],
        *,
        cwd: Path,
        env: dict[str, str],
        log_path: Path,
        label: str,
    ) -> subprocess.Popen[Any]:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with log_path.open("ab") as log:
                proc = subprocess.Popen(
                    [str(arg) for arg in argv],
                    cwd=str(cwd),
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    **_popen_extra(),
                )
        except OSError as error:
            raise CheckError(f"cannot start {label}: {error}") from error
        self.processes.append((proc, label))
        return proc

    def add_marker(self, marker: Path) -> None:
        self.markers.add(marker)

    def resolve_marker(self, marker: Path) -> None:
        self.markers.discard(marker)

    def cleanup(self) -> None:
        for marker in list(self.markers):
            try:
                parts = marker.read_text(encoding="utf-8").strip().split()
            except OSError:
                continue
            if len(parts) >= 3:
                for raw in parts[1:3]:
                    try:
                        pid = int(raw)
                    except ValueError:
                        continue
                    if pid > 1 and pid != os.getpid():
                        with contextlib.suppress(OSError):
                            if pid_alive(pid):
                                kill_process_tree(pid, group=False)
        for proc, _label in reversed(self.processes):
            if proc.poll() is None:
                _terminate_process(proc)
        self.processes.clear()
        self.markers.clear()


class Daemon:
    def __init__(
        self,
        registry: ProcessRegistry,
        binary: Path,
        root: Path,
        label: str,
        config: Path,
        socket: Path,
        db: Path,
        work: Path,
        base_env: dict[str, str],
    ) -> None:
        self.registry = registry
        self.binary = binary
        self.root = root
        self.label = label
        self.config = config
        self.socket = socket
        self.db = db
        self.work = work
        self.env = dict(base_env)
        self.env["TINYCORGI_HEARTBEAT_TIMEOUT_MS"] = DAEMON_HEARTBEAT_TIMEOUT_MS
        self.log_path = root / f"{label}.daemon.log"
        self.proc: subprocess.Popen[Any] | None = None
        self.stopped = False

    def __enter__(self) -> Daemon:
        self.proc = self.registry.spawn(
            [
                self.binary,
                "daemon",
                "--config",
                self.config,
                "--socket",
                self.socket,
                "--db",
                self.db,
            ],
            cwd=self.work,
            env=self.env,
            log_path=self.log_path,
            label=f"{self.label} daemon",
        )
        deadline = time.monotonic() + DAEMON_READY_TIMEOUT
        last_error = ""
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise CheckError(
                    f"{self.label} daemon exited {self.proc.returncode} before ready: "
                    f"{_log_tail(self.log_path)}"
                )
            remaining = max(0.2, min(3.0, deadline - time.monotonic()))
            try:
                status_snapshot(
                    self.binary,
                    self.socket,
                    self.env,
                    self.work,
                    timeout=remaining,
                )
                return self
            except CheckError as error:
                last_error = str(error)
            time.sleep(POLL_INTERVAL)
        raise CheckError(
            f"{self.label} daemon timed out after {DAEMON_READY_TIMEOUT:g}s waiting for status: "
            f"{last_error}"
        )

    def stop(self, *, strict: bool = True) -> None:
        if self.proc is None or self.stopped:
            return
        self.stopped = True
        proc = self.proc
        if proc.poll() is None:
            if os.name == "nt":
                with contextlib.suppress(OSError, subprocess.SubprocessError):
                    if hasattr(signal, "CTRL_BREAK_EVENT"):
                        proc.send_signal(signal.CTRL_BREAK_EVENT)
                        proc.wait(timeout=3)
                if proc.poll() is None:
                    proc.terminate()
            else:
                proc.terminate()
            try:
                code = proc.wait(timeout=DAEMON_STOP_TIMEOUT)
            except subprocess.TimeoutExpired:
                _terminate_process(proc)
                raise CheckError(f"{self.label} daemon timed out stopping") from None
            if strict and os.name != "nt" and code != 0:
                raise CheckError(f"{self.label} daemon exited {code} during shutdown")
        else:
            code = proc.returncode
            if strict and os.name != "nt" and code != 0:
                raise CheckError(f"{self.label} daemon exited {code}")

    def __exit__(self, exc_type, exc, traceback) -> bool:
        try:
            self.stop(strict=exc_type is None)
        except CheckError:
            if exc_type is None:
                raise
        return False


def run_short_job(
    binary: Path,
    socket: Path,
    config: Path,
    work: Path,
    env: dict[str, str],
    *,
    lock: str | None = None,
) -> str:
    args = [
        "run",
        "--no-autostart",
        "--socket",
        str(socket),
        "--config",
        str(config),
        "--max-workers",
        "1",
    ]
    if lock is not None:
        args.extend(["--lock", lock])
    args.extend(
        [
            "--",
            sys.executable,
            "-c",
            'import os; print(os.environ["TINYCORGI_LEASE"]); print(os.getcwd())',
        ]
    )
    result = run_cli(
        binary,
        args,
        env=env,
        cwd=work,
        label="short managed job",
        timeout=JOB_EXIT_TIMEOUT,
    )
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if not lines or not LEASE_RE.fullmatch(lines[0]):
        raise CheckError(f"short managed job returned an invalid lease: {result.stdout[:160]!r}")
    if len(lines) < 2:
        raise CheckError("short managed job did not report its working directory")
    try:
        reported_cwd = Path(lines[1]).resolve(strict=True)
        expected_cwd = work.resolve(strict=True)
    except OSError as error:
        raise CheckError(f"cannot resolve short-job working directory: {error}") from error
    if reported_cwd != expected_cwd:
        raise CheckError(
            f"short managed job changed working directory: {reported_cwd} != {expected_cwd}"
        )
    return lines[0]


def verify_preset_profiles(
    binary: Path, config: Path, env: dict[str, str], work: Path
) -> None:
    for mode in ("safe", "balanced", "interactive", "performance", "ci"):
        result = run_cli(
            binary,
            ["preset", "--mode", mode, "--json", "--config", str(config)],
            env=env,
            cwd=work,
            label=f"preset {mode}",
        )
        try:
            report = json.loads(result.stdout)
        except ValueError as error:
            raise CheckError(f"preset {mode} returned invalid JSON: {error}") from error
        profiles = report.get("profiles") if isinstance(report, dict) else None
        if (
            not isinstance(report, dict)
            or report.get("schema") != "tinycorgi.preset"
            or report.get("schema_version") != 1
            or report.get("mode") != mode
            or not isinstance(profiles, list)
            or len(profiles) != 3
        ):
            raise CheckError(f"preset {mode} returned an invalid profile report")


def start_long_job(
    registry: ProcessRegistry,
    binary: Path,
    root: Path,
    socket: Path,
    config: Path,
    work: Path,
    env: dict[str, str],
    *,
    lock: str,
    session: str,
) -> tuple[subprocess.Popen[Any], str, int, int, Path, Path]:
    marker = root / f"{session}.marker"
    marker.unlink(missing_ok=True)
    log_path = root / f"{session}.client.log"
    log_path.unlink(missing_ok=True)
    registry.add_marker(marker)
    job_env = dict(env)
    job_env["TINYCORGI_SESSION"] = session
    proc = registry.spawn(
        [
            binary,
            "run",
            "--no-autostart",
            "--socket",
            socket,
            "--config",
            config,
            "--lock",
            lock,
            "--max-workers",
            "1",
            "--",
            sys.executable,
            "-u",
            "-c",
            WORKLOAD_SCRIPT,
            marker,
        ],
        cwd=work,
        env=job_env,
        log_path=log_path,
        label=session,
    )
    deadline = time.monotonic() + MARKER_TIMEOUT
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise CheckError(
                f"{session} client exited {proc.returncode} before workload started: "
                f"{_log_tail(log_path)}"
            )
        if marker.exists():
            try:
                parts = marker.read_text(encoding="utf-8").strip().split()
            except OSError:
                parts = []
            if len(parts) == 3:
                lease, workload_raw, child_raw = parts
                if not LEASE_RE.fullmatch(lease):
                    raise CheckError(f"{session} workload wrote an invalid lease: {lease[:80]!r}")
                try:
                    return proc, lease, int(workload_raw), int(child_raw), marker, log_path
                except ValueError as error:
                    raise CheckError(f"{session} workload wrote invalid PIDs: {error}") from error
        time.sleep(POLL_INTERVAL)
    raise CheckError(f"{session} timed out after {MARKER_TIMEOUT:g}s waiting for workload marker")


def wait_running(
    binary: Path,
    socket: Path,
    lease: str,
    lock: str,
    env: dict[str, str],
    work: Path,
    client: subprocess.Popen[Any],
    log_path: Path,
    label: str,
) -> dict[str, Any]:
    deadline = time.monotonic() + JOB_EXIT_TIMEOUT
    while time.monotonic() < deadline:
        if client.poll() is not None:
            raise CheckError(
                f"{label} client exited {client.returncode}: {_log_tail(log_path)}"
            )
        try:
            snapshot = status_snapshot(binary, socket, env, work)
        except CheckError:
            snapshot = None
        if snapshot is not None:
            running = {
                str(item.get("lease_id"))
                for item in snapshot["running"]
                if isinstance(item, dict)
            }
            locks = {
                str(item.get("lock")): str(item.get("lease_id"))
                for item in snapshot["locks"]
                if isinstance(item, dict)
            }
            if lease in running and locks.get(lock) == lease:
                return snapshot
        time.sleep(POLL_INTERVAL)
    raise CheckError(f"{label} lease {lease} or lock {lock} did not appear in status")


def wait_pids_dead(pids: list[int], label: str) -> None:
    remaining = [pid for pid in pids if pid > 0]
    deadline = time.monotonic() + PID_EXIT_TIMEOUT
    while time.monotonic() < deadline:
        remaining = [pid for pid in remaining if pid_alive(pid)]
        if not remaining:
            return
        time.sleep(POLL_INTERVAL)
    raise CheckError(f"{label} processes still alive: {remaining}")


def _install_and_version(
    binary: Path, source: Path, digest: str, label: str, env: dict[str, str], work: Path
) -> str:
    copy_file_verified(source, binary, digest, label)
    result = run_cli(binary, ["--version"], env=env, cwd=work, label="--version")
    return parse_version(result.stdout)


def run_checks(
    platform: str,
    binary: Path,
    previous: Path,
    binary_sha: str,
    previous_sha: str,
) -> dict[str, Any]:
    registry = ProcessRegistry()
    report: dict[str, Any] = {
        "schema": SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "platform": platform,
        "native": True,
        "binary_sha256": binary_sha,
        "previous_sha256": previous_sha,
    }
    temp_root: Path | None = None
    try:
        with (
            # Darwin limits Unix socket paths to 103 bytes, including the temp path.
            tempfile.TemporaryDirectory(
                prefix="tc-", dir="/private/tmp" if platform == "macos" else None
            ) as scratch,
            contextlib.ExitStack() as stack,
        ):
            stack.callback(registry.cleanup)
            temp_root = Path(scratch)
            if os.name != "nt":
                os.chmod(temp_root, 0o700)
            work = temp_root / "work"
            work.mkdir()
            install_dir = temp_root / "bin"
            install_dir.mkdir()
            installed = install_dir / binary_name(platform)
            config = temp_root / "config.toml"
            config.write_text(HOST_CONFIG, encoding="utf-8")
            db = temp_root / "history.db"
            socket = temp_root / "ipc.sock"
            base_env = isolated_env(temp_root, socket=socket, db=db)

            previous_version = _install_and_version(
                installed, previous, previous_sha, "previous binary", base_env, work
            )

            seed_lease = ""
            with Daemon(
                registry, installed, temp_root, "seed", config, socket, db, work, base_env
            ):
                seed_lease = run_short_job(installed, socket, config, work, base_env)
                wait_drained(installed, socket, work, base_env, "seed")
            sqlite_integrity(db)

            backup_dir = temp_root / "backup"
            backup_dir.mkdir()
            db_backup = backup_dir / "history.db"
            config_backup = backup_dir / "config.toml"
            sqlite_backup(db, db_backup)
            backup_sha = sha256_file(db_backup)
            shutil.copyfile(config, config_backup)
            config_backup_sha = sha256_file(config_backup)

            phases: list[dict[str, Any]] = [
                {
                    "name": "seed",
                    "binary": "previous",
                    "version": previous_version,
                    "lease": seed_lease,
                    "integrity": "ok",
                    "drained": True,
                }
            ]

            current_version = _install_and_version(
                installed, binary, binary_sha, "current binary", base_env, work
            )
            verify_preset_profiles(installed, config, base_env, work)
            upgrade_lease = ""
            with Daemon(
                registry, installed, temp_root, "upgrade", config, socket, db, work, base_env
            ):
                explain_lease(
                    installed, db, seed_lease, base_env, work, expect_class="Passed"
                )
                upgrade_lease = run_short_job(installed, socket, config, work, base_env)
                wait_drained(installed, socket, work, base_env, "upgrade")
            sqlite_integrity(db)
            phases.append(
                {
                    "name": "upgrade",
                    "binary": "current",
                    "version": current_version,
                    "lease": upgrade_lease,
                    "previous_lease_read": seed_lease,
                    "integrity": "ok",
                    "drained": True,
                }
            )

            rollback_version = _install_and_version(
                installed, previous, previous_sha, "previous binary", base_env, work
            )
            rollback_lease = ""
            with Daemon(
                registry, installed, temp_root, "rollback", config, socket, db, work, base_env
            ):
                explain_lease(
                    installed, db, upgrade_lease, base_env, work, expect_class="Passed"
                )
                rollback_lease = run_short_job(installed, socket, config, work, base_env)
                wait_drained(installed, socket, work, base_env, "rollback")
            sqlite_integrity(db)
            phases.append(
                {
                    "name": "rollback",
                    "binary": "previous",
                    "version": rollback_version,
                    "lease": rollback_lease,
                    "previous_lease_read": upgrade_lease,
                    "integrity": "ok",
                    "drained": True,
                }
            )

            remove_db_sidecars(db)
            db.unlink(missing_ok=True)
            shutil.copyfile(db_backup, db)
            if sha256_file(db) != backup_sha:
                raise CheckError("restored history backup SHA-256 mismatch")
            shutil.copyfile(config_backup, config)
            if sha256_file(config) != config_backup_sha:
                raise CheckError("restored config backup SHA-256 mismatch")
            sqlite_integrity(db)
            restore_lease = ""
            with Daemon(
                registry, installed, temp_root, "restore", config, socket, db, work, base_env
            ):
                explain_lease(
                    installed, db, seed_lease, base_env, work, expect_class="Passed"
                )
                explain_absent(installed, db, upgrade_lease, base_env, work)
                explain_absent(installed, db, rollback_lease, base_env, work)
                restore_lease = run_short_job(installed, socket, config, work, base_env)
                wait_drained(installed, socket, work, base_env, "restore")
            sqlite_integrity(db)
            phases.append(
                {
                    "name": "restore",
                    "binary": "previous",
                    "version": previous_version,
                    "lease": restore_lease,
                    "previous_lease_read": seed_lease,
                    "backup_sha256": backup_sha,
                    "discarded_leases_absent": True,
                    "integrity": "ok",
                    "drained": True,
                }
            )

            all_leases = [str(phase["lease"]) for phase in phases]
            if len(set(all_leases)) != len(all_leases):
                raise CheckError("lease identifiers were reused across compat phases")

            lease_socket = temp_root / "lease.sock"
            lease_db = temp_root / "lease.db"
            installed_version = _install_and_version(
                installed, binary, binary_sha, "current binary", base_env, work
            )
            if installed_version != current_version:
                raise CheckError("current binary version changed between phases")
            lease_env = isolated_env(
                temp_root, socket=lease_socket, db=lease_db, session="native-check-lease"
            )
            lease_checks: dict[str, Any] = {}
            cancel_lease = ""
            reacquire_lease = ""
            loss_lease = ""

            with Daemon(
                registry,
                installed,
                temp_root,
                "lease",
                config,
                lease_socket,
                lease_db,
                work,
                lease_env,
            ):
                cancel_session = "native-check-cancel"
                cancel_env = dict(lease_env)
                cancel_env["TINYCORGI_SESSION"] = cancel_session
                cancel_lock = "host:native-check-cancel"
                (
                    cancel_client,
                    cancel_lease,
                    cancel_root,
                    cancel_child,
                    cancel_marker,
                    cancel_log,
                ) = start_long_job(
                    registry,
                    installed,
                    temp_root,
                    lease_socket,
                    config,
                    work,
                    cancel_env,
                    lock=cancel_lock,
                    session=cancel_session,
                )
                wait_running(
                    installed,
                    lease_socket,
                    cancel_lease,
                    cancel_lock,
                    cancel_env,
                    work,
                    cancel_client,
                    cancel_log,
                    "cancel",
                )
                run_cli(
                    installed,
                    ["cancel", cancel_lease, "--socket", str(lease_socket)],
                    env=cancel_env,
                    cwd=work,
                    label="cancel command",
                    timeout=JOB_EXIT_TIMEOUT,
                )
                try:
                    cancel_client.wait(timeout=JOB_EXIT_TIMEOUT)
                except subprocess.TimeoutExpired:
                    _terminate_process(cancel_client)
                    raise CheckError(
                        f"cancel client timed out after {JOB_EXIT_TIMEOUT:g}s"
                    ) from None
                if cancel_client.returncode == 0:
                    raise CheckError("cancelled job exited 0")
                explain_lease(
                    installed,
                    lease_db,
                    cancel_lease,
                    cancel_env,
                    work,
                    expect_class="Cancelled",
                )
                wait_drained(
                    installed, lease_socket, work, lease_env, "cancel"
                )
                wait_pids_dead(
                    [cancel_root, cancel_child], "cancelled workload"
                )
                registry.resolve_marker(cancel_marker)
                reacquire_lease = run_short_job(
                    installed,
                    lease_socket,
                    config,
                    work,
                    lease_env,
                    lock=cancel_lock,
                )
                wait_drained(installed, lease_socket, work, lease_env, "lock reacquire")
                if reacquire_lease == cancel_lease:
                    raise CheckError("reacquired lock reused a cancelled lease")
                lease_checks["cancel"] = {
                    "lease": cancel_lease,
                    "lock": cancel_lock,
                    "lock_held": True,
                    "lock_released": True,
                    "lock_reacquired": True,
                    "exit_code": cancel_client.returncode,
                    "diagnosis": "Cancelled",
                    "drained": True,
                    "processes_gone": True,
                }

                loss_session = "native-check-client-loss"
                loss_env = dict(lease_env)
                loss_env["TINYCORGI_SESSION"] = loss_session
                loss_lock = "host:native-check-client-loss"
                (
                    loss_client,
                    loss_lease,
                    loss_root,
                    loss_child,
                    loss_marker,
                    loss_log,
                ) = start_long_job(
                    registry,
                    installed,
                    temp_root,
                    lease_socket,
                    config,
                    work,
                    loss_env,
                    lock=loss_lock,
                    session=loss_session,
                )
                wait_running(
                    installed,
                    lease_socket,
                    loss_lease,
                    loss_lock,
                    loss_env,
                    work,
                    loss_client,
                    loss_log,
                    "client loss",
                )
                loss_client.kill()
                try:
                    loss_client.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    _terminate_process(loss_client, tree=False)
                    loss_client.wait(timeout=5)
                reclaimed_at = time.monotonic()
                wait_drained(
                    installed,
                    lease_socket,
                    work,
                    lease_env,
                    "client loss",
                )
                reclaimed_ms = round((time.monotonic() - reclaimed_at) * 1000, 3)
                wait_pids_dead(
                    [loss_root, loss_child], "orphaned workload"
                )
                registry.resolve_marker(loss_marker)
                lease_checks["client_loss"] = {
                    "lease": loss_lease,
                    "lock": loss_lock,
                    "lock_held": True,
                    "lock_released": True,
                    "drained": True,
                    "processes_gone": True,
                    "reclaimed_ms": reclaimed_ms,
                }

            sqlite_integrity(lease_db)
            report.update(
                {
                    "version": current_version,
                    "previous_version": previous_version,
                    "phases": phases,
                    "lease_checks": lease_checks,
                    "checks": {
                        "cancel": True,
                        "reclaim_after_client_loss": True,
                        "lock_release": True,
                        "preset_profiles": True,
                        "working_directory": True,
                        "upgrade_compat": True,
                    },
                }
            )
    except BaseException:
        registry.cleanup()
        raise
    if temp_root is not None and temp_root.exists():
        raise CheckError("temporary work directory was not removed")
    report["cleanup"] = {
        "daemons_stopped": True,
        "residual_work": False,
        "temp_removed": True,
    }
    return report


def finalize_receipt(report: dict[str, Any]) -> dict[str, Any]:
    body = {key: value for key, value in report.items() if key != "receipt_sha256"}
    canonical = json.dumps(
        body, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode("utf-8")
    finalized = dict(body)
    finalized["receipt_sha256"] = hashlib.sha256(canonical).hexdigest()
    return finalized


def write_receipt(path: Path, report: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    try:
        temporary.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        os.replace(temporary, path)
    except OSError as error:
        temporary.unlink(missing_ok=True)
        raise CheckError(f"cannot write receipt: {error}") from error


def run(args: argparse.Namespace) -> dict[str, Any]:
    platform = platform_name()
    binary = Path(args.binary)
    previous = Path(args.previous)
    receipt = Path(args.receipt)
    for flag, path in (("--binary", binary), ("--previous", previous)):
        if not path.is_file():
            raise CheckError(f"{flag} is not a file: {path}")
        if path.stat().st_size == 0:
            raise CheckError(f"{flag} is empty: {path}")
    try:
        binary = binary.resolve(strict=True)
        previous = previous.resolve(strict=True)
        receipt_path = receipt.resolve()
    except OSError as error:
        raise CheckError(f"cannot resolve input path: {error}") from error
    if receipt_path in (binary, previous):
        raise CheckError("--receipt must not overwrite an input binary")
    if receipt_path.exists() and receipt_path.is_dir():
        raise CheckError("--receipt must be a file path")
    binary_sha = sha256_file(binary)
    previous_sha = sha256_file(previous)
    if binary_sha == previous_sha:
        raise CheckError("--binary and --previous must be different binaries")
    report = run_checks(platform, binary, previous, binary_sha, previous_sha)
    report = finalize_receipt(report)
    write_receipt(receipt_path, report)
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run isolated tinycorgi native lifecycle and upgrade-rollback checks."
    )
    parser.add_argument("--binary", required=True, help="new packaged tinycorgi binary")
    parser.add_argument("--previous", required=True, help="previous tinycorgi binary")
    parser.add_argument("--receipt", required=True, help="JSON receipt output path")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = run(args)
    except (CheckError, OSError, sqlite3.Error, subprocess.SubprocessError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    print(
        f"native check passed: {report['platform']} "
        f"{report['previous_version']} -> {report['version']}"
    )
    for phase in report["phases"]:
        print(f"{phase['name']}: {phase['version']} {phase['lease']}")
    print(f"receipt: {args.receipt}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

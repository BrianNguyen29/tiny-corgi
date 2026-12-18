#!/usr/bin/env python3
"""Offline unit tests for native_check.py using synthetic fixture binaries."""

from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).with_name("native_check.py")


def load_module():
    spec = importlib.util.spec_from_file_location("native_check", SCRIPT)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load native_check.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


native_check = load_module()

FAKE_BINARY = textwrap.dedent(
    r'''
    #!/usr/bin/env python3
    import json
    import os
    import signal
    import sqlite3
    import subprocess
    import sys
    import time
    from contextlib import closing
    from pathlib import Path

    VERSION = __VERSION__
    STOP = False

    def atomic_write(path, text):
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + f".{os.getpid()}.tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, path)

    def record_pid(kind, pid):
        target = os.environ.get("FAKE_TINYCORGI_PIDLOG")
        if target:
            with open(target, "a", encoding="utf-8") as stream:
                stream.write(f"{kind} {pid}\n")

    def pid_alive(pid):
        if pid <= 0:
            return False
        if os.name == "nt":
            import ctypes
            kernel = ctypes.windll.kernel32
            handle = kernel.OpenProcess(0x00100000, False, int(pid))
            if not handle:
                return False
            try:
                return kernel.WaitForSingleObject(handle, 0) != 0
            finally:
                kernel.CloseHandle(handle)
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True

    def kill_tree(pid):
        if pid <= 0:
            return
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
            return
        for action in (os.killpg, os.kill):
            try:
                action(pid, signal.SIGKILL)
            except OSError:
                pass

    def popen_kwargs():
        if os.name == "nt":
            return {"creationflags": getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)}
        return {"start_new_session": True}

    def flag_value(args, name):
        if name not in args:
            return None
        index = args.index(name)
        return args[index + 1] if index + 1 < len(args) else None

    def state_dir(socket_path):
        return Path(str(socket_path) + ".state")

    def db_connect(path):
        conn = sqlite3.connect(str(path), timeout=5)
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def init_db(path):
        with closing(db_connect(path)) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS runs ("
                "lease_id TEXT PRIMARY KEY, classification TEXT NOT NULL, version TEXT NOT NULL)"
            )
            conn.execute("PRAGMA journal_mode=WAL")
            conn.commit()

    def daemon_alive(socket_path):
        pid_file = state_dir(socket_path) / ".daemon.pid"
        try:
            pid = int(pid_file.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return False
        return pid_alive(pid)

    def command_daemon(args):
        global STOP
        socket_path = Path(flag_value(args, "--socket") or os.environ.get("TINYCORGI_SOCKET", ""))
        db_path = Path(flag_value(args, "--db") or os.environ.get("TINYCORGI_DB", "history.db"))
        if os.environ.get("FAKE_TINYCORGI_FAIL") == "daemon":
            print("fixture daemon failed", file=sys.stderr)
            return 2
        if os.environ.get("FAKE_TINYCORGI_HANG") == "daemon":
            record_pid("daemon", os.getpid())
            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
            record_pid("daemon-child", child.pid)
            while True:
                time.sleep(1)
        directory = state_dir(socket_path)
        directory.mkdir(parents=True, exist_ok=True)
        init_db(db_path)
        conn = db_connect(db_path)
        atomic_write(directory / ".daemon.pid", str(os.getpid()))
        record_pid("daemon", os.getpid())
        if os.name != "nt":
            def stop(*_args):
                global STOP
                STOP = True
            signal.signal(signal.SIGTERM, stop)
            signal.signal(signal.SIGINT, stop)
        try:
            while not STOP:
                for lease_file in sorted(directory.glob("*.lease.json")):
                    try:
                        lease = json.loads(lease_file.read_text(encoding="utf-8"))
                    except (OSError, ValueError):
                        continue
                    if not pid_alive(int(lease.get("client_pid", 0))):
                        kill_tree(int(lease.get("workload_pid", 0)))
                        try:
                            lease_file.unlink()
                        except OSError:
                            pass
                        try:
                            (directory / (lease["lease_id"] + ".cancel")).unlink()
                        except OSError:
                            pass
                if os.environ.get("FAKE_TINYCORGI_FAIL") == "daemon-late":
                    return 3
                time.sleep(0.03)
        finally:
            try:
                conn.close()
            except Exception:
                pass
            try:
                (directory / ".daemon.pid").unlink()
            except OSError:
                pass
        return 0

    def command_run(args):
        if "--" not in args:
            print("missing command", file=sys.stderr)
            return 2
        split = args.index("--")
        flags, command = args[:split], args[split + 1 :]
        socket_path = Path(flag_value(flags, "--socket") or os.environ.get("TINYCORGI_SOCKET", ""))
        db_path = Path(os.environ.get("TINYCORGI_DB", "history.db"))
        if not daemon_alive(socket_path):
            print("daemon unavailable", file=sys.stderr)
            return 1
        if os.environ.get("FAKE_TINYCORGI_HANG") == "run":
            record_pid("client", os.getpid())
            while True:
                time.sleep(1)
        directory = state_dir(socket_path)
        lease_id = f"tc_fake_{os.getpid()}_{time.time_ns() % 10**9}"
        session = os.environ.get("TINYCORGI_SESSION", "native-check")
        env = dict(os.environ)
        env["TINYCORGI_LEASE"] = lease_id
        if os.environ.get("FAKE_TINYCORGI_FAIL") == "spawn":
            return 1
        proc = subprocess.Popen(command, env=env, **popen_kwargs())
        record_pid("client", os.getpid())
        record_pid("workload", proc.pid)
        record = {
            "lease_id": lease_id,
            "session_id": session,
            "lock": flag_value(flags, "--lock") or "",
            "client_pid": os.getpid(),
            "workload_pid": proc.pid,
        }
        lease_file = directory / f"{lease_id}.lease.json"
        atomic_write(lease_file, json.dumps(record))
        cancel_file = directory / f"{lease_id}.cancel"
        cancelled = False
        while proc.poll() is None:
            if cancel_file.exists():
                cancelled = True
                kill_tree(proc.pid)
                break
            time.sleep(0.02)
        code = proc.wait()
        try:
            lease_file.unlink()
        except OSError:
            pass
        try:
            cancel_file.unlink()
        except OSError:
            pass
        if cancelled:
            classification = "Cancelled"
        elif code == 0:
            classification = "Passed"
        else:
            classification = "TestFailure"
        with closing(db_connect(db_path)) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS runs ("
                "lease_id TEXT PRIMARY KEY, classification TEXT NOT NULL, version TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT OR REPLACE INTO runs VALUES (?, ?, ?)",
                (lease_id, classification, VERSION),
            )
            conn.commit()
        return 143 if cancelled else code

    def command_status(args):
        socket_path = Path(flag_value(args, "--socket") or os.environ.get("TINYCORGI_SOCKET", ""))
        if not daemon_alive(socket_path):
            print("daemon unavailable", file=sys.stderr)
            return 1
        running, locks = [], []
        for lease_file in sorted(state_dir(socket_path).glob("*.lease.json")):
            try:
                lease = json.loads(lease_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            running.append(
                {
                    "lease_id": lease["lease_id"],
                    "session_id": lease.get("session_id", ""),
                    "runner": "generic",
                    "allocated_workers": 1,
                    "reservation_mb": 128,
                    "usage_mb": 1,
                    "elapsed_sec": 0,
                }
            )
            if lease.get("lock"):
                holder = (
                    "tc_other"
                    if os.environ.get("FAKE_TINYCORGI_BAD_LOCK_HOLDER") == "1"
                    else lease["lease_id"]
                )
                locks.append(
                    {
                        "lock": lease["lock"],
                        "lease_id": holder,
                        "session_id": lease.get("session_id", ""),
                    }
                )
        print(
            json.dumps(
                {
                    "mem_total_mb": 4096,
                    "mem_available_mb": 2048,
                    "headroom_mb": 1024,
                    "pressure_throttled": False,
                    "running": running,
                    "queued": [],
                    "locks": locks,
                }
            )
        )
        return 0

    def command_explain(args):
        lease_id = args[0]
        db_path = Path(flag_value(args, "--db") or os.environ.get("TINYCORGI_DB", "history.db"))
        try:
            with closing(db_connect(db_path)) as conn:
                row = conn.execute(
                    "SELECT classification FROM runs WHERE lease_id = ?", (lease_id,)
                ).fetchone()
        except sqlite3.Error as error:
            print(f"cannot read history: {error}", file=sys.stderr)
            return 1
        if row is None:
            print(f"no diagnosis recorded for {lease_id}", file=sys.stderr)
            return 1
        print(json.dumps({"schema_version": 1, "job_id": lease_id, "classification": row[0]}))
        return 0

    def command_preset(args):
        mode = flag_value(args, "--mode") or "balanced"
        if mode not in {"safe", "balanced", "interactive", "performance", "ci"}:
            print("invalid preset mode", file=sys.stderr)
            return 2
        print(json.dumps({
            "schema": "tinycorgi.preset",
            "schema_version": 1,
            "mode": mode,
            "profiles": [
                {"profile": "compile"},
                {"profile": "test"},
                {"profile": "integration"},
            ],
        }))
        return 0

    def command_cancel(args):
        lease_id = args[0]
        flags = args[1:]
        socket_path = Path(flag_value(flags, "--socket") or os.environ.get("TINYCORGI_SOCKET", ""))
        if os.environ.get("FAKE_TINYCORGI_FAIL") == "cancel":
            print("cancel rejected", file=sys.stderr)
            return 1
        directory = state_dir(socket_path)
        lease_file = directory / f"{lease_id}.lease.json"
        try:
            lease = json.loads(lease_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            print("lease not found", file=sys.stderr)
            return 1
        force = "--force" in flags
        session = os.environ.get("TINYCORGI_SESSION", "")
        if not force and lease.get("session_id") != session:
            print("lease owned by another session", file=sys.stderr)
            return 1
        atomic_write(directory / f"{lease_id}.cancel", "cancelled\n")
        print(f"[tinycorgi] cancellation requested for {lease_id}")
        return 0

    def main():
        args = sys.argv[1:]
        if args == ["--version"]:
            print(f"tinycorgi {VERSION}")
            return 0
        if not args:
            return 2
        command, rest = args[0], args[1:]
        if command == "daemon":
            return command_daemon(rest)
        if command == "run":
            return command_run(rest)
        if command == "status":
            return command_status(rest)
        if command == "explain":
            return command_explain(rest)
        if command == "preset":
            return command_preset(rest)
        if command == "cancel":
            return command_cancel(rest)
        print(f"unsupported command: {command}", file=sys.stderr)
        return 2

    if __name__ == "__main__":
        sys.exit(main())
    '''
)


def write_fake_binary(path: Path, version: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = FAKE_BINARY.lstrip("\n").replace("__VERSION__", repr(version))
    path.write_text(body, encoding="utf-8")
    path.chmod(0o700)
    return path


def sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(65536):
            digest.update(chunk)
    return digest.hexdigest()


def pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        return native_check.pid_alive(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


@contextlib.contextmanager
def patched_environ(values: dict[str, str]):
    previous = os.environ.copy()
    try:
        for key in [key for key in os.environ if key.startswith("TINYCORGI_")]:
            os.environ.pop(key, None)
        os.environ.update(values)
        yield
    finally:
        os.environ.clear()
        os.environ.update(previous)


class NativeCheckTest(unittest.TestCase):
    def setUp(self) -> None:
        self.scratch = tempfile.TemporaryDirectory()
        self.root = Path(self.scratch.name)
        self.old = write_fake_binary(self.root / "bin-old" / "tinycorgi", "0.3.0-beta")
        self.new = write_fake_binary(self.root / "bin-new" / "tinycorgi", "0.3.1")
        self.receipt = self.root / "receipt.json"

    def tearDown(self) -> None:
        self.scratch.cleanup()

    def invoke(self, *args: str, env: dict[str, str] | None = None):
        merged = os.environ.copy()
        merged.update(env or {})
        merged.setdefault("PYTHONDONTWRITEBYTECODE", "1")
        return subprocess.run(
            [sys.executable, "-B", str(SCRIPT), *args],
            cwd=self.root,
            env=merged,
            capture_output=True,
            text=True,
            check=False,
            timeout=90,
        )

    def assert_failed_cleanly(self, result) -> None:
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertNotIn("Traceback", result.stderr)
        self.assertTrue(result.stderr.strip(), "expected diagnostic on stderr")

    def test_platform_mapping_and_binary_names(self) -> None:
        self.assertEqual(native_check.platform_name("linux"), "linux")
        self.assertEqual(native_check.platform_name("win32"), "windows")
        self.assertEqual(native_check.platform_name("darwin"), "macos")
        with self.assertRaises(native_check.CheckError):
            native_check.platform_name("freebsd13")
        self.assertEqual(native_check.binary_name("linux"), "tinycorgi")
        self.assertEqual(native_check.binary_name("macos"), "tinycorgi")
        self.assertEqual(native_check.binary_name("windows"), "tinycorgi.exe")

    def test_isolated_env_preserves_only_slice_and_redirects_state(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            with mock.patch.dict(
                os.environ,
                {
                    "TINYCORGI_SLICE": "tinycorgi_guard.slice",
                    "TINYCORGI_SOCKET": "/bad/socket",
                    "TINYCORGI_DB": "/bad/history.db",
                    "TINYCORGI_LEASE": "tc_old",
                    "TINYCORGI_JOBS_DIR": "/bad/jobs",
                    "XDG_RUNTIME_DIR": "/run/user/1234",
                    "DBUS_SESSION_BUS_ADDRESS": "unix:path=/run/user/1234/bus",
                },
                clear=False,
            ):
                env = native_check.isolated_env(
                    root, socket=root / "ipc.sock", db=root / "history.db"
                )
            self.assertEqual(env["TINYCORGI_SLICE"], "tinycorgi_guard.slice")
            self.assertEqual(env["TINYCORGI_SOCKET"], str(root / "ipc.sock"))
            self.assertEqual(env["TINYCORGI_DB"], str(root / "history.db"))
            self.assertEqual(env["TINYCORGI_JOBS_DIR"], str(root / "jobs"))
            self.assertEqual(env["HOME"], str(root / "home"))
            self.assertEqual(env["TMPDIR"], str(root / "tmp"))
            self.assertEqual(env["XDG_RUNTIME_DIR"], "/run/user/1234")
            self.assertEqual(
                env["DBUS_SESSION_BUS_ADDRESS"], "unix:path=/run/user/1234/bus"
            )
            self.assertNotIn("TINYCORGI_LEASE", env)
            for key in ("XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "APPDATA", "LOCALAPPDATA"):
                self.assertTrue(env[key].startswith(str(root)), key)
        with (
            mock.patch.dict(os.environ, {"TINYCORGI_SLICE": "  "}, clear=False),
            tempfile.TemporaryDirectory() as scratch,
        ):
            root = Path(scratch)
            env = native_check.isolated_env(root, socket=root / "s", db=root / "d")
        self.assertNotIn("TINYCORGI_SLICE", env)

    def test_restore_rejects_history_read_errors(self) -> None:
        error = subprocess.CompletedProcess([], 1, "", "open diagnosis history failed")
        with mock.patch.object(native_check, "run_cli", return_value=error):
            with self.assertRaisesRegex(native_check.CheckError, "unexpected reason"):
                native_check.explain_absent(self.old, self.root / "db", "tc_old", {}, self.root)

    def test_integrity_never_creates_a_missing_database(self) -> None:
        missing = self.root / "missing.db"
        with self.assertRaises(native_check.CheckError):
            native_check.sqlite_integrity(missing)
        self.assertFalse(missing.exists())

    def test_sqlite_backup_keeps_wal_rows_and_integrity_rejects_corruption(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            base = Path(scratch)
            source = base / "history.db"
            backup = base / "backup.db"
            conn = sqlite3.connect(source)
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("CREATE TABLE runs (id TEXT PRIMARY KEY)")
                conn.execute("INSERT INTO runs VALUES ('tc_one')")
                conn.commit()
                native_check.sqlite_backup(source, backup)
            finally:
                conn.close()
            self.assertEqual(native_check.sqlite_integrity(backup), "ok")
            restored = sqlite3.connect(backup)
            try:
                rows = restored.execute("SELECT id FROM runs").fetchall()
            finally:
                restored.close()
            self.assertEqual(rows, [("tc_one",)])
            corrupt = base / "corrupt.db"
            corrupt.write_bytes(b"not a sqlite database")
            with self.assertRaises(native_check.CheckError):
                native_check.sqlite_integrity(corrupt)
            self.assertEqual(sha256_path(backup), native_check.sha256_file(backup))

    def test_invalid_inputs_fail_cleanly_without_receipt(self) -> None:
        missing = self.root / "missing-binary"
        result = self.invoke(
            "--binary",
            str(missing),
            "--previous",
            str(self.old),
            "--receipt",
            str(self.receipt),
        )
        self.assert_failed_cleanly(result)
        self.assertFalse(self.receipt.exists())

        result = self.invoke(
            "--binary",
            str(self.new),
            "--previous",
            str(self.new),
            "--receipt",
            str(self.receipt),
        )
        self.assert_failed_cleanly(result)
        self.assertIn("different", result.stderr.lower())
        self.assertFalse(self.receipt.exists())

        original = self.new.read_bytes()
        result = self.invoke(
            "--binary",
            str(self.new),
            "--previous",
            str(self.old),
            "--receipt",
            str(self.new),
        )
        self.assert_failed_cleanly(result)
        self.assertEqual(self.new.read_bytes(), original)

        with mock.patch.object(native_check.sys, "platform", "freebsd13"):
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                code = native_check.main(
                    [
                        "--binary",
                        str(self.new),
                        "--previous",
                        str(self.old),
                        "--receipt",
                        str(self.receipt),
                    ]
                )
        self.assertEqual(code, 1)
        self.assertIn("unsupported platform", stderr.getvalue().lower())
        self.assertFalse(self.receipt.exists())

    @unittest.skipIf(os.name == "nt", "fixture binaries use a POSIX shebang")
    def test_end_to_end_fixture_lifecycle_cancel_and_client_loss(self) -> None:
        work_tmp = self.root / "script-tmp"
        work_tmp.mkdir()
        env = {
            "TMPDIR": str(work_tmp),
            "TMP": str(work_tmp),
            "TEMP": str(work_tmp),
            "TINYCORGI_SLICE": "tinycorgi_fixture.slice",
        }
        result = self.invoke(
            "--binary",
            str(self.new),
            "--previous",
            str(self.old),
            "--receipt",
            str(self.receipt),
            env=env,
        )
        self.assertEqual(
            result.returncode,
            0,
            msg=f"stdout={result.stdout!r}\nstderr={result.stderr!r}",
        )
        self.assertNotIn("Traceback", result.stderr)
        self.assertEqual(list(work_tmp.iterdir()), [])
        self.assertEqual(sha256_path(self.new), native_check.sha256_file(self.new))
        self.assertEqual(sha256_path(self.old), native_check.sha256_file(self.old))
        receipt_text = self.receipt.read_text(encoding="utf-8")
        self.assertNotIn(str(work_tmp), receipt_text)
        self.assertNotIn(str(self.root), receipt_text)
        receipt = json.loads(receipt_text)
        self.assertEqual(receipt["schema"], "tinycorgi.native-check")
        self.assertEqual(receipt["schema_version"], 1)
        self.assertEqual(receipt["platform"], native_check.platform_name())
        self.assertIs(receipt["native"], True)
        self.assertEqual(receipt["version"], "0.3.1")
        self.assertEqual(receipt["previous_version"], "0.3.0-beta")
        self.assertEqual(receipt["binary_sha256"], sha256_path(self.new))
        self.assertEqual(receipt["previous_sha256"], sha256_path(self.old))
        self.assertEqual(
            receipt["checks"],
            {
                "cancel": True,
                "reclaim_after_client_loss": True,
                "lock_release": True,
                "preset_profiles": True,
                "working_directory": True,
                "upgrade_compat": True,
            },
        )
        phases = receipt["phases"]
        self.assertEqual(
            [phase["name"] for phase in phases],
            ["seed", "upgrade", "rollback", "restore"],
        )
        self.assertEqual(
            [phase["version"] for phase in phases],
            ["0.3.0-beta", "0.3.1", "0.3.0-beta", "0.3.0-beta"],
        )
        self.assertEqual(phases[0]["lease"], phases[1]["previous_lease_read"])
        self.assertEqual(phases[1]["lease"], phases[2]["previous_lease_read"])
        self.assertEqual(phases[0]["lease"], phases[3]["previous_lease_read"])
        self.assertIs(phases[3]["discarded_leases_absent"], True)
        for phase in phases:
            self.assertEqual(phase["integrity"], "ok")
            self.assertIs(phase["drained"], True)
        leases = [phase["lease"] for phase in phases]
        self.assertEqual(len(set(leases)), 4)
        self.assertTrue(all(lease.startswith("tc_") for lease in leases))
        self.assertRegex(phases[3]["backup_sha256"], r"^[0-9a-f]{64}$")

        cancel = receipt["lease_checks"]["cancel"]
        self.assertIs(cancel["lock_held"], True)
        self.assertIs(cancel["lock_released"], True)
        self.assertIs(cancel["lock_reacquired"], True)
        self.assertIs(cancel["drained"], True)
        self.assertIs(cancel["processes_gone"], True)
        self.assertEqual(cancel["diagnosis"], "Cancelled")
        self.assertNotEqual(cancel["exit_code"], 0)

        loss = receipt["lease_checks"]["client_loss"]
        self.assertIs(loss["lock_held"], True)
        self.assertIs(loss["lock_released"], True)
        self.assertIs(loss["drained"], True)
        self.assertIs(loss["processes_gone"], True)
        self.assertIsInstance(loss["reclaimed_ms"], (int, float))
        self.assertGreaterEqual(loss["reclaimed_ms"], 0)

        cleanup = receipt["cleanup"]
        self.assertIs(cleanup["daemons_stopped"], True)
        self.assertIs(cleanup["residual_work"], False)
        self.assertIs(cleanup["temp_removed"], True)

        body = {key: value for key, value in receipt.items() if key != "receipt_sha256"}
        canonical = json.dumps(
            body, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode()
        self.assertEqual(receipt["receipt_sha256"], hashlib.sha256(canonical).hexdigest())

    @unittest.skipIf(os.name == "nt", "fixture binaries use a POSIX shebang")
    def test_failure_cleans_processes_and_temp_without_partial_receipt(self) -> None:
        work_tmp = self.root / "failure-tmp"
        work_tmp.mkdir()
        pidlog = self.root / "pids.txt"
        env = {
            "TMPDIR": str(work_tmp),
            "TMP": str(work_tmp),
            "TEMP": str(work_tmp),
            "FAKE_TINYCORGI_FAIL": "cancel",
            "FAKE_TINYCORGI_PIDLOG": str(pidlog),
        }
        result = self.invoke(
            "--binary",
            str(self.new),
            "--previous",
            str(self.old),
            "--receipt",
            str(self.receipt),
            env=env,
        )
        self.assert_failed_cleanly(result)
        self.assertFalse(self.receipt.exists())
        self.assertEqual(list(work_tmp.iterdir()), [])
        entries = []
        if pidlog.exists():
            for line in pidlog.read_text(encoding="utf-8").splitlines():
                kind, _, raw = line.partition(" ")
                entries.append((kind, int(raw)))
        self.assertTrue(entries)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if all(not pid_alive(pid) for _kind, pid in entries):
                break
            time.sleep(0.05)
        alive = [(kind, pid) for kind, pid in entries if pid_alive(pid)]
        self.assertEqual(alive, [], f"leftover fixture processes: {alive}")

    @unittest.skipIf(os.name == "nt", "fixture binaries use a POSIX shebang")
    def test_rejects_lock_held_by_different_lease_and_cleans_up(self) -> None:
        pidlog = self.root / "lock-pids.txt"
        work_tmp = self.root / "lock-tmp"
        work_tmp.mkdir()
        env = {
            "FAKE_TINYCORGI_BAD_LOCK_HOLDER": "1",
            "FAKE_TINYCORGI_PIDLOG": str(pidlog),
        }
        previous_tempdir = tempfile.tempdir
        tempfile.tempdir = str(work_tmp)
        stderr = io.StringIO()
        try:
            with (
                patched_environ(env),
                mock.patch.object(native_check, "JOB_EXIT_TIMEOUT", 0.6),
                contextlib.redirect_stderr(stderr),
            ):
                code = native_check.main(
                    [
                        "--binary",
                        str(self.new),
                        "--previous",
                        str(self.old),
                        "--receipt",
                        str(self.receipt),
                    ]
                )
        finally:
            tempfile.tempdir = previous_tempdir
        self.assertEqual(code, 1)
        self.assertIn("did not appear in status", stderr.getvalue())
        self.assertFalse(self.receipt.exists())
        self.assertEqual(list(work_tmp.iterdir()), [])
        entries = [
            (line.split()[0], int(line.split()[1]))
            for line in pidlog.read_text(encoding="utf-8").splitlines()
        ]
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if all(not pid_alive(pid) for _kind, pid in entries):
                break
            time.sleep(0.05)
        self.assertEqual([(kind, pid) for kind, pid in entries if pid_alive(pid)], [])

    @unittest.skipIf(os.name == "nt", "fixture binaries use a POSIX shebang")
    def test_daemon_startup_timeout_kills_group_and_cleans_temp(self) -> None:
        pidlog = self.root / "timeout-pids.txt"
        work_tmp = self.root / "timeout-tmp"
        work_tmp.mkdir()
        env = {
            "FAKE_TINYCORGI_HANG": "daemon",
            "FAKE_TINYCORGI_PIDLOG": str(pidlog),
        }
        previous_tempdir = tempfile.tempdir
        tempfile.tempdir = str(work_tmp)
        stderr = io.StringIO()
        try:
            with (
                patched_environ(env),
                mock.patch.object(native_check, "DAEMON_READY_TIMEOUT", 1.0),
                mock.patch.object(native_check, "COMMAND_TIMEOUT", 1.0),
                contextlib.redirect_stderr(stderr),
            ):
                code = native_check.main(
                    [
                        "--binary",
                        str(self.new),
                        "--previous",
                        str(self.old),
                        "--receipt",
                        str(self.receipt),
                    ]
                )
        finally:
            tempfile.tempdir = previous_tempdir
        self.assertEqual(code, 1)
        self.assertIn("timed out", stderr.getvalue().lower())
        self.assertFalse(self.receipt.exists())
        self.assertEqual(list(work_tmp.iterdir()), [])
        entries = [
            (kind, int(raw))
            for kind, _, raw in (
                line.partition(" ") for line in pidlog.read_text(encoding="utf-8").splitlines()
            )
        ]
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if all(not pid_alive(pid) for _kind, pid in entries):
                break
            time.sleep(0.05)
        self.assertEqual(
            [(kind, pid) for kind, pid in entries if pid_alive(pid)], []
        )


if __name__ == "__main__":
    unittest.main()

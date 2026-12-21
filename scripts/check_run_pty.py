"""Compare a Linux foreground workload with tinycorgi run on the same binary under test."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import platform
import pty
import re
import select
import signal
import subprocess
import sys
import tempfile
import termios
import time
from contextlib import ExitStack

import native_check as native

WORKLOAD = """
import os, signal, sys

def report(signum, frame):
    print("signal", signum, flush=True)
    sys.exit(128 + signum)

signal.signal(signal.SIGINT, report)
signal.signal(signal.SIGTERM, report)
signal.alarm(8)
if not all(os.isatty(i) for i in range(3)) or os.getcwd() != sys.argv[1]:
    sys.exit(1)
print("stderr-marker", file=sys.stderr)
print("ready", os.getpid(), os.getenv("TINYCORGI_LEASE", "direct"), flush=True)
signal.pause()
"""

SLOW_SIGNAL_WORKLOAD = """
import os, signal, sys, time

handled = False

def report(signum, frame):
    global handled
    if handled:
        return
    handled = True
    print("signal", signum, flush=True)
    time.sleep(0.25)
    sys.exit(128 + signum)

signal.signal(signal.SIGINT, report)
signal.signal(signal.SIGTERM, report)
signal.alarm(8)
if not all(os.isatty(i) for i in range(3)) or os.getcwd() != sys.argv[1]:
    sys.exit(1)
print("stderr-marker", file=sys.stderr)
print("ready", os.getpid(), os.getenv("TINYCORGI_LEASE", "direct"), flush=True)
signal.pause()
"""


def controlling_terminal():
    os.setsid()
    fcntl.ioctl(0, termios.TIOCSCTTY, 0)


def run_case(binary, work, env, config, sock, db, mode, managed, slow_signal=False):
    trace = work.parent / mode
    workload = SLOW_SIGNAL_WORKLOAD if slow_signal else WORKLOAD
    command = [sys.executable, "-c", workload, str(work)]
    if managed:
        command = [
            binary,
            "run",
            "--no-autostart",
            "--socket",
            sock,
            "--config",
            config,
            "--lock",
            "host:terminal",
            "--",
            *command,
        ]
    with ExitStack() as stack:
        master, slave = pty.openpty()
        stack.callback(os.close, master)
        stack.callback(os.close, slave)
        proc = subprocess.Popen(
            command,
            cwd=work,
            env=dict(env, TINYCORGI_BENCH_JOB_TRACE=str(trace)),
            stdin=slave,
            stdout=slave,
            stderr=slave,
            preexec_fn=controlling_terminal,
        )
        try:
            output = b""
            deadline = time.monotonic() + 6
            while b"ready " not in output or not output.endswith(b"\n"):
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not select.select([master], [], [], remaining)[0]:
                    raise RuntimeError(f"PTY readiness failed: {output[-512:]!r}")
                output += os.read(master, 4096)
            pid, lease = output.decode().split("ready ")[1].split()
            if b"stderr-marker" not in output or lease.startswith("tc_") != managed:
                raise RuntimeError("unexpected terminal output or lease")
            if managed:
                state = native.status_snapshot(binary, sock, env, work)
                if len(state["running"]) != 1 or len(state["locks"]) != 1:
                    raise RuntimeError("missing running job or lock")
            start = time.monotonic()
            if mode == "ctrl-c":
                os.write(master, b"\x03")
            else:
                proc.send_signal(
                    signal.SIGINT if mode in ("int", "slow-int") else signal.SIGTERM
                )
            code = proc.wait(timeout=5)
            elapsed = time.monotonic() - start
            while select.select([master], [], [], 0)[0]:
                output += os.read(master, 4096)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    if native.pid_alive(int(pid)):
        raise RuntimeError("workload survived client exit")
    result = dict(
        mode=mode,
        managed=managed,
        exit=code,
        seconds=elapsed,
        signals=[int(value) for value in re.findall(rb"signal (\d+)", output)],
    )
    if managed:
        native.wait_drained(binary, sock, work, env, mode)
        record = native.explain_lease(binary, db, lease, env, work)
        job = json.loads(trace.read_text())
        if job["lease_id"] != lease or job["exit_code"] != code:
            raise RuntimeError("job trace mismatch")
        result.update(
            classification=record["classification"], reclaim=job["reclaim_confirmed"]
        )
    print(json.dumps(result), flush=True)
    expected = signal.SIGTERM if mode == "term" else signal.SIGINT
    return (
        code == 128 + expected
        and result["signals"] == [expected]
        and elapsed < 1
        and (
            not managed
            or (result["classification"] == "Cancelled" and result["reclaim"] is True)
        )
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "--slow-signal",
        action="store_true",
        help="also exercise a managed workload that delays its SIGINT exit",
    )
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    print(
        json.dumps(dict(kernel=platform.release(), sha256=native.sha256_file(binary))),
        flush=True,
    )
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(dir="/tmp")))
        work = root / "repo"
        work.mkdir()
        sock = root / "sock"
        db = root / "db"
        config = root / "host.toml"
        config.write_text(
            "[host]\nmemory_reserve_mb=256\nunknown_job_mb=256\ndefault_max_workers=2\n[policy]\non_daemon_unavailable='fail'\n"
        )
        env = native.isolated_env(root, socket=sock, db=db)
        env["TINYCORGI_SLICE"] = "tc_check_" + root.name
        registry = native.ProcessRegistry()
        stack.callback(registry.cleanup)
        stack.enter_context(
            native.Daemon(registry, binary, root, "pty", config, sock, db, work, env)
        )
        results = [
            run_case(binary, work, env, config, sock, db, mode, managed)
            for mode in ("ctrl-c", "int", "term")
            for managed in (False, True)
        ]
        if args.slow_signal:
            results.append(
                run_case(
                    binary,
                    work,
                    env,
                    config,
                    sock,
                    db,
                    "slow-int",
                    True,
                    slow_signal=True,
                )
            )
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())

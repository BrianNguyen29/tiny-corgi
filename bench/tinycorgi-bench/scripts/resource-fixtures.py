"""Shared configuration and isolated paths for lease benchmarks."""

import os

HOST_CONFIG = '''[host]
memory_reserve_mb=128
unknown_job_mb=192
default_max_workers=1
[policy]
default_deadline_sec=20
kill_grace_sec=1
on_daemon_unavailable="fail"
capture_logs=true
'''


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def isolated_env(root):
    env = {key: value for key, value in os.environ.items()
           if not key.startswith("TINYCORGI_") and key != "PYTHONOPTIMIZE"}
    env.update(TINYCORGI_SOCKET=str(root / "ipc"), TINYCORGI_DB=str(root / "history.db"),
               TINYCORGI_SESSION="resource-fixture", TINYCORGI_SLICE=f"tinycorgi_pb_{root.name}.slice",
               TINYCORGI_JOBS_DIR=str(root / "jobs"), PYTHONDONTWRITEBYTECODE="1")
    return env

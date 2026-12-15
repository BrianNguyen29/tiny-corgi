"""Bound guarded benchmark runs under one shared transient systemd slice."""
import contextlib
import fcntl
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

MIB = 1024 * 1024
GIB = 1024 * MIB
PARENT_MEMORY_MAX = 2 * GIB
PARENT_SWAP_MAX = 0
PARENT_CPU_QUOTA_USEC = 2_000_000
START_AVAILABLE_MIB = 3 * 1024
STOP_AVAILABLE_MIB = 2 * 1024
PSI_MEMORY_STOP_AVG10 = 5.0
PSI_IO_STOP_AVG10 = 10.0
SWAP_OUT_STOP_BYTES_PER_SEC = 16 * MIB
MIN_FREE_DISK_BYTES = 512 * MIB
WINDOWS_MIN_FREE_KIB = 2 * 1024 * 1024
WINDOWS_START_MIN_FREE_KIB = 3 * 1024 * 1024
WINDOWS_HOST_QUERY_TIMEOUT_SEC = 5.0
WINDOWS_HOST_POLL_INTERVAL_SEC = 5.0
WINDOWS_HOST_MEMORY_COMMAND = (
    '/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe',
    '-NoProfile',
    '-NonInteractive',
    '-Command',
    '$os = Get-CimInstance Win32_OperatingSystem '
    '-Property FreePhysicalMemory,FreeVirtualMemory; '
    "('FreePhysicalMemory={0} FreeVirtualMemory={1}' "
    '-f $os.FreePhysicalMemory,$os.FreeVirtualMemory)',
)
WATCHDOG_INTERVAL_SEC = 1.0
STOP_WAIT_SEC = 5.0
FINAL_DRAIN_WAIT_SEC = 5.0
MAX_FAILURE_BYTES = 16 * 1024
MAX_REASON_CHARS = 1024
MAX_DAEMON_LOG_BYTES = MIB
FAILURE_RECORD = 'guard-failure.json'
GUARD_CHILD_ENV = 'TC_BENCH_GUARD_CHILD'
GUARD_SLICE_ENV = 'TC_BENCH_GUARD_SLICE'
CGROUP_ROOT = Path('/sys/fs/cgroup')


class ResourceLimit(RuntimeError):
    pass


def _is_wsl():
    return 'microsoft' in os.uname().release.lower()


def guarded():
    return _is_wsl() or os.getenv('TC_BENCH_GUARD') == '1'


def _valid_slice_name(name):
    return (isinstance(name, str) and 0 < len(name) <= 200
            and name.startswith('tinycorgi_') and name.endswith('.slice')
            and all(char.isalnum() or char in '_.-' for char in name))


def shared_slice():
    name = os.environ.get(GUARD_SLICE_ENV)
    return name if _valid_slice_name(name) else None


def verify_limits(group):
    root = CGROUP_ROOT / group.lstrip('/')
    memory = (root / 'memory.max').read_text().strip()
    swap = (root / 'memory.swap.max').read_text().strip()
    quota, period = (root / 'cpu.max').read_text().split()
    if (memory == 'max' or int(memory) > PARENT_MEMORY_MAX or swap != '0'
            or quota == 'max' or int(quota) > 2 * int(period)):
        raise ResourceLimit(f'unsafe cgroup limits in {group}')


def _read_available_kib():
    memory = Path('/proc/meminfo').read_text().splitlines()
    return next(int(row.split()[1]) for row in memory if row.startswith('MemAvailable:'))


def _read_pressure_avg10(path):
    pressure = Path(path)
    if not pressure.exists():
        return None
    for line in pressure.read_text().splitlines():
        if line.startswith('some '):
            for field in line.split()[1:]:
                if field.startswith('avg10='):
                    return float(field.split('=', 1)[1])
    return None


def _memory_pressure_avg10():
    return _read_pressure_avg10('/proc/pressure/memory')


def _io_pressure_avg10():
    return _read_pressure_avg10('/proc/pressure/io')


def _read_vmstat_counters():
    counters = {key: int(value) for key, value in
                (line.split() for line in Path('/proc/vmstat').read_text().splitlines())
                if key in ('pswpout', 'oom_kill')}
    if 'pswpout' not in counters or 'oom_kill' not in counters:
        raise ResourceLimit('missing swap or OOM counters')
    return counters


def _disk_free_bytes():
    stats = os.statvfs(os.getcwd())
    return stats.f_bavail * stats.f_frsize


_last = {}


def _check_host(available_limit_mib):
    available = _read_available_kib()
    if available < available_limit_mib * 1024:
        raise ResourceLimit(f'host available memory below {available_limit_mib} MiB')
    psi = _memory_pressure_avg10()
    if psi is not None and psi >= PSI_MEMORY_STOP_AVG10:
        raise ResourceLimit('host memory PSI some avg10 >= 5%')
    counters = _read_vmstat_counters()
    now = time.monotonic()
    if _last:
        elapsed = max(1, now - _last['time'])
        if counters['oom_kill'] > _last['oom_kill']:
            raise ResourceLimit('host OOM kill observed')
        if (counters['pswpout'] - _last['pswpout']) * os.sysconf('SC_PAGE_SIZE') >= (
                elapsed * SWAP_OUT_STOP_BYTES_PER_SEC):
            raise ResourceLimit('host swap out >= 16 MiB/s')
    _last.update(counters, time=now)
    io_psi = _io_pressure_avg10()
    if io_psi is not None and io_psi >= PSI_IO_STOP_AVG10:
        raise ResourceLimit('host IO PSI some avg10 >= 10%')
    if _disk_free_bytes() < MIN_FREE_DISK_BYTES:
        raise ResourceLimit('host free disk below 512 MiB')


def check_host():
    _check_host(STOP_AVAILABLE_MIB)


def _parse_windows_host_memory(text):
    values = {}
    for token in text.split():
        name, sep, raw = token.partition('=')
        if sep and name in ('FreePhysicalMemory', 'FreeVirtualMemory'):
            try:
                value = int(raw)
            except ValueError:
                continue
            if value >= 0:
                values[name] = value
    return values


def _check_wsl_windows_host(min_free_kib=WINDOWS_MIN_FREE_KIB):
    if not _is_wsl():
        return
    try:
        result = subprocess.run(
            WINDOWS_HOST_MEMORY_COMMAND, capture_output=True, text=True,
            timeout=WINDOWS_HOST_QUERY_TIMEOUT_SEC, check=False, shell=False)
    except (OSError, subprocess.SubprocessError) as error:
        raise ResourceLimit(
            f'Windows host memory query failed: {error or type(error).__name__}') from error
    if result.returncode != 0:
        raise ResourceLimit(
            f'Windows host memory query exited with code {result.returncode}')
    metrics = _parse_windows_host_memory(result.stdout or '')
    missing = [name for name in ('FreePhysicalMemory', 'FreeVirtualMemory')
               if name not in metrics]
    if missing:
        raise ResourceLimit(
            f'Windows host memory metrics missing: {", ".join(missing)}')
    limit_mib = min_free_kib // 1024
    for name in ('FreePhysicalMemory', 'FreeVirtualMemory'):
        available = metrics[name]
        if available < min_free_kib:
            raise ResourceLimit(
                f'Windows host {name} below {limit_mib} MiB: {available} KiB')


def check_start_host():
    _check_host(START_AVAILABLE_MIB)
    _check_wsl_windows_host(WINDOWS_START_MIN_FREE_KIB)


def _show_control_group(name):
    return subprocess.check_output(
        ['systemctl', '--user', 'show', '-p', 'ControlGroup', '--value', name],
        text=True, timeout=5).strip()


def _wait_slice_group(name, attempts=20, delay=0.05):
    for _ in range(attempts):
        try:
            group = _show_control_group(name)
        except (OSError, subprocess.SubprocessError):
            group = ''
        if group and Path(group).name == name:
            return group
        time.sleep(delay)
    raise ResourceLimit('private slice did not start')


def _slice_state(name):
    try:
        group = _show_control_group(name)
    except (OSError, subprocess.SubprocessError):
        return 'unknown'
    if not group:
        return 'gone'
    events = CGROUP_ROOT / group.lstrip('/') / 'cgroup.events'
    try:
        text = events.read_text()
    except FileNotFoundError:
        return 'gone'
    except OSError:
        return 'unknown'
    return 'drained' if 'populated 0' in text.splitlines() else 'populated'


def _wait_slice_clear(name, timeout):
    deadline = time.monotonic() + timeout
    while True:
        state = _slice_state(name)
        if state in ('gone', 'drained'):
            return None
        if state == 'unknown':
            return 'cannot verify owned slice drain'
        if time.monotonic() >= deadline:
            return 'owned slice still populated'
        time.sleep(0.05)


def _stop_owned_slice(name):
    errors = []
    pre_state = _slice_state(name)
    if pre_state == 'populated':
        errors.append('owned slice populated before stop (leaked work)')
    elif pre_state == 'unknown':
        errors.append('cannot inspect owned slice before stop')
    try:
        subprocess.run(['systemctl', '--user', 'stop', '--no-block', name],
                       timeout=5, check=False, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError) as error:
        errors.append(f'stop request: {error}')
    problem = _wait_slice_clear(name, STOP_WAIT_SEC)
    if problem is None:
        return errors
    for command in (['systemctl', '--user', 'kill', '--signal=SIGKILL', name],
                    ['systemctl', '--user', 'stop', name]):
        try:
            subprocess.run(command, timeout=5, check=False,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except (OSError, subprocess.SubprocessError) as error:
            errors.append(f'cleanup: {error}')
    problem = _wait_slice_clear(name, FINAL_DRAIN_WAIT_SEC)
    if problem is not None:
        errors.append(problem)
    return errors


def _start_owned_slice(name):
    started = False
    try:
        subprocess.run(
            ['busctl', '--user', 'call', 'org.freedesktop.systemd1',
             '/org/freedesktop/systemd1', 'org.freedesktop.systemd1.Manager',
             'StartTransientUnit', 'ssa(sv)a(sa(sv))', name, 'fail', '3',
             'MemoryMax', 't', str(PARENT_MEMORY_MAX),
             'MemorySwapMax', 't', str(PARENT_SWAP_MAX),
             'CPUQuotaPerSecUSec', 't', str(PARENT_CPU_QUOTA_USEC), '0'],
            timeout=5, check=True, stdout=subprocess.DEVNULL)
        started = True
        group = _wait_slice_group(name)
        verify_limits(group)
        return group
    except BaseException as error:
        # A timed-out bus call may already have created our unique parent.
        if started or (isinstance(error, subprocess.TimeoutExpired)
                       and name.startswith('tinycorgi_guard_')):
            cleanup_errors = _stop_owned_slice(name)
            if cleanup_errors:
                raise ResourceLimit(f'{error}; cleanup: {"; ".join(cleanup_errors)}') from error
        raise


def _current_cgroup_path():
    for line in Path('/proc/self/cgroup').read_text().splitlines():
        if line.startswith('0::'):
            return line[3:]
    return None


def _current_slice_group(name):
    path = _current_cgroup_path()
    if not path:
        return None
    parts = Path(path).parts
    try:
        index = parts.index(name)
    except ValueError:
        return None
    if index == 0 or index >= len(parts) - 1:
        return None
    return '/' + '/'.join(parts[1:index + 1])


def guard_slice(name):
    if not guarded():
        return
    shared = shared_slice()
    if shared is not None:
        if name != shared:
            raise ResourceLimit(f'shared mode requires TINYCORGI_SLICE {shared}')
        group = _current_slice_group(shared)
        if group is None:
            raise ResourceLimit('shared supervisor slice unavailable')
        verify_limits(group)
        return
    _start_owned_slice(name)


def stop_drained_slice(name):
    shared = shared_slice()
    if shared is not None:
        if name != shared:
            raise ResourceLimit(f'shared mode requires TINYCORGI_SLICE {shared}')
        return
    group = _show_control_group(name)
    if not group:
        if guarded():
            raise ResourceLimit('private slice disappeared')
        return
    if Path(group).name != name:
        raise ResourceLimit('unexpected slice')
    try:
        events = (CGROUP_ROOT / group.lstrip('/') / 'cgroup.events').read_text()
        if 'populated 0' not in events.splitlines():
            raise ResourceLimit('private slice still populated')
    finally:
        subprocess.run(['systemctl', '--user', 'stop', name], check=True, timeout=10)


def _out_path_from_argv(argv):
    value = os.environ.get('TC_BENCH_GUARD_OUT')
    args = list(argv)
    for index, arg in enumerate(args):
        if arg == '--out' and index + 1 < len(args):
            value = args[index + 1]
        elif arg.startswith('--out='):
            value = arg.split('=', 1)[1]
    if not value:
        return None
    return Path(value).expanduser().resolve()


def write_failure_record(out, record):
    if out is None:
        return None
    clean = {}
    for key, value in record.items():
        if value is None or isinstance(value, (int, float, bool)):
            clean[str(key)] = value
        else:
            clean[str(key)] = str(value)[:MAX_REASON_CHARS]
    data = (json.dumps(clean, sort_keys=True, ensure_ascii=True) + '\n').encode('utf-8')
    if len(data) > MAX_FAILURE_BYTES:
        clean = {'stage': str(clean.get('stage', 'failure'))[:64],
                 'reason': str(clean.get('reason', ''))[:MAX_REASON_CHARS],
                 'truncated': True}
        data = (json.dumps(clean, sort_keys=True, ensure_ascii=True) + '\n').encode('utf-8')
        while len(data) > MAX_FAILURE_BYTES and clean['reason']:
            clean['reason'] = clean['reason'][:len(clean['reason']) // 2]
            data = (json.dumps(clean, sort_keys=True, ensure_ascii=True) + '\n').encode('utf-8')
        if len(data) > MAX_FAILURE_BYTES:
            data = b'{"reason":"truncated","stage":"failure"}\n'
    try:
        target_dir = Path(out)
        target_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
        target = target_dir / FAILURE_RECORD
        target.write_bytes(data)
        return target
    except OSError:
        return None


def _read_tail(path, limit):
    with path.open('rb') as stream:
        stream.seek(0, os.SEEK_END)
        size = stream.tell()
        stream.seek(max(0, size - limit))
        return size, stream.read(limit)


class BoundedLog:
    """Pipe-backed daemon log that retains at most ``limit`` trailing bytes."""

    def __init__(self, path, limit=MAX_DAEMON_LOG_BYTES):
        if limit < 1:
            raise ValueError('limit must be positive')
        self.path = Path(path)
        self.limit = int(limit)
        self._tail = bytearray()
        self._flush_lock = threading.Lock()
        self._dirty = True
        self._closed = False
        try:
            if self.path.exists():
                size, tail = _read_tail(self.path, self.limit)
                if tail:
                    self._tail.extend(tail)
                if size > self.limit:
                    self._write_tail()
                else:
                    self._dirty = False
            else:
                self._dirty = False
        except OSError:
            pass
        read_fd, write_fd = os.pipe()
        self._write = os.fdopen(write_fd, 'wb', buffering=0)
        self._thread = threading.Thread(target=self._pump, args=(read_fd,), daemon=True)
        self._thread.start()

    def _write_tail(self):
        with self._flush_lock:
            if not self._dirty:
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open('wb') as stream:
                stream.write(bytes(self._tail))
            self._dirty = False

    def _append(self, chunk):
        with self._flush_lock:
            self._tail.extend(chunk)
            if len(self._tail) > self.limit:
                del self._tail[:len(self._tail) - self.limit]
            self._dirty = True

    def _pump(self, read_fd):
        try:
            with os.fdopen(read_fd, 'rb', buffering=0) as stream:
                while True:
                    chunk = stream.read(65536)
                    if not chunk:
                        break
                    self._append(chunk)
            # An inherited writer can outlive the bounded join in close().
            if self._closed:
                self._write_tail()
        except OSError:
            pass

    def fileno(self):
        return self._write.fileno()

    def flush(self):
        pass

    def close(self):
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(OSError):
            self._write.close()
        self._thread.join(timeout=5.0)
        if self._dirty:
            with contextlib.suppress(OSError):
                self._write_tail()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


def bounded_log(path, limit=MAX_DAEMON_LOG_BYTES):
    return BoundedLog(path, limit)


def _lock_path():
    base = os.environ.get('XDG_RUNTIME_DIR')
    root = Path(base) if base and Path(base).is_dir() else Path(tempfile.gettempdir())
    return root / f'tinycorgi-bench-guard-{os.getuid()}.lock'


def _acquire_guard_lock():
    path = _lock_path()
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    except OSError as error:
        raise ResourceLimit(f'cannot open supervisor lock: {error}') from error
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        os.close(fd)
        raise ResourceLimit('another guarded supervisor is active') from error
    return fd


def _release_guard_lock(fd):
    if fd is None:
        return
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _new_parent_slice_name():
    return f'tinycorgi_guard_{os.getpid()}_{os.urandom(6).hex()}.slice'


def _launch_harness(name, argv):
    command = ['systemd-run', '--user', '--scope', '--quiet', f'--slice={name}',
               'nice', '-n', '12', sys.executable, '-B', *argv]
    env = dict(os.environ)
    env[GUARD_CHILD_ENV] = '1'
    env[GUARD_SLICE_ENV] = name
    env['TC_BENCH_SCOPED'] = '1'
    return subprocess.Popen(command, env=env, start_new_session=True)


def _terminate_child(child, grace=3.0):
    if child.poll() is not None:
        return
    try:
        os.killpg(child.pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        with contextlib.suppress(OSError):
            child.terminate()
    try:
        child.wait(timeout=grace)
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        with contextlib.suppress(OSError):
            child.kill()
    with contextlib.suppress(subprocess.TimeoutExpired, OSError):
        child.wait(timeout=grace)


def _install_signal_handlers(received):
    previous = {}

    def handler(signum, _frame):
        received.append(signum)

    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        try:
            previous[signum] = signal.getsignal(signum)
            signal.signal(signum, handler)
        except (OSError, ValueError):
            pass
    return previous


def _restore_signal_handlers(previous):
    for signum, handler in previous.items():
        with contextlib.suppress(OSError, ValueError):
            signal.signal(signum, handler)


class _WindowsHostMonitor:
    """Single background poll of Windows host memory during WSL supervision."""

    def __init__(self):
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._error = None
        self._thread = None

    def start(self):
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._poll, name='windows-host-monitor', daemon=True)
        self._thread.start()

    def _poll(self):
        while not self._stop.wait(WINDOWS_HOST_POLL_INTERVAL_SEC):
            try:
                _check_wsl_windows_host()
            except ResourceLimit as error:
                self._record_error(str(error) or 'Windows host memory below limit')
                return
            except Exception as error:
                self._record_error(
                    f'Windows host memory check failed: {error or type(error).__name__}')
                return

    def _record_error(self, reason):
        with self._lock:
            if self._error is None:
                self._error = reason

    def error(self):
        with self._lock:
            return self._error

    def alive(self):
        return self._thread is not None and self._thread.is_alive()

    def close(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=WINDOWS_HOST_QUERY_TIMEOUT_SEC + 1.0)
            if self.alive():
                self._record_error('Windows host memory query did not stop')


def _supervise_child(child, slice_name, received, failure, exit_code):
    monitor = _WindowsHostMonitor() if _is_wsl() else None
    if monitor is not None:
        monitor.start()
    try:
        rc = None
        next_check = time.monotonic() + WATCHDOG_INTERVAL_SEC
        while True:
            rc = child.poll()
            if rc is not None:
                break
            if received:
                signum = received[0]
                failure = {'stage': 'signal',
                           'reason': f'interrupted by signal {signum}',
                           'slice': slice_name, 'signal': signum}
                exit_code = 128 + signum
                _terminate_child(child)
                break
            windows_error = monitor.error() if monitor is not None else None
            if windows_error is not None:
                failure = {'stage': 'watchdog', 'reason': windows_error,
                           'slice': slice_name}
                exit_code = 3
                _terminate_child(child)
                break
            now = time.monotonic()
            if now >= next_check:
                try:
                    check_host()
                except ResourceLimit as error:
                    failure = {'stage': 'watchdog', 'reason': str(error), 'slice': slice_name}
                    exit_code = 3
                    _terminate_child(child)
                    break
                next_check = time.monotonic() + WATCHDOG_INTERVAL_SEC
            interval = WATCHDOG_INTERVAL_SEC
            time.sleep(min(0.1, interval) if interval > 0 else 0.0)
    finally:
        if monitor is not None:
            monitor.close()
            # A poll may have completed while the child was exiting.
            if failure is None and monitor.error() is not None:
                failure = {'stage': 'watchdog', 'reason': monitor.error(), 'slice': slice_name}
                exit_code = 3
    if failure is None:
        if rc is not None and rc != 0:
            exit_code = rc if rc > 0 else 128 + (-rc)
            failure = {'stage': 'child', 'reason': f'harness exited with code {rc}',
                       'slice': slice_name, 'exit_code': rc}
        else:
            exit_code = 0
    return failure, exit_code


def _run_supervisor():
    out = _out_path_from_argv(sys.argv)
    started = time.monotonic()
    lock_fd = None
    slice_name = None
    child = None
    owned = False
    failure = None
    exit_code = 3
    received = []
    old_handlers = {}
    cleanup_errors = []
    try:
        try:
            lock_fd = _acquire_guard_lock()
        except ResourceLimit as error:
            failure = {'stage': 'lock', 'reason': str(error), 'slice': None}
            raise
        try:
            check_start_host()
        except ResourceLimit as error:
            failure = {'stage': 'host-start', 'reason': str(error), 'slice': None}
            raise
        old_handlers = _install_signal_handlers(received)
        slice_name = _new_parent_slice_name()
        try:
            _start_owned_slice(slice_name)
            owned = True
        except BaseException as error:
            failure = {'stage': 'slice-start', 'reason': str(error), 'slice': slice_name}
            raise
        if received:
            signum = received[0]
            failure = {'stage': 'signal', 'reason': f'interrupted by signal {signum}',
                       'slice': slice_name, 'signal': signum}
            exit_code = 128 + signum
        else:
            try:
                child = _launch_harness(slice_name, sys.argv)
            except BaseException as error:
                failure = {'stage': 'launch', 'reason': str(error), 'slice': slice_name}
                raise
            failure, exit_code = _supervise_child(child, slice_name, received, failure, exit_code)
    except ResourceLimit as error:
        if failure is None:
            failure = {'stage': 'preflight', 'reason': str(error), 'slice': slice_name}
        exit_code = 3
    except Exception as error:
        if failure is None:
            failure = {'stage': 'harness', 'reason': str(error), 'slice': slice_name}
        exit_code = 3
    finally:
        if child is not None and child.poll() is None:
            _terminate_child(child)
        if owned and slice_name:
            try:
                cleanup_errors.extend(_stop_owned_slice(slice_name))
            except BaseException as error:
                cleanup_errors.append(f'cleanup failed: {error}')
        _restore_signal_handlers(old_handlers)
        if lock_fd is not None:
            _release_guard_lock(lock_fd)
        if cleanup_errors and failure is None:
            failure = {'stage': 'cleanup', 'reason': '; '.join(cleanup_errors),
                       'slice': slice_name}
            exit_code = 3
        if failure is not None:
            record = {**failure,
                      'exit_code': exit_code,
                      'elapsed_s': round(time.monotonic() - started, 3),
                      'pid': os.getpid()}
            if cleanup_errors:
                record['cleanup_errors'] = '; '.join(cleanup_errors)[:MAX_REASON_CHARS]
            write_failure_record(out, record)
    raise SystemExit(exit_code)


def guard_harness():
    if not guarded():
        return None
    if os.environ.get(GUARD_CHILD_ENV) == '1':
        try:
            parent = shared_slice()
            if parent is None:
                raise ResourceLimit('guarded child is missing shared parent slice')
            group = _current_slice_group(parent)
            if group is None:
                raise ResourceLimit('guarded child is outside shared parent slice')
            verify_limits(group)
        except ResourceLimit as error:
            write_failure_record(_out_path_from_argv(sys.argv),
                                 {'stage': 'child-preflight', 'reason': str(error),
                                  'slice': shared_slice()})
            raise SystemExit(3) from error
        return None
    _run_supervisor()

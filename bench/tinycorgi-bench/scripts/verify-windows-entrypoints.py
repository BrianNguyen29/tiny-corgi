#!/usr/bin/env python3
"""Exercise Windows package entrypoints, nested pytest and per-job containment."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

TEST = '''
import ctypes
import os
from pathlib import Path


def test_nested_runner():
    assert os.environ['NODE_OPTIONS'] == '--no-warnings'
    assert os.environ['GOMAXPROCS'] == '2'
    assert os.environ['RAYON_NUM_THREADS'] == '3'
    assert os.environ['PYTEST_XDIST_WORKER_COUNT'] == '2'
    lease = os.environ.get('TINYCORGI_LEASE')
    if os.environ['G2_MANAGED'] == '1':
        from ctypes import wintypes
        assert lease and lease.startswith('tc_')
        kernel = ctypes.WinDLL('kernel32', use_last_error=True)
        kernel.OpenJobObjectW.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR)
        kernel.OpenJobObjectW.restype = wintypes.HANDLE
        kernel.GetCurrentProcess.restype = wintypes.HANDLE
        kernel.IsProcessInJob.argtypes = (wintypes.HANDLE, wintypes.HANDLE, ctypes.POINTER(wintypes.BOOL))
        kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
        handle = kernel.OpenJobObjectW(4, False, 'Local\\\\tinycorgi-' + lease)
        assert handle
        try:
            member = wintypes.BOOL()
            assert kernel.IsProcessInJob(kernel.GetCurrentProcess(), handle, ctypes.byref(member)) and member.value
        finally:
            kernel.CloseHandle(handle)
    else:
        assert lease is None
    Path(os.environ['G2_RESULT']).write_text(lease or 'direct', encoding='ascii')
'''

NODE = '''
const {spawnSync} = require('node:child_process');
const result = spawnSync('pytest.exe', process.argv.slice(2), {stdio: 'inherit'});
if (result.error) throw result.error;
process.exit(result.status ?? 1);
'''


def wait_for_pipe(daemon, endpoint):
    if sys.platform != 'win32':
        raise RuntimeError('named-pipe readiness requires Windows')
    import ctypes

    wait_pipe = ctypes.WinDLL('kernel32', use_last_error=True).WaitNamedPipeW
    wait_pipe.argtypes = (ctypes.c_wchar_p, ctypes.c_uint32)
    wait_pipe.restype = ctypes.c_int
    deadline = time.monotonic() + 20
    while not wait_pipe(endpoint, 50):
        if daemon.poll() is not None or time.monotonic() >= deadline:
            raise RuntimeError('fixture daemon never opened its named pipe')
        time.sleep(0.05)


def diagnoses(db):
    try:
        with closing(sqlite3.connect(f'{db.as_uri()}?mode=ro', uri=True)) as connection:
            return {key: json.loads(payload) for key, payload in connection.execute(
                'SELECT job_id, payload_json FROM job_diagnostics')}
    except (sqlite3.Error, ValueError) as error:
        raise RuntimeError(f'cannot read diagnoses from {db}') from error


def compare(runner, executable, work, argv, root, out, env, db, shims):
    label = 'work' if work else 'version'
    before = diagnoses(db)
    results = {}
    markers = {}
    for arm, binary in [('direct', executable), ('shim', shims / f'{runner}.exe')]:
        path = env['PATH'] if arm == 'direct' else f'{shims};{env["PATH"]}'
        marker = out / f'{runner}-{label}-{arm}.lease'
        result = subprocess.run([binary, *argv], cwd=root, env={**env, 'PATH': path,
                                'G2_RESULT': str(marker), 'G2_MANAGED': str(int(arm == 'shim'))},
                                capture_output=True, timeout=55, check=False)
        for stream in ('stdout', 'stderr'):
            (out / f'{runner}-{label}-{arm}.{stream}').write_bytes(getattr(result, stream))
        results[arm] = result
        markers[arm] = marker.read_text() if marker.exists() else None
    new = {key: value for key, value in diagnoses(db).items() if key not in before}
    a, b = results['direct'], results['shim']
    lease = markers['shim']
    if work and lease in new:
        (out / f'{runner}-diagnosis.json').write_text(json.dumps(new[lease], indent=2) + '\n')
    valid = (markers['direct'] == 'direct' and lease in new and len(new) == 1
             and new[lease]['classification'] == 'Passed') if work else (
                 not new and a.stdout == b.stdout and a.stderr == b.stderr)
    row = {
        'runner': runner, 'case': label, 'direct_exit': a.returncode, 'shim_exit': b.returncode,
        'stdout_match': a.stdout == b.stdout, 'stderr_match': a.stderr == b.stderr,
        'leases': len(new), 'marker_matches_lease': lease in new,
        'passed': bool(valid and not a.returncode and not b.returncode),
    }
    print(json.dumps(row), flush=True)
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cli', type=Path)
    parser.add_argument('out', type=Path)
    args = parser.parse_args()
    if os.name != 'nt':
        parser.error('run on native Windows')
    cli = args.cli.resolve(strict=True)
    out = args.out.resolve()
    out.mkdir(parents=True)
    shims = cli.parent / f'shims-{out.name}'
    executables = {name: shutil.which(name + extension) for name, extension in
                   [('npm', '.cmd'), ('pnpm', '.cmd'), ('yarn', '.cmd'), ('bun', '.exe'),
                    ('uv', '.exe'), ('make', '.exe')]}
    if not all(executables.values()) or not shutil.which('pytest.exe'):
        parser.error(f'six entrypoints and pytest.exe are required: {executables}')
    with TemporaryDirectory(prefix='win-g2-', dir=out) as scratch:
        root = Path(scratch)
        endpoint = rf'\\.\pipe\tinycorgi-g2-{os.getpid()}-{root.name}'
        config_dir = root / 'config' / 'tinycorgi'
        config_dir.mkdir(parents=True)
        config = config_dir / 'config.toml'
        config.write_text('[host]\nmemory_reserve_mb=128\nunknown_job_mb=256\ndefault_max_workers=4\n'
                          '[policy]\non_daemon_unavailable="fail"\nkill_grace_sec=1\n')
        env = {**os.environ, 'XDG_CONFIG_HOME': str(config_dir.parent), 'TINYCORGI_SOCKET': endpoint,
               'TINYCORGI_DISABLE_AUTOSTART': '1', 'UV_NO_SYNC': '1', 'CI': 'true',
               'NODE_OPTIONS': '--no-warnings', 'GOMAXPROCS': '2', 'RAYON_NUM_THREADS': '3', 'NO_COLOR': '1'}
        for key in ('TINYCORGI_LEASE', 'TINYCORGI_WORKERS', 'TINYCORGI_SHIM_DEPTH'):
            env.pop(key, None)
        py_args = ['-n', '2', '-q', '-p', 'no:cacheprovider', 'test_fixture.py']
        (root / 'probe.cjs').write_text(NODE)
        (root / 'test_fixture.py').write_text(TEST)
        (root / 'package.json').write_text(json.dumps({
            'name': 'g2-fixture', 'version': '1.0.0',
            'scripts': {'test': 'node probe.cjs ' + ' '.join(py_args)},
        }))
        (root / 'Makefile').write_text('test:\n\tpytest.exe ' + ' '.join(py_args) + '\n')
        (root / 'pyproject.toml').write_text('[project]\nname="g2-fixture"\nversion="1.0.0"\n')
        if 'VIRTUAL_ENV' not in env:
            raise RuntimeError('activate the fixture Python virtual environment first')
        db = root / 'history.db'
        subprocess.run([cli, 'shim', 'install', '--dir', shims], env=env, check=True)
        with (out / 'daemon.log').open('wb') as log:
            daemon = subprocess.Popen([cli, 'daemon', '--config', config, '--socket', endpoint, '--db', db],
                                      cwd=root, env=env, stdout=log, stderr=log)
            try:
                wait_for_pipe(daemon, endpoint)
                commands = {'npm': ['run', 'test'], 'pnpm': ['test'], 'yarn': ['test'], 'bun': ['run', 'test'],
                            'uv': ['run', 'pytest', *py_args], 'make': ['test']}
                rows = []
                for runner, argv in commands.items():
                    rows.append(compare(runner, executables[runner], False, ['--version'], root, out, env, db, shims))
                    rows.append(compare(runner, executables[runner], True, argv, root, out, env, db, shims))
            finally:
                daemon.terminate()
                daemon.wait(timeout=10)
    (out / 'results.json').write_text(json.dumps(rows, indent=2) + '\n')
    return int(not all(row['passed'] for row in rows))


if __name__ == '__main__':
    raise SystemExit(main())

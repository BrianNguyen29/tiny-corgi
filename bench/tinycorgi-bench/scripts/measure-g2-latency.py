#!/usr/bin/env python3
"""Measure the four preregistered G2 commands with a release binary."""

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cli', type=Path)
    parser.add_argument('out', type=Path)
    parser.add_argument('--source-ref', required=True)
    parser.add_argument('--windows-launcher', type=Path)
    args = parser.parse_args()
    cli = args.cli.resolve(strict=True)
    out = args.out.resolve()
    out.mkdir(parents=True)
    shims = cli.parent / f'shims-{out.name}'
    env = {**os.environ, 'XDG_CONFIG_HOME': str(out / 'config'), 'RUSTUP_TOOLCHAIN': '1.100.0'}
    commands = {'cargo': 'rust', 'npm': 'typescript', 'uv': 'python', 'make': 'make'}
    versions = {}
    cases = []
    for runner, ecosystem in commands.items():
        suffix = '.cmd' if runner == 'npm' else '.exe'
        exe = shutil.which(runner + suffix if os.name == 'nt' else runner)
        if not exe:
            parser.error(f'runner missing: {runner}')
        version = subprocess.check_output([exe, '--version'], env=env, text=True, timeout=30)
        versions[runner] = version.splitlines()[0]
        cases.append({
            'name': f'{runner} --version', 'runner': runner, 'ecosystem': ecosystem,
            'runner_path': exe, 'cwd': str(out), 'args': ['--version'], 'mode': 'passthrough',
            'pairs': 100, 'exit_code': 0,
        })
    with cli.open('rb') as binary:
        binary_sha256 = hashlib.file_digest(binary, 'sha256').hexdigest()
    provenance = {
        'source_ref': args.source_ref, 'os': platform.platform(), 'machine': platform.machine(),
        'tool_versions': versions, 'binary_sha256': binary_sha256,
    }
    if sys.platform == 'linux':
        provenance['wsl'] = 'microsoft' in platform.release().lower()
        for kind in ('cpu', 'io', 'memory'):
            path = Path('/proc/pressure') / kind
            if path.exists():
                provenance[f'psi_{kind}_before'] = path.read_text()
    (out / 'provenance.json').write_text(json.dumps(provenance, indent=2) + '\n', encoding='utf-8')
    manifest = out / 'manifest.json'
    manifest.write_text(json.dumps(cases, indent=2) + '\n', encoding='utf-8')
    subprocess.run([cli, 'shim', 'install', '--dir', shims], env=env, check=True)
    report = out / 'report.json'
    command = [sys.executable, Path(__file__).with_name('verify-shim-transparency.py'), manifest,
               '--shims', shims, '--missing-socket', out / 'unused.sock', '--out', report, '--timeout', '30']
    if args.windows_launcher:
        command.extend(['--windows-launcher', args.windows_launcher.resolve(strict=True)])
    measured = subprocess.run(command, env=env, check=False)
    try:
        rows = json.loads(report.read_text(encoding='utf-8'))['command_parity']
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f'cannot read latency report (harness exit {measured.returncode}): {error}\n')
    complete = len(rows) == 4 and all(row.get('pairs') == 100 for row in rows)
    below_limit = complete and all(row['status'] == 'PASS' for row in rows)
    print(json.dumps({'parity_and_samples_complete': complete, 'below_10ms': below_limit}))
    return int(not complete or (os.name != 'nt' and not below_limit))


if __name__ == '__main__':
    raise SystemExit(main())

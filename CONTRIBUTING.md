# Contributing to TinyCorgi

TinyCorgi is a Rust workspace with four members listed in [Cargo.toml](Cargo.toml). Keep changes focused, preserve existing behavior unless a change is intentional and tested, and retain the dual MIT OR Apache-2.0 license.

## Prerequisites

- Rust 1.95 or later (the workspace MSRV is declared in `Cargo.toml`).
- Python 3.12 for the documentation audit and benchmark script tests.
- `cargo-deny` for dependency and license checks.

## Local checks

Run commands from the repository root. The Makefile provides local entry points for the checks used in CI (`.github/workflows/ci.yml`).

```sh
make fmt
make check
make lint
make test
make proptest
make audit
make doc-audit
```

`make all` runs `fmt`, `check`, `lint`, `test`, `audit`, and `doc-audit`. `make fmt-fix` applies formatting in place. CI runs on Ubuntu, Windows, and macOS, checks the 1.95.0 MSRV, runs the Linux scheduler property suite with `PROPTEST_CASES=50000`, runs `python3 scripts/test_audit_docs.py` and `make doc-audit`, and runs the Python test suites under `bench/tinycorgi-bench/scripts/`.

## Packaging changes

Run the offline checks on Linux with Python 3.12.

```sh
python3 -B scripts/test_package_release.py
python3 -B scripts/test_native_check.py
```

For a native rehearsal, select **Release packaging rehearsal** in Actions, choose `main`, and enter its full commit SHA. Check all three platform jobs and compare the package metadata with the corresponding `tinycorgi-native-<target>` receipt. The workflow uses temporary state and a pinned 0.3.0-beta build.

## Documentation changes

- Keep Markdown links relative and valid. `make doc-audit` checks local links, heading anchors, and stale terms across Markdown files.
- Verify command names, options, and environment variables against the CLI definitions and source in the repository.
- Keep [English](README.md) and [Vietnamese](README.vi.md) instructions and measurements in sync. Record notable changes under `## [Unreleased]` in `CHANGELOG.md`.

## Before publishing

Start from the public `main` branch. Review the entire branch history and diff before pushing. GitHub exposes every branch in a public repository. Keep private work in a separate repository.

Use `tinycorgi top --demo` for screenshots and recordings. Check every frame for usernames, paths, prompts and credentials. Share aggregate benchmark results with the command, platform, sample size and revision. Keep raw traces, job logs, local configuration and session notes out of commits and issue attachments.

If a credential is exposed, revoke it immediately and follow the [security policy](SECURITY.md). Removing a branch cannot recall copies of the data.

## Code changes

- Add or update tests for behavior changes and bug fixes.
- Keep `crates/tinycorgi-protocol` free of I/O and OS-specific dependencies.
- Keep scheduler decisions pure and deterministic. Property tests live in `crates/tinycorgi-core/tests/proptest_scheduler.rs`.
- Do not commit build output, local runtime state, or credentials.

## Security

Report vulnerabilities through the private channel described in [SECURITY.md](SECURITY.md).

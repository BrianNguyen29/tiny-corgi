# Changelog

All notable changes to TinyCorgi are documented in this file.

## [Unreleased]

### Added

- Queue notices include the wait reason group and remaining time for bounded requests.
- Release checks bind staged soak results to the packaged Linux binary and native lifecycle receipts from all three platforms.

- Interactive `top` dashboard with session and job views, search, a demo mode and optional session-scoped cancellation.
- `agent` commands for launcher discovery, integration setup and removal, diagnostics and active session checks.
- Linux dashboard checks for 100 simulated jobs and paired latency measurements with an A/A control.

- README quickstart using a build-from-source install, a platform support table, and a release packaging rehearsal note.
- `CONTRIBUTING.md` with local check commands, CI expectations, and documentation guidance.
- Automated package checks on Linux x86_64, Windows x86_64, and macOS arm64 covering installation, lease cleanup, upgrade, rollback, and history recovery.
- `preset --json` includes `current_commands` for examples that fit available memory.
- Packaged native verification runs `doctor --smoke` and validates all five `preset` modes before a release receipt is accepted.

### Changed

- Release packaging rehearsal verifies `Cargo.lock` and license file checksums on every platform before packaging.
- `preset` shows commands sized for current headroom. `doctor --readiness` suggests how to inspect queues when memory is low, and `run --help` explains daemon outages and explicit worker flags.

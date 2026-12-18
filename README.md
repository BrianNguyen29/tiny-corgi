# TinyCorgi

TinyCorgi coordinates concurrent builds and tests on a single machine. When several terminals or coding agents compete for memory, a local daemon decides which commands can start and how many workers they can use. The CLI runs each command in your working directory and forwards its exit status.

## Quickstart

From the repository root, install TinyCorgi with Rust 1.95 or later. Run the last command in a Rust project with a test suite.

```sh
cargo install --path crates/tinycorgi --locked
tinycorgi doctor
tinycorgi preset
tinycorgi run -- cargo test -j 2
```

`doctor` reports host resources and available containment. `preset` suggests worker and command-slot limits for your runner or launcher. The `run` command requests a lease and keeps explicit runner worker flags. Run `tinycorgi --help` for available commands. Optional PATH shims can be installed with `tinycorgi shim install`. Add the reported directory to `PATH` to enable them.

### Working with limited memory

```sh
tinycorgi doctor --readiness
tinycorgi preset --mode safe
tinycorgi run --max-workers 1 -- cargo test
```

Check the test profile before running the last command. If even one worker exceeds available memory, wait for other jobs to finish. The safe preset estimates one worker and does not change host settings. With `preset --json`, `commands` uses the full budget and `current_commands` uses current headroom. An empty `current_commands` array means no example fits right now.

If a job waits, run `tinycorgi status --verbose` in another terminal to inspect the queue and locks. A first run may wait while TinyCorgi measures another unfamiliar job. By default, an unreachable daemon causes `run` to warn and execute unmanaged. To require a lease on daemon outage, set `on_daemon_unavailable = "fail"` in the `[policy]` section of your host configuration.

## Platform support

| Platform | Containment and cleanup | Notes |
| --- | --- | --- |
| Linux | Delegated `systemd --user` scope for cgroup v2 containment when available. POSIX process-group supervision otherwise | Run `tinycorgi doctor` to check cgroup delegation and kernel support. |
| WSL2 | Linux backend. Cgroup containment requires a systemd user manager and delegated controllers | WSL2 guests cannot place Windows processes in a Win32 Job Object. |
| Windows | Win32 Job Objects for process-tree cleanup | Job Object memory limits, when set, apply to committed memory. |
| macOS | QoS shaping with `taskpolicy` when available. Process-group cleanup for the workload and descendants still tracked | Use `tinycorgi doctor --json` to inspect the active capability level. |

On macOS, a descendant that changes groups and loses its parent before observation can escape cleanup. Restarting the daemon can also lose identities held only in memory.

## Inspect jobs and resource usage

Run `tinycorgi top --demo` to explore the dashboard with sample data. With the daemon running, use `tinycorgi top` for live sessions, jobs, queues and locks. Press `Tab` to switch views, `/` to search, `Enter` for details, `?` for help and `q` to quit. The default view is read-only. `tinycorgi top --control` enables confirmed cancellation for jobs owned by your session.

```sh
tinycorgi doctor --readiness
tinycorgi status --verbose
tinycorgi stats --since 24h --efficiency
tinycorgi stats --runner cargo --compare-workers
```

Use `status --verbose` to inspect pending reservations and cleanup retries. `stats` summarizes managed runs stored in local history. For a finished job, pass its lease ID to `tinycorgi explain JOB_ID` to read the recorded diagnosis. Add `--json` to these commands for machine-readable output.

## Agent integration

Use `tinycorgi agent list` to see integration methods and `tinycorgi agent detect --json` to find launchers on your PATH. Preview changes with `tinycorgi agent setup pi --dry-run`. Apply them with `tinycorgi agent setup pi` and undo them with `tinycorgi agent remove pi`. For VS Code, pass `--root <workspace>` to setup and remove.

Run `tinycorgi agent doctor pi` to inspect the launcher, shims and daemon. While a managed job is active, `tinycorgi agent verify pi` checks for a lease in the current session. Use a distinct `TINYCORGI_SESSION` per terminal and share it with that terminal's agent. The lease identifies the session, which can include commands launched from the shell.

Register `tinycorgi mcp` as a local stdio server in your agent. Use `tinycorgi_run` to submit a command and `tinycorgi_explain` to inspect the outcome. Run `tinycorgi hook --help` for opt-in integrations with Claude Code, Codex and Cursor.

For Grok Build on Linux or WSL2, use an isolated Grok profile and a writable registry inside the worktree. Open the terminal in that worktree before registering the server.

```sh
export GROK_HOME="$HOME/.grok-tinycorgi-example"
jobs_dir="$(pwd -P)/.tinycorgi/jobs"
install -d -m 700 "$GROK_HOME" "$jobs_dir"
grok mcp add --scope user tinycorgi -- /absolute/path/to/tinycorgi mcp --jobs-dir "$jobs_dir"
grok mcp doctor tinycorgi
grok --sandbox workspace
```

The MCP server must be able to reach the TinyCorgi daemon socket. To read a submitted job from a terminal, use the same registry with `tinycorgi wait --jobs-dir "$jobs_dir" JOB_ID` or `tinycorgi logs --jobs-dir "$jobs_dir" JOB_ID`.

## Release packaging

The [packaging workflow](.github/workflows/release.yml) builds test archives for Linux x86_64, Windows x86_64, and macOS arm64 after changes to the crates, workspace manifests, or packaging checks on `main`. You can also run it manually with the full current `main` commit SHA.

Each runner verifies the archive and temporary installation, exercises all five preset modes, runs `doctor --smoke`, checks lease cleanup, and checks upgrades and rollback against 0.3.0-beta using isolated history. GitHub Actions retains the packages and separate verification receipts for seven days. See the [changelog](CHANGELOG.md) for unreleased changes.

To check a package locally, use the source checkout for the same commit. Download the `tinycorgi-package-<target>` artifact for your host and unpack the outer GitHub artifact into `dist/`. Leave the inner archive and its `.sha256` file together. From the repository root, run the following with Python 3.12.

```sh
python3 -B scripts/package_release.py verify --output-dir dist
```

On Windows, use `python` and a checkout with the original line endings. The verifier checks the checksum, metadata, lockfile and licenses, runs `--version` in a temporary installation, and removes it. Release verification also runs `doctor --smoke` on the installed binary.

## Contributing

Contribution guidelines and local check commands are in [CONTRIBUTING.md](CONTRIBUTING.md).

For vulnerability reporting, see the [security policy](SECURITY.md).

## License

Available under either the [MIT license](LICENSE-MIT) or the [Apache License 2.0](LICENSE-APACHE).

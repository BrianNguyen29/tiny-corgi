<p align="center"><img src="assets/corgi.svg" width="108" alt="TinyCorgi"></p>
<h1 align="center">TinyCorgi</h1>
<p align="center"><strong>Schedule builds and tests across terminals and coding agents on one machine.</strong></p>
<p align="center"><b>English</b> · <a href="README.vi.md">Tiếng Việt</a> &nbsp; · &nbsp; <a href="#benchmark">Benchmark</a> &nbsp; · &nbsp; <a href="CHANGELOG.md">Changelog</a> &nbsp; · &nbsp; <a href="SECURITY.md">Security</a></p>

Two agents start a build and a test suite while you run a quick check. Each command can fit in memory on its own. Together, they can push the machine into swap. TinyCorgi checks available memory and reservations across managed commands before starting another job. You can see what is waiting and why.

![TinyCorgi terminal dashboard with simulated sessions and jobs](assets/tinycorgi-top.gif)

Four jobs are running. A fifth, `opencode/ui`, is waiting for the `cargo:ui` lock even though memory is available. [View the still image](assets/tinycorgi-top.png) or explore the sample data with `tinycorgi top --demo` without starting a daemon.

## First run

Install from source with Rust 1.95 or newer. Make sure Cargo’s binary directory is on your `PATH`.

```sh
git clone https://github.com/BrianNguyen29/tiny-corgi.git
cd tiny-corgi
cargo install --path crates/tinycorgi --locked
tinycorgi top --demo
```

Press `q` to exit. In a Rust project, check the host and run your tests.

```sh
tinycorgi doctor --readiness
tinycorgi preset --mode safe
tinycorgi run -- cargo test -j 2
```

`preset` prints suggestions without changing your settings. Open `tinycorgi top` in a second terminal while the tests run. Use `Tab` to switch views, `/` to search, `Enter` for details and `?` for help. The dashboard is read-only by default. `top --control` lets you confirm cancellation of jobs in your session.

## What changes when several commands run together?

| Situation | What TinyCorgi does |
| --- | --- |
| Three terminals each request `-j 2` | Keeps the explicit worker count on each command and checks the shared memory budget before granting a start. |
| A test and a build both need an exclusive resource | Give both commands the same `--lock repo:fixtures` key. One waits until the other releases it. |
| An agent launches a second tool through a shim | A valid inherited lease lets the nested command run without queuing twice. |
| You need to stop a foreground job | The CLI launches it locally, preserving the working directory, terminal, signals and exit status. The daemon makes scheduling decisions. |

For a quick test while a longer build is waiting, set a priority on each command in separate terminals.

```sh
tinycorgi run --priority background -- cargo build --release
tinycorgi run --priority interactive -- cargo test --lib
```

Priority affects queued work. It does not interrupt a running build. With limited memory, try `tinycorgi run --max-workers 1 -- cargo test`. An explicit runner flag takes precedence. If the daemon remains unreachable, the CLI warns and runs unmanaged by default. To require a lease, set `on_daemon_unavailable = "fail"` in the host configuration’s `[policy]` section.

## Benchmark

**How much latency does the live dashboard add?** In a [Linux x86-64 release run at `418ea8c`](https://github.com/BrianNguyen29/tiny-corgi/actions/runs/51522932323), the job p95 with `top` open was 1 ms lower in one order and 3 ms higher in the reverse order. The control kept the dashboard closed twice.

| Dashboard order | Job p95, first block | Job p95, second block | Admission p95, first → second |
| --- | ---: | ---: | ---: |
| Off → Off | 94 ms | 94 ms | 184 → 188 µs |
| Off → On | 92 ms | 91 ms | 186 → 190 µs |
| On → Off | 95 ms | 92 ms | 188 → 184 µs |

Each row covers two blocks of 30 managed Python commands, each sleeping for 50 ms. Admission measures the scheduling decision separately from job latency. These short jobs measure dashboard overhead. They cannot predict build speedups or memory savings for your project.

A separate [PTY test](scripts/test_top_pty.py) showed the first job marker after **3.6 ms** in one simulated snapshot of 100 running jobs. To repeat the checks, see the [measurement script](bench/tinycorgi-bench/scripts/top-overhead.py) and [Linux workflow](.github/workflows/release.yml).

## Investigate a slow or failed job

```sh
tinycorgi status --verbose
tinycorgi stats --since 24h --efficiency
tinycorgi stats --runner cargo --compare-workers
tinycorgi explain JOB_ID
```

Check `status` for queue reasons, locks and reservations. `stats` reads local history. Replace `JOB_ID` with the completed job’s lease ID for a diagnosis. Add `--json` for scripts.

## Platform support

| Platform | Containment and cleanup | Notes |
| --- | --- | --- |
| Linux | Delegated `systemd --user` scope for cgroup v2 containment when available. POSIX process-group supervision otherwise | Run `tinycorgi doctor` to check cgroup delegation and kernel support. |
| WSL2 | Linux backend. Cgroup containment requires a systemd user manager and delegated controllers | WSL2 guests cannot place Windows processes in a Win32 Job Object. |
| Windows | Win32 Job Objects for process-tree cleanup | Job Object memory limits, when set, apply to committed memory. |
| macOS | QoS shaping with `taskpolicy` when available. Process-group cleanup for the workload and descendants still tracked | Use `tinycorgi doctor --json` to inspect the active capability level. |

On macOS, a descendant that changes groups and loses its parent before observation can escape cleanup. Restarting the daemon can also lose identities held only in memory.

## Connect a coding agent

To wrap tools found on `PATH`, run `tinycorgi shim install` and add the printed directory to `PATH`. For a specific launcher, start with `tinycorgi agent list` and `tinycorgi agent detect --json`.

Preview changes with `tinycorgi agent setup pi --dry-run`. Apply them with `tinycorgi agent setup pi` and undo them with `tinycorgi agent remove pi`. For VS Code, pass `--root <workspace>` to setup and remove.

Run `tinycorgi agent doctor pi` to inspect the launcher, shims and daemon. While a managed job is active, `tinycorgi agent verify pi` checks for a lease in the current session. Use a distinct `TINYCORGI_SESSION` per terminal and share it with that terminal's agent. The lease identifies the session, which can include commands launched from the shell.

Register `tinycorgi mcp` as a local stdio server in your agent. Use `tinycorgi_run` to submit a command and `tinycorgi_explain` to inspect the outcome. Run `tinycorgi hook --help` for opt-in integrations with Claude Code, Codex and Cursor.

<details>
<summary>Grok Build on Linux or WSL2</summary>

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

</details>

<details>
<summary>Verify a release package</summary>

The [packaging workflow](.github/workflows/release.yml) builds test archives for Linux x86_64, Windows x86_64, and macOS arm64 after changes to the crates, workspace manifests, or packaging checks on `main`. You can also run it manually with the full current `main` commit SHA.

Each runner verifies the archive and temporary installation, exercises all five preset modes, runs `doctor --smoke`, checks lease cleanup, and checks upgrades and rollback against 0.3.0-beta using isolated history. GitHub Actions retains the packages and separate verification receipts for seven days. See the [changelog](CHANGELOG.md) for unreleased changes.

To check a package locally, use the source checkout for the same commit. Download the `tinycorgi-package-<target>` artifact for your host and unpack the outer GitHub artifact into `dist/`. Leave the inner archive and its `.sha256` file together. From the repository root, run the following with Python 3.12.

```sh
python3 -B scripts/package_release.py verify --output-dir dist
```

On Windows, use `python` and a checkout with the original line endings. The verifier checks the checksum, metadata, lockfile and licenses, runs `--version` in a temporary installation, and removes it. Release verification also runs `doctor --smoke` on the installed binary.

</details>

## Contributing and license

See [Contributing](CONTRIBUTING.md) for local checks and the [security policy](SECURITY.md) for private reports. Choose either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE).

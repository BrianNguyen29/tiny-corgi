<p align="center"><img src="assets/corgi.svg" width="108" alt="TinyCorgi"></p>
<h1 align="center">TinyCorgi</h1>
<p align="center"><strong>Run multiple coding agents without babysitting their builds.</strong></p>
<p align="center"><b>English</b> · <a href="README.vi.md">Tiếng Việt</a> &nbsp; · &nbsp; <a href="#quickstart">Quickstart</a> &nbsp; · &nbsp; <a href="#benchmark">Benchmark</a> &nbsp; · &nbsp; <a href="#connect-a-coding-agent">Agent setup</a></p>

You set `-j 2` to keep a build from taking over your laptop. Then three agents each start a build in a separate worktree. **That two-worker limit just became six potential build workers.** When memory runs low, even your editor can slow to a crawl.

**TinyCorgi is a local scheduler for builds and tests.** It gives commands from different terminals and agents a shared memory budget. Jobs can run side by side when they fit. When they don’t, TinyCorgi queues work and shows you what needs to change before it can start.

![TinyCorgi showing four running jobs and a fifth waiting for a lock](assets/tinycorgi-top.gif)

*Why is `opencode/ui` waiting with RAM to spare?* Open **Locks** and you’ll see `codex/ui` holds `cargo:ui`. The other jobs keep running. [View the screenshot](assets/tinycorgi-top.png) or try `tinycorgi top --demo`.

## When to use TinyCorgi

| What gets in your way | How TinyCorgi helps |
| --- | --- |
| Your machine starts swapping when builds overlap. | The scheduler checks available RAM and accounts for memory that running jobs have reserved but haven’t used yet. This leaves room for late peaks such as linking. |
| A quick test competes with a full release build. | Mark the test `interactive` and the build `background` to favor the test when both are queued. Running builds keep their place. |
| Two test suites overwrite the same fixtures. | Give both commands `--lock repo:fixtures` in the same repository. They take turns while unrelated work can continue. |
| An agent says a command failed, but you can’t tell whether it ran out of memory. | `tinycorgi explain JOB_ID` shows recorded evidence from the run. For suspected memory failures, compare peak usage with previous runs and host pressure before changing code. |

### Why a shared scheduler?

A flag like `-j 2` limits one command. Running everything one at a time makes even small jobs wait for one another. TinyCorgi can start several jobs at once and suggest worker counts for supported tools. It respects explicit flags and lets nested tools reuse a valid lease from their parent.

The daemon decides **when** work can start. The CLI starts it in your working directory, so the terminal, Ctrl+C and exit status stay with your shell. Only commands routed through TinyCorgi participate in scheduling.

## Quickstart

Install from source with Rust 1.95 or newer. Make sure Cargo’s binary directory is on `PATH`.

```sh
git clone https://github.com/BrianNguyen29/tiny-corgi.git
cd tiny-corgi
cargo install --path crates/tinycorgi --locked
tinycorgi top --demo
```

The demo uses sample data and runs without a daemon. Press `q` to exit.

**Try it on your own project.** In a Rust workspace, prefix a command you already use with `tinycorgi run --`.

```sh
tinycorgi run -- cargo test -j 2
```

Open `tinycorgi top` in a second terminal. Press `Tab` to switch views, `/` to search, `Enter` for details and `?` for help. The dashboard is read-only by default. `tinycorgi top --control` lets you confirm cancellation of jobs in your session.

<details>
<summary>Give your own tests priority over background builds</summary>

Run these in separate terminals. Priority affects queued work and does not interrupt a running build.

```sh
tinycorgi run --priority background -- cargo build --release
tinycorgi run --priority interactive -- cargo test --lib
```

</details>

<details>
<summary>Work on a low-memory machine or require a lease</summary>

```sh
tinycorgi doctor --readiness
tinycorgi preset --mode safe
tinycorgi run --max-workers 1 -- cargo test
```

`preset` prints suggestions without changing your settings. An explicit runner flag takes precedence over `--max-workers`.

If the daemon remains unreachable, the CLI warns and runs unmanaged by default. To require a lease, set `on_daemon_unavailable = "fail"` in the host configuration’s `[policy]` section.

</details>

## Benchmark

**How much time does scheduling take?** Across six blocks of short jobs, the scheduler’s p95 decision time ranged from **184 to 190 µs**. The [Linux x86-64 release run at `418ea8c`](https://github.com/BrianNguyen29/tiny-corgi/actions/runs/51522932323) also measured job latency with the dashboard open and closed, reversing the order and including a control run.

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

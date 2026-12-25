<p align="center"><img src="assets/tinycorgi-banner.svg" width="100%" alt="TinyCorgi"></p>
<h1 align="center">TinyCorgi</h1>
<p align="center"><strong>One memory budget for every build and test your agents run through TinyCorgi.</strong></p>
<p align="center"><b>English</b> · <a href="README.vi.md">Tiếng Việt</a> &nbsp; · &nbsp; <a href="#choosing-a-tool">Compare tools</a> &nbsp; · &nbsp; <a href="#quickstart">Quickstart</a> &nbsp; · &nbsp; <a href="#benchmark">Benchmark</a> &nbsp; · &nbsp; <a href="#connect-a-coding-agent">Agent setup</a></p>
<p align="center"><strong>Experimental beta · source install available · binary releases are not published yet</strong></p>

`cargo build -j 4` limits one build. Run it in three worktrees and you can have twelve build workers competing for the same RAM.

**TinyCorgi coordinates independent commands across terminals and coding agents on one machine.** It decides when a job can start and how many workers a supported tool can use. That gives a small test a chance to run alongside a large build without making you tune every terminal by hand.

![TinyCorgi showing four running jobs and a fifth waiting for a lock](assets/tinycorgi-top.gif)

### 41-second product story

<video controls muted playsinline width="100%" poster="assets/tinycorgi-top.png">
  <source src="assets/tinycorgi-marketing.mp4" type="video/mp4">
</video>

[Download the marketing video](assets/tinycorgi-marketing.mp4) · [Video source](scripts/create_marketing_video.py)

*RAM is available. Why is `opencode/ui` waiting?* The **Locks** view shows `codex/ui` holding `cargo:ui`. Four other jobs keep running. [Static screenshot](assets/tinycorgi-top.png) · `tinycorgi top --demo`

## What happens when the machine fills up?

- **Leave the worker count open.** For `tinycorgi run -- cargo build`, the [scheduler](crates/tinycorgi-core/src/scheduler.rs) considers smaller worker counts if the preferred one won’t fit. Its [memory estimates](crates/tinycorgi-core/src/estimator.rs) use past peaks and worker counts when available.
- **Pin the worker count.** With `tinycorgi run -- cargo build -j 4`, the scheduler budgets for four workers. If there isn’t room, the command waits with `-j 4` intact.
- **Keep room for a late peak.** A quiet compile phase doesn’t release a build’s reservation. If usage exceeds the estimate, TinyCorgi raises the reservation to 110% of observed usage. It charges only the unused portion against available RAM.

In a [simulated build](crates/tinycorgi-core/tests/fixtures/late_peak_reservation_trace.jsonl), memory use climbs from 900 to 2,600 MB. The reservation rises from 1,725 to 2,860 MB and the next build waits. The [replay test](crates/tinycorgi-core/tests/trace_replay.rs) checks that decision. A reservation guides scheduling and does not guarantee a hard memory limit.

## Choosing a tool

| If your main goal is to… | Start with | Why |
| --- | --- | --- |
| Limit parallel work within a Cargo build | [Cargo `build.jobs`](https://doc.rust-lang.org/cargo/reference/config.html#buildjobs) | Set the build’s parallelism directly. |
| Queue heavy commands on Linux or WSL2 without a daemon | [buildlock](https://github.com/Ice-Hazymoon/buildlock) | A Bash script checks system pressure and learns command peaks. |
| Queue by past memory use and restart eligible jobs under severe pressure | [Robosled](https://robosled.dev/) | Its recovery policy can stop and retry a restartable command. |
| Find the agent behind a busy process tree | [Throt](https://github.com/cfcromn/Throt) | It attributes running processes to agents and offers optional scheduling. |
| Coordinate independent builds, worker counts and access to shared resources | **TinyCorgi** | Combine memory estimates with explicit worker flags, priority and named locks on Linux, WSL2, macOS or native Windows. |

The comparison describes documented workflows. The [benchmark](#benchmark) measures TinyCorgi alone.

## Quickstart

> **Experimental beta**. The supported public path today is installing from source and trying the demo or a small real workload. Binary releases will be published only after the CI, provenance and packaging gates pass.

<details>
<summary>Install a verified binary when a release is available</summary>

On [Releases](https://github.com/BrianNguyen29/tiny-corgi/releases), download the archive and its matching `.sha256` file for Linux x86-64, Windows x86-64 or macOS arm64. If the release has no binaries for your platform, use the source build below.

1. In the download directory, run `sha256sum -c ARCHIVE.sha256` on Linux or `shasum -a 256 -c ARCHIVE.sha256` on macOS. On Windows, compare `(Get-FileHash ARCHIVE -Algorithm SHA256).Hash` with the first field in `ARCHIVE.sha256`. Replace `ARCHIVE` with the full filename, including the extension. Stop on mismatch.
2. Extract into a new directory. Check the commit in `release-metadata.json` against the release tag. Put the directory containing `tinycorgi` or `tinycorgi.exe` on `PATH`. Run `tinycorgi --version` and `tinycorgi doctor`.
3. Before switching versions, let managed jobs finish, stop the old daemon and keep the previous directory. Reinstall any shims from the new version. To roll back, repeat the switch using the previous directory.

</details>

Install from source with Rust 1.95 or newer. Make sure Cargo’s binary directory is on `PATH`. This is the recommended path while the project is in beta.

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

**How long does it take to get a lease?** Across six blocks of short jobs, p95 latency from request to grant ranged from **184 to 190 µs**. [Linux x86-64 release run at `418ea8c`](https://github.com/BrianNguyen29/tiny-corgi/actions/runs/51522932323) also measured job latency with the dashboard open and closed, reversing the order and including a control run.

| Dashboard order | Job p95, first block | Job p95, second block | Admission p95, first → second |
| --- | ---: | ---: | ---: |
| Off → Off | 94 ms | 94 ms | 184 → 188 µs |
| Off → On | 92 ms | 91 ms | 186 → 190 µs |
| On → Off | 95 ms | 92 ms | 188 → 184 µs |

Each row covers two blocks of 30 managed Python commands, each sleeping for 50 ms. The client measures admission from request to grant, including communication with the daemon. These dashboard measurements cannot establish build speedups, memory savings or a reduction in OOM failures.

A separate [PTY test](scripts/test_top_pty.py) showed the first job marker after **3.6 ms** in one simulated snapshot of 100 running jobs. To repeat the checks, see the [measurement script](bench/tinycorgi-bench/scripts/top-overhead.py) and [Linux workflow](.github/workflows/release.yml).

## Investigate a slow or failed job

```sh
tinycorgi status --verbose
tinycorgi stats --since 24h --efficiency
tinycorgi stats --runner cargo --compare-workers --efficiency
tinycorgi explain JOB_ID
```

Check `status` for queue reasons, locks and reservations. `stats` reads local history. Replace `JOB_ID` with the completed job’s lease ID for a diagnosis. Add `--json` for scripts.

`stats` compares peak memory against the initial grant by worker count. It skips incomplete pairs. If a request cannot fit even on an idle host, `run` exits with 78. Use `explain` to see the budget and any suggested worker count. A temporary queue timeout returns 75.

## Platform support

| Platform | Containment and cleanup | Notes |
| --- | --- | --- |
| Linux | Delegated `systemd --user` scope for cgroup v2 containment when available. POSIX process-group supervision otherwise | Run `tinycorgi doctor` to check cgroup delegation and kernel support. |
| WSL2 | Linux backend. Cgroup containment requires a systemd user manager and delegated controllers | WSL2 guests cannot place Windows processes in a Win32 Job Object. |
| Windows | Win32 Job Objects for process-tree cleanup | Job Object memory limits, when set, apply to committed memory. |
| macOS | QoS shaping with `taskpolicy` when available. Process-group cleanup for the workload and descendants still tracked | Use `tinycorgi doctor --json` to inspect the active capability level. |

On macOS, a descendant that changes groups and loses its parent before observation can escape cleanup. Restarting the daemon can also lose identities held only in memory.

## Connect a coding agent

The daemon grants permission to start (a lease). The CLI launches the command in your working directory, preserving the terminal, Ctrl+C and exit status. A nested shim reuses a valid inherited lease, so the same job doesn’t queue twice.

| Integration | First step |
| --- | --- |
| Existing shell commands | Run `tinycorgi shim install` and add the printed directory to `PATH`. |
| Supported launchers | Run `tinycorgi agent list`, then preview a setup with `tinycorgi agent setup pi --dry-run`. |
| MCP | Register `tinycorgi mcp` over stdio. Use `tinycorgi_run` and `tinycorgi_explain`. |
| Claude Code, Codex or Cursor hooks | Run `tinycorgi hook --help` to see opt-in integrations. |

Give each terminal a distinct `TINYCORGI_SESSION` and share it with its agent. Use `--lock repo:fixtures` on commands that must take turns updating the same test data in a repository.

## Contributing and license

See [Contributing](CONTRIBUTING.md) for local checks and the [security policy](SECURITY.md) for private reports. Choose either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE).

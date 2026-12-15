# TinyCorgi

TinyCorgi coordinates concurrent builds and tests on a single machine. When several terminals or coding agents compete for memory, a local daemon decides which commands can start and how many workers they can use. The CLI runs each command in your working directory and forwards its exit status.

## Build and run

Build from source with Rust 1.95 or later.

```sh
cargo install --path crates/tinycorgi --locked
tinycorgi doctor
tinycorgi preset
tinycorgi run -- cargo test -j 2
```

`doctor` reports host resources and available containment. `preset` suggests worker and command-slot limits for your runner or launcher. The `run` command requests a lease and keeps explicit runner worker flags. Run `tinycorgi --help` for available commands.

Kernel containment depends on the host. Linux uses a delegated systemd user scope when available. Windows uses Job Objects. On macOS, TinyCorgi uses QoS shaping and cleans up the workload process group and descendants it can still identify. A descendant that changes groups and loses its parent before observation can escape that cleanup. Restarting the daemon can also lose identities held only in its memory. Use `tinycorgi doctor --json` to inspect capabilities on your machine.

## Inspect jobs and resource usage

```sh
tinycorgi doctor --readiness
tinycorgi status --verbose
tinycorgi stats --since 24h --efficiency
tinycorgi stats --runner cargo --compare-workers
```

Use `status --verbose` to inspect pending reservations and cleanup retries. `stats` summarizes managed runs stored in local history. For a finished job, pass its lease ID to `tinycorgi explain JOB_ID` to read the recorded diagnosis. Add `--json` to these commands for machine-readable output.

## Agent integration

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

For vulnerability reporting, see the [security policy](SECURITY.md).

## License

Available under either the [MIT license](LICENSE-MIT) or the [Apache License 2.0](LICENSE-APACHE).

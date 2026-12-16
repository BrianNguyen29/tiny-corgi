//! `tinycorgi run -- <cmd>` — CLI wrapper delegating to [`crate::executor`].

use std::path::PathBuf;

use clap::{Args, ValueEnum};
use tinycorgi_protocol::{IngressOrigin, Priority};

use crate::executor::{ExecutionRequest, LaunchMode, execute_managed_command};

/// CLI priority selector mapped to [`tinycorgi_protocol::Priority`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum PriorityArg {
    /// Interactive / fast developer test priority (`CPUWeight=100`).
    Interactive,
    /// Standard workload priority (`CPUWeight=50`).
    #[default]
    Normal,
    /// Low-urgency background workload (`CPUWeight=20`).
    Background,
}

impl From<PriorityArg> for Priority {
    fn from(value: PriorityArg) -> Self {
        match value {
            PriorityArg::Interactive => Self::Interactive,
            PriorityArg::Normal => Self::Normal,
            PriorityArg::Background => Self::Background,
        }
    }
}

/// CLI flags for `tinycorgi run -- <command> [args...]`.
#[derive(Debug, Args)]
pub struct RunArgs {
    /// Scheduling priority class; omit to accept a host-clamped repo hint or `normal` default.
    #[arg(long, value_enum)]
    pub priority: Option<PriorityArg>,
    /// Exclusive lock key(s) required while executing (`host:...`, `repo:...`, `worktree:...`).
    #[arg(long = "lock")]
    pub locks: Vec<String>,
    /// Skip daemon startup. If unreachable, the default policy runs the command unmanaged.
    /// Set `on_daemon_unavailable = "fail"` in `[policy]` to require a lease on outage.
    #[arg(long)]
    pub no_autostart: bool,
    /// Override daemon IPC socket path.
    #[arg(long)]
    pub socket: Option<PathBuf>,
    /// Override host policy config path.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Limit suggested workers for this command, e.g. `tinycorgi run --max-workers 1 -- cargo test`.
    /// Explicit runner flags such as `-j 4` take precedence.
    #[arg(long)]
    pub max_workers: Option<u32>,
    /// Target command and arguments (e.g. `tinycorgi run -- cargo test --workspace`).
    #[arg(trailing_var_arg = true, required = true, allow_hyphen_values = true)]
    pub command: Vec<String>,
}

/// Executes `args.command` under a daemon lease and OS containment, failing open on daemon outage.
pub async fn execute(args: RunArgs) -> anyhow::Result<i32> {
    let cwd = std::env::current_dir()?;
    let req = ExecutionRequest {
        program: PathBuf::from(&args.command[0]),
        raw_args: args.command[1..].to_vec(),
        cwd,
        priority: args.priority.map(Priority::from),
        locks: args.locks,
        no_autostart: args.no_autostart,
        socket: args.socket,
        config: args.config,
        max_workers: args.max_workers,
        origin: IngressOrigin::CliRun,
        launch: LaunchMode::Direct,
        #[cfg(any(unix, windows))]
        shim_depth: None,
        job_dir: None,
    };
    execute_managed_command(req).await
}

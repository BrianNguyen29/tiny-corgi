//! Single-binary entrypoint for `tinycorgi` CLI, daemon, shims, and MCP server.

mod cmd;
mod config;
mod executor;
mod jobs;

use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(
    name = "tinycorgi",
    version,
    about = "Local-first resource-aware execution control plane"
)]
struct Cli {
    /// Prints basic version and core linkage status.
    #[arg(long)]
    check: bool,
    /// Subcommand to execute.
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Discover, configure and check local coding agent integrations.
    Agent(cmd::agent::AgentArgs),
    /// Starts the local control plane daemon (`INV-01`: schedules leases, never spawns workloads).
    Daemon(cmd::daemon::DaemonArgs),
    /// Executes a command under resource-aware scheduling and OS containment.
    Run(cmd::run::RunArgs),
    /// Executes a command, optionally detached.
    #[cfg(any(unix, windows))]
    Exec(cmd::exec_detached::ExecArgs),
    /// Submits a detached job and prints its identifier.
    #[cfg(any(unix, windows))]
    Submit(cmd::submit::SubmitArgs),
    /// Waits a bounded time for a detached job.
    #[cfg(any(unix, windows))]
    Wait(cmd::wait::WaitArgs),
    /// Reads the log of a detached job.
    Logs(cmd::logs::LogsArgs),
    /// Serves MCP over stdio.
    #[cfg(any(unix, windows))]
    Mcp(cmd::mcp::McpArgs),
    /// Shows host headroom and scheduled jobs.
    Status(cmd::status::StatusArgs),
    /// Summarize retained managed runs from local history.
    Stats(cmd::stats::StatsArgs),
    /// Shows live scheduler status.
    Top(cmd::top::TopArgs),
    /// Cancels an active lease owned by the current session.
    Cancel(cmd::cancel::CancelArgs),
    /// Reports local platform capabilities, resources, and daemon status.
    Doctor(cmd::doctor::DoctorArgs),
    /// Prints recommended runner settings and host-wide command slots.
    Preset(cmd::preset::PresetArgs),
    /// Prints the stored diagnosis for a finished job.
    Explain(cmd::explain::ExplainArgs),
    /// Installs or removes opt-in lifecycle hooks for coding agents.
    Hook(cmd::hook::HookArgs),
    /// Generates workspace integration files such as VS Code tasks.
    Init(cmd::init::InitArgs),
    /// Manages opt-in PATH links for supported runners and entrypoints.
    #[cfg(any(unix, windows))]
    Shim(cmd::shim::ShimArgs),
}

fn main() {
    #[cfg(any(unix, windows))]
    if let Some((runner, args)) = cmd::shim::invocation() {
        let code = cmd::shim::dispatch(&runner, &args).unwrap_or_else(|error| {
            eprintln!("[tinycorgi] shim {runner}: {error:#}");
            1
        });
        std::process::exit(code);
    }
    init_tracing();
    std::process::exit(run_cli());
}

fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();
}

#[tokio::main]
async fn run_cli() -> i32 {
    let cli = Cli::parse();
    if cli.check {
        println!(
            "tinycorgi {} (protocol v{})",
            tinycorgi_core::core_version(),
            tinycorgi_protocol::protocol_version()
        );
        return 0;
    }

    let (command, result) = match cli.command {
        Some(Commands::Agent(args)) => ("agent", cmd::agent::execute(args).await),
        Some(Commands::Daemon(args)) => ("daemon", cmd::daemon::execute(args).await.map(|()| 0)),
        Some(Commands::Run(args)) => ("run", cmd::run::execute(args).await),
        #[cfg(any(unix, windows))]
        Some(Commands::Exec(args)) => ("exec", cmd::exec_detached::execute(args).await),
        #[cfg(any(unix, windows))]
        Some(Commands::Submit(args)) => ("submit", cmd::submit::execute(args)),
        #[cfg(any(unix, windows))]
        Some(Commands::Wait(args)) => ("wait", cmd::wait::execute(args).await),
        Some(Commands::Logs(args)) => ("logs", cmd::logs::execute(args).await),
        #[cfg(any(unix, windows))]
        Some(Commands::Mcp(args)) => ("mcp", cmd::mcp::execute(args).await),
        Some(Commands::Stats(args)) => ("stats", cmd::stats::execute(args)),
        Some(Commands::Status(args)) => ("status", cmd::status::execute(args).await),
        Some(Commands::Top(args)) => ("top", cmd::top::execute(args).await),
        Some(Commands::Cancel(args)) => ("cancel", cmd::cancel::execute(args).await),
        Some(Commands::Doctor(args)) => ("doctor", cmd::doctor::execute(args).await),
        Some(Commands::Preset(args)) => ("preset", cmd::preset::execute(args).await.map(|()| 0)),
        Some(Commands::Explain(args)) => ("explain", cmd::explain::execute(args)),
        Some(Commands::Hook(args)) => ("hook", cmd::hook::execute(&args).await),
        Some(Commands::Init(args)) => ("init", cmd::init::execute(&args)),
        #[cfg(any(unix, windows))]
        Some(Commands::Shim(args)) => ("shim", cmd::shim::execute(&args)),
        None => {
            println!(
                "tinycorgi {} (protocol v{}); run `tinycorgi --help` for usage",
                tinycorgi_core::core_version(),
                tinycorgi_protocol::protocol_version()
            );
            return 0;
        }
    };
    result.unwrap_or_else(|error| {
        eprintln!("[tinycorgi] {command} error: {error:#}");
        1
    })
}

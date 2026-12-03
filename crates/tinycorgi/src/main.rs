//! Single-binary entrypoint for `tinycorgi` CLI, daemon, shims, and MCP server.

mod cmd;
mod config;
mod executor;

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
    /// Starts the local control plane daemon (`INV-01`: schedules leases, never spawns workloads).
    Daemon(cmd::daemon::DaemonArgs),
    /// Executes a command under resource-aware scheduling and OS containment.
    Run(cmd::run::RunArgs),
    /// Cancels an active lease owned by the current session.
    Cancel(cmd::cancel::CancelArgs),
    /// Reports local platform capabilities, resources, and daemon status.
    Doctor(cmd::doctor::DoctorArgs),
    /// Prints recommended runner settings and host-wide command slots.
    Preset(cmd::preset::PresetArgs),
    /// Prints the stored diagnosis for a finished job.
    Explain(cmd::explain::ExplainArgs),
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
        Some(Commands::Daemon(args)) => ("daemon", cmd::daemon::execute(args).await.map(|()| 0)),
        Some(Commands::Run(args)) => ("run", cmd::run::execute(args).await),
        Some(Commands::Cancel(args)) => ("cancel", cmd::cancel::execute(args).await),
        Some(Commands::Doctor(args)) => ("doctor", cmd::doctor::execute(args).await),
        Some(Commands::Preset(args)) => ("preset", cmd::preset::execute(args).await.map(|()| 0)),
        Some(Commands::Explain(args)) => ("explain", cmd::explain::execute(args)),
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

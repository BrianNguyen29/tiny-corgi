//! Read-only scheduler status over peer-verified local IPC.

use std::io::{self, Write};
use std::path::PathBuf;

use anyhow::Context;
use clap::Args;
use tinycorgi_core::ipc::{connect_local_verified, send_and_recv};
use tinycorgi_core::session::resolve_session;
use tinycorgi_protocol::{ClientMsg, DaemonMsg, HostStatusSnapshot};

use crate::config::resolve_socket_path;
use crate::executor::DAEMON_RESPONSE_TIMEOUT;

/// Arguments for querying the local daemon.
#[derive(Debug, Args)]
pub struct StatusArgs {
    /// Print the status snapshot as JSON.
    #[arg(long)]
    json: bool,
    /// Show work owned by the current session only.
    #[arg(long)]
    session: bool,
    /// Override the daemon's local IPC endpoint.
    #[arg(long)]
    socket: Option<PathBuf>,
}

pub(super) async fn snapshot(
    socket: Option<&std::path::Path>,
    session_filter: Option<String>,
) -> anyhow::Result<HostStatusSnapshot> {
    let socket = resolve_socket_path(socket);
    let request = ClientMsg::QueryStatus { session_filter };
    let reply = tokio::time::timeout(DAEMON_RESPONSE_TIMEOUT, async {
        let mut stream = connect_local_verified(&socket).await?;
        send_and_recv(&mut stream, &request).await
    })
    .await
    .context("timed out querying status")??;
    match reply {
        DaemonMsg::StatusSnapshot(snapshot) => Ok(snapshot),
        _ => anyhow::bail!("unexpected status reply from daemon"),
    }
}

/// Prints host resources and active and queued workloads, optionally filtered by session.
pub async fn execute(args: StatusArgs) -> anyhow::Result<i32> {
    let session = if args.session {
        let cwd = std::env::current_dir()?;
        Some(tokio::task::spawn_blocking(move || resolve_session(&cwd).into()).await?)
    } else {
        None
    };
    let status = snapshot(args.socket.as_deref(), session).await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&status)?);
        return Ok(0);
    }
    write_snapshot(&mut io::stdout().lock(), &status)?;
    Ok(0)
}

pub(super) fn write_snapshot(mut out: impl Write, status: &HostStatusSnapshot) -> io::Result<()> {
    writeln!(
        out,
        "Memory available {}/{} MiB, headroom {} MiB, pressure {}",
        status.mem_available_mb,
        status.mem_total_mb,
        status.headroom_mb,
        if status.pressure_throttled {
            "throttled"
        } else {
            "open"
        }
    )?;
    writeln!(
        out,
        "{} running, {} queued",
        status.running.len(),
        status.queued.len()
    )?;
    for job in &status.running {
        writeln!(
            out,
            "{} {} {} ({} workers, {} MiB reserved)",
            job.lease_id, job.session_id, job.runner, job.allocated_workers, job.reservation_mb
        )?;
    }
    for job in &status.queued {
        writeln!(
            out,
            "queued {} {}: {}",
            job.session_id, job.runner, job.reason
        )?;
    }
    for lock in &status.locks {
        writeln!(
            out,
            "lock {} {} {}",
            lock.lock, lock.lease_id, lock.session_id
        )?;
    }
    Ok(())
}

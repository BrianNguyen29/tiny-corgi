//! Requests cancellation of an active lease over verified local IPC.

use std::path::PathBuf;

use anyhow::Context;
use clap::Args;
use tinycorgi_core::ipc::{connect_local_verified, send_and_recv};
use tinycorgi_core::session::resolve_session;
use tinycorgi_protocol::{ClientMsg, DaemonMsg, LeaseId};

use crate::config::resolve_socket_path;
use crate::executor::DAEMON_RESPONSE_TIMEOUT;

/// Arguments for cancelling a running lease.
#[derive(Debug, Args)]
pub struct CancelArgs {
    /// Active lease ID to cancel.
    lease_id: String,
    /// Allow cancellation across session boundaries.
    #[arg(long)]
    force: bool,
    /// Optional description of why this workload is being cancelled.
    #[arg(long, default_value = "operator requested cancellation")]
    reason: String,
    /// Override the daemon's local IPC endpoint.
    #[arg(long)]
    socket: Option<PathBuf>,
}

/// Sends the request to the running daemon and returns its acceptance or rejection code.
pub async fn execute(args: CancelArgs) -> anyhow::Result<i32> {
    let lease_id = LeaseId::try_new(args.lease_id).context("invalid lease identifier")?;
    let requester_session_id = if args.force {
        None
    } else {
        let cwd = std::env::current_dir()?;
        Some(tokio::task::spawn_blocking(move || resolve_session(&cwd).into()).await?)
    };
    let socket = resolve_socket_path(args.socket.as_deref());
    let request = ClientMsg::CancelJob {
        lease_id: lease_id.clone(),
        requester_session_id,
        force: args.force,
        reason: args.reason,
    };
    let reply = tokio::time::timeout(DAEMON_RESPONSE_TIMEOUT, async {
        let mut stream = connect_local_verified(&socket).await?;
        send_and_recv(&mut stream, &request).await
    })
    .await
    .context("timed out requesting cancellation")??;

    match reply {
        DaemonMsg::HeartbeatAck {
            should_cancel: true,
            ..
        } => {
            println!("[tinycorgi] cancellation requested for {lease_id}");
            Ok(0)
        }
        DaemonMsg::Rejected {
            reason,
            exit_code_suggestion,
            ..
        } => {
            eprintln!("[tinycorgi] cancel rejected: {reason}");
            Ok(exit_code_suggestion)
        }
        _ => anyhow::bail!("unexpected cancellation reply from daemon"),
    }
}

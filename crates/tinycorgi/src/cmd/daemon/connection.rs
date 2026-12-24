//! Frame dispatch for authenticated daemon IPC connections.

use std::path::PathBuf;

use anyhow::Context;
use tinycorgi_core::ipc::{read_frame, write_frame};
use tinycorgi_core::locks::normalize_lock_keys;
use tinycorgi_protocol::{ClientMsg, DaemonMsg};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};

use super::{ActorCommand, EnqueuePayload, ReportPayload};

pub(super) async fn handle_client_connection<S>(
    mut stream: S,
    cmd_tx: mpsc::Sender<ActorCommand>,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    loop {
        let msg: ClientMsg = match read_frame(&mut stream).await {
            Ok(msg) => msg,
            Err(tinycorgi_core::ipc::IpcError::UnexpectedEof) => return Ok(()),
            Err(err) => return Err(err.into()),
        };

        if dispatch_client_message(&mut stream, &cmd_tx, msg).await? {
            return Ok(());
        }
    }
}

/// Dispatches one client IPC frame; returns `true` when the request completes the connection.
async fn dispatch_client_message<S>(
    stream: &mut S,
    cmd_tx: &mpsc::Sender<ActorCommand>,
    msg: ClientMsg,
) -> anyhow::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    match msg {
        ClientMsg::LeaseRequest { .. } => forward_lease_request_msg(stream, cmd_tx, msg).await,
        ClientMsg::Attached { lease_id, handle } => {
            cmd_tx
                .send(ActorCommand::Attach { lease_id, handle })
                .await
                .context("daemon scheduler actor stopped")?;
            Ok(false)
        }
        ClientMsg::Heartbeat {
            lease_id,
            usage_mb,
            cpu_pct,
        } => {
            send_oneshot_rpc(stream, cmd_tx, |reply| ActorCommand::Heartbeat {
                cpu_pct,
                lease_id,
                usage_mb,
                reply,
            })
            .await?;
            Ok(false)
        }
        ClientMsg::Report { .. } => forward_report_msg(stream, cmd_tx, msg).await,
        ClientMsg::Reannounce { active_leases } => {
            send_oneshot_rpc(stream, cmd_tx, |reply| ActorCommand::Reannounce {
                active_leases,
                reply,
            })
            .await?;
            Ok(false)
        }
        ClientMsg::QueryStatus { session_filter } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            cmd_tx
                .send(ActorCommand::QueryStatus {
                    session_filter,
                    reply: reply_tx,
                })
                .await
                .context("daemon scheduler actor stopped")?;
            let snapshot = reply_rx
                .await
                .context("daemon actor dropped status query")?;
            write_frame(stream, &DaemonMsg::StatusSnapshot(snapshot)).await?;
            Ok(true)
        }
        ClientMsg::CancelJob {
            lease_id,
            requester_session_id,
            force,
            reason,
        } => {
            send_oneshot_rpc(stream, cmd_tx, |reply| ActorCommand::CancelJob {
                lease_id,
                requester_session_id,
                force,
                reason,
                reply,
            })
            .await?;
            Ok(true)
        }
    }
}

async fn send_oneshot_rpc<S, F>(
    stream: &mut S,
    cmd_tx: &mpsc::Sender<ActorCommand>,
    make_cmd: F,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    F: FnOnce(oneshot::Sender<DaemonMsg>) -> ActorCommand,
{
    let (reply_tx, reply_rx) = oneshot::channel();
    cmd_tx
        .send(make_cmd(reply_tx))
        .await
        .context("daemon scheduler actor stopped")?;
    let reply = reply_rx.await.context("daemon actor dropped reply")?;
    write_frame(stream, &reply).await?;
    Ok(())
}

async fn forward_lease_request_msg<S>(
    stream: &mut S,
    cmd_tx: &mpsc::Sender<ActorCommand>,
    msg: ClientMsg,
) -> anyhow::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let ClientMsg::LeaseRequest {
        fingerprint,
        session_id,
        worktree_path,
        git_tree_hash,
        raw_command,
        priority,
        explicit_workers,
        max_workers_cap,
        memory_mb_hint,
        deadline_sec,
        locks,
        origin,
        client_pid,
        client_start_time,
        retried,
    } = msg
    else {
        return Ok(false);
    };

    // Older clients can send unqualified worktree locks. Resolve their path outside the actor.
    let locks = if locks.is_empty() {
        locks
    } else {
        let lock_repo = fingerprint.repo_id.clone();
        let lock_path = PathBuf::from(&worktree_path);
        tokio::task::spawn_blocking(move || normalize_lock_keys(&locks, &lock_repo, &lock_path))
            .await?
    };
    let (wait_tx, mut wait_rx) = mpsc::channel::<DaemonMsg>(8);
    cmd_tx
        .send(ActorCommand::EnqueueLease(EnqueuePayload {
            fingerprint,
            session_id,
            worktree_path,
            git_tree_hash,
            raw_command,
            priority,
            explicit_workers,
            max_workers_cap,
            memory_mb_hint,
            deadline_sec,
            locks,
            origin,
            client_identity: (client_start_time != 0).then_some((client_pid, client_start_time)),
            retried,
            wait_tx,
        }))
        .await
        .context("daemon scheduler actor stopped")?;

    loop {
        let reply = tokio::select! {
            reply = wait_rx.recv() => reply.context("daemon dropped lease negotiation")?,
            // The client cannot send a follow-up until it has received the grant.
            _ = read_frame::<_, ClientMsg>(stream) => return Ok(true),
        };
        let grant = match &reply {
            DaemonMsg::Granted { lease_id, .. } => Some(lease_id.clone()),
            _ => None,
        };
        if let Err(err) = write_frame(stream, &reply).await {
            if let Some(lease_id) = grant {
                let _ = cmd_tx.send(ActorCommand::AbandonGrant(lease_id)).await;
            }
            return Err(err.into());
        }
        if grant.is_some() || matches!(reply, DaemonMsg::Rejected { .. }) {
            return Ok(false);
        }
    }
}

async fn forward_report_msg<S>(
    stream: &mut S,
    cmd_tx: &mpsc::Sender<ActorCommand>,
    msg: ClientMsg,
) -> anyhow::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let ClientMsg::Report {
        lease_id,
        duration_ms,
        exit_code,
        signal,
        peak_mb,
        cgroup_peak_mb,
        launch_failed,
        client_cancelled,
        deadline_cpu,
        cpu_usage_usec,
        reclaim_confirmed,
        verified_git_tree_hash,
        cgroup_oom_kills,
        cgroup_memory_high_events,
        win32_job_memory_limit_hit,
        matched_log_patterns: _,
        stderr_tail,
        stdout_tail,
    } = msg
    else {
        return Ok(true);
    };

    send_oneshot_rpc(stream, cmd_tx, |reply| {
        ActorCommand::Report(ReportPayload {
            lease_id,
            duration_ms,
            exit_code,
            signal,
            peak_mb,
            cgroup_peak_mb,
            launch_failed,
            client_cancelled,
            deadline_cpu,
            cpu_usage_usec,
            reclaim_confirmed,
            verified_git_tree_hash,
            cgroup_oom_kills,
            cgroup_memory_high_events,
            win32_job_memory_limit_hit,
            stderr_tail,
            stdout_tail,
            pressure_at_report: None,
            reply,
        })
    })
    .await?;
    Ok(true)
}

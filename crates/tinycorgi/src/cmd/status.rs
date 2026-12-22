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
    /// Include pending reservations and cleanup retries.
    #[arg(long)]
    verbose: bool,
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
    if args.verbose {
        for job in &status.running {
            println!(
                "{} · {} MiB reserved but unused",
                job.lease_id,
                job.reservation_mb.saturating_sub(job.usage_mb)
            );
            if let Some(cpu) = job.cpu_millicores {
                println!(
                    "  CPU {:.2} cores, {:.1}% of allocated worker slots",
                    f64::from(cpu) / 1000.0,
                    f64::from(cpu) / 10.0 / f64::from(job.allocated_workers.max(1))
                );
            }
            if let Some(cleanup) = &job.cleanup {
                let next = cleanup
                    .retry_in_sec
                    .map_or_else(|| "in progress".to_owned(), |s| format!("retry in {s}s"));
                println!(
                    "  cleanup {}{next}, {}s elapsed, {} failures, handle mismatch {}",
                    if cleanup.stalled { "STALLED " } else { "" },
                    cleanup.elapsed_sec,
                    cleanup.failures,
                    cleanup.handle_mismatch
                );
            }
        }
    }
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
    render_scheduler_summary(&mut out, status)?;
    for job in &status.running {
        write!(
            out,
            "{} {} {} ({} workers, {} MiB reserved, {} MiB used, {}s elapsed)",
            job.lease_id,
            job.session_id,
            job.runner,
            job.allocated_workers,
            job.reservation_mb,
            job.usage_mb,
            job.elapsed_sec
        )?;
        if job.reservation_mb > job.usage_mb {
            write!(
                out,
                " · {} MiB reservation unused",
                job.reservation_mb - job.usage_mb
            )?;
        }
        if let Some(cleanup) = &job.cleanup {
            write!(out, " · {}", cleanup_summary(cleanup))?;
        }
        writeln!(out)?;
    }
    for job in &status.queued {
        write!(
            out,
            "queued #{} {} {} ({}s waiting) · {}",
            job.position, job.session_id, job.runner, job.waited_sec, job.reason
        )?;
        if let Some([interactive, balanced, throughput]) = job.cpu_shadow_workers {
            write!(
                out,
                " · projected CPU slots interactive {interactive}, balanced {balanced}, throughput {throughput}"
            )?;
        }
        if let Some(samples) = job.memory_samples {
            write!(out, " · {samples} RAM samples")?;
        }
        writeln!(out)?;
    }
    for lock in &status.locks {
        writeln!(
            out,
            "lock {} {} {} · {} scope",
            lock.lock,
            lock.lease_id,
            lock.session_id,
            lock_scope_label(&lock.lock)
        )?;
    }
    Ok(())
}

fn render_scheduler_summary(out: &mut impl Write, status: &HostStatusSnapshot) -> io::Result<()> {
    let workers: u64 = status
        .running
        .iter()
        .map(|job| u64::from(job.allocated_workers))
        .sum();
    let reserved_mb: u64 = status.running.iter().map(|job| job.reservation_mb).sum();
    let used_mb: u64 = status.running.iter().map(|job| job.usage_mb).sum();
    let unused_mb: u64 = status
        .running
        .iter()
        .map(|job| job.reservation_mb.saturating_sub(job.usage_mb))
        .sum();
    writeln!(
        out,
        "Scheduler: {workers} workers allocated · {reserved_mb} MiB reserved · {used_mb} MiB used · {unused_mb} MiB unused reservation · {} lock(s) held",
        status.locks.len()
    )?;
    let samples = status.running.iter().filter_map(|job| job.cpu_millicores);
    let measured = samples.clone().count();
    if measured > 0 {
        let cores = samples.map(f64::from).sum::<f64>() / 1000.0;
        writeln!(
            out,
            "CPU {cores:.2} cores measured across {measured}/{} jobs",
            status.running.len()
        )?;
    }
    let stalled = status
        .running
        .iter()
        .filter(|job| job.cleanup.as_ref().is_some_and(|cleanup| cleanup.stalled))
        .count();
    if stalled > 0 {
        writeln!(out, "Cleanup stalled on {stalled} job(s)")?;
    }
    Ok(())
}

fn cleanup_summary(cleanup: &tinycorgi_protocol::ipc::CleanupView) -> String {
    let state = if cleanup.stalled {
        "cleanup STALLED".to_string()
    } else if let Some(retry) = cleanup.retry_in_sec {
        format!("cleanup retry in {retry}s")
    } else {
        "cleanup in progress".to_string()
    };
    format!(
        "{state} ({} failure(s), {}s elapsed)",
        cleanup.failures, cleanup.elapsed_sec
    )
}

fn lock_scope_label(lock: &tinycorgi_protocol::LockKey) -> &'static str {
    match lock.scope() {
        tinycorgi_protocol::LockScope::Host => "host",
        tinycorgi_protocol::LockScope::Repo => "repo",
        tinycorgi_protocol::LockScope::Worktree => "worktree",
    }
}

#[cfg(test)]
mod tests {
    use tinycorgi_protocol::ipc::CleanupView;
    use tinycorgi_protocol::{
        ActiveJobView, HeldLockView, LeaseId, LockKey, QueuedJobView, SessionId,
    };

    use super::*;

    #[test]
    fn snapshot_surfaces_workers_queue_locks_headroom_and_cleanup() {
        let lease = LeaseId::try_new("tc_run").expect("fixture lease id");
        let session = SessionId::try_new("sess-a").expect("fixture session id");
        let queued_session = SessionId::try_new("sess-b").expect("fixture queued session id");
        let lock = LockKey::try_new("host:port:5432").expect("fixture lock key");
        let status = HostStatusSnapshot {
            mem_total_mb: 8_192,
            mem_available_mb: 4_096,
            headroom_mb: 2_048,
            pressure_throttled: true,
            running: vec![ActiveJobView {
                lease_id: lease.clone(),
                session_id: session.clone(),
                runner: "cargo".to_string(),
                allocated_workers: 4,
                reservation_mb: 2_048,
                usage_mb: 1_024,
                elapsed_sec: 12,
                cpu_millicores: Some(1_500),
                cleanup: Some(CleanupView {
                    stalled: true,
                    elapsed_sec: 20,
                    failures: 3,
                    retry_in_sec: Some(5),
                    handle_mismatch: false,
                }),
            }],
            queued: vec![QueuedJobView {
                cpu_shadow_workers: Some([2, 1, 1]),
                memory_samples: Some(7),
                position: 1,
                session_id: queued_session,
                runner: "pytest".to_string(),
                waited_sec: 9,
                reason: "headroom".to_string(),
                reason_group: None,
            }],
            locks: vec![HeldLockView {
                lock,
                lease_id: lease,
                session_id: session,
            }],
            cpu_total_cores: None,
            cpu_available_cores: None,
            pressure_memory_some_avg10: None,
        };
        let mut out = Vec::new();
        write_snapshot(&mut out, &status).expect("write snapshot");
        let text = String::from_utf8(out).expect("snapshot is utf8");
        for required in [
            "Memory available 4096/8192 MiB, headroom 2048 MiB, pressure throttled",
            "1 running, 1 queued",
            "CPU 1.50 cores measured across 1/1 jobs",
            "Scheduler: 4 workers allocated · 2048 MiB reserved · 1024 MiB used · 1024 MiB unused reservation · 1 lock(s) held",
            "Cleanup stalled on 1 job(s)",
            "(4 workers, 2048 MiB reserved, 1024 MiB used, 12s elapsed)",
            "1024 MiB reservation unused",
            "cleanup STALLED (3 failure(s), 20s elapsed)",
            "queued #1 sess-b pytest (9s waiting) · headroom · projected CPU slots interactive 2, balanced 1, throughput 1 · 7 RAM samples",
            "lock host:port:5432 tc_run sess-a · host scope",
        ] {
            assert!(text.contains(required), "missing line {required}");
        }
    }
}

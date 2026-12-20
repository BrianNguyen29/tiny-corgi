//! Workload supervision, heartbeat and reannouncement for an active lease.

use std::time::{Duration, Instant};

use tinycorgi_core::ipc::{LocalIpcStream, send_and_recv};
use tinycorgi_core::platform::{
    ContainedChild, ContainmentStats, ExitStatusSummary, PlatformBackend, StatsReader,
};
use tinycorgi_core::scheduler::ratchet_reservation_mb;
use tinycorgi_protocol::{ClientMsg, DaemonMsg, ReannouncedLease};
use tokio::time::timeout;

use super::diagnostic_capture::CpuSample;
use super::{
    DAEMON_RESPONSE_TIMEOUT, JobTrace, ReannounceContext, SignalWait, connect_or_autostart,
};

const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 2_000;
const RECONNECT_RETRY_INTERVAL: Duration = Duration::from_millis(150);

impl ReannounceContext {
    fn to_reannounced(&self) -> ReannouncedLease {
        ReannouncedLease {
            lease_id: self.lease_id.clone(),
            fingerprint: self.fingerprint.clone(),
            session_id: self.session_id.clone(),
            reservation_mb: self.reservation_mb,
            allocated_workers: self.allocated_workers,
            locks: self.locks.clone(),
            handle: self.handle.clone(),
            started_at_unix_s: self.started_at_unix_s,
            deadline_sec: Some(self.deadline_sec),
            retried: self.retried,
        }
    }
}

pub(super) async fn supervise_child(
    child: &mut ContainedChild,
    stream: &mut Option<LocalIpcStream>,
    backend: &dyn PlatformBackend,
    ctx: &mut ReannounceContext,
    kill_grace: Duration,
    trace: &mut Option<JobTrace>,
    signals: &mut SignalWait<'_>,
) -> anyhow::Result<((ExitStatusSummary, ContainmentStats), bool, bool)> {
    let stats_reader = child.stats_reader();
    let retry_deadline = ctx.retry_deadline;
    let (exited, grace, interrupt) = tokio::select! {
        biased;
        request = &mut *signals => {
            ctx.client_cancelled = true;
            let interrupt = request == super::StopRequest::Interrupt;
            if cfg!(target_os = "linux") && interrupt {
                // A terminal interrupt also reaches the foreground child. Give its handler
                // a chance to exit before forwarding a CLI-only interrupt to the scope.
                let started = Instant::now();
                let window = kill_grace.min(Duration::from_millis(50));
                let status = timeout(window, child.wait_for_exit()).await.ok();
                let grace = kill_grace.saturating_sub(started.elapsed());
                (status, grace, true)
            } else {
                (None, kill_grace, false)
            }
        }
        status = child.wait_for_exit() => (Some(status), Duration::ZERO, false),
        reason = watch_daemon(stream, ctx, stats_reader.as_ref()) => {
            if let Some(reason) = reason {
                eprintln!("[tinycorgi] cancelling workload: {reason}");
            }
            (None, kill_grace, false)
        }
        () = async {
            match retry_deadline {
                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                None => std::future::pending().await,
            }
        } => {
            eprintln!("[tinycorgi] cancelling retry: original deadline exceeded");
            (None, Duration::ZERO, false)
        }
    };
    #[cfg(not(target_os = "linux"))]
    let _ = interrupt;
    let stopped = ctx.client_cancelled || exited.is_none();
    let (status, cleanup_confirmed) = if let Some(status) = exited {
        // Root exit time is recorded before cleanup so it excludes termination/grace work.
        if let Some(trace) = trace.as_mut() {
            trace.mark_workload_exited();
        }
        // A successful root exit can leave children running in the containment.
        #[cfg(not(target_os = "macos"))]
        let cleanup = backend.terminate_handle(&ctx.handle, Duration::ZERO).await;
        #[cfg(target_os = "macos")]
        let cleanup = child
            .terminate_and_wait(backend, Duration::ZERO)
            .await
            .map(|_| ());
        if let Err(ref error) = cleanup {
            tracing::warn!(lease = %ctx.lease_id, %error, "local cleanup unconfirmed; daemon will retry");
        }
        if let Some(trace) = trace.as_mut() {
            trace.mark_reclaim_finished(cleanup.is_ok());
        }
        (status, cleanup.is_ok())
    } else {
        #[cfg(target_os = "linux")]
        let status = if interrupt {
            child.interrupt_and_wait(grace).await?
        } else {
            child.terminate_and_wait(backend, grace).await?
        };
        #[cfg(not(target_os = "linux"))]
        let status = child.terminate_and_wait(backend, grace).await?;
        if let Some(trace) = trace.as_mut() {
            trace.mark_workload_exited();
            trace.mark_reclaim_finished(true);
        }
        (Ok(status), true)
    };
    Ok((child.finish(status?).await, cleanup_confirmed, stopped))
}

async fn watch_daemon(
    stream: &mut Option<LocalIpcStream>,
    ctx: &mut ReannounceContext,
    stats: &dyn StatsReader,
) -> Option<String> {
    let mut previous_cpu: Option<CpuSample> = None;
    let mut latest_window = None;
    loop {
        if stream.is_none() {
            let usage_mb = stats.snapshot().current_mb;
            ctx.reservation_mb = ratchet_reservation_mb(ctx.reservation_mb, usage_mb);
            match try_reconnect_and_reannounce(ctx).await {
                Ok(new_stream) => *stream = new_stream,
                Err(CancelOnReannounce(reason)) => return reason,
            }
            if stream.is_none() {
                tokio::time::sleep(RECONNECT_RETRY_INTERVAL).await;
                continue;
            }
        } else {
            tokio::time::sleep(client_heartbeat_interval()).await;
        }

        // Never reuse a stream whose frame read or write was cancelled by child exit or timeout.
        let Some(mut live) = stream.take() else {
            continue;
        };
        let snapshot = stats.snapshot();
        let usage_mb = snapshot.current_mb;
        ctx.reservation_mb = ratchet_reservation_mb(ctx.reservation_mb, usage_mb);
        let sample = {
            timeout(
                Duration::from_millis(100),
                CpuSample::read(&ctx.handle, snapshot.win32_job_cpu_sample),
            )
            .await
            .ok()
            .flatten()
        };
        let mut cpu_pct = 0.0;
        if let Some(window) = sample
            .as_ref()
            .zip(previous_cpu.as_ref())
            .and_then(|(last, first)| last.window_since(first))
        {
            cpu_pct = 100.0 * window.usage_us as f32 / window.elapsed_us as f32;
            if ctx.started.elapsed().saturating_add(Duration::from_secs(5))
                >= Duration::from_secs(ctx.deadline_sec)
            {
                latest_window = Some((Instant::now(), window));
            }
        }
        let heartbeat = ClientMsg::Heartbeat {
            lease_id: ctx.lease_id.clone(),
            usage_mb,
            cpu_pct,
        };
        match timeout(
            DAEMON_RESPONSE_TIMEOUT,
            send_and_recv(&mut live, &heartbeat),
        )
        .await
        {
            Ok(Ok(DaemonMsg::HeartbeatAck {
                should_cancel: true,
                cancel_reason,
            })) => {
                *stream = Some(live);
                if cancel_reason.as_deref() == Some("deadline exceeded") {
                    ctx.deadline_cpu = latest_window
                        .filter(|(observed_at, _)| observed_at.elapsed() <= Duration::from_secs(3))
                        .map(|(_, window)| window);
                }
                return cancel_reason;
            }
            Ok(Ok(DaemonMsg::HeartbeatAck {
                should_cancel: false,
                ..
            })) => {
                *stream = Some(live);
                if sample.is_some() && previous_cpu.as_ref().is_none_or(CpuSample::window_ready) {
                    // Retain a baseline long enough to classify short heartbeat intervals.
                    previous_cpu = sample;
                }
            }
            _ => {
                tracing::warn!(lease = %ctx.lease_id, "daemon heartbeat unavailable; keeping child alive and reconnecting");
            }
        }
    }
}

pub(super) struct CancelOnReannounce(Option<String>);

pub(super) async fn try_reconnect_and_reannounce(
    ctx: &ReannounceContext,
) -> Result<Option<LocalIpcStream>, CancelOnReannounce> {
    let mut new_stream = connect_or_autostart(
        &ctx.socket_path,
        ctx.allow_autostart,
        ctx.config_path.as_deref(),
    )
    .await
    .ok();

    let Some(ref mut s) = new_stream else {
        return Ok(None);
    };

    let msg = ClientMsg::Reannounce {
        active_leases: vec![ctx.to_reannounced()],
    };
    match timeout(DAEMON_RESPONSE_TIMEOUT, send_and_recv(s, &msg)).await {
        Ok(Ok(DaemonMsg::HeartbeatAck {
            should_cancel: true,
            cancel_reason,
        })) => Err(CancelOnReannounce(cancel_reason)),
        Ok(Ok(DaemonMsg::HeartbeatAck {
            should_cancel: false,
            ..
        })) => Ok(new_stream),
        _ => Ok(None),
    }
}

fn client_heartbeat_interval() -> Duration {
    let ms = std::env::var("TINYCORGI_CLIENT_HEARTBEAT_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map_or(DEFAULT_HEARTBEAT_INTERVAL_MS, |v| v.clamp(50, 10_000));
    Duration::from_millis(ms)
}

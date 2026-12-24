//! Client reporting after a managed workload exits or fails to launch.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use tinycorgi_core::fingerprint::{git_worktree_is_clean, resolve_git_tree_hash};
use tinycorgi_core::ipc::{LocalIpcStream, read_frame, write_frame};
use tinycorgi_core::platform::{ContainmentStats, ExitStatusSummary};
use tinycorgi_protocol::{ClientMsg, DaemonMsg, DiagnosisPayload, LeaseId};
use tokio::time::timeout;

use super::diagnostic_capture::DiagnosticTails;
use super::supervision::try_reconnect_and_reannounce;
use super::{DAEMON_RESPONSE_TIMEOUT, JobTrace, ReannounceContext};

pub(super) async fn report_launch_failed(
    stream: &mut LocalIpcStream,
    lease_id: &LeaseId,
    started: Instant,
    trace: &mut Option<JobTrace>,
) {
    if let Some(trace) = trace.take() {
        trace.finish(1, &ContainmentStats::default());
    }
    eprintln!("[tinycorgi] contained launch failed job={lease_id}");
    let report = ClientMsg::Report {
        lease_id: lease_id.clone(),
        duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        exit_code: None,
        signal: None,
        peak_mb: None,
        cgroup_peak_mb: None,
        launch_failed: true,
        client_cancelled: false,
        deadline_cpu: None,
        verified_git_tree_hash: None,
        cgroup_oom_kills: 0,
        cgroup_memory_high_events: 0,
        win32_job_memory_limit_hit: false,
        matched_log_patterns: Vec::new(),
        stderr_tail: String::new(),
        stdout_tail: String::new(),
        cpu_usage_usec: None,
        reclaim_confirmed: None,
    };
    // The daemon keeps an unattached lease until the owner exits and discovery confirms cleanup.
    let _ = timeout(DAEMON_RESPONSE_TIMEOUT, write_frame(stream, &report)).await;
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn report_completed_job(
    stream: Option<LocalIpcStream>,
    ctx: &ReannounceContext,
    summary: &ExitStatusSummary,
    stats: &ContainmentStats,
    cleanup_confirmed: bool,
    tails: DiagnosticTails,
) -> Option<Box<DiagnosisPayload>> {
    let duration_ms = u64::try_from(ctx.started.elapsed().as_millis()).unwrap_or(u64::MAX);
    timeout(
        DAEMON_RESPONSE_TIMEOUT,
        report_completion(
            stream,
            ctx,
            duration_ms,
            summary,
            stats,
            cleanup_confirmed,
            tails,
        ),
    )
    .await
    .ok()
    .flatten()
}

#[allow(clippy::too_many_arguments)]
async fn report_completion(
    stream: Option<LocalIpcStream>,
    ctx: &ReannounceContext,
    duration_ms: u64,
    summary: &ExitStatusSummary,
    stats: &ContainmentStats,
    cleanup_confirmed: bool,
    tails: DiagnosticTails,
) -> Option<Box<DiagnosisPayload>> {
    let mut stream = match stream {
        Some(stream) => stream,
        None => try_reconnect_and_reannounce(ctx).await.ok()??,
    };
    let report = ClientMsg::Report {
        lease_id: ctx.lease_id.clone(),
        duration_ms,
        exit_code: summary.exit_code,
        signal: summary.signal_name.clone(),
        peak_mb: stats.peak_mb,
        cgroup_peak_mb: stats.cgroup_peak_mb,
        launch_failed: false,
        client_cancelled: ctx.client_cancelled,
        deadline_cpu: ctx.deadline_cpu,
        verified_git_tree_hash: verified_completed_tree(ctx.clean_tree.clone()).await,
        cgroup_oom_kills: stats.cgroup_oom_kills,
        cgroup_memory_high_events: stats.cgroup_memory_high_events,
        win32_job_memory_limit_hit: stats.win32_job_memory_limit_hit,
        matched_log_patterns: Vec::new(),
        stderr_tail: tails.stderr,
        stdout_tail: tails.stdout,
        cpu_usage_usec: stats.scope_cpu.map(|v| v.0),
        reclaim_confirmed: Some(cleanup_confirmed),
    };

    write_frame(&mut stream, &report).await.ok()?;
    let DaemonMsg::DiagnosisResult {
        diagnosis,
        retry_allowed,
    } = read_frame(&mut stream).await.ok()?
    else {
        return None;
    };
    if diagnosis.job_id != ctx.lease_id {
        return None;
    }
    if diagnosis.classification.should_emit_stderr_diagnosis() {
        eprintln!(
            "[tinycorgi] outcome={} job={} action={}",
            diagnosis.classification.as_str(),
            diagnosis.job_id,
            diagnosis.recommended_action.message
        );
    }
    retry_allowed.then_some(diagnosis)
}

async fn verified_completed_tree(clean_tree: Option<(PathBuf, String)>) -> Option<String> {
    let (cwd, expected) = clean_tree?;
    timeout(
        Duration::from_millis(400),
        tokio::task::spawn_blocking(move || {
            (resolve_git_tree_hash(&cwd).as_deref() == Some(expected.as_str())
                && git_worktree_is_clean(&cwd))
            .then_some(expected)
        }),
    )
    .await
    .ok()?
    .ok()
    .flatten()
}

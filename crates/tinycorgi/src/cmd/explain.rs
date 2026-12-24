use std::fmt::Write as _;
use std::io::{self, Write};
use std::path::PathBuf;

use anyhow::Context;
use clap::Args;
use tinycorgi_core::store::HistoryStore;
use tinycorgi_protocol::{DiagnosisPayload, Evidence, LeaseId};

#[derive(Debug, Args)]
pub struct ExplainArgs {
    /// Lease identifier of a finished managed job.
    job_id: LeaseId,
    /// Print the stored diagnosis as JSON.
    #[arg(long)]
    json: bool,
    /// Override the history path (defaults to `$TINYCORGI_DB` or the user state directory).
    #[arg(long)]
    db: Option<PathBuf>,
}

pub fn execute(args: ExplainArgs) -> anyhow::Result<i32> {
    let path = args.db.unwrap_or_else(HistoryStore::default_db_path);
    let store = HistoryStore::open_read_only(&path)
        .with_context(|| format!("open diagnosis history {}", path.display()))?;
    let diagnosis = store
        .get_diagnosis(args.job_id.as_str())?
        .with_context(|| format!("no diagnosis recorded for {}", args.job_id))?;
    let mut out = io::stdout().lock();
    if args.json {
        serde_json::to_writer_pretty(&mut out, &diagnosis)?;
        writeln!(out)?;
    } else {
        out.write_all(render_text(&diagnosis).as_bytes())?;
    }
    Ok(0)
}

fn render_text(diagnosis: &DiagnosisPayload) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{} {}",
        diagnosis.job_id,
        diagnosis.classification.as_str()
    );
    let run = &diagnosis.execution;
    let _ = writeln!(
        out,
        "{} · {} ms · {} workers · {} MiB reserved",
        diagnosis.fingerprint.runner, run.duration_ms, run.allocated_workers, run.reservation_mb
    );
    if let Some(forecast) = run.forecast_mb {
        let _ = writeln!(out, "Forecast · {forecast} MiB");
    }
    if run.memory_high_mb.is_some() || run.memory_max_mb.is_some() {
        let _ = writeln!(
            out,
            "Kernel limits · memory.high {} · memory.max {}",
            measured(run.memory_high_mb),
            measured(run.memory_max_mb)
        );
    }
    if !run.command.is_empty() {
        let _ = writeln!(out, "Command · {}", run.command.join(" "));
    }
    if !run.cwd.is_empty() {
        let _ = writeln!(out, "Working directory · {}", run.cwd);
    }
    if let Some(workers) = run.explicit_workers {
        let _ = writeln!(out, "Explicit workers · {workers} (honored by scheduler)");
    }
    if let Some(ms) = run.queue_ms {
        let _ = writeln!(out, "Queue {ms} ms");
    } else {
        let _ = writeln!(out, "Queue wait not recorded");
    }
    if let Some(reason) = &run.queue_reason {
        let _ = writeln!(out, "Last wait reason · {reason}");
        if reason.contains("cold-start warm-up probe slot busy") {
            let _ = writeln!(
                out,
                "Another job was measuring its initial memory demand. Check active probes with `tinycorgi status`."
            );
        } else if reason.starts_with("Windows ") || reason.starts_with("Linux I/O pressure") {
            let _ = writeln!(
                out,
                "Check host pressure with `tinycorgi doctor` before retrying."
            );
        }
    }
    if let Some(peak) = run.peak_mb {
        let _ = writeln!(out, "Measured peak {peak} MiB");
        if run.reservation_mb > 0 {
            let percent = 100.0 * peak as f64 / run.reservation_mb as f64;
            let relation = if peak > run.reservation_mb {
                "above reservation"
            } else {
                "within reservation"
            };
            let _ = writeln!(out, "Reservation use · {percent:.0}% ({relation})");
        }
    } else {
        let _ = writeln!(out, "Measured peak not recorded");
    }
    if let Some(code) = run.exit_code {
        let _ = writeln!(out, "Exit code {code}");
    }
    if let Some(signal) = &run.signal {
        let _ = writeln!(out, "Signal {signal}");
    }
    if diagnosis.retried {
        let _ = writeln!(out, "Automatic retry");
    }
    if diagnosis.flaky_candidate {
        let _ = writeln!(out, "Possible flaky result on the same source tree");
    }
    if diagnosis.evidence.is_empty() {
        let _ = writeln!(out, "  No structured evidence recorded");
    } else {
        for evidence in &diagnosis.evidence {
            let _ = writeln!(out, "  {}", describe(evidence));
        }
    }
    let action = &diagnosis.recommended_action;
    let _ = writeln!(out, "{}", action.message);
    if let Some(workers) = action.suggested_workers {
        let _ = writeln!(out, "Suggested workers · {workers}");
    }
    for lock in &action.suggested_locks {
        let _ = writeln!(out, "Suggested lock · {lock}");
    }
    out
}

fn describe(evidence: &Evidence) -> String {
    match evidence {
        Evidence::InfeasibleMemory { budget } => format!(
            "Minimum reservation {} MiB exceeds host budget {} MiB",
            budget.needed_mb, budget.ceiling_mb
        ),
        Evidence::ContainedLaunchFailed => "Contained launch failed".into(),
        Evidence::AdmissionWaitExpired {
            queue_limit_sec,
            reason,
        } => format!("Queue limit {queue_limit_sec}s reached · {reason}"),
        Evidence::DeadlineCpu { window } => format!(
            "CPU {} µs over {} µs · stall {} µs",
            window.usage_us,
            window.elapsed_us,
            measured(window.stall_us)
        ),
        Evidence::CgroupOomKill {
            count,
            memory_high_events,
            memory_max_mb,
        } => format!(
            "cgroup OOM kills {count} · memory.high events {memory_high_events} · limit {} MiB",
            measured(*memory_max_mb)
        ),
        Evidence::Win32JobMemoryLimit {
            limit_mb,
            peak_commit_mb,
        } => format!("Job commit peak {peak_commit_mb} MiB · limit {limit_mb} MiB"),
        Evidence::SignalKill { signal, exit_code } => {
            format!("Signal {signal} · exit {}", measured(*exit_code))
        }
        Evidence::HistoricalComparison {
            observed_peak_mb,
            historical_p90_mb,
            sample_count,
            ratio_to_p90,
        } => format!(
            "Peak {observed_peak_mb} MiB · historical p90 {historical_p90_mb} MiB ({sample_count} samples) · {ratio_to_p90:.2}× p90"
        ),
        Evidence::HostPressureAtFailure {
            mem_available_mb,
            psi_memory_some_avg10,
            psi_memory_full_avg10,
            concurrent_managed_jobs,
        } => format!(
            "Available {mem_available_mb} MiB · PSI some/full avg10 {}% / {}% · {concurrent_managed_jobs} managed jobs",
            measured(*psi_memory_some_avg10),
            measured(*psi_memory_full_avg10)
        ),
        Evidence::MatchedLogPattern { pattern, excerpt } => {
            format!("{pattern} · {}", excerpt.escape_debug())
        }
        Evidence::LockContention {
            lock,
            holder_session,
        } => format!(
            "Lock {lock} · holder {}",
            holder_session.as_deref().unwrap_or("unknown")
        ),
        Evidence::WorkerCrashHang {
            runner,
            idle_duration_sec,
        } => format!("{runner} idle for {idle_duration_sec}s after worker crash"),
    }
}

fn measured(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "?".into(), |number| number.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinycorgi_protocol::{
        ExecutionSummary, Fingerprint, OutcomeClass, RecommendedAction, RecommendedActionType,
        SessionId,
    };

    fn fixture() -> DiagnosisPayload {
        DiagnosisPayload {
            schema_version: 1,
            job_id: LeaseId::try_new("tc_fixture").expect("fixture lease id"),
            session_id: SessionId::try_new("sess-fixture").expect("fixture session id"),
            fingerprint: Fingerprint {
                repo_id: "repo_fixture".to_string(),
                runner: "cargo".to_string(),
                subcommand: "test".to_string(),
                normalized_target: "workspace".to_string(),
            },
            execution: ExecutionSummary {
                queue_ms: Some(1_200),
                queue_reason: Some("headroom".to_string()),
                peak_mb: Some(900),
                command: vec!["cargo".to_string(), "test".to_string()],
                cwd: "/tmp/repo".to_string(),
                allocated_workers: 2,
                explicit_workers: Some(2),
                forecast_mb: Some(980),
                reservation_mb: 1_024,
                memory_high_mb: Some(1_200),
                memory_max_mb: Some(1_500),
                measurements: None,
                duration_ms: 5_000,
                exit_code: Some(101),
                signal: None,
            },
            classification: OutcomeClass::OomKilledUnknown,
            retried: false,
            flaky_candidate: false,
            evidence: vec![Evidence::HistoricalComparison {
                observed_peak_mb: 900,
                historical_p90_mb: 800,
                sample_count: 3,
                ratio_to_p90: 1.125,
            }],
            recommended_action: RecommendedAction {
                action_type: RecommendedActionType::RetryWithFewerWorkers,
                suggested_workers: Some(1),
                suggested_locks: vec!["host:port:5432".to_string()],
                message: "Retry with fewer workers.".to_string(),
            },
        }
    }

    #[test]
    fn text_surfaces_command_queue_reservation_and_actions() {
        let text = render_text(&fixture());
        for required in [
            "Command · cargo test",
            "Working directory · /tmp/repo",
            "Explicit workers · 2",
            "Queue 1200 ms",
            "Last wait reason · headroom",
            "Measured peak 900 MiB",
            "Forecast · 980 MiB",
            "Kernel limits · memory.high 1200 · memory.max 1500",
            "Reservation use · 88% (within reservation)",
            "Exit code 101",
            "Suggested workers · 1",
            "Suggested lock · host:port:5432",
            "Retry with fewer workers.",
        ] {
            assert!(text.contains(required), "missing line {required}");
        }
    }

    #[test]
    fn text_marks_missing_evidence_and_signal_exit() {
        let mut diagnosis = fixture();
        diagnosis.execution.queue_ms = None;
        diagnosis.execution.queue_reason = None;
        diagnosis.execution.peak_mb = None;
        diagnosis.execution.exit_code = None;
        diagnosis.execution.signal = Some("SIGKILL".to_string());
        diagnosis.evidence.clear();
        let text = render_text(&diagnosis);
        for required in [
            "Queue wait not recorded",
            "Measured peak not recorded",
            "Signal SIGKILL",
            "No structured evidence recorded",
        ] {
            assert!(text.contains(required), "missing line {required}");
        }
    }
}

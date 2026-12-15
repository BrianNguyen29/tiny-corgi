//! Replay recorded calls to the pure scheduler with their original virtual timestamps.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};
use clap::Args;
use serde::Serialize;
use tinycorgi_core::scheduler::{ScheduleDecision, decide};
use tinycorgi_core::scheduler_trace::{SCHEMA_VERSION, TraceRecord};

#[derive(Debug, Args)]
pub(crate) struct ReplayArgs {
    /// JSONL trace from `tinycorgi daemon --scheduler-trace`.
    trace: PathBuf,
}

#[derive(Debug, Default, Serialize)]
struct ReplaySummary {
    steps: usize,
    grants: usize,
    waits: usize,
    rejections: usize,
    virtual_span_ms: u128,
    replay_us: u128,
}

pub(crate) fn run(args: &ReplayArgs) -> anyhow::Result<()> {
    let file =
        File::open(&args.trace).with_context(|| format!("open trace {}", args.trace.display()))?;
    let summary = replay(BufReader::new(file))?;
    println!("{}", serde_json::to_string_pretty(&summary)?);
    Ok(())
}

fn replay(input: impl BufRead) -> anyhow::Result<ReplaySummary> {
    let start = Instant::now();
    let mut lines = input.lines();
    let line = lines.next().context("trace is empty")??;
    let TraceRecord::Header(header) = serde_json::from_str(&line).context("decode trace header")?
    else {
        anyhow::bail!("first record must be a trace header");
    };
    ensure!(
        header.schema_version == SCHEMA_VERSION,
        "unsupported trace schema {}",
        header.schema_version
    );
    header
        .config
        .validate()
        .context("invalid trace scheduler configuration")?;
    let mut summary = ReplaySummary::default();
    let mut first = None;
    let mut last = Duration::ZERO;
    while let Some(line) = lines.next() {
        let line_no = summary.steps + 2;
        match serde_json::from_str(&line?)
            .with_context(|| format!("decode trace line {line_no}"))?
        {
            TraceRecord::Step(mut step) => {
                ensure!(
                    step.now >= last,
                    "time moved backwards on trace line {line_no}"
                );
                first.get_or_insert(step.now);
                last = step.now;
                let actual = decide(&mut step.state, &header.config, step.now);
                ensure!(
                    actual == step.decisions,
                    "scheduler decisions diverged on trace line {line_no}: expected {:?}, got {actual:?}",
                    step.decisions
                );
                for decision in actual {
                    match decision {
                        ScheduleDecision::Grant { .. } => summary.grants += 1,
                        ScheduleDecision::UpdateWait { .. } => summary.waits += 1,
                        ScheduleDecision::Reject { .. } => summary.rejections += 1,
                    }
                }
                summary.steps += 1;
            }
            TraceRecord::End { steps } => {
                ensure!(
                    steps == summary.steps,
                    "end record counts {steps} steps, read {}",
                    summary.steps
                );
                ensure!(
                    lines.next().is_none(),
                    "trace contains records after its end marker"
                );
                summary.virtual_span_ms =
                    first.map_or(0, |first| last.saturating_sub(first).as_millis());
                summary.replay_us = start.elapsed().as_micros();
                return Ok(summary);
            }
            TraceRecord::Truncated { steps } => {
                anyhow::bail!("trace capture stopped after {steps} recorded steps")
            }
            TraceRecord::Header(_) => anyhow::bail!("unexpected header on trace line {line_no}"),
        }
    }
    anyhow::bail!("trace is incomplete: missing end marker")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinycorgi_core::estimator::MemoryModel;
    use tinycorgi_core::scheduler::{HostPressureSample, QueuedRequest, SchedulerState};
    use tinycorgi_core::scheduler_trace::{TraceHeader, TraceStep};
    use tinycorgi_protocol::{Fingerprint, HostConfig, IngressOrigin, Priority, SessionId};

    #[test]
    fn replay_accepts_complete_zero_step_trace() -> anyhow::Result<()> {
        let header = serde_json::to_string(&TraceRecord::Header(Box::new(TraceHeader {
            schema_version: SCHEMA_VERSION,
            config: HostConfig::default(),
        })))?;
        let footer = serde_json::to_string(&TraceRecord::End { steps: 0 })?;
        let summary = replay(format!("{header}\n{footer}\n").as_bytes())?;
        assert_eq!(summary.steps, 0);
        assert_eq!(summary.grants, 0);
        assert_eq!(summary.waits, 0);
        assert_eq!(summary.rejections, 0);
        assert_eq!(summary.virtual_span_ms, 0);
        assert!(replay(format!("{header}\n").as_bytes()).is_err());
        Ok(())
    }

    #[test]
    fn replay_reproduces_a_micro_stagger_wait() -> anyhow::Result<()> {
        let cfg = HostConfig::from_toml_str(
            "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = 2000\n\n\
             [policy.interactive_probe.micro_stagger]\ndelay_ms = 3000\n\
             min_competing_reservation_mb = 512",
        )?;
        let mut state = SchedulerState::new(HostPressureSample {
            mem_total_mb: 16_384,
            mem_available_mb: 14_000,
            logical_cores: 8,
            psi_memory_some_avg10: Some(0.5),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        });
        let cold = |id: u64, session: &str, runner: &str, priority: Priority| QueuedRequest {
            request_id: id,
            session_id: SessionId::try_new(session).expect("valid session"),
            fingerprint: Fingerprint {
                repo_id: "fixture".into(),
                runner: runner.into(),
                subcommand: "test".into(),
                normalized_target: "all".into(),
            },
            priority,
            explicit_workers: Some(4),
            max_workers_cap: 8,
            memory_model: MemoryModel::from_history_or_prior(runner, &[], None, 8, 2048),
            locks: vec![],
            origin: IngressOrigin::CliRun,
            deadline_sec: 900,
            enqueued_at: Duration::ZERO,
            generic_probe_match: false,
            last_wait_reason: None,
        };
        state.enqueue(cold(1, "build", "cargo", Priority::Normal));
        let granted = decide(&mut state, &cfg, Duration::ZERO);
        ensure!(
            matches!(granted.as_slice(), [ScheduleDecision::Grant { .. }]),
            "the competing cold start must be granted before the probe is queued"
        );
        state.enqueue(cold(2, "probe", "pytest", Priority::Interactive));
        let before = state.clone();
        let now = Duration::from_secs(1);
        let decisions = decide(&mut state, &cfg, now);
        ensure!(
            matches!(decisions.as_slice(), [ScheduleDecision::UpdateWait { reason, .. }]
                if reason.contains("micro-stagger")),
            "the recorded step must hold the exception: {decisions:?}"
        );
        let header = serde_json::to_string(&TraceRecord::Header(Box::new(TraceHeader {
            schema_version: SCHEMA_VERSION,
            config: cfg,
        })))?;
        let step = serde_json::to_string(&TraceRecord::Step(Box::new(TraceStep {
            now,
            state: before,
            decisions,
        })))?;
        let footer = serde_json::to_string(&TraceRecord::End { steps: 1 })?;
        let summary = replay(format!("{header}\n{step}\n{footer}\n").as_bytes())?;
        assert_eq!(summary.steps, 1);
        assert_eq!(summary.grants, 0);
        assert_eq!(summary.waits, 1);
        Ok(())
    }

    #[test]
    fn replay_checks_recorded_grants_and_complete_file() -> anyhow::Result<()> {
        let cfg = HostConfig::default();
        let now = Duration::from_nanos(1_000_010);
        let mut state = SchedulerState::new(HostPressureSample {
            mem_total_mb: 8192,
            mem_available_mb: 8192,
            logical_cores: 4,
            psi_memory_some_avg10: Some(0.0),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        });
        state.set_lease_epoch(42);
        state.enqueue(QueuedRequest {
            request_id: 1,
            session_id: SessionId::try_new("replay_test")?,
            fingerprint: Fingerprint {
                repo_id: "fixture".into(),
                runner: "cargo".into(),
                subcommand: "test".into(),
                normalized_target: "all".into(),
            },
            priority: Priority::Normal,
            explicit_workers: Some(2),
            max_workers_cap: 4,
            memory_model: MemoryModel::from_history_or_prior("cargo", &[], None, 4, 1024),
            locks: vec![],
            origin: IngressOrigin::CliRun,
            deadline_sec: 60,
            enqueued_at: Duration::ZERO,
            generic_probe_match: false,
            last_wait_reason: None,
        });
        let decisions = decide(&mut state.clone(), &cfg, now);
        assert!(matches!(
            decisions.as_slice(),
            [ScheduleDecision::Grant { workers: 2, .. }]
        ));
        let header = serde_json::to_string(&TraceRecord::Header(Box::new(TraceHeader {
            schema_version: SCHEMA_VERSION,
            config: cfg,
        })))?;
        let mut record = TraceRecord::Step(Box::new(TraceStep {
            now,
            state,
            decisions,
        }));
        let input = format!("{header}\n{}\n", serde_json::to_string(&record)?);
        let footer = serde_json::to_string(&TraceRecord::End { steps: 1 })?;
        assert_eq!(replay(format!("{input}{footer}\n").as_bytes())?.grants, 1);
        assert!(
            replay(input.as_bytes())
                .expect_err("require clean shutdown")
                .to_string()
                .contains("missing end marker")
        );
        let truncated = serde_json::to_string(&TraceRecord::Truncated { steps: 1 })?;
        assert!(
            replay(format!("{input}{truncated}\n").as_bytes())
                .expect_err("reject truncated capture")
                .to_string()
                .contains("stopped after 1 recorded steps")
        );
        let TraceRecord::Step(step) = &mut record else {
            unreachable!()
        };
        step.decisions.clear();
        let mismatch = format!("{header}\n{}\n{footer}\n", serde_json::to_string(&record)?);
        assert!(
            replay(mismatch.as_bytes())
                .expect_err("re-evaluate grant")
                .to_string()
                .contains("diverged")
        );
        Ok(())
    }
}

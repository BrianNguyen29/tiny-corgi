//! Opt-in live shadow-probe telemetry writer (`shadow_trace` v1).
//!
//! The writer is strictly observational: it snapshots scheduler state before the real `decide`
//! call, records the decisions returned by that call, and attaches terminal lease outcomes to the
//! next recorded step. It never mutates scheduler state, creates leases, or changes admission
//! decisions, and it never serializes raw commands or logs.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::time::Duration;

use anyhow::Context;
use tinycorgi_core::scheduler::{ScheduleDecision, SchedulerState, decide};
use tinycorgi_core::shadow_trace::{
    SHADOW_TRACE_SCHEMA_VERSION, ShadowActualOutcome, ShadowActualOutcomeKind, ShadowTraceHeader,
    ShadowTraceRecord, ShadowTraceSource, ShadowTraceStep,
};
use tinycorgi_protocol::{Fingerprint, HostConfig, OutcomeClass};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const CHANNEL_CAPACITY: usize = 64;
// Conservative bounds for WSL2 runs. The offline scorer accepts up to 8 MiB / 10k records.
const MAX_BYTES: u64 = 4 * 1024 * 1024;
const MAX_STEPS: usize = 4_096;
const MAX_RECORDS: usize = MAX_STEPS + 2; // header + steps + terminal footer
const MAX_ACTUAL_OUTCOMES: usize = 4_096;
const FOOTER_RESERVE_BYTES: u64 = 128;
const HEADER_DESCRIPTION: &str = "daemon live shadow probe telemetry";

#[derive(Debug, Clone, Copy)]
struct TraceLimits {
    bytes: u64,
    steps: usize,
    records: usize,
    actual_outcomes: usize,
}

impl Default for TraceLimits {
    fn default() -> Self {
        Self {
            bytes: MAX_BYTES,
            steps: MAX_STEPS,
            records: MAX_RECORDS,
            actual_outcomes: MAX_ACTUAL_OUTCOMES,
        }
    }
}

enum TraceMessage {
    Step(Box<ShadowTraceStep>),
    Finish { truncated: bool },
}

pub(super) struct ShadowTrace {
    sender: mpsc::Sender<TraceMessage>,
    writer: JoinHandle<anyhow::Result<()>>,
    limits: TraceLimits,
    next_step: usize,
    recorded_actual_outcomes: usize,
    pending_outcomes: BTreeMap<u64, ShadowActualOutcomeKind>,
    last_recorded_had_queue: bool,
    truncated: bool,
    disabled: bool,
}

impl ShadowTrace {
    pub(super) fn start(path: Option<&Path>, cfg: &HostConfig) -> anyhow::Result<Option<Self>> {
        let Some(path) = path else { return Ok(None) };
        Self::start_with_limits(path, cfg, TraceLimits::default()).map(Some)
    }

    fn start_with_limits(
        path: &Path,
        cfg: &HostConfig,
        limits: TraceLimits,
    ) -> anyhow::Result<Self> {
        debug_assert!(limits.records >= 2);
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options
            .open(path)
            .with_context(|| format!("create shadow trace {}", path.display()))?;
        let header = ShadowTraceHeader {
            schema_version: SHADOW_TRACE_SCHEMA_VERSION,
            source: ShadowTraceSource::Real,
            config: cfg.clone(),
            description: Some(HEADER_DESCRIPTION.to_owned()),
        };
        let (sender, receiver) = mpsc::channel(CHANNEL_CAPACITY);
        let writer =
            tokio::task::spawn_blocking(move || write_trace(file, header, receiver, limits));
        Ok(Self {
            sender,
            writer,
            limits,
            next_step: 0,
            recorded_actual_outcomes: 0,
            pending_outcomes: BTreeMap::new(),
            last_recorded_had_queue: false,
            truncated: false,
            disabled: false,
        })
    }

    fn is_recording(&self) -> bool {
        !self.truncated && !self.disabled
    }

    pub(super) fn wants_step(&self, state: &SchedulerState) -> bool {
        self.is_recording()
            && (!state.session_queues.is_empty()
                || !self.pending_outcomes.is_empty()
                || self.last_recorded_had_queue)
    }

    /// Runs the real pure [`decide`] path and records the pre-state plus decisions when active.
    pub(super) fn decide(
        &mut self,
        state: &mut SchedulerState,
        cfg: &HostConfig,
        now: Duration,
    ) -> Vec<ScheduleDecision> {
        if !self.wants_step(state) {
            return decide(state, cfg, now);
        }
        let before = state.clone();
        let decisions = decide(state, cfg, now);
        self.record_step(before, now, &decisions);
        decisions
    }

    pub(super) fn record_step(
        &mut self,
        before: SchedulerState,
        now: Duration,
        decisions: &[ScheduleDecision],
    ) {
        if !self.is_recording() {
            return;
        }
        if self.next_step >= self.limits.steps
            || self.next_step.saturating_add(3) > self.limits.records
        {
            self.truncate("step or record limit reached");
            return;
        }
        let pending_count = self.pending_outcomes.len();
        if self.recorded_actual_outcomes.saturating_add(pending_count) > self.limits.actual_outcomes
        {
            self.truncate("actual outcome limit reached");
            return;
        }
        let had_queue = !before.session_queues.is_empty();
        let actual_outcomes = self
            .pending_outcomes
            .iter()
            .map(|(&request_id, &outcome)| ShadowActualOutcome {
                request_id,
                outcome,
            })
            .collect();
        let step = ShadowTraceStep {
            step: self.next_step,
            now,
            state: sanitize_state(before),
            decisions: decisions.to_vec(),
            actual_outcomes,
        };
        match self.sender.try_send(TraceMessage::Step(Box::new(step))) {
            Ok(()) => {
                self.next_step = self.next_step.saturating_add(1);
                self.recorded_actual_outcomes =
                    self.recorded_actual_outcomes.saturating_add(pending_count);
                self.pending_outcomes.clear();
                self.last_recorded_had_queue = had_queue;
            }
            Err(mpsc::error::TrySendError::Full(_)) => self.truncate("writer queue full"),
            Err(mpsc::error::TrySendError::Closed(_)) => self.disable("writer unavailable"),
        }
    }

    pub(super) fn record_outcome(&mut self, request_id: u64, outcome: ShadowActualOutcomeKind) {
        if !self.is_recording() || self.pending_outcomes.contains_key(&request_id) {
            return;
        }
        if self.pending_outcomes.len() >= self.limits.actual_outcomes {
            self.truncate("actual outcome limit reached");
            return;
        }
        self.pending_outcomes.insert(request_id, outcome);
    }

    fn truncate(&mut self, reason: &'static str) {
        if !self.is_recording() {
            return;
        }
        self.truncated = true;
        self.pending_outcomes.clear();
        tracing::warn!(
            reason,
            steps = self.next_step,
            "shadow trace capture truncated"
        );
    }

    fn disable(&mut self, reason: &'static str) {
        if self.disabled {
            return;
        }
        self.disabled = true;
        self.truncated = true;
        self.pending_outcomes.clear();
        tracing::warn!(
            reason,
            steps = self.next_step,
            "shadow trace telemetry disabled"
        );
    }

    pub(super) async fn finish(self) {
        let Self {
            sender,
            writer,
            truncated,
            disabled,
            pending_outcomes,
            ..
        } = self;
        let _ = sender
            .send(TraceMessage::Finish {
                truncated: truncated || disabled || !pending_outcomes.is_empty(),
            })
            .await;
        drop(sender);
        match writer.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "failed writing shadow trace"),
            Err(error) => tracing::warn!(%error, "shadow trace writer stopped"),
        }
    }
}

fn sanitize_state(mut state: SchedulerState) -> SchedulerState {
    for queue in state.session_queues.values_mut() {
        for request in queue {
            sanitize_fingerprint(&mut request.fingerprint);
        }
    }
    for lease in state.running.values_mut() {
        sanitize_fingerprint(&mut lease.fingerprint);
    }
    state
}

fn sanitize_fingerprint(fingerprint: &mut Fingerprint) {
    fingerprint.normalized_target.clear();
    fingerprint.repo_id.clear();
    if !matches!(fingerprint.subcommand.as_str(), "test" | "run") {
        fingerprint.subcommand.clear();
    }
}

pub(super) const fn outcome_kind(classification: OutcomeClass) -> ShadowActualOutcomeKind {
    match classification {
        OutcomeClass::Passed => ShadowActualOutcomeKind::Completed,
        OutcomeClass::Timeout => ShadowActualOutcomeKind::TimedOut,
        OutcomeClass::Cancelled => ShadowActualOutcomeKind::Cancelled,
        OutcomeClass::TestFailure
        | OutcomeClass::OomKilledSuspectedMemoryRegression
        | OutcomeClass::OomKilledEnvironmentalPressure
        | OutcomeClass::OomKilledUnknown
        | OutcomeClass::RunnerWorkerCrashHang
        | OutcomeClass::PortOrLockConflict
        | OutcomeClass::InfraError => ShadowActualOutcomeKind::Failed,
    }
}

fn write_trace(
    file: File,
    header: ShadowTraceHeader,
    mut receiver: mpsc::Receiver<TraceMessage>,
    limits: TraceLimits,
) -> anyhow::Result<()> {
    let mut writer = BufWriter::new(file);
    let mut bytes = 0u64;
    let header_record = ShadowTraceRecord::Header(Box::new(header));
    let header_line = encode_record(&header_record).context("encode shadow trace header")?;
    anyhow::ensure!(
        header_line.len() <= 2 * 1024 * 1024
            && header_line.len() as u64 + FOOTER_RESERVE_BYTES <= limits.bytes,
        "shadow header exceeds capture budget"
    );
    append_line(&mut writer, &header_line, &mut bytes).context("write shadow trace header")?;
    let mut steps = 0usize;
    let mut actual_outcomes = 0usize;
    loop {
        match receiver.blocking_recv() {
            Some(TraceMessage::Step(step)) => {
                let outcome_count = step.actual_outcomes.len();
                let line = encode_record(&ShadowTraceRecord::Step(step))
                    .context("encode shadow trace step")?;
                let line_bytes = u64::try_from(line.len()).unwrap_or(u64::MAX);
                if line.len() > 2 * 1024 * 1024
                    || steps >= limits.steps
                    || steps.saturating_add(3) > limits.records
                    || bytes
                        .saturating_add(line_bytes)
                        .saturating_add(FOOTER_RESERVE_BYTES)
                        > limits.bytes
                {
                    tracing::warn!(steps, "shadow trace capture truncated at writer bound");
                    if let Err(error) = write_footer(&mut writer, true, steps, actual_outcomes)
                        .and_then(|()| writer.flush().map_err(anyhow::Error::from))
                    {
                        tracing::warn!(%error, "failed writing truncated shadow trace footer");
                    }
                    return Ok(());
                }
                if let Err(error) = append_line(&mut writer, &line, &mut bytes) {
                    let _ = write_footer(&mut writer, true, steps, actual_outcomes);
                    let _ = writer.flush();
                    return Err(error).context("write shadow trace step");
                }
                steps = steps.saturating_add(1);
                actual_outcomes = actual_outcomes.saturating_add(outcome_count);
            }
            Some(TraceMessage::Finish { truncated }) => {
                write_footer(&mut writer, truncated, steps, actual_outcomes)
                    .context("write shadow trace footer")?;
                writer.flush().context("flush shadow trace")?;
                return Ok(());
            }
            None => {
                // Sender dropped without a clean finish (for example actor abort): never claim End.
                let _ = write_footer(&mut writer, true, steps, actual_outcomes);
                let _ = writer.flush();
                return Ok(());
            }
        }
    }
}

fn encode_record(record: &ShadowTraceRecord) -> anyhow::Result<Vec<u8>> {
    let mut line = serde_json::to_vec(record)?;
    line.push(b'\n');
    Ok(line)
}

fn append_line(writer: &mut impl Write, line: &[u8], bytes: &mut u64) -> anyhow::Result<()> {
    writer.write_all(line)?;
    *bytes = bytes.saturating_add(u64::try_from(line.len()).unwrap_or(u64::MAX));
    Ok(())
}

fn footer_record(truncated: bool, steps: usize, actual_outcomes: usize) -> ShadowTraceRecord {
    if truncated {
        ShadowTraceRecord::Truncated {
            steps,
            actual_outcomes,
        }
    } else {
        ShadowTraceRecord::End {
            steps,
            actual_outcomes,
        }
    }
}

fn write_footer(
    writer: &mut impl Write,
    truncated: bool,
    steps: usize,
    actual_outcomes: usize,
) -> anyhow::Result<()> {
    let line = encode_record(&footer_record(truncated, steps, actual_outcomes))?;
    writer.write_all(&line)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use tinycorgi_core::estimator::MemoryModel;
    use tinycorgi_core::platform::{PlatformBackend, current_backend};
    use tinycorgi_core::scheduler::{HostPressureSample, QueuedRequest, decide};
    use tinycorgi_core::shadow_trace::{
        ShadowEvidenceClass, ShadowScoreStatus, score_shadow_trace,
    };
    use tinycorgi_protocol::{
        DaemonMsg, Fingerprint, IngressOrigin, LeaseId, LockKey, Priority, SessionId,
    };
    use tokio::sync::{mpsc, oneshot};

    use super::*;
    use crate::cmd::daemon::{
        DaemonArgs, DaemonTelemetry, EnqueuePayload, ReportPayload, new_actor,
    };

    fn pressure(avail_mb: u64) -> HostPressureSample {
        HostPressureSample {
            mem_total_mb: 16_384,
            mem_available_mb: avail_mb,
            logical_cores: 8,
            psi_memory_some_avg10: Some(0.5),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        }
    }

    fn request(
        id: u64,
        session: &str,
        locks: &[&str],
        explicit_workers: Option<u32>,
        base_mb: f64,
    ) -> QueuedRequest {
        QueuedRequest {
            request_id: id,
            session_id: SessionId::try_new(session).expect("valid session id"),
            fingerprint: Fingerprint {
                repo_id: "fixture".into(),
                runner: "cargo".into(),
                subcommand: "test".into(),
                normalized_target: "all".into(),
            },
            priority: Priority::Normal,
            explicit_workers,
            max_workers_cap: 1,
            memory_model: MemoryModel {
                base_mb,
                per_worker_mb: 100.0,
                is_cold_start: false,
                is_generic_cold_start: false,
                sample_count: 5,
            },
            locks: locks
                .iter()
                .map(|name| LockKey::try_new(*name).expect("valid lock key"))
                .collect(),
            generic_probe_match: false,
            origin: IngressOrigin::CliRun,
            deadline_sec: 900,
            enqueued_at: Duration::ZERO,
            last_wait_reason: None,
        }
    }

    fn parse_records(path: &Path) -> anyhow::Result<Vec<ShadowTraceRecord>> {
        let text = std::fs::read_to_string(path)?;
        text.lines()
            .map(|line| serde_json::from_str(line).map_err(anyhow::Error::from))
            .collect()
    }

    #[test]
    fn disabled_mode_creates_no_trace_or_file() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = HostConfig::default();
        assert!(ShadowTrace::start(None, &cfg)?.is_none());
        let args = DaemonArgs {
            socket: None,
            config: None,
            db: None,
            scheduler_trace: None,
            shadow_trace: None,
            reservation_shadow: None,
            reservation_shadow_profile: None,
        };
        let telemetry = DaemonTelemetry::start(&args, &cfg)?;
        assert!(telemetry.shadow_trace.is_none());
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn create_new_private_file_and_clean_end_footer() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("shadow-probe.jsonl");
        let cfg = HostConfig::default();
        let mut trace = ShadowTrace::start(Some(&path), &cfg)?.context("enabled shadow trace")?;
        assert!(
            ShadowTrace::start(Some(&path), &cfg).is_err(),
            "create_new must refuse an existing path"
        );
        let mut state = SchedulerState::new(pressure(14_000));
        state.enqueue(request(1, "s-clean", &[], Some(1), 500.0));
        let decisions = trace.decide(&mut state, &cfg, Duration::from_millis(10));
        assert!(matches!(
            decisions.as_slice(),
            [ScheduleDecision::Grant { .. }]
        ));
        trace.finish().await;

        let records = parse_records(&path)?;
        assert!(matches!(
            records.as_slice(),
            [
                ShadowTraceRecord::Header(_),
                ShadowTraceRecord::Step(_),
                ShadowTraceRecord::End {
                    steps: 1,
                    actual_outcomes: 0
                }
            ]
        ));
        let ShadowTraceRecord::Header(header) = &records[0] else {
            unreachable!();
        };
        assert_eq!(header.schema_version, SHADOW_TRACE_SCHEMA_VERSION);
        assert_eq!(header.source, ShadowTraceSource::Real);
        assert_eq!(header.config, cfg);
        let report = score_shadow_trace(std::fs::read(&path)?.as_slice())?;
        assert_eq!(report.status, ShadowScoreStatus::Complete);
        assert_eq!(report.source, ShadowTraceSource::Real);
        assert_eq!(report.evidence, Some(ShadowEvidenceClass::HypotheticalOnly));
        assert!(!report.measured_benefit);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&path)?.permissions().mode() & 0o077, 0);
        }
        Ok(())
    }

    fn record_waiting_steps(trace: &mut ShadowTrace, cfg: &HostConfig, count: usize) {
        let mut state = SchedulerState::new(pressure(14_000));
        state.enqueue(request(1, "s-bound", &[], None, 50_000.0));
        for index in 0..count {
            let now = Duration::from_millis(u64::try_from(index).unwrap_or(0) * 10);
            let _ = trace.decide(&mut state, cfg, now);
        }
    }

    #[tokio::test]
    async fn step_and_record_limits_finish_with_truncated_footer() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = HostConfig::default();
        let path = dir.path().join("step-limit.jsonl");
        let limits = TraceLimits {
            steps: 2,
            ..TraceLimits::default()
        };
        let mut trace = ShadowTrace::start_with_limits(&path, &cfg, limits)?;
        let mut state = SchedulerState::new(pressure(14_000));
        state.enqueue(request(1, "s-limit", &[], None, 9_500.0));
        for index in 0..4 {
            let _ = trace.decide(
                &mut state,
                &cfg,
                Duration::from_millis(u64::try_from(index).unwrap_or(0) * 10),
            );
        }
        trace.finish().await;
        let records = parse_records(&path)?;
        assert!(
            matches!(
                records.last(),
                Some(ShadowTraceRecord::Truncated {
                    steps: 2,
                    actual_outcomes: 0
                })
            ),
            "expected explicit truncated footer, got {records:?}"
        );
        let report = score_shadow_trace(std::fs::read(&path)?.as_slice())?;
        assert_eq!(report.status, ShadowScoreStatus::Incomplete);
        assert!(report.trace.is_none());

        let record_path = dir.path().join("record-limit.jsonl");
        let limits = TraceLimits {
            records: 3,
            ..TraceLimits::default()
        };
        let mut trace = ShadowTrace::start_with_limits(&record_path, &cfg, limits)?;
        record_waiting_steps(&mut trace, &cfg, 3);
        trace.finish().await;
        let records = parse_records(&record_path)?;
        assert!(matches!(
            records.as_slice(),
            [
                ShadowTraceRecord::Header(_),
                ShadowTraceRecord::Step(_),
                ShadowTraceRecord::Truncated { steps: 1, .. }
            ]
        ));
        Ok(())
    }

    #[tokio::test]
    async fn byte_limit_finish_with_truncated_footer() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = HostConfig::default();
        let reference_path = dir.path().join("reference.jsonl");
        let mut reference =
            ShadowTrace::start(Some(&reference_path), &cfg)?.context("enabled reference trace")?;
        record_waiting_steps(&mut reference, &cfg, 2);
        reference.finish().await;
        let reference_text = std::fs::read_to_string(&reference_path)?;
        let mut lengths = reference_text.lines().map(|line| line.len() + 1);
        let first_line = lengths.next().context("header line")?;
        let second_line = lengths.next().context("step line")?;

        let bounded_path = dir.path().join("byte-limit.jsonl");
        let limits = TraceLimits {
            bytes: u64::try_from(first_line + second_line + 129).context("limit")?,
            ..TraceLimits::default()
        };
        let mut bounded = ShadowTrace::start_with_limits(&bounded_path, &cfg, limits)?;
        record_waiting_steps(&mut bounded, &cfg, 2);
        bounded.finish().await;
        let records = parse_records(&bounded_path)?;
        assert!(
            matches!(
                records.as_slice(),
                [
                    ShadowTraceRecord::Header(_),
                    ShadowTraceRecord::Step(_),
                    ShadowTraceRecord::Truncated { steps: 1, .. }
                ]
            ),
            "expected byte bound to stop after one step: {records:?}"
        );
        let report = score_shadow_trace(std::fs::read(&bounded_path)?.as_slice())?;
        assert_eq!(report.status, ShadowScoreStatus::Incomplete);
        Ok(())
    }

    #[test]
    fn outcome_classes_map_to_shadow_actual_outcome_kinds() {
        assert_eq!(
            outcome_kind(OutcomeClass::Passed),
            ShadowActualOutcomeKind::Completed
        );
        for class in [
            OutcomeClass::TestFailure,
            OutcomeClass::InfraError,
            OutcomeClass::OomKilledSuspectedMemoryRegression,
            OutcomeClass::OomKilledEnvironmentalPressure,
            OutcomeClass::OomKilledUnknown,
            OutcomeClass::RunnerWorkerCrashHang,
            OutcomeClass::PortOrLockConflict,
        ] {
            assert_eq!(
                outcome_kind(class),
                ShadowActualOutcomeKind::Failed,
                "{class:?} must map to failed"
            );
        }
        assert_eq!(
            outcome_kind(OutcomeClass::Timeout),
            ShadowActualOutcomeKind::TimedOut
        );
        assert_eq!(
            outcome_kind(OutcomeClass::Cancelled),
            ShadowActualOutcomeKind::Cancelled
        );
    }

    #[tokio::test]
    async fn pending_outcome_attaches_to_next_step_and_covers_grant() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("outcome.jsonl");
        let cfg = HostConfig::default();
        let mut trace = ShadowTrace::start(Some(&path), &cfg)?.context("enabled trace")?;
        let mut state = SchedulerState::new(pressure(14_000));
        state.enqueue(request(1, "s-outcome", &[], Some(1), 500.0));
        let decisions = trace.decide(&mut state, &cfg, Duration::from_millis(10));
        let ScheduleDecision::Grant {
            request_id,
            lease_id,
            ..
        } = decisions.as_slice()[0].clone()
        else {
            panic!("expected a grant");
        };
        assert!(state.release_lease(&lease_id).is_some());
        trace.record_outcome(request_id, ShadowActualOutcomeKind::Completed);
        let later = Duration::from_millis(20);
        let _ = trace.decide(&mut state, &cfg, later);
        trace.finish().await;

        let records = parse_records(&path)?;
        let ShadowTraceRecord::Step(first) = &records[1] else {
            panic!("expected first step");
        };
        assert!(
            first.actual_outcomes.is_empty(),
            "grant itself must not be treated as an actual outcome"
        );
        let ShadowTraceRecord::Step(second) = &records[2] else {
            panic!("expected flush step");
        };
        assert_eq!(
            second.actual_outcomes,
            vec![ShadowActualOutcome {
                request_id,
                outcome: ShadowActualOutcomeKind::Completed
            }]
        );
        let report = score_shadow_trace(std::fs::read(&path)?.as_slice())?;
        assert_eq!(report.status, ShadowScoreStatus::Complete);
        assert_eq!(
            report.evidence,
            Some(ShadowEvidenceClass::ActualOutcomesCovered)
        );
        let summary = report.trace.context("complete summary")?;
        assert_eq!(summary.actual_outcomes.completed, 1);
        assert_eq!(summary.actual_outcomes.missing_granted_requests, 0);
        assert!(!report.measured_benefit);
        Ok(())
    }

    #[tokio::test]
    async fn recorded_steps_preserve_direct_decide_and_state() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("equivalence.jsonl");
        let cfg = HostConfig::default();
        let mut trace = ShadowTrace::start(Some(&path), &cfg)?.context("enabled trace")?;
        let mut base = SchedulerState::new(pressure(14_000));
        base.enqueue(request(1, "s-a", &["repo:build"], Some(1), 500.0));
        base.enqueue(request(2, "s-b", &["repo:build"], Some(1), 500.0));
        base.enqueue(request(3, "s-a", &[], Some(1), 400.0));
        let mut traced = base.clone();
        for index in 0..4 {
            let now = Duration::from_millis(u64::try_from(index).unwrap_or(0) * 100);
            let direct_decisions = decide(&mut base, &cfg, now);
            let traced_decisions = trace.decide(&mut traced, &cfg, now);
            assert_eq!(direct_decisions, traced_decisions);
            assert_eq!(
                serde_json::to_value(&base)?,
                serde_json::to_value(&traced)?,
                "telemetry must not mutate scheduler state"
            );
        }
        trace.finish().await;
        let records = parse_records(&path)?;
        assert!(
            records.len() >= 3,
            "queued workload must record trace steps: {records:?}"
        );
        let report = score_shadow_trace(std::fs::read(&path)?.as_slice())?;
        assert_eq!(report.status, ShadowScoreStatus::Complete);
        Ok(())
    }

    #[tokio::test]
    async fn actor_finish_report_records_mapped_outcome_without_raw_command() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("actor-shadow.jsonl");
        let cfg = HostConfig::default();
        let shadow = ShadowTrace::start(Some(&path), &cfg)?.context("enabled trace")?;
        let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
        let mut actor = new_actor(
            cfg.clone(),
            backend,
            pressure(14_000),
            Vec::new(),
            HashMap::new(),
            None,
            DaemonTelemetry {
                scheduler_trace: None,
                reservation_shadow: None,
                shadow_trace: Some(shadow),
            },
        );
        // This fixture starts after reconciliation, with no prior leases to recover.
        actor.reconcile_until = Duration::ZERO;
        let (wait_tx, mut rx) = mpsc::channel(4);
        actor.enqueue_request(EnqueuePayload {
            fingerprint: Fingerprint {
                repo_id: "fixture".into(),
                runner: "cargo".into(),
                subcommand: "raw-secret-command-arg".into(),
                normalized_target: "raw-secret-command-arg".into(),
            },
            session_id: "s-actor".into(),
            worktree_path: "/tmp/fixture".into(),
            git_tree_hash: None,
            raw_command: vec!["raw-secret-command-arg".into()],
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_mb_hint: None,
            deadline_sec: Some(30),
            locks: Vec::new(),
            origin: IngressOrigin::CliRun,
            client_identity: None,
            retried: false,
            wait_tx,
        });
        let DaemonMsg::Granted { lease_id, .. } = rx.try_recv().context("grant reply")? else {
            panic!("expected a grant");
        };
        let (reply, _reply_rx) = oneshot::channel();
        actor.finish_report(ReportPayload {
            lease_id: lease_id.clone(),
            duration_ms: 5,
            exit_code: Some(0),
            signal: None,
            peak_mb: Some(64),
            cgroup_peak_mb: None,
            launch_failed: false,
            client_cancelled: false,
            deadline_cpu: None,
            cpu_usage_usec: None,
            reclaim_confirmed: None,
            verified_git_tree_hash: None,
            cgroup_oom_kills: 0,
            cgroup_memory_high_events: 0,
            win32_job_memory_limit_hit: false,
            stderr_tail: String::new(),
            stdout_tail: String::new(),
            pressure_at_report: None,
            reply,
        });
        let shadow = actor
            .telemetry
            .shadow_trace
            .take()
            .context("shadow telemetry")?;
        shadow.finish().await;
        let content = std::fs::read_to_string(&path)?;
        assert!(!content.contains("raw-secret-command-arg"));
        let report = score_shadow_trace(content.as_bytes())?;
        assert_eq!(report.status, ShadowScoreStatus::Complete);
        assert_eq!(report.source, ShadowTraceSource::Real);
        assert_eq!(
            report.evidence,
            Some(ShadowEvidenceClass::ActualOutcomesCovered)
        );
        let summary = report.trace.context("complete summary")?;
        assert_eq!(summary.actual_outcomes.completed, 1);
        assert_eq!(summary.actual_outcomes.missing_granted_requests, 0);
        Ok(())
    }

    #[tokio::test]
    async fn reclaimed_lease_without_report_leaves_outcome_missing() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("reclaimed-shadow.jsonl");
        let cfg = HostConfig::default();
        let shadow = ShadowTrace::start(Some(&path), &cfg)?.context("enabled trace")?;
        let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
        let mut actor = new_actor(
            cfg.clone(),
            backend,
            pressure(14_000),
            Vec::new(),
            HashMap::new(),
            None,
            DaemonTelemetry {
                scheduler_trace: None,
                reservation_shadow: None,
                shadow_trace: Some(shadow),
            },
        );
        // This fixture starts after reconciliation, with no prior leases to recover.
        actor.reconcile_until = Duration::ZERO;
        let (wait_tx, mut rx) = mpsc::channel(4);
        actor.enqueue_request(EnqueuePayload {
            fingerprint: Fingerprint {
                repo_id: "fixture".into(),
                runner: "cargo".into(),
                subcommand: "test".into(),
                normalized_target: "all".into(),
            },
            session_id: "s-reclaimed".into(),
            worktree_path: "/tmp/fixture".into(),
            git_tree_hash: None,
            raw_command: Vec::new(),
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_mb_hint: None,
            deadline_sec: Some(30),
            locks: Vec::new(),
            origin: IngressOrigin::CliRun,
            client_identity: None,
            retried: false,
            wait_tx,
        });
        let DaemonMsg::Granted { lease_id, .. } = rx.try_recv().context("grant reply")? else {
            panic!("expected a grant");
        };
        actor
            .active
            .get_mut(&lease_id)
            .context("active meta")?
            .cancel_reason = Some("deadline exceeded".into());
        actor.finish_reclaimed_lease(&lease_id);
        let shadow = actor
            .telemetry
            .shadow_trace
            .take()
            .context("shadow telemetry")?;
        shadow.finish().await;
        let report = score_shadow_trace(std::fs::read(&path)?.as_slice())?;
        assert_eq!(report.status, ShadowScoreStatus::Complete);
        let summary = report.trace.context("complete summary")?;
        assert_eq!(summary.actual_outcomes.missing_granted_requests, 1);
        Ok(())
    }

    #[tokio::test]
    async fn reannounced_lease_without_request_id_may_remain_without_outcome() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("reannounce-shadow.jsonl");
        let cfg = HostConfig::default();
        let shadow = ShadowTrace::start(Some(&path), &cfg)?.context("enabled trace")?;
        let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
        let mut actor = new_actor(
            cfg.clone(),
            backend,
            pressure(14_000),
            Vec::new(),
            HashMap::new(),
            None,
            DaemonTelemetry {
                scheduler_trace: None,
                reservation_shadow: None,
                shadow_trace: Some(shadow),
            },
        );
        let lease_id = LeaseId::try_new("tc_reannounced_1")?;
        let (reply_tx, _reply_rx) = oneshot::channel();
        actor.handle_reannounce(
            &[tinycorgi_protocol::ReannouncedLease {
                lease_id: lease_id.clone(),
                fingerprint: Fingerprint {
                    repo_id: "fixture".into(),
                    runner: "cargo".into(),
                    subcommand: "test".into(),
                    normalized_target: "all".into(),
                },
                session_id: SessionId::try_new("s-reannounce")?,
                reservation_mb: 500,
                allocated_workers: 1,
                locks: Vec::new(),
                handle: tinycorgi_protocol::ContainmentHandle::ProcessGroup {
                    pgid: 1,
                    root_pid: 1,
                    start_time_ticks: 1,
                },
                started_at_unix_s: 0,
                deadline_sec: Some(30),
                retried: false,
            }],
            reply_tx,
        );
        actor.finish_reclaimed_lease(&lease_id);
        let shadow = actor
            .telemetry
            .shadow_trace
            .take()
            .context("shadow telemetry")?;
        shadow.finish().await;
        let report = score_shadow_trace(std::fs::read(&path)?.as_slice())?;
        assert_eq!(report.status, ShadowScoreStatus::Complete);
        let summary = report.trace.context("complete summary")?;
        assert_eq!(summary.actual_outcomes.observed, 0);
        assert_eq!(summary.actual_outcomes.missing_granted_requests, 0);
        Ok(())
    }
}

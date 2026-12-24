//! Diagnosis construction and outcome classification for reported executions.

use std::collections::{HashMap, VecDeque};

use tinycorgi_core::diagnostics::log_evidence;
use tinycorgi_core::estimator::{HistoricalRunSample, historical_p90_at};
use tinycorgi_core::scheduler::RunningLease;
use tinycorgi_protocol::diagnosis::ExecutionMeasurements;
use tinycorgi_protocol::{
    ContainmentHandle, DeadlineCpuWindow, DiagnosisPayload, Evidence, ExecutionSummary,
    Fingerprint, HostConfig, OutcomeClass, RecommendedAction, RecommendedActionType, SessionId,
};

use super::{ActiveMeta, ReportPayload, sanitize_session_id};

struct LeaseContext {
    allocated_workers: u32,
    reservation_mb: u64,
    session_id: SessionId,
    fingerprint: Fingerprint,
    forecast_mb: Option<u64>,
    memory_high_mb: Option<u64>,
    memory_max_mb: Option<u64>,
}

/// Builds the persisted diagnosis for a finished lease report.
pub(super) fn build_diagnosis(
    cfg: &HostConfig,
    history: &HashMap<Fingerprint, VecDeque<HistoricalRunSample>>,
    report: &ReportPayload,
    lease: Option<&RunningLease>,
    meta: Option<&ActiveMeta>,
) -> DiagnosisPayload {
    DiagnosisInput {
        cfg,
        history,
        report,
        lease,
        meta,
    }
    .build()
}

struct DiagnosisInput<'a> {
    cfg: &'a HostConfig,
    history: &'a HashMap<Fingerprint, VecDeque<HistoricalRunSample>>,
    report: &'a ReportPayload,
    lease: Option<&'a RunningLease>,
    meta: Option<&'a ActiveMeta>,
}

impl DiagnosisInput<'_> {
    fn build(&self) -> DiagnosisPayload {
        let context = self.lease_context();
        let mut evidence = Vec::new();
        let log_outcome = self.collect_initial_evidence(&mut evidence);
        let classification = self.classify(&context, &mut evidence, log_outcome);
        let recommended_action =
            diagnosis_action(classification, context.allocated_workers, &evidence);
        DiagnosisPayload {
            schema_version: 1,
            job_id: self.report.lease_id.clone(),
            execution: self.execution_summary(&context),
            session_id: context.session_id,
            fingerprint: context.fingerprint,
            classification,
            retried: self.meta.is_some_and(|meta| meta.retried),
            flaky_candidate: false,
            evidence,
            recommended_action,
        }
    }

    fn lease_context(&self) -> LeaseContext {
        LeaseContext {
            allocated_workers: self.lease.map_or(1, |l| l.allocated_workers),
            reservation_mb: self.lease.map_or(0, |l| l.reservation_mb),
            session_id: self
                .lease
                .map_or_else(|| sanitize_session_id("unknown"), |l| l.session_id.clone()),
            fingerprint: self.lease.map_or_else(
                || Fingerprint {
                    repo_id: "unknown".to_string(),
                    runner: "generic".to_string(),
                    subcommand: "exec".to_string(),
                    normalized_target: "default".to_string(),
                },
                |l| l.fingerprint.clone(),
            ),
            forecast_mb: self.meta.and_then(|m| m.forecast_mb),
            memory_high_mb: self.meta.and_then(|m| m.memory_high_mb),
            memory_max_mb: self.meta.and_then(|m| m.memory_max_mb),
        }
    }

    fn collect_initial_evidence(&self, evidence: &mut Vec<Evidence>) -> Option<OutcomeClass> {
        let report = self.report;
        if report.cgroup_oom_kills > 0 {
            evidence.push(Evidence::CgroupOomKill {
                count: report.cgroup_oom_kills,
                memory_high_events: report.cgroup_memory_high_events,
                memory_max_mb: self.meta.and_then(|m| m.memory_max_mb),
            });
        }
        if let Some(sig) = &report.signal {
            evidence.push(Evidence::SignalKill {
                signal: sig.clone(),
                exit_code: report.exit_code,
            });
        }
        if report.exit_code == Some(0) {
            return None;
        }
        let (stderr_outcome, stderr_matches) = log_evidence(&report.stderr_tail);
        let (stdout_outcome, stdout_matches) = log_evidence(&report.stdout_tail);
        evidence.extend(stderr_matches);
        for item in stdout_matches {
            if !evidence.contains(&item) {
                evidence.push(item);
            }
        }
        if stdout_outcome == Some(OutcomeClass::PortOrLockConflict) {
            stdout_outcome
        } else {
            stderr_outcome.or(stdout_outcome)
        }
    }

    fn classify(
        &self,
        context: &LeaseContext,
        evidence: &mut Vec<Evidence>,
        log_outcome: Option<OutcomeClass>,
    ) -> OutcomeClass {
        let report = self.report;
        let is_oom = report.cgroup_oom_kills > 0 || report.win32_job_memory_limit_hit;
        if is_oom {
            if report.win32_job_memory_limit_hit
                && let (Some(limit_mb), Some(peak_commit_mb)) =
                    (context.memory_max_mb, report.peak_mb)
            {
                evidence.push(Evidence::Win32JobMemoryLimit {
                    limit_mb,
                    peak_commit_mb,
                });
            }
            return self.classify_reported_oom(
                &context.fingerprint,
                context.allocated_workers,
                evidence,
            );
        }
        if let Some(reason) = self.meta.and_then(|m| m.cancel_reason.as_ref()) {
            return if reason.contains("deadline") {
                evidence.extend(deadline_cpu_evidence(report.deadline_cpu, self.meta));
                OutcomeClass::Timeout
            } else {
                OutcomeClass::Cancelled
            };
        }
        if report.client_cancelled {
            OutcomeClass::Cancelled
        } else if report.launch_failed && self.meta.is_some_and(|m| m.handle.is_none()) {
            evidence.push(Evidence::ContainedLaunchFailed);
            OutcomeClass::InfraError
        } else if report.exit_code == Some(0) {
            OutcomeClass::Passed
        } else {
            log_outcome.unwrap_or(OutcomeClass::TestFailure)
        }
    }

    fn classify_reported_oom(
        &self,
        fingerprint: &Fingerprint,
        workers: u32,
        evidence: &mut Vec<Evidence>,
    ) -> OutcomeClass {
        let report = self.report;
        let host_pressure = report
            .pressure_at_report
            .map(|(pressure, concurrent_managed_jobs)| {
                evidence.push(Evidence::HostPressureAtFailure {
                    mem_available_mb: pressure.mem_available_mb,
                    psi_memory_some_avg10: pressure.psi_memory_some_avg10,
                    psi_memory_full_avg10: pressure.psi_memory_full_avg10,
                    concurrent_managed_jobs,
                });
                pressure
                    .triggers_high_watermark(&self.cfg.pressure, self.cfg.host.memory_reserve_mb)
            });
        let peak_ratio = report.peak_mb.and_then(|observed_peak_mb| {
            let history: Vec<_> = self.history.get(fingerprint)?.iter().cloned().collect();
            let (historical_p90_mb, sample_count) = historical_p90_at(&history, workers)?;
            if sample_count < 3 || historical_p90_mb == 0 {
                return None;
            }
            let ratio_to_p90 = observed_peak_mb as f64 / historical_p90_mb as f64;
            evidence.push(Evidence::HistoricalComparison {
                observed_peak_mb,
                historical_p90_mb,
                sample_count,
                ratio_to_p90,
            });
            Some(ratio_to_p90)
        });
        classify_oom(peak_ratio, host_pressure)
    }

    fn execution_summary(&self, context: &LeaseContext) -> ExecutionSummary {
        let report = self.report;
        let meta = self.meta;
        ExecutionSummary {
            queue_ms: meta.and_then(|m| m.queue_ms),
            queue_reason: meta.and_then(|m| m.queue_reason.clone()),
            peak_mb: report.peak_mb.filter(|p| *p > 0),
            command: meta.map_or_else(Vec::new, ActiveMeta::redacted_command),
            cwd: meta.map_or_else(String::new, |m| m.worktree_path.clone()),
            allocated_workers: context.allocated_workers,
            explicit_workers: meta.and_then(|m| m.explicit_workers),
            forecast_mb: context.forecast_mb,
            reservation_mb: context.reservation_mb,
            memory_high_mb: context.memory_high_mb,
            memory_max_mb: context.memory_max_mb,
            measurements: execution_measurements(
                meta.and_then(|m| m.granted_mb),
                report.cpu_usage_usec,
                report.reclaim_confirmed,
            ),
            duration_ms: report.duration_ms,
            exit_code: report.exit_code,
            signal: report.signal.clone(),
        }
    }
}

fn execution_measurements(
    granted_mb: Option<u64>,
    cpu_usage_usec: Option<u64>,
    reclaim_confirmed: Option<bool>,
) -> Option<ExecutionMeasurements> {
    (granted_mb.is_some() || cpu_usage_usec.is_some() || reclaim_confirmed.is_some()).then_some(
        ExecutionMeasurements {
            granted_mb,
            cpu_usage_usec,
            reclaim_confirmed,
        },
    )
}

fn deadline_cpu_evidence(
    window: Option<DeadlineCpuWindow>,
    meta: Option<&ActiveMeta>,
) -> Option<Evidence> {
    let mut window = window?;
    let handle = meta?.handle.as_ref()?;
    // PSI accounting and userspace monotonic time can differ slightly on virtual machines.
    // Preserve CPU usage when the PSI counter exceeds the tolerated clock difference.
    let max_stall = window.elapsed_us.saturating_add(window.elapsed_us / 10);
    window.stall_us = match handle {
        ContainmentHandle::SystemdScope { .. } => {
            window.stall_us.filter(|stall| *stall <= max_stall)
        }
        ContainmentHandle::Win32Job { .. } => None,
        ContainmentHandle::ProcessGroup { .. } => return None,
    };
    (500_000..=10_000_000)
        .contains(&window.elapsed_us)
        .then_some(Evidence::DeadlineCpu { window })
}

fn diagnosis_action(
    classification: OutcomeClass,
    workers: u32,
    evidence: &[Evidence],
) -> RecommendedAction {
    let mut action = recommend_for_outcome(classification, workers);
    let message = evidence.iter().find_map(|item| match item {
        Evidence::DeadlineCpu { window } => deadline_cpu_guidance(*window),
        _ => None,
    });
    if let Some(message) = message {
        message.clone_into(&mut action.message);
    }
    if classification == OutcomeClass::OomKilledEnvironmentalPressure
        && evidence.iter().any(|item| {
            matches!(item, Evidence::HistoricalComparison { ratio_to_p90, .. } if *ratio_to_p90 >= 1.5)
        })
    {
        action.message.push_str(
            " Peak memory also reached at least 1.5× historical p90. Check recent allocation changes and compare peaks at the same worker count after pressure eases.",
        );
    }
    action
}

fn deadline_cpu_guidance(window: DeadlineCpuWindow) -> Option<&'static str> {
    match (window.usage_us, window.stall_us) {
        (_, Some(stall)) if stall >= window.elapsed_us / 5 => Some(
            "Workload exceeded its deadline and had sustained runnable CPU stalls. Check CPU quota or contention.",
        ),
        (usage, Some(stall))
            if usage <= window.elapsed_us / 100 && stall <= window.elapsed_us / 100 =>
        {
            Some(
                "Workload exceeded its deadline with little CPU activity or runnable CPU stall. Check blocking I/O or a hung runner.",
            )
        }
        _ => None,
    }
}

fn classify_oom(peak_ratio: Option<f64>, host_pressure_high: Option<bool>) -> OutcomeClass {
    match (peak_ratio, host_pressure_high) {
        (Some(ratio), _) if ratio < 1.5 => OutcomeClass::OomKilledEnvironmentalPressure,
        (Some(_), Some(true)) => OutcomeClass::OomKilledEnvironmentalPressure,
        (Some(_), Some(false)) => OutcomeClass::OomKilledSuspectedMemoryRegression,
        _ => OutcomeClass::OomKilledUnknown,
    }
}

fn recommend_for_outcome(outcome: OutcomeClass, workers: u32) -> RecommendedAction {
    match outcome {
        OutcomeClass::OomKilledSuspectedMemoryRegression => RecommendedAction {
            action_type: RecommendedActionType::InspectCodeForMemoryLeak,
            suggested_workers: Some(1),
            suggested_locks: Vec::new(),
            message: "Memory peak exceeded 1.5x historical p90; inspect recent memory allocations."
                .to_string(),
        },
        OutcomeClass::OomKilledEnvironmentalPressure if workers <= 1 => RecommendedAction {
            action_type: RecommendedActionType::None,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message: "The workload is already at the minimum worker count. Wait for memory pressure to ease or check the effective memory limit before retrying.".into(),
        },
        OutcomeClass::OomKilledUnknown if workers <= 1 => RecommendedAction {
            action_type: RecommendedActionType::None,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message: "The workload is already at the minimum worker count. Review the OOM evidence and compare it with prior runs before retrying.".into(),
        },
        OutcomeClass::OomKilledEnvironmentalPressure | OutcomeClass::OomKilledUnknown => {
            let reduced = workers / 2;
            RecommendedAction {
                action_type: RecommendedActionType::RetryWithFewerWorkers,
                suggested_workers: Some(reduced),
                suggested_locks: Vec::new(),
                message: format!(
                    "Containment recorded a memory limit event. Retry with fewer workers ({reduced})."
                ),
            }
        }
        OutcomeClass::PortOrLockConflict => RecommendedAction {
            action_type: RecommendedActionType::AddScopedLock,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message: "A port or lock conflict was reported. Identify the shared resource and use a scoped lock for it.".into(),
        },
        OutcomeClass::RunnerWorkerCrashHang => RecommendedAction {
            action_type: RecommendedActionType::IsolateWorkerFailure,
            suggested_workers: Some(1),
            suggested_locks: Vec::new(),
            message: "The runner reported a worker crash. Run without worker parallelism to isolate the failure.".into(),
        },
        OutcomeClass::Timeout => RecommendedAction {
            action_type: RecommendedActionType::CheckDeadlockOrHang,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message:
                "Workload exceeded lease deadline; inspect for deadlocks or increase deadline."
                    .to_string(),
        },
        _ => RecommendedAction {
            action_type: RecommendedActionType::None,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message: String::new(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Evidence, OutcomeClass, RecommendedActionType, classify_oom, deadline_cpu_guidance,
        diagnosis_action, execution_measurements, recommend_for_outcome,
    };
    use tinycorgi_protocol::DeadlineCpuWindow;

    #[test]
    fn measurements_do_not_invent_missing_or_recovered_grants() {
        assert_eq!(execution_measurements(None, None, None), None);
        let recovered = execution_measurements(None, Some(0), Some(false))
            .expect("reported CPU and reclaim remain measurable");
        assert_eq!(recovered.granted_mb, None);
        assert_eq!(recovered.cpu_usage_usec, Some(0));
        assert_eq!(recovered.reclaim_confirmed, Some(false));
        let granted = execution_measurements(Some(256), None, None)
            .expect("a granted lease records its initial reservation");
        assert_eq!(granted.granted_mb, Some(256));
        assert_eq!(granted.cpu_usage_usec, None);
        assert_eq!(granted.reclaim_confirmed, None);
    }

    #[test]
    fn pressure_and_large_peak_prompt_both_checks() {
        let outcome = OutcomeClass::OomKilledEnvironmentalPressure;
        for ratio in [1.49, 1.5, 4.46] {
            let comparison = Evidence::HistoricalComparison {
                observed_peak_mb: (100.0 * ratio) as u64,
                historical_p90_mb: 100,
                sample_count: 3,
                ratio_to_p90: ratio,
            };
            let action = diagnosis_action(outcome, 1, &[comparison]);
            assert!(action.message.contains("pressure"));
            assert_eq!(action.message.contains("allocation changes"), ratio >= 1.5);
            assert_eq!(action.suggested_workers, None);
        }
    }

    #[test]
    fn timeout_guidance_requires_cpu_evidence_for_its_specific_claim() {
        let idle = DeadlineCpuWindow {
            elapsed_us: 2_000_000,
            usage_us: 10_000,
            stall_us: Some(0),
        };
        assert!(
            deadline_cpu_guidance(idle)
                .is_some_and(|message| message.contains("little CPU activity"))
        );
        let starved = DeadlineCpuWindow {
            stall_us: Some(800_000),
            ..idle
        };
        assert!(
            deadline_cpu_guidance(starved)
                .is_some_and(|message| message.contains("runnable CPU stalls"))
        );
        assert_eq!(
            deadline_cpu_guidance(DeadlineCpuWindow {
                stall_us: None,
                ..idle
            }),
            None
        );
        assert_eq!(
            deadline_cpu_guidance(DeadlineCpuWindow {
                usage_us: 1_900_000,
                ..idle
            }),
            None
        );
    }

    #[test]
    fn oom_worker_recommendation_requires_a_smaller_allocation() {
        for (outcome, guidance) in [
            (
                OutcomeClass::OomKilledEnvironmentalPressure,
                "effective memory limit",
            ),
            (OutcomeClass::OomKilledUnknown, "OOM evidence"),
        ] {
            for workers in [0, 1] {
                let action = recommend_for_outcome(outcome, workers);
                assert_eq!(action.action_type, RecommendedActionType::None);
                assert_eq!(action.suggested_workers, None);
                assert!(action.message.contains(guidance));
            }
            for workers in [2, 3, 4, u32::MAX] {
                let action = recommend_for_outcome(outcome, workers);
                assert_eq!(
                    action.action_type,
                    RecommendedActionType::RetryWithFewerWorkers
                );
                assert_eq!(action.suggested_workers, Some(workers / 2));
            }
        }
    }

    #[test]
    fn oom_regression_requires_baseline_and_normal_host_pressure() {
        assert_eq!(
            classify_oom(Some(1.5), Some(false)),
            OutcomeClass::OomKilledSuspectedMemoryRegression
        );
        assert_eq!(
            classify_oom(Some(2.0), Some(true)),
            OutcomeClass::OomKilledEnvironmentalPressure
        );
        assert_eq!(
            classify_oom(Some(1.2), Some(false)),
            OutcomeClass::OomKilledEnvironmentalPressure
        );
        assert_eq!(
            classify_oom(Some(2.0), None),
            OutcomeClass::OomKilledUnknown
        );
        assert_eq!(
            classify_oom(None, Some(false)),
            OutcomeClass::OomKilledUnknown
        );
    }
}

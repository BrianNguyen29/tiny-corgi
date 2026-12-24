//! Opt-in single retry for an environmentally pressured OOM kill (`docs/DIAGNOSTICS.md` §5).
//!
//! The retry is admissible only when the daemon already classified and released the original
//! lease, the caller opted in through `policy.retry_on`, the adapters really narrow the command's
//! parallelism, and the original lease's remaining deadline still covers a queue reserve plus a
//! usable workload window.

use std::time::{Duration, Instant};

use tinycorgi_core::adapters::{AdapterCapabilities, InspectedCommand, RunnerKind, shape_command};
use tinycorgi_protocol::{DiagnosisPayload, Evidence, OutcomeClass};

/// Queue interval reserved inside the original budget so a later grant cannot outlive that budget.
pub(super) const RETRY_QUEUE_RESERVE: Duration = Duration::from_secs(5);
/// Shortest workload window worth starting; matches the daemon's `10s` minimum runtime limit.
pub(super) const RETRY_MIN_WORKLOAD: Duration = Duration::from_secs(10);

/// Worker cap and timing for the single retry of an environmentally OOM-killed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RetryPlan {
    /// Worker cap requested so the daemon never allocates more than `W / 2` for the retry.
    pub max_workers_cap: u32,
    /// Runtime limit requested for the retry lease, enforced by the daemon from grant time.
    pub deadline_sec: u64,
    /// Longest queue wait tolerated before the retry is abandoned.
    pub queue_reserve: Duration,
    /// Wall-clock instant where the original lease's deadline ends.
    pub budget_end: Instant,
}

impl RetryPlan {
    /// Returns the original budget still available, or zero once it has elapsed.
    pub fn remaining_budget(&self, now: Instant) -> Duration {
        self.budget_end.saturating_duration_since(now)
    }

    /// Returns `true` when a granted lease ends no later than the original lease's deadline.
    ///
    /// The daemon enforces `granted_sec` from grant time, so a grant that outlives the original
    /// budget would let the retry run past the deadline the caller already paid for.
    pub fn grant_fits_budget(&self, granted_sec: u64, now: Instant) -> bool {
        Duration::from_secs(granted_sec) <= self.remaining_budget(now)
    }
}

/// Facts about the finished attempt that the retry decision is derived from.
#[derive(Debug, Clone, Copy)]
pub(super) struct RetryInputs<'a> {
    /// Arguments the caller originally passed to the runner.
    pub requested_args: &'a [String],
    /// Adapter capabilities probed for this invocation.
    pub caps: AdapterCapabilities,
    /// Workers the daemon granted to the original attempt.
    pub granted_workers: u32,
    /// Instant where the original lease's granted deadline ends.
    pub deadline: Instant,
    /// Observation instant for the remaining-budget check.
    pub now: Instant,
}

/// Decides whether one opt-in retry may follow a classified attempt.
///
/// The daemon's own diagnosis authorizes the retry, so every input is evidence it already
/// returned; `run_managed` calls this once, which keeps the retry single-shot by construction.
pub(super) fn plan_retry(
    retry_on: &[String],
    inspected: &InspectedCommand,
    diagnosis: &DiagnosisPayload,
    inputs: RetryInputs<'_>,
) -> Option<RetryPlan> {
    let classification = diagnosis.classification;
    if classification != OutcomeClass::OomKilledEnvironmentalPressure
        || !retry_on
            .iter()
            .any(|entry| entry == classification.as_str())
        || inputs.granted_workers <= 1
    {
        return None;
    }
    // Environmental pressure is an OOM class: without a kernel or Job Object OOM record the class
    // label alone is not evidence enough to authorize another run.
    if !diagnosis.evidence.iter().any(is_oom_evidence) {
        return None;
    }
    // Only a runner whose adapter narrows parallelism can act on a smaller worker count.
    if inspected.runner == RunnerKind::Generic || inspected.passthrough {
        return None;
    }
    // Explicit numbers, adaptive selectors (`-n auto`), serial toggles, and worker environment
    // controls all keep the caller's own parallelism; narrowing it would rewrite their intent.
    if inspected.worker_control_present || inspected.explicit_workers.is_some() {
        return None;
    }
    let retry_workers = (inputs.granted_workers / 2).max(1);
    if !shaping_adapts(
        inspected,
        inputs.requested_args,
        inputs.granted_workers,
        retry_workers,
        inputs.caps,
    ) {
        return None;
    }

    let remaining = inputs.deadline.saturating_duration_since(inputs.now);
    let reserved = remaining.checked_sub(RETRY_QUEUE_RESERVE)?;
    if reserved < RETRY_MIN_WORKLOAD {
        return None;
    }
    Some(RetryPlan {
        max_workers_cap: retry_workers,
        deadline_sec: reserved.as_secs(),
        queue_reserve: RETRY_QUEUE_RESERVE,
        budget_end: inputs.deadline,
    })
}

/// Returns `true` when the daemon recorded a kernel or Job Object OOM event.
fn is_oom_evidence(evidence: &Evidence) -> bool {
    matches!(
        evidence,
        Evidence::CgroupOomKill { .. } | Evidence::Win32JobMemoryLimit { .. }
    )
}

/// Returns `true` when the adapters really reshape this invocation for the smaller worker count.
///
/// A pytest run without xdist, a runner subcommand that ignores `--jobs`, and unadapted commands
/// shape identically at both counts, so a "retry" at half the workers would repeat the same run.
fn shaping_adapts(
    inspected: &InspectedCommand,
    requested_args: &[String],
    granted_workers: u32,
    retry_workers: u32,
    caps: AdapterCapabilities,
) -> bool {
    let granted = shape_command(inspected, requested_args, granted_workers, "tc_probe", caps);
    let retry = shape_command(inspected, requested_args, retry_workers, "tc_probe", caps);
    // `TINYCORGI_WORKERS` mirrors the lease count in both shapes and proves nothing on its own.
    let mut granted_env = granted.env_overrides;
    let mut retry_env = retry.env_overrides;
    granted_env.remove("TINYCORGI_WORKERS");
    retry_env.remove("TINYCORGI_WORKERS");
    granted.args != retry.args || granted_env != retry_env
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use tinycorgi_core::adapters::inspect_command;
    use tinycorgi_protocol::{
        ExecutionSummary, Fingerprint, LeaseId, RecommendedAction, RecommendedActionType, SessionId,
    };

    use super::*;

    fn inspected(program: &str, args: &[&str]) -> (InspectedCommand, Vec<String>) {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_string()).collect();
        (inspect_command(Path::new(program), &args), args)
    }

    fn diagnosis(classification: OutcomeClass, evidence: Vec<Evidence>) -> DiagnosisPayload {
        DiagnosisPayload {
            schema_version: 1,
            job_id: LeaseId::try_new("tc_retry_probe").expect("lease"),
            session_id: SessionId::try_new("s_retry").expect("session"),
            fingerprint: Fingerprint {
                repo_id: "r_retry".to_string(),
                runner: "cargo".to_string(),
                subcommand: "test".to_string(),
                normalized_target: "default".to_string(),
            },
            execution: ExecutionSummary {
                queue_ms: None,
                queue_reason: None,
                peak_mb: None,
                command: vec!["cargo".to_string(), "test".to_string()],
                cwd: "/tmp/repo".to_string(),
                allocated_workers: 4,
                explicit_workers: None,
                forecast_mb: None,
                reservation_mb: 512,
                memory_high_mb: None,
                memory_max_mb: None,
                measurements: None,
                duration_ms: 10,
                exit_code: Some(137),
                signal: None,
            },
            classification,
            retried: false,
            flaky_candidate: false,
            evidence,
            recommended_action: RecommendedAction {
                action_type: RecommendedActionType::None,
                suggested_workers: None,
                suggested_locks: Vec::new(),
                message: String::new(),
            },
        }
    }

    fn oom_evidence() -> Vec<Evidence> {
        vec![Evidence::CgroupOomKill {
            count: 1,
            memory_high_events: 3,
            memory_max_mb: Some(1024),
        }]
    }

    fn policy(class: &str) -> Vec<String> {
        vec![class.to_string()]
    }

    fn inputs(args: &[String], granted_workers: u32, remaining: Duration) -> RetryInputs<'_> {
        let now = Instant::now();
        RetryInputs {
            requested_args: args,
            caps: AdapterCapabilities::default(),
            granted_workers,
            deadline: now + remaining,
            now,
        }
    }

    fn environmental(evidence: Vec<Evidence>) -> DiagnosisPayload {
        diagnosis(OutcomeClass::OomKilledEnvironmentalPressure, evidence)
    }

    #[test]
    fn empty_policy_never_retries() {
        let (inspected, args) = inspected("cargo", &["test"]);
        let plan = plan_retry(
            &[],
            &inspected,
            &environmental(oom_evidence()),
            inputs(&args, 4, Duration::from_secs(600)),
        );
        assert_eq!(plan, None, "retry_on = [] must stay a no-op");
    }

    #[test]
    fn only_confirmed_environmental_pressure_is_eligible() {
        let (inspected, args) = inspected("cargo", &["test"]);
        for class in [
            OutcomeClass::OomKilledSuspectedMemoryRegression,
            OutcomeClass::OomKilledUnknown,
            OutcomeClass::Timeout,
            OutcomeClass::TestFailure,
            OutcomeClass::Passed,
        ] {
            let plan = plan_retry(
                &policy("OomKilled.EnvironmentalPressure"),
                &inspected,
                &diagnosis(class, oom_evidence()),
                inputs(&args, 4, Duration::from_secs(600)),
            );
            assert_eq!(plan, None, "{class:?} must not trigger a retry");
        }
    }

    #[test]
    fn environmental_pressure_without_oom_evidence_is_not_retried() {
        let (inspected, args) = inspected("cargo", &["test"]);
        let plan = plan_retry(
            &policy("OomKilled.EnvironmentalPressure"),
            &inspected,
            &environmental(Vec::new()),
            inputs(&args, 4, Duration::from_secs(600)),
        );
        assert_eq!(plan, None, "the class label alone is not OOM evidence");
    }

    #[test]
    fn policy_must_name_the_environmental_pressure_class() {
        let (inspected, args) = inspected("cargo", &["test"]);
        let plan = plan_retry(
            &policy("OomKilled.Unknown"),
            &inspected,
            &environmental(oom_evidence()),
            inputs(&args, 4, Duration::from_secs(600)),
        );
        assert_eq!(plan, None, "policy must opt into this exact class");
    }

    #[test]
    fn retry_worker_cap_is_half_the_granted_count_floored_at_one() {
        let (inspected, args) = inspected("cargo", &["test"]);
        for (granted, expected) in [(8, 4), (5, 2), (3, 1), (2, 1)] {
            let plan = plan_retry(
                &policy("OomKilled.EnvironmentalPressure"),
                &inspected,
                &environmental(oom_evidence()),
                inputs(&args, granted, Duration::from_secs(600)),
            )
            .expect("eligible");
            assert_eq!(plan.max_workers_cap, expected, "granted W={granted}");
        }
    }

    #[test]
    fn single_worker_grants_are_not_retried() {
        let (inspected, args) = inspected("cargo", &["test"]);
        let plan = plan_retry(
            &policy("OomKilled.EnvironmentalPressure"),
            &inspected,
            &environmental(oom_evidence()),
            inputs(&args, 1, Duration::from_secs(600)),
        );
        assert_eq!(plan, None, "W=1 has no narrower shape to retry");
    }

    #[test]
    fn unknown_runner_without_adapter_shaping_is_not_retried() {
        let (inspected, args) = inspected("./custom-runner", &["--parallel", "4"]);
        let plan = plan_retry(
            &policy("OomKilled.EnvironmentalPressure"),
            &inspected,
            &environmental(oom_evidence()),
            inputs(&args, 4, Duration::from_secs(600)),
        );
        assert_eq!(plan, None, "generic commands are never reshaped");
    }

    #[test]
    fn caller_worker_controls_block_the_retry() {
        for (program, argv) in [
            ("cargo", vec!["test", "--jobs", "4"]),
            ("cargo", vec!["nextest", "run", "-j", "4"]),
            ("pytest", vec!["-n", "4"]),
            ("pytest", vec!["-n", "auto"]),
            ("pytest", vec!["-n", "0"]),
            ("jest", vec!["--maxWorkers=4"]),
            ("go", vec!["test", "-p", "4"]),
        ] {
            let (inspected, args) = inspected(program, &argv);
            let plan = plan_retry(
                &policy("OomKilled.EnvironmentalPressure"),
                &inspected,
                &environmental(oom_evidence()),
                inputs(&args, 4, Duration::from_secs(600)),
            );
            assert_eq!(plan, None, "{program} {argv:?} keeps caller parallelism");
        }
    }

    #[test]
    fn adaptive_runner_without_worker_control_is_retried() {
        let (inspected, args) = inspected("cargo", &["test"]);
        let plan = plan_retry(
            &policy("OomKilled.EnvironmentalPressure"),
            &inspected,
            &environmental(oom_evidence()),
            inputs(&args, 4, Duration::from_secs(600)),
        )
        .expect("cargo test is adapter-shaped");
        assert_eq!(plan.max_workers_cap, 2);
        assert_eq!(
            plan.deadline_sec, 595,
            "queue reserve stays outside the limit"
        );
    }

    #[test]
    fn pytest_without_xdist_is_not_retried() {
        let (inspected, args) = inspected("pytest", &["tests"]);
        let now = Instant::now();
        let plan = plan_retry(
            &policy("OomKilled.EnvironmentalPressure"),
            &inspected,
            &environmental(oom_evidence()),
            RetryInputs {
                requested_args: &args,
                caps: AdapterCapabilities {
                    pytest_xdist_available: false,
                },
                granted_workers: 4,
                deadline: now + Duration::from_secs(600),
                now,
            },
        );
        assert_eq!(
            plan, None,
            "a missing xdist plugin cannot narrow the run, so a retry would repeat it"
        );
    }

    #[test]
    fn adapted_runner_subcommand_without_worker_shaping_is_not_retried() {
        // `cargo install` never receives a worker count or job environment, so a smaller
        // "retry" would run exactly the same command again.
        let (inspected, args) = inspected("cargo", &["install", "ripgrep"]);
        let plan = plan_retry(
            &policy("OomKilled.EnvironmentalPressure"),
            &inspected,
            &environmental(oom_evidence()),
            inputs(&args, 4, Duration::from_secs(600)),
        );
        assert_eq!(plan, None);
    }

    #[test]
    fn insufficient_remaining_deadline_skips_the_retry() {
        let (inspected, args) = inspected("cargo", &["test"]);
        for remaining in [
            Duration::ZERO,
            Duration::from_secs(10),
            (RETRY_QUEUE_RESERVE + RETRY_MIN_WORKLOAD)
                .checked_sub(Duration::from_secs(1))
                .expect("reserve exceeds one second"),
        ] {
            let plan = plan_retry(
                &policy("OomKilled.EnvironmentalPressure"),
                &inspected,
                &environmental(oom_evidence()),
                inputs(&args, 4, remaining),
            );
            assert_eq!(
                plan, None,
                "remaining {remaining:?} cannot cover queue + workload"
            );
        }
    }

    #[test]
    fn granted_retry_lease_must_fit_the_original_budget() {
        let start = Instant::now();
        let plan = RetryPlan {
            max_workers_cap: 2,
            deadline_sec: 40,
            queue_reserve: RETRY_QUEUE_RESERVE,
            budget_end: start + Duration::from_secs(60),
        };
        assert!(plan.grant_fits_budget(40, start + Duration::from_secs(15)));
        assert!(
            !plan.grant_fits_budget(40, start + Duration::from_secs(25)),
            "a grant ending after the original deadline must not start a workload"
        );
        assert!(!plan.grant_fits_budget(20, start + Duration::from_secs(120)));
    }
}

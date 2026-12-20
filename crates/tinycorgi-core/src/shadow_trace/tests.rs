use super::*;
use crate::estimator::MemoryModel;
use crate::scheduler::{HostPressureSample, QueuedRequest};
use crate::scheduler_trace::{
    SCHEMA_VERSION as SCHEDULER_TRACE_SCHEMA_VERSION, TraceHeader,
    TraceRecord as SchedulerTraceRecord, TraceStep,
};
use tinycorgi_protocol::{Fingerprint, IngressOrigin, LockKey, Priority};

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
        max_workers_cap: 8,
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

fn header_record(source: ShadowTraceSource) -> ShadowTraceRecord {
    ShadowTraceRecord::Header(Box::new(ShadowTraceHeader {
        schema_version: SHADOW_TRACE_SCHEMA_VERSION,
        source,
        config: HostConfig::default(),
        description: Some("unit fixture".into()),
    }))
}

fn make_step(
    index: usize,
    now: Duration,
    state: &SchedulerState,
    cfg: &HostConfig,
    actual_outcomes: Vec<ShadowActualOutcome>,
) -> (ShadowTraceStep, SchedulerState) {
    let mut post = state.clone();
    let decisions = decide(&mut post, cfg, now);
    (
        ShadowTraceStep {
            step: index,
            now,
            state: state.clone(),
            decisions,
            actual_outcomes,
        },
        post,
    )
}

fn jsonl(records: &[ShadowTraceRecord]) -> String {
    let mut out = String::new();
    for record in records {
        out.push_str(&serde_json::to_string(record).expect("serialize record"));
        out.push('\n');
    }
    out
}

fn trace_from_steps(source: ShadowTraceSource, steps: Vec<ShadowTraceStep>) -> String {
    let actual = steps
        .iter()
        .map(|step| step.actual_outcomes.len())
        .sum::<usize>();
    let count = steps.len();
    let mut records = vec![header_record(source)];
    records.extend(
        steps
            .into_iter()
            .map(|step| ShadowTraceRecord::Step(Box::new(step))),
    );
    records.push(ShadowTraceRecord::End {
        steps: count,
        actual_outcomes: actual,
    });
    jsonl(&records)
}

fn shadow_scenario() -> Vec<ShadowTraceStep> {
    let cfg = HostConfig::default();
    let mut state = SchedulerState::new(pressure(14_000));
    state.enqueue(request(1, "s-lock", &["repo:build"], None, 500.0));
    state.enqueue(request(2, "s-lock", &[], Some(2), 500.0));
    state.enqueue(request(3, "s-ram", &[], None, 500.0));
    state.enqueue(request(4, "s-ram", &[], None, 50_000.0));
    let (step0, post0) = make_step(0, Duration::ZERO, &state, &cfg, Vec::new());
    let (step1, _) = make_step(1, Duration::from_secs(1), &post0, &cfg, Vec::new());
    vec![step0, step1]
}

fn limit_error_for(input: &str, limits: &ShadowTraceLimits) -> String {
    score_shadow_trace_with_limits(input.as_bytes(), limits)
        .expect_err("expected limit error")
        .to_string()
}

#[test]
fn round_trip_and_deterministic_hypothetical_report() -> Result<(), ShadowTraceError> {
    let steps = shadow_scenario();
    let input = trace_from_steps(ShadowTraceSource::Synthetic, steps.clone());
    let first = score_shadow_trace(input.as_bytes())?;
    let second = score_shadow_trace(input.as_bytes())?;
    assert_eq!(
        first, second,
        "scoring the same trace must be deterministic"
    );
    assert_eq!(first.status, ShadowScoreStatus::Complete);
    assert_eq!(first.source, ShadowTraceSource::Synthetic);
    assert_eq!(first.input_format, ShadowInputFormat::ShadowTraceV1);
    assert_eq!(first.evidence, Some(ShadowEvidenceClass::HypotheticalOnly));
    assert!(
        !first.measured_benefit,
        "hypothetical grants are not benefit"
    );
    assert_eq!(first.reasons, Vec::<String>::new());

    let summary = first.trace.as_ref().expect("complete trace summary");
    assert_eq!(summary.steps, 2);
    assert_eq!(summary.shadow.candidate_observations, 2);
    assert_eq!(summary.shadow.grant_observations, 1);
    assert_eq!(summary.shadow.wait_observations, 1);
    assert_eq!(summary.shadow.hypothetical_grant_workers_total, 2);
    assert_eq!(summary.shadow.hypothetical_reserved_mb_total, 805);
    assert_eq!(summary.actual_outcomes.observed, 0);
    assert_eq!(
        summary.fairness.classification,
        ShadowFairnessClass::Balanced
    );
    assert_eq!(
        summary.starvation.classification,
        ShadowStarvationClass::Inconclusive
    );

    for record in jsonl(&[header_record(ShadowTraceSource::Real)]).lines() {
        let decoded: ShadowTraceRecord =
            serde_json::from_str(record).map_err(|error| invalid_json(1, error.to_string()))?;
        let json =
            serde_json::to_string(&decoded).map_err(|error| invalid_json(1, error.to_string()))?;
        assert_eq!(json, record, "record JSON round trip must be stable");
    }
    let first_json =
        serde_json::to_string(&first).map_err(|error| invalid_json(1, error.to_string()))?;
    let second_json =
        serde_json::to_string(&second).map_err(|error| invalid_json(1, error.to_string()))?;
    assert_eq!(first_json, second_json);
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn lifecycle_and_version_errors_are_fail_closed() {
    let empty = score_shadow_trace(&b""[..]).expect_err("empty trace");
    assert_eq!(empty, ShadowTraceError::Empty);

    let steps = shadow_scenario();
    let input = trace_from_steps(ShadowTraceSource::Synthetic, steps.clone());
    let lines: Vec<&str> = input.lines().collect();

    let first_not_header = format!("{}\n{}\n", lines[1], lines.last().expect("footer"));
    let error = score_shadow_trace(first_not_header.as_bytes()).expect_err("header required");
    assert!(
        error
            .to_string()
            .contains("first record must be a shadow trace header")
    );

    let mut bad_header = header_record(ShadowTraceSource::Synthetic);
    let ShadowTraceRecord::Header(header) = &mut bad_header else {
        unreachable!("header record");
    };
    header.schema_version = SHADOW_TRACE_SCHEMA_VERSION + 1;
    let versioned = jsonl(&[
        bad_header,
        ShadowTraceRecord::End {
            steps: 0,
            actual_outcomes: 0,
        },
    ]);
    let error = score_shadow_trace(versioned.as_bytes()).expect_err("version mismatch");
    assert!(
        error
            .to_string()
            .contains("unsupported shadow trace schema version 2")
    );

    let duplicate_header = jsonl(&[
        header_record(ShadowTraceSource::Synthetic),
        header_record(ShadowTraceSource::Synthetic),
        ShadowTraceRecord::End {
            steps: 0,
            actual_outcomes: 0,
        },
    ]);
    let error = score_shadow_trace(duplicate_header.as_bytes()).expect_err("duplicate header");
    assert!(error.to_string().contains("duplicate shadow trace header"));

    let mut missing_footer = vec![header_record(ShadowTraceSource::Synthetic)];
    missing_footer.extend(
        steps
            .iter()
            .cloned()
            .map(|step| ShadowTraceRecord::Step(Box::new(step))),
    );
    let error = score_shadow_trace(jsonl(&missing_footer).as_bytes()).expect_err("missing footer");
    assert!(error.to_string().contains("missing terminal footer"));

    let mut wrong_count = vec![header_record(ShadowTraceSource::Synthetic)];
    wrong_count.extend(
        steps
            .iter()
            .cloned()
            .map(|step| ShadowTraceRecord::Step(Box::new(step))),
    );
    wrong_count.push(ShadowTraceRecord::End {
        steps: 1,
        actual_outcomes: 0,
    });
    let error = score_shadow_trace(jsonl(&wrong_count).as_bytes()).expect_err("step count");
    assert!(error.to_string().contains("footer counts 1 steps"));

    let wrong_actual = jsonl(&[
        header_record(ShadowTraceSource::Synthetic),
        ShadowTraceRecord::End {
            steps: 0,
            actual_outcomes: 1,
        },
    ]);
    let error = score_shadow_trace(wrong_actual.as_bytes()).expect_err("actual count");
    assert!(
        error
            .to_string()
            .contains("footer counts 1 actual outcomes")
    );

    let after_footer = jsonl(&[
        header_record(ShadowTraceSource::Synthetic),
        ShadowTraceRecord::End {
            steps: 0,
            actual_outcomes: 0,
        },
        ShadowTraceRecord::End {
            steps: 0,
            actual_outcomes: 0,
        },
    ]);
    let error = score_shadow_trace(after_footer.as_bytes()).expect_err("record after footer");
    assert!(
        error
            .to_string()
            .contains("record after terminal shadow trace footer")
    );

    let malformed = format!(
        "{}\n{{not-json}}\n",
        jsonl(&[header_record(ShadowTraceSource::Synthetic)])
    );
    let error = score_shadow_trace(malformed.as_bytes()).expect_err("malformed JSON");
    assert!(error.to_string().contains("invalid JSON"));

    let invalid_config = jsonl(&[
        ShadowTraceRecord::Header(Box::new(ShadowTraceHeader {
            schema_version: SHADOW_TRACE_SCHEMA_VERSION,
            source: ShadowTraceSource::Synthetic,
            config: {
                let mut cfg = HostConfig::default();
                cfg.host.max_managed_memory_pct = 0;
                cfg
            },
            description: None,
        })),
        ShadowTraceRecord::End {
            steps: 0,
            actual_outcomes: 0,
        },
    ]);
    let error = score_shadow_trace(invalid_config.as_bytes()).expect_err("invalid config");
    assert!(
        error
            .to_string()
            .contains("invalid scheduler configuration")
    );
}

#[test]
fn truncated_footer_is_incomplete_without_partial_score() -> Result<(), ShadowTraceError> {
    let steps = shadow_scenario();
    let count = steps.len();
    let mut records = vec![header_record(ShadowTraceSource::Real)];
    records.extend(
        steps
            .into_iter()
            .map(|step| ShadowTraceRecord::Step(Box::new(step))),
    );
    records.push(ShadowTraceRecord::Truncated {
        steps: count,
        actual_outcomes: 0,
    });
    let report = score_shadow_trace(jsonl(&records).as_bytes())?;
    assert_eq!(report.status, ShadowScoreStatus::Incomplete);
    assert_eq!(report.source, ShadowTraceSource::Real);
    assert!(report.evidence.is_none());
    assert!(!report.measured_benefit);
    assert!(
        report.trace.is_none(),
        "incomplete traces must not expose partial scores"
    );
    assert!(
        report
            .reasons
            .iter()
            .any(|reason| reason.contains("truncated"))
    );
    Ok(())
}

#[test]
fn duplicate_and_out_of_order_records_are_rejected() {
    let steps = shadow_scenario();
    let mut duplicate_steps = steps.clone();
    duplicate_steps[1].step = 0;
    let error = score_shadow_trace(
        trace_from_steps(ShadowTraceSource::Synthetic, duplicate_steps).as_bytes(),
    )
    .expect_err("duplicate step index");
    assert!(error.to_string().contains("expected step 1, found 0"));

    let mut gap_steps = steps.clone();
    gap_steps[0].step = 1;
    let error =
        score_shadow_trace(trace_from_steps(ShadowTraceSource::Synthetic, gap_steps).as_bytes())
            .expect_err("out-of-order step index");
    assert!(error.to_string().contains("expected step 0, found 1"));

    let cfg = HostConfig::default();
    let mut waiting = SchedulerState::new(pressure(14_000));
    waiting.enqueue(request(1, "s-wait", &[], None, 50_000.0));
    let (later_step, _) = make_step(0, Duration::from_secs(2), &waiting, &cfg, vec![]);
    let (earlier_step, _) = make_step(1, Duration::from_secs(1), &waiting, &cfg, vec![]);
    let backwards = vec![later_step, earlier_step];
    let error =
        score_shadow_trace(trace_from_steps(ShadowTraceSource::Synthetic, backwards).as_bytes())
            .expect_err("backwards timestamp");
    assert!(error.to_string().contains("timestamp moved backwards"));

    let mut with_outcome = steps.clone();
    with_outcome[1].actual_outcomes = vec![
        ShadowActualOutcome {
            request_id: 1,
            outcome: ShadowActualOutcomeKind::Completed,
        },
        ShadowActualOutcome {
            request_id: 1,
            outcome: ShadowActualOutcomeKind::Failed,
        },
    ];
    let error =
        score_shadow_trace(trace_from_steps(ShadowTraceSource::Synthetic, with_outcome).as_bytes())
            .expect_err("duplicate actual outcome");
    assert!(
        error
            .to_string()
            .contains("duplicate actual outcome for request 1")
    );

    let mut ungranted = steps.clone();
    ungranted[0].actual_outcomes = vec![ShadowActualOutcome {
        request_id: 99,
        outcome: ShadowActualOutcomeKind::Completed,
    }];
    let error =
        score_shadow_trace(trace_from_steps(ShadowTraceSource::Synthetic, ungranted).as_bytes())
            .expect_err("outcome before grant");
    assert!(error.to_string().contains("before it was granted"));

    let mut duplicate_state = SchedulerState::new(pressure(14_000));
    duplicate_state.enqueue(request(7, "one", &[], Some(1), 100.0));
    duplicate_state.enqueue(request(7, "two", &[], Some(1), 100.0));
    let (duplicate_step, _) = make_step(
        0,
        Duration::ZERO,
        &duplicate_state,
        &HostConfig::default(),
        vec![],
    );
    let error = score_shadow_trace(
        trace_from_steps(ShadowTraceSource::Synthetic, vec![duplicate_step]).as_bytes(),
    )
    .expect_err("duplicate queued request");
    assert!(error.to_string().contains("duplicate queued request 7"));
}

#[test]
fn missing_actual_outcomes_cannot_claim_measured_benefit() -> Result<(), ShadowTraceError> {
    let cfg = HostConfig::default();
    let steps = shadow_scenario();
    let granted: Vec<u64> = steps[0]
        .decisions
        .iter()
        .filter_map(|decision| match decision {
            ScheduleDecision::Grant { request_id, .. } => Some(*request_id),
            _ => None,
        })
        .collect();
    assert!(
        !granted.is_empty(),
        "scenario must grant at least one request: {:?}",
        steps[0].decisions
    );
    assert!(
        steps[1]
            .decisions
            .iter()
            .all(|d| !matches!(d, ScheduleDecision::Grant { .. }))
    );

    // Actual outcome field omitted entirely: parses as empty and stays hypothetical-only.
    let omitted = trace_from_steps(ShadowTraceSource::Synthetic, steps.clone());
    let omitted_step_line = omitted.lines().nth(1).expect("step line");
    assert!(
        !omitted_step_line.contains("\"actual_outcomes\""),
        "empty outcome list must be omitted from the step record"
    );
    let report = score_shadow_trace(omitted.as_bytes())?;
    assert_eq!(report.status, ShadowScoreStatus::Complete);
    assert_eq!(report.evidence, Some(ShadowEvidenceClass::HypotheticalOnly));
    assert!(!report.measured_benefit);
    let summary = report.trace.as_ref().expect("complete summary");
    assert!(summary.shadow.grant_observations > 0);
    assert_eq!(summary.actual_outcomes.observed, 0);
    assert_eq!(summary.actual_outcomes.granted_requests, granted.len());
    assert_eq!(
        summary.actual_outcomes.missing_granted_requests,
        granted.len()
    );

    let mut partial = steps.clone();
    partial[1].actual_outcomes = vec![ShadowActualOutcome {
        request_id: granted[0],
        outcome: ShadowActualOutcomeKind::Completed,
    }];
    let report = score_shadow_trace(trace_from_steps(ShadowTraceSource::Real, partial).as_bytes())?;
    assert_eq!(report.status, ShadowScoreStatus::Complete);
    assert_eq!(report.source, ShadowTraceSource::Real);
    assert_eq!(
        report.evidence,
        Some(ShadowEvidenceClass::IncompleteActualOutcomes)
    );
    assert!(!report.measured_benefit);
    let summary = report.trace.as_ref().expect("complete summary");
    assert_eq!(summary.actual_outcomes.observed, 1);
    assert_eq!(
        summary.actual_outcomes.missing_granted_requests,
        granted.len() - 1
    );

    let mut covered = steps;
    covered[1].actual_outcomes = granted
        .iter()
        .map(|&request_id| ShadowActualOutcome {
            request_id,
            outcome: ShadowActualOutcomeKind::Completed,
        })
        .collect();
    let report =
        score_shadow_trace(trace_from_steps(ShadowTraceSource::Synthetic, covered).as_bytes())?;
    assert_eq!(
        report.evidence,
        Some(ShadowEvidenceClass::ActualOutcomesCovered)
    );
    assert!(
        !report.measured_benefit,
        "one trace never establishes counterfactual benefit"
    );
    let summary = report.trace.as_ref().expect("complete summary");
    assert_eq!(summary.actual_outcomes.missing_granted_requests, 0);
    assert_eq!(summary.actual_outcomes.completed, granted.len());
    assert_eq!(cfg.schema_version, 1);
    Ok(())
}

#[test]
fn grant_and_wait_accounting_stays_separate_from_actual_grants() -> Result<(), ShadowTraceError> {
    let steps = shadow_scenario();
    let report = score_shadow_trace(
        trace_from_steps(ShadowTraceSource::Synthetic, steps.clone()).as_bytes(),
    )?;
    let summary = report.trace.as_ref().expect("complete summary");
    let shadow = &summary.shadow;
    assert_eq!(shadow.candidate_observations, 2);
    assert_eq!(shadow.distinct_candidates, 2);
    assert_eq!(shadow.grant_observations, 1);
    assert_eq!(shadow.wait_observations, 1);
    assert_eq!(shadow.distinct_grant_requests, 1);
    assert_eq!(shadow.distinct_wait_requests, 1);
    assert_eq!(shadow.hypothetical_grant_workers_total, 2);
    assert_eq!(shadow.hypothetical_reserved_mb_total, 805);
    assert_eq!(shadow.wait_reasons.values().sum::<usize>(), 1);
    assert!(
        shadow
            .wait_reasons
            .keys()
            .any(|reason| reason.contains("insufficient headroom")),
        "unexpected wait reasons: {:?}",
        shadow.wait_reasons
    );
    assert!(
        summary.recorded_decisions.grants >= 1,
        "actual decisions must be counted separately"
    );
    assert!(summary.shadow.grant_observations <= summary.shadow.candidate_observations);
    let s_lock = summary
        .sessions
        .iter()
        .find(|session| session.session == "s-lock")
        .expect("s-lock session");
    assert_eq!(s_lock.hypothetical_grant_observations, 1);
    assert_eq!(s_lock.hypothetical_wait_observations, 0);
    let s_ram = summary
        .sessions
        .iter()
        .find(|session| session.session == "s-ram")
        .expect("s-ram session");
    assert_eq!(s_ram.hypothetical_grant_observations, 0);
    assert_eq!(s_ram.hypothetical_wait_observations, 1);
    assert_eq!(s_ram.unresolved_at_end, 1);
    assert_eq!(s_ram.max_unresolved_wait_ms, 1_000);
    assert!(!report.measured_benefit);
    Ok(())
}

#[test]
fn fairness_and_starvation_classifications_are_deterministic() -> Result<(), ShadowTraceError> {
    let cfg = HostConfig::default();

    // Balanced / not observed: both sessions resolve their only queued request.
    let mut balanced = SchedulerState::new(pressure(14_000));
    balanced.enqueue(request(1, "alpha", &[], Some(1), 500.0));
    balanced.enqueue(request(2, "beta", &[], Some(1), 500.0));
    let (balanced_step, balanced_post) = make_step(0, Duration::ZERO, &balanced, &cfg, vec![]);
    assert!(balanced_post.session_queues.is_empty());
    let report = score_shadow_trace(
        trace_from_steps(ShadowTraceSource::Synthetic, vec![balanced_step]).as_bytes(),
    )?;
    let summary = report.trace.as_ref().expect("complete summary");
    assert_eq!(
        summary.fairness.classification,
        ShadowFairnessClass::Balanced
    );
    assert_eq!(summary.fairness.skipped_sessions, Vec::<String>::new());
    assert_eq!(
        summary.starvation.classification,
        ShadowStarvationClass::NotObserved
    );
    assert_eq!(summary.starvation.unresolved_requests, 0);

    // Skewed / risk: one session holds a lock and never advances while another session is granted.
    let mut skewed = SchedulerState::new(pressure(14_000));
    skewed.enqueue(request(10, "holder", &["repo:build"], Some(1), 500.0));
    let setup = decide(&mut skewed, &cfg, Duration::ZERO);
    assert!(matches!(
        setup.as_slice(),
        [ScheduleDecision::Grant { request_id: 10, .. }]
    ));
    skewed.enqueue(request(11, "starved", &["repo:build"], Some(1), 100.0));
    skewed.enqueue(request(12, "winner", &[], Some(1), 100.0));
    let (skewed_step, skewed_post) = make_step(0, Duration::from_secs(1), &skewed, &cfg, vec![]);
    assert!(
        skewed_step
            .decisions
            .iter()
            .any(|decision| matches!(decision, ScheduleDecision::Grant { request_id: 12, .. })),
        "winner must be granted: {:?}",
        skewed_step.decisions
    );
    assert!(
        skewed_post
            .session_queues
            .contains_key(&SessionId::try_new("starved").expect("session"))
    );
    let report = score_shadow_trace(
        trace_from_steps(ShadowTraceSource::Synthetic, vec![skewed_step]).as_bytes(),
    )?;
    let summary = report.trace.as_ref().expect("complete summary");
    assert_eq!(summary.fairness.classification, ShadowFairnessClass::Skewed);
    assert_eq!(
        summary.fairness.skipped_sessions,
        vec!["starved".to_string()]
    );
    assert_eq!(
        summary.starvation.classification,
        ShadowStarvationClass::Risk
    );
    assert_eq!(summary.starvation.unresolved_requests, 1);
    assert_eq!(summary.starvation.max_wait_ms, 1_000);
    assert_eq!(
        summary.starvation.starved_sessions,
        vec!["starved".to_string()]
    );

    // Not evaluated: zero steps produces no classifications.
    let empty = jsonl(&[
        header_record(ShadowTraceSource::Synthetic),
        ShadowTraceRecord::End {
            steps: 0,
            actual_outcomes: 0,
        },
    ]);
    let report = score_shadow_trace(empty.as_bytes())?;
    let summary = report.trace.as_ref().expect("complete summary");
    assert_eq!(
        summary.fairness.classification,
        ShadowFairnessClass::NotEvaluated
    );
    assert_eq!(
        summary.starvation.classification,
        ShadowStarvationClass::NotEvaluated
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn resource_limits_fail_closed_without_partial_reports() {
    let steps = shadow_scenario();
    let input = trace_from_steps(ShadowTraceSource::Synthetic, steps);

    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_bytes: 8,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("byte limit"), "{error}");
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_line_bytes: 16,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("line byte limit"), "{error}");
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_records: 1,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("records exceed limit 1"), "{error}");
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_steps: 1,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("steps exceed limit 1"), "{error}");
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_sessions: 1,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("sessions exceed limit 1"), "{error}");
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_queued_requests: 3,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("queued requests exceed limit 3"), "{error}");
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_locks_per_request: 0,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("locks exceed limit 0"), "{error}");
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_candidates_per_step: 1,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(
        error.contains("shadow candidates exceed per-step limit 1"),
        "{error}"
    );
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_decisions_per_step: 0,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(
        error.contains("decisions exceed per-step limit 0"),
        "{error}"
    );
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_distinct_requests: 2,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(
        error.contains("distinct requests exceed limit 2"),
        "{error}"
    );
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_candidate_observations: 1,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(
        error.contains("candidate observations exceed limit 1"),
        "{error}"
    );
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_wait_reason_entries: 0,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(
        error.contains("wait reason entries exceed limit 0"),
        "{error}"
    );
    let error = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_description_bytes: 1,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(
        error.contains("header description exceeds limit 1"),
        "{error}"
    );

    let mut with_outcome = shadow_scenario();
    with_outcome[1].actual_outcomes = vec![ShadowActualOutcome {
        request_id: 1,
        outcome: ShadowActualOutcomeKind::Completed,
    }];
    let outcome_input = trace_from_steps(ShadowTraceSource::Synthetic, with_outcome);
    let error = limit_error_for(
        &outcome_input,
        &ShadowTraceLimits {
            max_actual_outcomes: 0,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("actual outcomes exceed limit 0"), "{error}");

    // State collection limits for running leases and held locks.
    let cfg = HostConfig::default();
    let mut holder = SchedulerState::new(pressure(14_000));
    holder.enqueue(request(1, "holder", &["repo:build"], Some(1), 500.0));
    let decisions = decide(&mut holder, &cfg, Duration::ZERO);
    assert!(matches!(
        decisions.as_slice(),
        [ScheduleDecision::Grant { .. }]
    ));
    let (holder_step, _) = make_step(0, Duration::ZERO, &holder, &cfg, vec![]);
    let holder_input = trace_from_steps(ShadowTraceSource::Synthetic, vec![holder_step]);
    let error = limit_error_for(
        &holder_input,
        &ShadowTraceLimits {
            max_running_leases: 0,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("running leases exceed limit 0"), "{error}");
    let error = limit_error_for(
        &holder_input,
        &ShadowTraceLimits {
            max_locks: 0,
            ..ShadowTraceLimits::default()
        },
    );
    assert!(error.contains("held locks exceed limit 0"), "{error}");

    // Error strings are stable across repeated invocations.
    let first = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_sessions: 1,
            ..ShadowTraceLimits::default()
        },
    );
    let second = limit_error_for(
        &input,
        &ShadowTraceLimits {
            max_sessions: 1,
            ..ShadowTraceLimits::default()
        },
    );
    assert_eq!(first, second);
}

fn scheduler_trace_jsonl(steps: &[ShadowTraceStep], footer: SchedulerTraceRecord) -> String {
    let mut records = vec![SchedulerTraceRecord::Header(Box::new(TraceHeader {
        schema_version: SCHEDULER_TRACE_SCHEMA_VERSION,
        config: HostConfig::default(),
    }))];
    records.extend(steps.iter().cloned().map(|step| {
        SchedulerTraceRecord::Step(Box::new(TraceStep {
            now: step.now,
            state: step.state,
            decisions: step.decisions,
        }))
    }));
    records.push(footer);
    let mut out = String::new();
    for record in records {
        out.push_str(&serde_json::to_string(&record).expect("serialize scheduler record"));
        out.push('\n');
    }
    out
}

#[test]
fn replays_existing_scheduler_trace_read_only_as_hypothetical_only() -> Result<(), ShadowTraceError>
{
    let steps = shadow_scenario();
    let input = scheduler_trace_jsonl(&steps, SchedulerTraceRecord::End { steps: steps.len() });
    let first = score_scheduler_trace(input.as_bytes(), ShadowTraceSource::Synthetic)?;
    let second = score_scheduler_trace(input.as_bytes(), ShadowTraceSource::Synthetic)?;
    assert_eq!(first, second, "legacy replay must be deterministic");
    assert_eq!(first.input_format, ShadowInputFormat::SchedulerTraceV1);
    assert_eq!(first.source, ShadowTraceSource::Synthetic);
    assert_eq!(first.status, ShadowScoreStatus::Complete);
    assert_eq!(first.evidence, Some(ShadowEvidenceClass::HypotheticalOnly));
    assert!(!first.measured_benefit);
    let summary = first.trace.as_ref().expect("complete summary");
    assert_eq!(summary.steps, 2);
    assert_eq!(summary.shadow.candidate_observations, 2);
    assert_eq!(summary.shadow.grant_observations, 1);
    assert_eq!(summary.shadow.wait_observations, 1);
    assert_eq!(summary.actual_outcomes.observed, 0);

    let real = score_scheduler_trace(input.as_bytes(), ShadowTraceSource::Real)?;
    assert_eq!(real.source, ShadowTraceSource::Real);
    assert_eq!(
        real.trace, first.trace,
        "provenance must not change accounting"
    );
    Ok(())
}

#[test]
fn existing_scheduler_trace_failures_are_fail_closed_or_incomplete() -> Result<(), ShadowTraceError>
{
    let steps = shadow_scenario();
    let truncated = scheduler_trace_jsonl(
        &steps,
        SchedulerTraceRecord::Truncated { steps: steps.len() },
    );
    let report = score_scheduler_trace(truncated.as_bytes(), ShadowTraceSource::Real)?;
    assert_eq!(report.status, ShadowScoreStatus::Incomplete);
    assert_eq!(report.source, ShadowTraceSource::Real);
    assert!(report.trace.is_none());
    assert!(report.evidence.is_none());
    assert!(!report.measured_benefit);

    let missing_footer = {
        let mut records = vec![SchedulerTraceRecord::Header(Box::new(TraceHeader {
            schema_version: SCHEDULER_TRACE_SCHEMA_VERSION,
            config: HostConfig::default(),
        }))];
        records.extend(steps.iter().cloned().map(|step| {
            SchedulerTraceRecord::Step(Box::new(TraceStep {
                now: step.now,
                state: step.state,
                decisions: step.decisions,
            }))
        }));
        let mut out = String::new();
        for record in records {
            out.push_str(&serde_json::to_string(&record).expect("serialize"));
            out.push('\n');
        }
        out
    };
    let error = score_scheduler_trace(missing_footer.as_bytes(), ShadowTraceSource::Synthetic)
        .expect_err("missing end marker");
    assert!(error.to_string().contains("missing end marker"));

    let version_mismatch = {
        let header = SchedulerTraceRecord::Header(Box::new(TraceHeader {
            schema_version: SCHEDULER_TRACE_SCHEMA_VERSION + 1,
            config: HostConfig::default(),
        }));
        format!(
            "{}\n{}\n",
            serde_json::to_string(&header).expect("serialize"),
            serde_json::to_string(&SchedulerTraceRecord::End { steps: 0 }).expect("serialize")
        )
    };
    let error = score_scheduler_trace(version_mismatch.as_bytes(), ShadowTraceSource::Synthetic)
        .expect_err("version mismatch");
    assert!(
        error
            .to_string()
            .contains("unsupported scheduler trace schema version 2")
    );

    let mut diverged = steps.clone();
    diverged[0].decisions.clear();
    let diverged_input = scheduler_trace_jsonl(
        &diverged,
        SchedulerTraceRecord::End {
            steps: diverged.len(),
        },
    );
    let error = score_scheduler_trace(diverged_input.as_bytes(), ShadowTraceSource::Synthetic)
        .expect_err("decision divergence");
    assert!(error.to_string().contains("decision") && error.to_string().contains("diverged"));

    let cfg = HostConfig::default();
    let mut waiting = SchedulerState::new(pressure(14_000));
    waiting.enqueue(request(1, "s-wait", &[], None, 50_000.0));
    let (later_step, _) = make_step(0, Duration::from_secs(2), &waiting, &cfg, vec![]);
    let (earlier_step, _) = make_step(1, Duration::from_secs(1), &waiting, &cfg, vec![]);
    let backwards = vec![later_step, earlier_step];
    let backwards_input = scheduler_trace_jsonl(
        &backwards,
        SchedulerTraceRecord::End {
            steps: backwards.len(),
        },
    );
    let error = score_scheduler_trace(backwards_input.as_bytes(), ShadowTraceSource::Synthetic)
        .expect_err("backwards time");
    assert!(error.to_string().contains("timestamp moved backwards"));

    let mut after_footer =
        scheduler_trace_jsonl(&steps, SchedulerTraceRecord::End { steps: steps.len() });
    after_footer.push_str(
        &serde_json::to_string(&SchedulerTraceRecord::End { steps: 0 }).expect("serialize"),
    );
    after_footer.push('\n');
    let error = score_scheduler_trace(after_footer.as_bytes(), ShadowTraceSource::Synthetic)
        .expect_err("record after footer");
    assert!(error.to_string().contains("records after its footer"));
    Ok(())
}

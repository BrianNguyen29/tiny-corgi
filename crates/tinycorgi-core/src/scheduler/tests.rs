use super::*;

fn base_pressure(avail_mb: u64) -> HostPressureSample {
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

fn make_req(id: u64, session: &str, runner: &str, priority: Priority, at_s: u64) -> QueuedRequest {
    QueuedRequest {
        request_id: id,
        session_id: SessionId::try_new(session).expect("valid session"),
        fingerprint: Fingerprint {
            repo_id: "repo_a".into(),
            runner: runner.into(),
            subcommand: "test".into(),
            normalized_target: "all".into(),
        },
        priority,
        explicit_workers: None,
        max_workers_cap: 8,
        memory_model: MemoryModel {
            base_mb: 500.0,
            per_worker_mb: 500.0,
            is_cold_start: false,
            is_generic_cold_start: false,
            sample_count: 5,
        },
        locks: Vec::new(),
        origin: IngressOrigin::DirectShim,
        deadline_sec: 900,
        enqueued_at: Duration::from_secs(at_s),
        generic_probe_match: false,
        last_wait_reason: None,
    }
}

#[test]
fn aging_fairness_balances_two_concurrent_agent_sessions() {
    let cfg = HostConfig::default();
    let now = Duration::ZERO;
    let mut state = SchedulerState::new(base_pressure(14_000));
    let mut first = make_req(1, "claude-pid-40-100", "cargo", Priority::Normal, 0);
    first.explicit_workers = Some(1);
    state.enqueue(first);
    assert!(matches!(
        decide(&mut state, &cfg, now)[0],
        ScheduleDecision::Grant { request_id: 1, .. }
    ));

    for (id, session) in [(2, "claude-pid-40-100"), (3, "codex-pid-41-101")] {
        let mut next = make_req(id, session, "cargo", Priority::Normal, 0);
        next.explicit_workers = Some(1);
        state.enqueue(next);
    }
    let grants = decide(&mut state, &cfg, now)
        .into_iter()
        .filter_map(|decision| match decision {
            ScheduleDecision::Grant { request_id, .. } => Some(request_id),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(grants, [3, 2]);
}

#[test]
fn aging_fairness_keeps_a_burst_of_sessions_balanced() {
    let cfg = HostConfig::default();
    let mut state = SchedulerState::new(base_pressure(16_000));

    for (session_index, session) in ["session_a", "session_b", "session_c"].iter().enumerate() {
        for request_offset in 0..6 {
            let request_id = (session_index as u64) * 100 + request_offset + 1;
            let mut request = make_req(request_id, session, "cargo", Priority::Normal, 0);
            request.explicit_workers = Some(1);
            request.origin = IngressOrigin::CliRun;
            request.memory_model = MemoryModel {
                base_mb: 64.0,
                per_worker_mb: 32.0,
                is_cold_start: false,
                is_generic_cold_start: false,
                sample_count: 10,
            };
            state.enqueue(request);
        }
    }

    let grants = decide(&mut state, &cfg, Duration::ZERO)
        .into_iter()
        .filter_map(|decision| match decision {
            ScheduleDecision::Grant { session_id, .. } => Some(session_id),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert_eq!(grants.len(), 18, "all small warm requests should fit");
    for prefix_len in 1..=grants.len() {
        let prefix = &grants[..prefix_len];
        let counts = ["session_a", "session_b", "session_c"].map(|session| {
            prefix
                .iter()
                .filter(|seen| seen.as_str() == session)
                .count()
        });
        let minimum = *counts.iter().min().expect("three sessions");
        let maximum = *counts.iter().max().expect("three sessions");
        assert!(
            maximum - minimum <= 1,
            "aging priority should keep every prefix balanced, prefix {prefix_len} has {counts:?}"
        );
    }
}

fn interactive_probe_config(max_reservation_mb: u64) -> HostConfig {
    HostConfig::from_toml_str(&format!(
        "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = {max_reservation_mb}"
    ))
    .expect("interactive probe host policy")
}

fn micro_stagger_config(delay_ms: u64, min_competing_reservation_mb: u64) -> HostConfig {
    HostConfig::from_toml_str(&format!(
        "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = 2000\n\n\
         [policy.interactive_probe.micro_stagger]\ndelay_ms = {delay_ms}\n\
         min_competing_reservation_mb = {min_competing_reservation_mb}"
    ))
    .expect("micro-stagger host policy")
}

fn cold_request(id: u64, runner: &str, priority: Priority) -> QueuedRequest {
    let mut req = make_req(id, &format!("s{id}"), runner, priority, 0);
    req.explicit_workers = Some(4);
    req.memory_model = MemoryModel::from_history_or_prior(runner, &[], None, 8, 2048);
    req
}

#[test]
fn configured_interactive_probe_bypasses_only_one_cold_start() {
    let cfg = interactive_probe_config(2000);
    let mut state = SchedulerState::new(base_pressure(14_000));
    state.enqueue(cold_request(1, "cargo", Priority::Normal));
    assert!(matches!(
        decide(&mut state, &cfg, Duration::ZERO)[0],
        ScheduleDecision::Grant { .. }
    ));
    state.enqueue(cold_request(2, "pytest", Priority::Interactive));
    state.enqueue(cold_request(3, "pytest", Priority::Interactive));
    state.enqueue(cold_request(4, "cargo", Priority::Interactive));
    let now = Duration::from_secs(1);
    let mut default_state = state.clone();
    assert!(
        decide(&mut default_state, &HostConfig::default(), now)
            .iter()
            .all(|d| matches!(d, ScheduleDecision::UpdateWait { .. }))
    );
    let decisions = decide(&mut state, &cfg, now);
    let grants = decisions
        .iter()
        .filter(|d| matches!(d, ScheduleDecision::Grant { .. }))
        .collect::<Vec<_>>();
    assert!(matches!(
        grants.as_slice(),
        [ScheduleDecision::Grant {
            request_id: 2,
            workers: 4,
            reservation_mb: 1766,
            degraded_mode: false,
            ..
        }]
    ));
}

#[test]
fn cold_start_probe_token_survives_the_legacy_time_window() {
    let cfg = HostConfig::default();
    let mut state = SchedulerState::new(base_pressure(14_000));
    state.enqueue(cold_request(1, "cargo", Priority::Normal));
    assert!(matches!(
        decide(&mut state, &cfg, Duration::ZERO)[0],
        ScheduleDecision::Grant { request_id: 1, .. }
    ));
    state.enqueue(cold_request(2, "pytest", Priority::Normal));
    let decisions = decide(&mut state, &cfg, Duration::from_secs(16));
    assert!(
        matches!(
            decisions.as_slice(),
            [ScheduleDecision::UpdateWait { request_id: 2, reason, .. }]
                if reason.contains("warm-up probe")
        ),
        "unexpected decisions: {decisions:?}"
    );
}

#[test]
fn generic_probe_requires_an_exact_match_and_one_attached_cargo_test() {
    let policy = "[policy.interactive_probe]\nrunner='generic'\ngeneric_program='/bin/true'\nmax_reservation_mb=256";
    for invalid in [
        policy.replace("256", "257"),
        policy.replace("/bin/true", "true"),
        policy.replace("'generic'", "'pytest'"),
    ] {
        assert!(HostConfig::from_toml_str(&invalid).is_err());
    }
    let cfg = HostConfig::from_toml_str(policy).expect("probe policy");
    let mut state = SchedulerState::new(base_pressure(14_000));
    let now = Duration::ZERO;
    state.enqueue(cold_request(1, "cargo", Priority::Normal));
    decide(&mut state, &cfg, now);
    let mut req = cold_request(2, "generic", Priority::Interactive);
    req.memory_model = MemoryModel::from_history_or_prior("generic", &[], None, 8, 128);
    req.explicit_workers = None;
    req.generic_probe_match = true;
    assert_eq!(interactive_probe_budget_mb(&state, &cfg, &req), None);
    let id = state.running.keys().next().expect("cargo granted").clone();
    state.mark_running(&id, now);
    assert!(matches!(
        evaluate_candidate(&state, &cfg, &req, now),
        CandidateOutcome::Grant {
            workers: 1,
            degraded_mode: false,
            ..
        }
    ));
    assert_eq!(try_emergency_degraded(&state, &cfg, &req, now), None);
    req.generic_probe_match = false;
    assert_eq!(interactive_probe_budget_mb(&state, &cfg, &req), None);
    req.generic_probe_match = true;
    req.explicit_workers = Some(2);
    assert_eq!(interactive_probe_budget_mb(&state, &cfg, &req), None);
    req.explicit_workers = None;
    state.drain_target = Some(3);
    assert_eq!(interactive_probe_budget_mb(&state, &cfg, &req), None);
    state.drain_target = None;
    state.pressure.mem_available_mb = 128;
    assert_eq!(interactive_probe_budget_mb(&state, &cfg, &req), None);
}

#[test]
fn interactive_probe_shapes_implicit_workers_to_fit_budget() {
    let cfg = interactive_probe_config(1000);
    let mut state = SchedulerState::new(base_pressure(14_000));
    state.enqueue(cold_request(1, "cargo", Priority::Normal));
    decide(&mut state, &cfg, Duration::ZERO);
    let mut pytest = cold_request(2, "pytest", Priority::Interactive);
    pytest.explicit_workers = Some(2);
    let mut explicit_state = state.clone();
    explicit_state.enqueue(pytest.clone());
    assert!(matches!(
        decide(&mut explicit_state, &cfg, Duration::from_secs(1))[0],
        ScheduleDecision::UpdateWait { .. }
    ));
    pytest.explicit_workers = None;
    state.enqueue(pytest);
    assert!(matches!(
        decide(&mut state, &cfg, Duration::from_secs(1))[0],
        ScheduleDecision::Grant {
            workers: 1,
            reservation_mb: 662,
            ..
        }
    ));
}

#[test]
fn interactive_probe_timeout_cannot_bypass_budget_or_occupied_runner() {
    for (budget, occupied, expect_grant) in [
        (600, false, false),
        (2000, true, false),
        (2000, false, true),
    ] {
        let mut cfg = interactive_probe_config(budget);
        cfg.policy.agent_max_queue_wait_sec = 5;
        let mut state = SchedulerState::new(base_pressure(14_000));
        let mut first = cold_request(
            1,
            if occupied { "pytest" } else { "cargo" },
            Priority::Normal,
        );
        first.explicit_workers = Some(1);
        state.enqueue(first);
        decide(&mut state, &cfg, Duration::ZERO);
        let mut pytest = cold_request(2, "pytest", Priority::Interactive);
        pytest.explicit_workers = Some(1);
        state.enqueue(pytest);
        let live_mb = state.running.values().next().expect("lease").reservation_mb;
        state.pressure.mem_available_mb = cfg.host.memory_reserve_mb + live_mb;
        let decisions = decide(&mut state, &cfg, Duration::from_secs(5));
        if expect_grant {
            assert!(matches!(
                decisions.as_slice(),
                [ScheduleDecision::Grant {
                    workers: 1,
                    degraded_mode: true,
                    ..
                }]
            ));
        } else {
            assert!(matches!(
                decisions.as_slice(),
                [ScheduleDecision::Reject { .. }]
            ));
        }
    }
}

#[test]
fn interactive_probe_retains_resource_gates() {
    let cfg = interactive_probe_config(2000);
    let mut state = SchedulerState::new(base_pressure(14_000));
    let mut cargo = cold_request(1, "cargo", Priority::Normal);
    let lock = LockKey::try_new("host:database").expect("lock");
    cargo.locks.push(lock.clone());
    state.enqueue(cargo);
    decide(&mut state, &cfg, Duration::ZERO);

    let cases = [
        (
            interactive_probe_config(1765),
            14_000,
            None,
            GateState::Open,
            "probe slot busy",
        ),
        (cfg.clone(), 6500, None, GateState::Open, "headroom"),
        (cfg.clone(), 14_000, Some(lock), GateState::Open, "lock"),
        (cfg, 14_000, None, GateState::Throttled, "throttled"),
    ];
    for (cfg, available_mb, lock, gate, expected) in cases {
        let mut snapshot = state.clone();
        snapshot.pressure.mem_available_mb = available_mb;
        snapshot.gate_state = gate;
        let mut pytest = cold_request(2, "pytest", Priority::Interactive);
        pytest.locks.extend(lock);
        snapshot.enqueue(pytest);
        let decisions = decide(&mut snapshot, &cfg, Duration::from_secs(1));
        assert!(
            matches!(decisions.as_slice(), [ScheduleDecision::UpdateWait { reason, .. }]
            if reason.contains(expected)),
            "expected {expected}, got {decisions:?}"
        );
    }
}

#[test]
fn micro_stagger_holds_the_interactive_exception_until_its_window_closes() {
    let cfg = micro_stagger_config(3000, 512);
    let mut state = SchedulerState::new(base_pressure(14_000));
    state.enqueue(cold_request(1, "cargo", Priority::Normal));
    assert!(matches!(
        decide(&mut state, &cfg, Duration::ZERO)[0],
        ScheduleDecision::Grant { .. }
    ));
    let competing_mb = state
        .running
        .values()
        .next()
        .expect("cargo lease")
        .reservation_mb;
    assert!(
        competing_mb >= 512,
        "the cold cargo probe must meet the registered reservation threshold"
    );
    state.enqueue(cold_request(2, "pytest", Priority::Interactive));

    for elapsed in [Duration::from_millis(1), Duration::from_millis(2_999)] {
        let decisions = decide(&mut state, &cfg, elapsed);
        assert!(
            matches!(decisions.as_slice(), [ScheduleDecision::UpdateWait { request_id: 2, reason, .. }]
                if reason.contains("micro-stagger")),
            "at {elapsed:?} the exception must still wait: {decisions:?}"
        );
    }

    let granted = decide(&mut state, &cfg, Duration::from_millis(3_000));
    assert!(
        matches!(
            granted.as_slice(),
            [ScheduleDecision::Grant {
                request_id: 2,
                workers: 4,
                ..
            }]
        ),
        "after the window the explicit W must be granted unchanged: {granted:?}"
    );
}

#[test]
fn micro_stagger_needs_a_cold_competitor_above_the_registered_reservation() {
    let cfg = micro_stagger_config(3000, 2000);
    // A cold lease below the threshold starts no window.
    let mut small = SchedulerState::new(base_pressure(14_000));
    let mut cargo = cold_request(1, "cargo", Priority::Normal);
    cargo.explicit_workers = Some(1);
    small.enqueue(cargo);
    decide(&mut small, &cfg, Duration::ZERO);
    assert!(
        small
            .running
            .values()
            .next()
            .expect("cargo lease")
            .reservation_mb
            < 2000,
        "the fixture competitor must sit below the threshold"
    );
    small.enqueue(cold_request(2, "pytest", Priority::Interactive));
    assert!(matches!(
        decide(&mut small, &cfg, Duration::from_secs(1))[0],
        ScheduleDecision::Grant { request_id: 2, .. }
    ));

    // A warm (history-backed) lease at the same reservation starts no window either.
    let mut warm = SchedulerState::new(base_pressure(14_000));
    let mut warm_cargo = cold_request(1, "cargo", Priority::Normal);
    warm_cargo.memory_model.is_cold_start = false;
    warm.enqueue(warm_cargo);
    decide(&mut warm, &cfg, Duration::ZERO);
    warm.enqueue(cold_request(2, "pytest", Priority::Interactive));
    assert!(matches!(
        decide(&mut warm, &cfg, Duration::from_secs(1))[0],
        ScheduleDecision::Grant { request_id: 2, .. }
    ));
}

#[test]
fn micro_stagger_does_not_override_locks_headroom_or_pressure() {
    let cfg = micro_stagger_config(1000, 512);
    let mut state = SchedulerState::new(base_pressure(14_000));
    let lock = LockKey::try_new("host:database").expect("lock");
    let mut cargo = cold_request(1, "cargo", Priority::Normal);
    cargo.locks.push(lock.clone());
    state.enqueue(cargo);
    decide(&mut state, &cfg, Duration::ZERO);

    let cases = [
        (14_000, Some(lock), GateState::Open, "lock"),
        (6_500, None, GateState::Open, "insufficient headroom"),
        (14_000, None, GateState::Throttled, "throttled"),
    ];
    for (available_mb, lock, gate, expected) in cases {
        let mut snapshot = state.clone();
        snapshot.pressure.mem_available_mb = available_mb;
        snapshot.gate_state = gate;
        let mut pytest = cold_request(2, "pytest", Priority::Interactive);
        pytest.locks.extend(lock);
        snapshot.enqueue(pytest);
        // The stagger window is already closed at this timestamp, so every gate reports itself.
        let decisions = decide(&mut snapshot, &cfg, Duration::from_secs(1));
        assert!(
            matches!(decisions.as_slice(), [ScheduleDecision::UpdateWait { reason, .. }]
                if reason.contains(expected)),
            "expected {expected}, got {decisions:?}"
        );
    }
}

#[test]
fn emergency_degradation_cannot_shortcut_a_running_micro_stagger() {
    let mut cfg = micro_stagger_config(5000, 512);
    cfg.policy.agent_max_queue_wait_sec = 10;
    let mut state = SchedulerState::new(base_pressure(14_000));
    // The competing cold-start lease is granted at 6s, so its 5s window is still open at 10s.
    state.enqueue(cold_request(1, "cargo", Priority::Normal));
    assert!(matches!(
        decide(&mut state, &cfg, Duration::from_secs(6))[0],
        ScheduleDecision::Grant { .. }
    ));
    let mut pytest = cold_request(2, "pytest", Priority::Interactive);
    pytest.explicit_workers = Some(1);
    pytest.enqueued_at = Duration::ZERO;
    state.enqueue(pytest.clone());
    let decisions = decide(&mut state, &cfg, Duration::from_secs(10));
    assert!(
        matches!(decisions.as_slice(), [ScheduleDecision::Reject { request_id: 2, reason, .. }]
            if reason.contains("micro-stagger")),
        "bounded-wait degradation must not bypass the stagger: {decisions:?}"
    );

    // Once the window has closed the same emergency conditions degrade normally.
    let competing_state = state;
    assert_eq!(
        try_emergency_degraded(&competing_state, &cfg, &pytest, Duration::from_secs(11)),
        Some(pytest.memory_model.estimate_mb(1))
    );
}

#[test]
fn micro_stagger_config_serializes_only_when_opted_in() {
    let cfg = micro_stagger_config(3000, 512);
    let probe = cfg.policy.interactive_probe.as_ref().expect("probe policy");
    assert_eq!(
        probe.micro_stagger,
        Some(tinycorgi_protocol::config::InteractiveProbeStaggerConfig {
            delay_ms: 3000,
            min_competing_reservation_mb: 512,
        })
    );
    let json = serde_json::to_string(&cfg).expect("serialize micro-stagger config");
    assert_eq!(
        serde_json::from_str::<HostConfig>(&json).expect("deserialize micro-stagger config"),
        cfg
    );
    let control =
        serde_json::to_string(&interactive_probe_config(2000)).expect("serialize probe config");
    assert!(
        !control.contains("micro_stagger"),
        "the control policy must serialize exactly as before: {control}"
    );
    assert!(!json.contains("micro_stagger\":null"));

    for (toml, expected) in [
        (
            "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = 2000\n\n\
             [policy.interactive_probe.micro_stagger]\ndelay_ms = 0\n\
             min_competing_reservation_mb = 512",
            "must be >= 1 ms",
        ),
        (
            "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = 2000\n\n\
             [policy.interactive_probe.micro_stagger]\ndelay_ms = 3000\n\
             min_competing_reservation_mb = 63",
            "must be >= 64 MB",
        ),
        (
            "[policy]\nagent_max_queue_wait_sec = 5\n\n[policy.interactive_probe]\n\
             runner = 'pytest'\nmax_reservation_mb = 2000\n\n\
             [policy.interactive_probe.micro_stagger]\ndelay_ms = 5000\n\
             min_competing_reservation_mb = 512",
            "must stay below policy.agent_max_queue_wait_sec",
        ),
    ] {
        let error = HostConfig::from_toml_str(toml).expect_err("invalid stagger policy");
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[test]
fn headroom_no_double_counting_and_upward_ratchet() {
    let cfg = HostConfig::default();
    let mut state = SchedulerState::new(base_pressure(10_000));
    state.enqueue(make_req(1, "s1", "pytest", Priority::Normal, 0));
    let d = decide(&mut state, &cfg, Duration::from_secs(0));
    let lease_id = match &d[0] {
        ScheduleDecision::Grant {
            lease_id,
            workers,
            reservation_mb,
            ..
        } => {
            // Available 10_000 - reserve 3072 = 6928. W=8 -> 1.15*(500+4000)=5175 <= 6928.
            assert_eq!(*workers, 8);
            assert_eq!(*reservation_mb, 5175);
            lease_id.clone()
        }
        other => panic!("expected grant, got {other:?}"),
    };

    // Simulate OS MemAvailable already reflecting 4000 MB used by the job.
    state.pressure.mem_available_mb = 6000;
    assert!(state.record_heartbeat(&lease_id, 4000, Duration::from_secs(20)));
    // H_os = 6000 - 3072 - (5175 - 4000) = 1753 (not 6000 - 3072 - 5175!).
    // H_pool = 12288 - 5175 = 7113. Min = 1753.
    assert_eq!(state.headroom_mb(&cfg), 1753);

    // Upward ratchet when usage exceeds reservation (INV-04).
    assert!(state.record_heartbeat(&lease_id, 6000, Duration::from_secs(22)));
    assert_eq!(state.running[&lease_id].reservation_mb, 6600);
}

#[test]
fn late_peak_ratchet_is_monotonic_and_changes_follow_up_admission() {
    let cfg = HostConfig::default();
    let mut state = SchedulerState::new(base_pressure(12_000));
    let mut running = make_req(1, "builder", "cargo", Priority::Normal, 0);
    running.explicit_workers = Some(2);
    running.origin = IngressOrigin::CliRun;
    state.enqueue(running);
    let lease_id = match decide(&mut state, &cfg, Duration::ZERO).as_slice() {
        [
            ScheduleDecision::Grant {
                lease_id,
                reservation_mb,
                ..
            },
        ] => {
            assert_eq!(*reservation_mb, 1725);
            lease_id.clone()
        }
        decisions => panic!("expected one initial grant, got {decisions:?}"),
    };

    assert!(state.record_heartbeat(&lease_id, 900, Duration::from_secs(10)));
    let reservation_before_peak = state.running[&lease_id].reservation_mb;
    assert_eq!(reservation_before_peak, 1725);

    let mut before_peak = state.clone();
    before_peak.pressure.mem_available_mb = 7100;
    let mut follow_up = make_req(2, "follow-up", "cargo", Priority::Normal, 10);
    follow_up.origin = IngressOrigin::CliRun;
    follow_up.memory_model = MemoryModel {
        base_mb: 1500.0,
        per_worker_mb: 500.0,
        is_cold_start: false,
        is_generic_cold_start: false,
        sample_count: 10,
    };
    follow_up.explicit_workers = Some(1);
    before_peak.enqueue(follow_up.clone());
    assert!(matches!(
        decide(&mut before_peak, &cfg, Duration::from_secs(10)).as_slice(),
        [ScheduleDecision::Grant { request_id: 2, .. }]
    ));

    assert!(state.record_heartbeat(&lease_id, 2600, Duration::from_secs(20)));
    let reservation_after_peak = state.running[&lease_id].reservation_mb;
    assert_eq!(reservation_after_peak, 2860);
    assert!(reservation_after_peak >= reservation_before_peak);

    state.pressure.mem_available_mb = 5400;
    state.enqueue(follow_up);
    let decisions = decide(&mut state, &cfg, Duration::from_secs(20));
    assert!(matches!(
        decisions.as_slice(),
        [ScheduleDecision::UpdateWait {
            request_id: 2,
            reason,
            ..
        }] if reason.contains("insufficient headroom")
    ));
}

#[test]
fn bounded_wait_degrades_at_the_configured_deadline_when_safe() {
    let mut cfg = HostConfig::default();
    cfg.policy.agent_max_queue_wait_sec = 5;
    let mut state = SchedulerState::new(base_pressure(12_000));

    let mut blocker = make_req(1, "blocker", "cargo", Priority::Normal, 0);
    blocker.explicit_workers = Some(1);
    blocker.origin = IngressOrigin::CliRun;
    blocker.memory_model = MemoryModel {
        base_mb: 7_000.0,
        per_worker_mb: 500.0,
        is_cold_start: false,
        is_generic_cold_start: false,
        sample_count: 10,
    };
    state.enqueue(blocker);
    let initial = decide(&mut state, &cfg, Duration::ZERO);
    assert!(matches!(
        initial.as_slice(),
        [ScheduleDecision::Grant { request_id: 1, .. }]
    ));

    let mut waiting = make_req(2, "agent", "pytest", Priority::Interactive, 0);
    waiting.origin = IngressOrigin::DirectShim;
    waiting.explicit_workers = None;
    waiting.memory_model = MemoryModel {
        base_mb: 500.0,
        per_worker_mb: 500.0,
        is_cold_start: false,
        is_generic_cold_start: false,
        sample_count: 10,
    };
    state.enqueue(waiting);

    assert!(matches!(
        decide(&mut state, &cfg, Duration::from_secs(4)).as_slice(),
        [ScheduleDecision::UpdateWait { request_id: 2, .. }]
    ));
    assert!(matches!(
        decide(&mut state, &cfg, Duration::from_secs(5)).as_slice(),
        [ScheduleDecision::Grant {
            request_id: 2,
            workers: 1,
            degraded_mode: true,
            ..
        }]
    ));
}

#[test]
fn heavy_head_gets_a_bounded_progress_path_after_drain_starts() {
    let mut cfg = HostConfig::default();
    cfg.policy.max_wait_heavy_sec = 5;
    let mut state = SchedulerState::new(base_pressure(12_000));

    let mut blocker = make_req(100, "blocker", "cargo", Priority::Normal, 0);
    blocker.explicit_workers = Some(1);
    blocker.origin = IngressOrigin::CliRun;
    blocker.memory_model = MemoryModel {
        base_mb: 5_000.0,
        per_worker_mb: 500.0,
        is_cold_start: false,
        is_generic_cold_start: false,
        sample_count: 10,
    };
    state.enqueue(blocker);
    let blocker_lease = match decide(&mut state, &cfg, Duration::ZERO).as_slice() {
        [ScheduleDecision::Grant { lease_id, .. }] => lease_id.clone(),
        decisions => panic!("expected blocker grant, got {decisions:?}"),
    };

    let mut heavy = make_req(1, "heavy", "cargo", Priority::Background, 0);
    heavy.origin = IngressOrigin::CliRun;
    heavy.explicit_workers = Some(1);
    heavy.memory_model = MemoryModel {
        base_mb: 4_000.0,
        per_worker_mb: 0.0,
        is_cold_start: false,
        is_generic_cold_start: false,
        sample_count: 10,
    };
    state.enqueue(heavy);

    let first_wait = decide(&mut state, &cfg, Duration::from_secs(5));
    assert!(matches!(
        first_wait.as_slice(),
        [ScheduleDecision::UpdateWait { request_id: 1, .. }]
    ));
    assert_eq!(state.drain_target, Some(1));

    for id in 2..=4 {
        let mut competing = make_req(
            id,
            &format!("interactive-{id}"),
            "pytest",
            Priority::Interactive,
            5,
        );
        competing.origin = IngressOrigin::CliRun;
        competing.explicit_workers = Some(1);
        competing.memory_model = MemoryModel {
            base_mb: 4_000.0,
            per_worker_mb: 1_000.0,
            is_cold_start: false,
            is_generic_cold_start: false,
            sample_count: 10,
        };
        state.enqueue(competing);
    }

    assert!(state.release_lease(&blocker_lease).is_some());
    let after_release = decide(&mut state, &cfg, Duration::from_secs(6));
    assert!(matches!(
        after_release.first(),
        Some(ScheduleDecision::Grant { request_id: 1, .. })
    ));
}

#[test]
#[allow(clippy::too_many_lines)]
fn drain_bypass_reservation_matches_granted_worker_count() {
    let mut cfg = HostConfig::default();
    cfg.policy.max_wait_heavy_sec = 5;
    let mut state = SchedulerState::new(base_pressure(12_000));

    let mut blocker = make_req(100, "blocker", "cargo", Priority::Normal, 0);
    blocker.explicit_workers = Some(1);
    blocker.origin = IngressOrigin::CliRun;
    blocker.memory_model = MemoryModel {
        base_mb: 5_000.0,
        per_worker_mb: 500.0,
        is_cold_start: false,
        is_generic_cold_start: false,
        sample_count: 10,
    };
    state.enqueue(blocker);
    assert!(matches!(
        decide(&mut state, &cfg, Duration::ZERO).as_slice(),
        [ScheduleDecision::Grant {
            request_id: 100,
            ..
        }]
    ));

    let mut heavy = make_req(1, "heavy", "cargo", Priority::Background, 0);
    heavy.origin = IngressOrigin::CliRun;
    heavy.explicit_workers = Some(1);
    heavy.memory_model = MemoryModel {
        base_mb: 4_000.0,
        per_worker_mb: 0.0,
        is_cold_start: false,
        is_generic_cold_start: false,
        sample_count: 10,
    };
    state.enqueue(heavy);
    let drained = decide(&mut state, &cfg, Duration::from_secs(5));
    assert!(matches!(
        drained.as_slice(),
        [ScheduleDecision::UpdateWait { request_id: 1, .. }]
    ));
    assert_eq!(state.drain_target, Some(1));

    let small_model = MemoryModel {
        base_mb: 60.0,
        per_worker_mb: 50.0,
        is_cold_start: false,
        is_generic_cold_start: false,
        sample_count: 10,
    };
    assert_eq!(small_model.estimate_mb(1), 126);
    assert!(small_model.estimate_mb(4) > 256);

    let mut implicit = make_req(2, "implicit-tiny", "pytest", Priority::Normal, 5);
    implicit.origin = IngressOrigin::CliRun;
    implicit.memory_model = small_model;
    state.enqueue(implicit);
    let implicit_grant = decide(&mut state, &cfg, Duration::from_secs(6));
    assert!(
        matches!(
            implicit_grant.as_slice(),
            [
                ScheduleDecision::Grant {
                    request_id: 2,
                    workers: 1,
                    reservation_mb: 126,
                    degraded_mode: false,
                    ..
                },
                ..
            ]
        ),
        "drain bypass must cap and reserve at one worker: {implicit_grant:?}"
    );

    let mut explicit = make_req(3, "explicit-wide", "pytest", Priority::Normal, 6);
    explicit.origin = IngressOrigin::CliRun;
    explicit.explicit_workers = Some(4);
    explicit.memory_model = small_model;
    state.enqueue(explicit);
    let explicit_wait = decide(&mut state, &cfg, Duration::from_secs(7));
    assert!(
        explicit_wait
            .iter()
            .all(|decision| !matches!(decision, ScheduleDecision::Grant { .. })),
        "multi-worker request must not bypass drain: {explicit_wait:?}"
    );
    assert!(
        explicit_wait.iter().any(|decision| matches!(
            decision,
            ScheduleDecision::UpdateWait {
                request_id: 3,
                reason,
                ..
            } if reason.contains("draining")
        )),
        "{explicit_wait:?}"
    );

    state.drain_target = None;
    let explicit_grant = decide(&mut state, &cfg, Duration::from_secs(8));
    assert!(
        matches!(
            explicit_grant.as_slice(),
            [
                ScheduleDecision::Grant {
                    request_id: 3,
                    workers: 4,
                    reservation_mb: 299,
                    degraded_mode: false,
                    ..
                },
                ..
            ]
        ),
        "explicit workers must be preserved once drain clears: {explicit_grant:?}"
    );
}

#[test]
fn pressure_gate_hysteresis_requires_4s_debounce() {
    let cfg = HostConfig::default();
    let mut state = SchedulerState::new(base_pressure(10_000));
    let mut high = base_pressure(10_000);
    high.psi_memory_some_avg10 = Some(15.0);
    state.update_pressure(high, &cfg, Duration::from_secs(10));
    assert_eq!(state.gate_state, GateState::Throttled);

    // Drops below low watermark at t=12s -> still throttled until t=16s.
    let low = base_pressure(10_000);
    state.update_pressure(low, &cfg, Duration::from_secs(12));
    assert_eq!(state.gate_state, GateState::Throttled);
    state.update_pressure(low, &cfg, Duration::from_secs(15));
    assert_eq!(state.gate_state, GateState::Throttled);
    state.update_pressure(low, &cfg, Duration::from_secs(16));
    assert_eq!(state.gate_state, GateState::Open);
}

#[test]
fn throttled_gate_serializes_when_idle_and_blocks_under_critical() {
    let cfg = HostConfig::default();
    let mut p = base_pressure(8_000);
    p.psi_memory_full_avg10 = Some(4.0); // >= 3.0 high watermark, < 6.0 critical
    let mut state = SchedulerState::new(p);
    state.update_pressure(p, &cfg, Duration::from_secs(1));
    assert_eq!(state.gate_state, GateState::Throttled);

    // With running empty and host non-critical, first Normal job runs serialized at W=1.
    state.enqueue(make_req(1, "s1", "cargo", Priority::Normal, 1));
    state.enqueue(make_req(2, "s2", "cargo", Priority::Normal, 1));
    let d = decide(&mut state, &cfg, Duration::from_secs(1));
    assert!(matches!(
        d[0],
        ScheduleDecision::Grant {
            request_id: 1,
            workers: 1,
            ..
        }
    ));
    // Second Normal job stays throttled while the serialized job is running.
    assert!(matches!(
        d[1],
        ScheduleDecision::UpdateWait {
            request_id: 2,
            ref reason,
            ..
        } if reason.contains("throttled")
    ));

    // Under critical PSI (>= 2 * 3.0 = 6.0) combined with live RAM scarcity (< reserve_mb),
    // even an idle queue defers admission cleanly.
    state.running.clear();
    p.mem_available_mb = 2048;
    p.psi_memory_full_avg10 = Some(6.5);
    state.update_pressure(p, &cfg, Duration::from_secs(2));
    let d2 = decide(&mut state, &cfg, Duration::from_secs(2));
    assert!(matches!(
        d2[0],
        ScheduleDecision::UpdateWait {
            request_id: 2,
            ref reason,
            ..
        } if reason.contains("throttled")
    ));
}

#[test]
fn bounded_wait_rejects_with_ex_tempfail_when_locked() {
    let cfg = HostConfig::default();
    let mut state = SchedulerState::new(base_pressure(12_000));

    let mut req1 = make_req(1, "s1", "pytest", Priority::Normal, 0);
    req1.locks = vec![LockKey::try_new("host:port:5432").expect("lock")];
    let mut req2 = make_req(2, "s2", "pytest", Priority::Normal, 1);
    req2.locks = vec![LockKey::try_new("host:port:5432").expect("lock")];

    state.enqueue(req1);
    state.enqueue(req2);

    let d0 = decide(&mut state, &cfg, Duration::from_secs(1));
    assert!(matches!(
        d0[0],
        ScheduleDecision::Grant { request_id: 1, .. }
    ));
    assert!(matches!(
        d0[1],
        ScheduleDecision::UpdateWait {
            request_id: 2,
            position: 1,
            ..
        }
    ));

    // At t=61s, req2 waited >= 60s and is lock-blocked -> Rejected with hint.
    let d61 = decide(&mut state, &cfg, Duration::from_secs(61));
    assert!(matches!(
        d61[0],
        ScheduleDecision::Reject { request_id: 2, .. }
    ));
}

#[test]
fn lease_lifecycle_and_reannounce_restore_locks_and_reject_conflicts() {
    let cfg = HostConfig::default();
    let mut state = SchedulerState::new(base_pressure(12_000));
    let lock = LockKey::try_new("repo:build").expect("lock");

    let mut req1 = make_req(1, "s1", "cargo", Priority::Normal, 0);
    let fingerprint = req1.fingerprint.clone();
    req1.locks = vec![lock.clone()];
    state.enqueue(req1);

    let d0 = decide(&mut state, &cfg, Duration::from_secs(0));
    let lease_id = match &d0[0] {
        ScheduleDecision::Grant { lease_id, .. } => lease_id.clone(),
        other => panic!("expected grant, got {other:?}"),
    };
    assert_eq!(
        state.running[&lease_id].lifecycle,
        LeaseLifecycleState::Granted
    );
    assert!(state.mark_running(&lease_id, Duration::from_secs(1)));
    assert_eq!(
        state.running[&lease_id].lifecycle,
        LeaseLifecycleState::Running
    );

    let lost = state.mark_lost_and_release(&lease_id).expect("lost lease");
    assert_eq!(lost.lifecycle, LeaseLifecycleState::Lost);
    assert!(!state.held_locks.contains_key(&lock));
    assert!(!state.running.contains_key(&lease_id));

    // Simulate daemon restart on fresh SchedulerState and client Reannounce.
    let mut restarted = SchedulerState::new(base_pressure(12_000));
    let announced = tinycorgi_protocol::ReannouncedLease {
        lease_id: lease_id.clone(),
        fingerprint,
        session_id: SessionId::try_new("s1").expect("session"),
        reservation_mb: 2048,
        allocated_workers: 4,
        locks: vec![lock.clone()],
        handle: tinycorgi_protocol::ContainmentHandle::ProcessGroup {
            pgid: 4242,
            root_pid: 4242,
            start_time_ticks: 99,
        },
        started_at_unix_s: 1_700_000_000,
        deadline_sec: None,
        retried: false,
    };
    restarted
        .reannounce_lease(
            &announced,
            cfg.policy.default_deadline_sec,
            Duration::from_secs(2),
        )
        .expect("first reannounce succeeds");
    assert_eq!(
        restarted.running[&lease_id].lifecycle,
        LeaseLifecycleState::Running
    );
    assert!(restarted.held_locks.contains_key(&lock));
    assert!(restarted.record_heartbeat(&lease_id, 1024, Duration::from_secs(2)));
    let previous_headroom = restarted.headroom_mb(&cfg);
    let mut grown = announced.clone();
    grown.reservation_mb = 3_000;
    restarted
        .reannounce_lease(
            &grown,
            cfg.policy.default_deadline_sec,
            Duration::from_secs(3),
        )
        .expect("reconnect to the same daemon");
    assert_eq!(restarted.running[&lease_id].reservation_mb, 3_000);
    assert!(restarted.headroom_mb(&cfg) < previous_headroom);
    restarted
        .reannounce_lease(
            &announced,
            cfg.policy.default_deadline_sec,
            Duration::from_secs(3),
        )
        .expect("reconnect after a stale sample");
    assert_eq!(restarted.running[&lease_id].reservation_mb, 3_000);

    // A second reannounce claiming the same lock under another LeaseId is rejected.
    let mut conflicting = announced.clone();
    conflicting.lease_id = LeaseId::try_new("tc_other_lease").expect("other lease");
    assert!(
        restarted
            .reannounce_lease(
                &conflicting,
                cfg.policy.default_deadline_sec,
                Duration::from_secs(2)
            )
            .is_err()
    );

    // New job requesting the same lock must queue while the reannounced lease is live.
    let mut req2 = make_req(2, "s2", "cargo", Priority::Normal, 3);
    req2.locks = vec![lock];
    restarted.enqueue(req2);
    let d2 = decide(&mut restarted, &cfg, Duration::from_secs(3));
    assert!(matches!(
        d2[0],
        ScheduleDecision::UpdateWait {
            request_id: 2,
            position: 1,
            ..
        }
    ));
}

#[test]
fn adaptive_cpu_reserves_capacity_and_uses_fresh_demand() {
    let mut cfg = HostConfig::default();
    cfg.policy.adaptive_cpu_reserve = Some(1);
    let mut state = SchedulerState::new(base_pressure(14_000));
    state.enqueue(make_req(1, "a", "cargo", Priority::Normal, 0));
    decide(&mut state, &cfg, Duration::ZERO);
    assert_eq!(automatic_cpu_cap(&state, &cfg), 0);
    state
        .running
        .values_mut()
        .next()
        .expect("lease")
        .cpu_millicores = Some(1500);
    assert_eq!(automatic_cpu_cap(&state, &cfg), 5);
    let mut explicit = make_req(2, "b", "pytest", Priority::Normal, 0);
    explicit.explicit_workers = Some(6);
    state.enqueue(explicit);
    state.host_hold = Some("Windows commit headroom low".into());
    assert!(
        decide(&mut state, &cfg, Duration::ZERO)
            .iter()
            .all(|decision| !matches!(decision, ScheduleDecision::Grant { .. }))
    );
    state.host_hold = None;
    assert!(matches!(
        decide(&mut state, &cfg, Duration::ZERO)[0],
        ScheduleDecision::Grant { workers: 6, .. }
    ));
}

#[test]
fn known_test_pair_is_opt_in_and_excludes_unknown_workloads() {
    let cfg = HostConfig::from_toml_str("[policy]\nknown_test_pair_max_mb=1800").expect("policy");
    let mut state = SchedulerState::new(base_pressure(14_000));
    let mut cargo = cold_request(1, "cargo", Priority::Normal);
    cargo.explicit_workers = Some(1);
    state.enqueue(cargo);
    decide(&mut state, &cfg, Duration::ZERO);
    let mut pytest = cold_request(2, "pytest", Priority::Normal);
    pytest.fingerprint.subcommand = "run".into();
    assert_eq!(cold_test_pair_budget_mb(&state, &cfg, &pytest), Some(1800));
    pytest.memory_model.is_generic_cold_start = true;
    assert_eq!(cold_test_pair_budget_mb(&state, &cfg, &pytest), None);
    assert!(
        HostConfig::from_toml_str(
            "[policy]\nknown_test_pair_max_mb=1800\ncold_cargo_pair_max_mb=1800"
        )
        .is_err()
    );
}

#[test]
fn cold_cargo_pair_respects_limits_and_explicit_flags() {
    let mut cfg = HostConfig::default();
    cfg.policy.cold_cargo_pair_max_mb = Some(1800);
    let mut state = SchedulerState::new(base_pressure(14_000));
    let request = |id| {
        let mut req = cold_request(id, "cargo", Priority::Normal);
        req.explicit_workers = Some(2);
        req
    };
    state.enqueue(request(1));
    decide(&mut state, &cfg, Duration::ZERO);
    let now = Duration::from_secs(1);
    let blocked = |state: &SchedulerState, req: QueuedRequest| {
        let mut state = state.clone();
        state.enqueue(req);
        assert!(
            decide(&mut state, &cfg, now)
                .iter()
                .all(|d| !matches!(d, ScheduleDecision::Grant { .. }))
        );
    };
    blocked(&state, cold_request(2, "cargo", Priority::Normal));
    let mut build = request(2);
    build.fingerprint.subcommand = "build".into();
    blocked(&state, build);
    let mut busy = state.clone();
    busy.pressure.psi_memory_some_avg10 = Some(95.0);
    blocked(&busy, request(2));
    let mut scarce = state.clone();
    scarce.pressure.mem_available_mb = cfg.host.memory_reserve_mb + 2000;
    blocked(&scarce, request(2));
    state.enqueue(request(2));
    assert!(matches!(
        decide(&mut state, &cfg, now)[0],
        ScheduleDecision::Grant { workers: 2, .. }
    ));
    blocked(&state, request(3));
    assert!(HostConfig::from_toml_str("[policy]\ncold_cargo_pair_max_mb=0").is_err());
}

mod shadow_backfill {
    use super::*;

    fn lock(name: &str) -> LockKey {
        LockKey::try_new(name).expect("valid lock key")
    }

    fn session(name: &str) -> SessionId {
        SessionId::try_new(name).expect("valid session")
    }

    /// Builds a state where lease `1` from session `holder-session` already holds `lock_name`.
    fn granted_lock_state(lock_name: &str) -> (HostConfig, SchedulerState) {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(base_pressure(14_000));
        let mut holder = make_req(1, "holder-session", "cargo", Priority::Normal, 0);
        holder.explicit_workers = Some(1);
        holder.locks = vec![lock(lock_name)];
        state.enqueue(holder);
        let decisions = decide(&mut state, &cfg, Duration::ZERO);
        assert!(matches!(
            decisions.first(),
            Some(ScheduleDecision::Grant { request_id: 1, .. })
        ));
        assert!(state.held_locks.contains_key(&lock(lock_name)));
        (cfg, state)
    }

    #[test]
    fn reports_non_head_candidates_that_would_fit_behind_blocked_heads() {
        let (cfg, mut state) = granted_lock_state("host:port:5432");
        let now = Duration::from_secs(1);

        // Session "sess-lock": head is blocked by the exclusive lock, follower fits on its own.
        let mut locked_head = make_req(10, "sess-lock", "cargo", Priority::Normal, 0);
        locked_head.locks = vec![lock("host:port:5432")];
        state.enqueue(locked_head);
        let mut follower = make_req(11, "sess-lock", "pytest", Priority::Normal, 0);
        follower.explicit_workers = Some(2);
        let follower_model = follower.memory_model;
        state.enqueue(follower);

        // Session "sess-ram": head asks for more RAM than headroom, follower fits.
        let mut oversized_head = make_req(20, "sess-ram", "cargo", Priority::Normal, 0);
        oversized_head.memory_model = MemoryModel {
            base_mb: 20_000.0,
            per_worker_mb: 0.0,
            is_cold_start: false,
            is_generic_cold_start: false,
            sample_count: 5,
        };
        state.enqueue(oversized_head);
        let mut small_follower = make_req(21, "sess-ram", "pytest", Priority::Normal, 0);
        small_follower.explicit_workers = Some(1);
        let small_model = small_follower.memory_model;
        state.enqueue(small_follower);

        let candidates = shadow_backfill_candidates(&state, &cfg, now);
        assert_eq!(candidates.len(), 2, "candidates: {candidates:?}");

        // BTreeMap session order: "sess-lock" precedes "sess-ram"; queue_position skips heads.
        assert_eq!(candidates[0].session_id, session("sess-lock"));
        assert_eq!(candidates[0].request_id, 11);
        assert_eq!(candidates[0].queue_position, 1);
        assert_eq!(candidates[0].fingerprint.runner, "pytest");
        assert_eq!(
            candidates[0].outcome,
            ShadowBackfillOutcome::Grant {
                workers: 2,
                reservation_mb: follower_model.estimate_mb(2),
            }
        );

        assert_eq!(candidates[1].session_id, session("sess-ram"));
        assert_eq!(candidates[1].request_id, 21);
        assert_eq!(candidates[1].queue_position, 1);
        assert_eq!(
            candidates[1].outcome,
            ShadowBackfillOutcome::Grant {
                workers: 1,
                reservation_mb: small_model.estimate_mb(1),
            }
        );

        // Default admission does not backfill behind a blocked head, but it does eliminate the
        // impossible head so that session's feasible follower can progress as the new head.
        let mut admission = state.clone();
        let decisions = decide(&mut admission, &cfg, now);
        assert!(
            decisions.iter().all(|decision| !matches!(
                decision,
                ScheduleDecision::Grant {
                    request_id: 10 | 11,
                    ..
                }
            )),
            "decide() must not backfill behind the locked head: {decisions:?}"
        );
        assert!(
            decisions.iter().any(|decision| matches!(
                decision,
                ScheduleDecision::Reject {
                    request_id: 20,
                    budget: Some(_),
                    ..
                }
            )),
            "impossible head must be rejected with a budget: {decisions:?}"
        );
        assert!(
            decisions
                .iter()
                .any(|decision| matches!(decision, ScheduleDecision::Grant { request_id: 21, .. })),
            "feasible follower must become head and progress: {decisions:?}"
        );
        assert_eq!(admission.queued_len(), 2);
    }

    #[test]
    fn probe_never_mutates_scheduler_state() {
        let (cfg, mut state) = granted_lock_state("host:port:5432");
        let mut head = make_req(10, "sess-a", "cargo", Priority::Normal, 0);
        head.locks = vec![lock("host:port:5432")];
        state.enqueue(head);
        let mut follower = make_req(11, "sess-a", "cargo", Priority::Normal, 0);
        follower.last_wait_reason = Some("queued".to_string());
        state.enqueue(follower);
        let mut second = make_req(12, "sess-a", "cargo", Priority::Normal, 0);
        second.explicit_workers = Some(1);
        state.enqueue(second);

        let before_json = serde_json::to_string(&state).expect("state serializes");
        let before_queues = state.session_queues.clone();
        let before_running = state.running.clone();
        let before_locks = state.held_locks.clone();

        let candidates = shadow_backfill_candidates(&state, &cfg, Duration::from_secs(1));
        assert_eq!(candidates.len(), 2, "candidates: {candidates:?}");
        assert_eq!(candidates[0].request_id, 11);
        assert_eq!(candidates[0].queue_position, 1);
        assert_eq!(candidates[1].request_id, 12);
        assert_eq!(candidates[1].queue_position, 2);
        assert!(matches!(
            candidates[1].outcome,
            ShadowBackfillOutcome::Grant { workers: 1, .. }
        ));

        // Full serde snapshot covers private monotonic counters (lease seq/epoch) too.
        assert_eq!(
            serde_json::to_string(&state).expect("state serializes"),
            before_json
        );
        assert_eq!(state.session_queues, before_queues);
        assert_eq!(state.running, before_running);
        assert_eq!(state.held_locks, before_locks);
    }

    #[test]
    fn respects_lock_gate_explicit_workers_and_pressure_throttle() {
        let (cfg, mut state) = granted_lock_state("host:port:5432");
        let now = Duration::from_secs(1);

        let mut head = make_req(30, "sess-a", "cargo", Priority::Normal, 0);
        head.locks = vec![lock("host:port:5432")];
        state.enqueue(head);
        let mut locked_follower = make_req(31, "sess-a", "cargo", Priority::Normal, 0);
        locked_follower.locks = vec![lock("host:port:5432")];
        locked_follower.explicit_workers = Some(1);
        locked_follower.memory_model.base_mb = 100.0;
        locked_follower.memory_model.per_worker_mb = 100.0;
        state.enqueue(locked_follower);
        let mut free_follower = make_req(32, "sess-a", "cargo", Priority::Normal, 0);
        free_follower.explicit_workers = Some(3);
        let free_model = free_follower.memory_model;
        state.enqueue(free_follower);

        let candidates = shadow_backfill_candidates(&state, &cfg, now);
        assert_eq!(candidates.len(), 2, "candidates: {candidates:?}");

        // The tiny locked follower would fit on RAM alone, yet the lock gate must still hold it.
        match &candidates[0].outcome {
            ShadowBackfillOutcome::Wait { reason } => {
                assert!(
                    reason.contains("host:port:5432"),
                    "lock name missing from reason: {reason}"
                );
                assert!(
                    reason.contains("holder-session"),
                    "holder session missing from reason: {reason}"
                );
            }
            other @ ShadowBackfillOutcome::Grant { .. } => {
                panic!("locked non-head candidate must wait, got {other:?}")
            }
        }

        // Explicit worker flag (`INV-05`) is honored verbatim instead of being reshaped.
        assert_eq!(
            candidates[1].outcome,
            ShadowBackfillOutcome::Grant {
                workers: 3,
                reservation_mb: free_model.estimate_mb(3),
            }
        );

        // Throttled pressure gate holds non-head candidates with the same reason as a head.
        state.gate_state = GateState::Throttled;
        let throttled = shadow_backfill_candidates(&state, &cfg, now);
        let free_candidate = throttled
            .iter()
            .find(|candidate| candidate.request_id == 32)
            .expect("candidate 32 is reported");
        match &free_candidate.outcome {
            ShadowBackfillOutcome::Wait { reason } => {
                assert_eq!(reason, "host pressure gate throttled");
            }
            other @ ShadowBackfillOutcome::Grant { .. } => {
                panic!("throttled gate must hold the candidate, got {other:?}")
            }
        }
    }

    #[test]
    fn reports_only_non_head_queue_entries() {
        let (cfg, mut state) = granted_lock_state("host:port:5432");
        let mut head = make_req(40, "sess-a", "cargo", Priority::Normal, 0);
        head.locks = vec![lock("host:port:5432")];
        state.enqueue(head);

        // Only a head is queued in "sess-a"; the granted holder already left its queue.
        assert_eq!(shadow_backfill_candidates(&state, &cfg, Duration::ZERO), []);

        let empty = SchedulerState::new(base_pressure(14_000));
        assert_eq!(shadow_backfill_candidates(&empty, &cfg, Duration::ZERO), []);
    }
}

mod infeasible_admission {
    use super::*;
    use tinycorgi_protocol::AdmissionBudget;

    fn pressure(total_mb: u64, avail_mb: u64) -> HostPressureSample {
        HostPressureSample {
            mem_total_mb: total_mb,
            mem_available_mb: avail_mb,
            logical_cores: 8,
            psi_memory_some_avg10: Some(0.5),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        }
    }

    fn model(base_mb: f64, per_worker_mb: f64) -> MemoryModel {
        MemoryModel {
            base_mb,
            per_worker_mb,
            is_cold_start: false,
            is_generic_cold_start: false,
            sample_count: 5,
        }
    }

    fn exact_model(target_mb: u64) -> MemoryModel {
        let safety = crate::estimator::MEMORY_SAFETY_FACTOR;
        let mut base_mb = target_mb as f64 / safety;
        for _ in 0..8 {
            let candidate = model(base_mb, 0.0);
            let estimate = candidate.estimate_mb(1);
            if estimate == target_mb {
                return candidate;
            }
            base_mb += (target_mb as f64 - estimate as f64) / safety;
        }
        panic!("could not construct a memory model estimating exactly {target_mb} MB");
    }

    fn reject_for(
        decisions: &[ScheduleDecision],
        request_id: u64,
    ) -> (&str, &str, Option<AdmissionBudget>) {
        decisions
            .iter()
            .find_map(|decision| match decision {
                ScheduleDecision::Reject {
                    request_id: id,
                    reason,
                    agent_hint,
                    budget,
                    ..
                } if *id == request_id => Some((reason.as_str(), agent_hint.as_str(), *budget)),
                _ => None,
            })
            .unwrap_or_else(|| panic!("request {request_id} must be rejected: {decisions:?}"))
    }

    #[test]
    fn maximum_explicit_workers_and_legacy_rejection_are_bounded() {
        let prior = MemoryModel::from_history_or_prior("cargo", &[], None, 8, 2048);
        assert_eq!(lower_worker_limit(prior, u32::MAX, 5120), Some(7));
        let old = serde_json::json!({"Reject":{"request_id":4,"session_id":"legacy","reason":"busy","agent_hint":"retry"}});
        let decoded: ScheduleDecision =
            serde_json::from_value(old.clone()).expect("legacy rejection");
        assert_eq!(serde_json::to_value(decoded).expect("encode"), old);
    }

    #[test]
    fn impossible_requests_are_rejected_before_drain_and_unblock_queues() {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(pressure(16_384, 14_000));

        let mut impossible = make_req(1, "blocked", "cargo", Priority::Normal, 0);
        impossible.origin = IngressOrigin::DirectShim;
        impossible.explicit_workers = Some(1);
        impossible.memory_model = model(13_000.0, 0.0);
        let mut follower = make_req(2, "blocked", "pytest", Priority::Normal, 0);
        follower.origin = IngressOrigin::CliRun;
        follower.explicit_workers = Some(1);
        follower.memory_model = model(400.0, 0.0);
        let mut other = make_req(3, "other", "pytest", Priority::Normal, 0);
        other.origin = IngressOrigin::CliRun;
        other.explicit_workers = Some(1);
        other.memory_model = model(300.0, 0.0);

        state.enqueue(impossible);
        state.enqueue(follower);
        state.enqueue(other);

        let decisions = decide(&mut state, &cfg, Duration::ZERO);
        let (reason, hint, budget) = reject_for(&decisions, 1);
        assert!(reason.starts_with("code=infeasible_memory;"), "{reason}");
        assert!(reason.contains("needed_mb=14950;"), "{reason}");
        assert!(reason.contains("ceiling_mb=12288;"), "{reason}");
        assert!(!hint.contains("Do NOT modify code"), "{hint}");
        assert_eq!(
            budget,
            Some(AdmissionBudget {
                needed_mb: 14_950,
                ceiling_mb: 12_288,
                suggested_workers: None,
            })
        );

        let grants: Vec<(u64, u64)> = decisions
            .iter()
            .filter_map(|decision| match decision {
                ScheduleDecision::Grant {
                    request_id,
                    reservation_mb,
                    ..
                } => Some((*request_id, *reservation_mb)),
                _ => None,
            })
            .collect();
        assert_eq!(grants, vec![(2, 460), (3, 345)]);
        assert_eq!(state.queued_len(), 0);
        assert_eq!(state.drain_target, None);
    }

    #[test]
    fn feasible_heavy_is_preserved_and_drain_starts_at_the_clock_boundary() {
        let mut cfg = HostConfig::default();
        cfg.policy.max_wait_heavy_sec = 5;
        let mut state = SchedulerState::new(pressure(16_384, 12_000));

        let mut blocker = make_req(100, "blocker", "cargo", Priority::Normal, 0);
        blocker.origin = IngressOrigin::CliRun;
        blocker.explicit_workers = Some(1);
        blocker.memory_model = model(3000.0, 0.0);
        state.enqueue(blocker);
        assert!(matches!(
            decide(&mut state, &cfg, Duration::ZERO).as_slice(),
            [ScheduleDecision::Grant {
                request_id: 100,
                ..
            }]
        ));

        let mut heavy = make_req(1, "heavy", "cargo", Priority::Background, 10);
        heavy.origin = IngressOrigin::CliRun;
        heavy.explicit_workers = Some(2);
        heavy.memory_model = model(4000.0, 500.0);
        state.enqueue(heavy);

        let before_boundary = decide(&mut state, &cfg, Duration::from_millis(14_999));
        assert!(matches!(
            before_boundary.as_slice(),
            [ScheduleDecision::UpdateWait { request_id: 1, .. }]
        ));
        assert_eq!(state.drain_target, None);

        let at_boundary = decide(&mut state, &cfg, Duration::from_secs(15));
        assert!(matches!(
            at_boundary.as_slice(),
            [ScheduleDecision::UpdateWait { request_id: 1, .. }]
        ));
        assert_eq!(state.drain_target, Some(1));
        assert_eq!(state.queued_len(), 1);

        let running_ids: Vec<_> = state.running.keys().cloned().collect();
        for lease_id in running_ids {
            state.release_lease(&lease_id);
        }
        let granted = decide(&mut state, &cfg, Duration::from_secs(16));
        assert!(matches!(
            granted.as_slice(),
            [ScheduleDecision::Grant {
                request_id: 1,
                workers: 2,
                reservation_mb: 5750,
                degraded_mode: false,
                ..
            }]
        ));
        assert_eq!(state.drain_target, None);
    }

    #[test]
    fn explicit_worker_flags_are_preserved_and_impossible_explicit_gets_advice() {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(pressure(16_384, 14_000));

        let mut impossible = make_req(1, "explicit-wide", "cargo", Priority::Normal, 0);
        impossible.origin = IngressOrigin::CliRun;
        impossible.explicit_workers = Some(4);
        impossible.memory_model = model(1000.0, 4000.0);
        let mut feasible = make_req(2, "explicit-ok", "pytest", Priority::Normal, 0);
        feasible.origin = IngressOrigin::CliRun;
        feasible.explicit_workers = Some(4);
        feasible.memory_model = model(500.0, 500.0);

        state.enqueue(impossible);
        state.enqueue(feasible);
        let decisions = decide(&mut state, &cfg, Duration::ZERO);
        let (reason, hint, budget) = reject_for(&decisions, 1);
        assert!(reason.starts_with("code=infeasible_memory;"), "{reason}");
        assert!(reason.contains("suggested_workers=2;"), "{reason}");
        assert!(hint.contains("2 workers or fewer"), "{hint}");
        assert!(!hint.contains("Do NOT modify code"), "{hint}");
        assert_eq!(
            budget,
            Some(AdmissionBudget {
                needed_mb: 19_550,
                ceiling_mb: 12_288,
                suggested_workers: Some(2),
            })
        );
        assert!(matches!(
            decisions
                .iter()
                .find(|d| matches!(d, ScheduleDecision::Grant { request_id: 2, .. })),
            Some(ScheduleDecision::Grant {
                workers: 4,
                reservation_mb: 2875,
                degraded_mode: false,
                ..
            })
        ));
    }

    #[test]
    fn unknown_host_and_temporarily_low_ram_never_false_reject() {
        let cfg = HostConfig::default();

        let mut low = SchedulerState::new(pressure(16_384, 256));
        let mut waiting = make_req(1, "low-ram", "cargo", Priority::Normal, 0);
        waiting.origin = IngressOrigin::DirectShim;
        waiting.explicit_workers = Some(1);
        waiting.memory_model = model(4000.0, 0.0);
        low.enqueue(waiting);
        let decisions = decide(&mut low, &cfg, Duration::ZERO);
        assert!(
            matches!(
                decisions.as_slice(),
                [ScheduleDecision::UpdateWait { request_id: 1, .. }]
            ),
            "{decisions:?}"
        );
        low.pressure = pressure(16_384, 14_000);
        let decisions = decide(&mut low, &cfg, Duration::from_secs(1));
        assert!(
            matches!(
                decisions.as_slice(),
                [ScheduleDecision::Grant {
                    request_id: 1,
                    workers: 1,
                    ..
                }]
            ),
            "{decisions:?}"
        );

        let mut unknown = SchedulerState::new(pressure(0, 14_000));
        let mut waiting = make_req(1, "unknown-host", "cargo", Priority::Normal, 0);
        waiting.origin = IngressOrigin::DirectShim;
        waiting.explicit_workers = Some(1);
        waiting.memory_model = model(4000.0, 0.0);
        unknown.enqueue(waiting);
        let decisions = decide(&mut unknown, &cfg, Duration::ZERO);
        assert!(
            matches!(
                decisions.as_slice(),
                [ScheduleDecision::UpdateWait { request_id: 1, reason, .. }]
                    if !reason.starts_with("code=")
            ),
            "{decisions:?}"
        );
        unknown.pressure = pressure(16_384, 14_000);
        let decisions = decide(&mut unknown, &cfg, Duration::from_secs(1));
        assert!(
            matches!(
                decisions.as_slice(),
                [ScheduleDecision::Grant { request_id: 1, .. }]
            ),
            "{decisions:?}"
        );

        let mut held = SchedulerState::new(pressure(16_384, 14_000));
        held.host_hold = Some("waiting for host pressure sample".to_owned());
        let mut huge = make_req(1, "held-host", "cargo", Priority::Normal, 0);
        huge.origin = IngressOrigin::DirectShim;
        huge.explicit_workers = Some(1);
        huge.memory_model = model(13_000.0, 0.0);
        held.enqueue(huge);
        let decisions = decide(&mut held, &cfg, Duration::ZERO);
        assert!(
            matches!(
                decisions.as_slice(),
                [ScheduleDecision::UpdateWait { request_id: 1, reason, .. }]
                    if reason.starts_with("waiting for host pressure sample")
            ),
            "{decisions:?}"
        );
        assert_eq!(held.queued_len(), 1);
    }

    #[test]
    fn bounded_emergency_w1_uses_half_reserve_and_budget_boundaries() {
        let mut cfg = HostConfig::default();
        cfg.policy.agent_max_queue_wait_sec = 5;

        let mut state = SchedulerState::new(pressure(4096, 4096));
        let mut at_ceiling = make_req(1, "bounded", "cargo", Priority::Normal, 0);
        at_ceiling.origin = IngressOrigin::DirectShim;
        at_ceiling.explicit_workers = Some(1);
        at_ceiling.memory_model = exact_model(2560);
        state.enqueue(at_ceiling);
        let before = decide(&mut state, &cfg, Duration::from_secs(4));
        assert!(
            matches!(
                before.as_slice(),
                [ScheduleDecision::UpdateWait { request_id: 1, .. }]
            ),
            "{before:?}"
        );
        let at = decide(&mut state, &cfg, Duration::from_secs(5));
        assert!(
            matches!(
                at.as_slice(),
                [ScheduleDecision::Grant {
                    request_id: 1,
                    workers: 1,
                    reservation_mb: 2560,
                    degraded_mode: true,
                    ..
                }]
            ),
            "{at:?}"
        );

        let mut over = SchedulerState::new(pressure(4096, 4096));
        let mut too_large = make_req(1, "too-large", "cargo", Priority::Normal, 0);
        too_large.origin = IngressOrigin::DirectShim;
        too_large.explicit_workers = Some(1);
        too_large.memory_model = exact_model(2561);
        over.enqueue(too_large);
        let decisions = decide(&mut over, &cfg, Duration::ZERO);
        let (reason, _, budget) = reject_for(&decisions, 1);
        assert!(reason.starts_with("code=infeasible_memory;"), "{reason}");
        assert_eq!(
            budget,
            Some(AdmissionBudget {
                needed_mb: 2561,
                ceiling_mb: 2560,
                suggested_workers: None,
            })
        );

        let mut wide = SchedulerState::new(pressure(4096, 4096));
        let mut explicit = make_req(1, "explicit", "cargo", Priority::Normal, 0);
        explicit.origin = IngressOrigin::DirectShim;
        explicit.explicit_workers = Some(2);
        explicit.memory_model = model(500.0, 200.0);
        wide.enqueue(explicit);
        let decisions = decide(&mut wide, &cfg, Duration::ZERO);
        let (reason, _, budget) = reject_for(&decisions, 1);
        assert!(reason.contains("suggested_workers=1;"), "{reason}");
        assert_eq!(
            budget,
            Some(AdmissionBudget {
                needed_mb: 1035,
                ceiling_mb: 1024,
                suggested_workers: Some(1),
            })
        );
    }

    #[test]
    fn simulation_4_8_16_32_gib_respects_ceiling_boundaries() {
        let cases = [
            (4096u64, 1024u64, 2560u64),
            (8192, 5120, 6144),
            (16_384, 12_288, 12_288),
            (32_768, 24_576, 24_576),
        ];
        for (total_mb, normal_ceiling, emergency_ceiling) in cases {
            let mut cfg = HostConfig::default();
            cfg.policy.agent_max_queue_wait_sec = 5;

            let mut fit = SchedulerState::new(pressure(total_mb, total_mb));
            let mut request = make_req(1, "fit", "cargo", Priority::Normal, 0);
            request.origin = IngressOrigin::CliRun;
            request.explicit_workers = Some(1);
            request.memory_model = exact_model(normal_ceiling);
            fit.enqueue(request);
            let decisions = decide(&mut fit, &cfg, Duration::ZERO);
            assert!(
                matches!(
                    decisions.as_slice(),
                    [ScheduleDecision::Grant {
                        request_id: 1,
                        workers: 1,
                        reservation_mb,
                        degraded_mode: false,
                        ..
                    }] if *reservation_mb == normal_ceiling
                ),
                "total={total_mb} normal fit: {decisions:?}"
            );

            let mut over_normal = SchedulerState::new(pressure(total_mb, total_mb));
            let mut request = make_req(1, "over-normal", "cargo", Priority::Normal, 0);
            request.origin = IngressOrigin::DirectShim;
            request.explicit_workers = Some(1);
            request.memory_model = exact_model(normal_ceiling + 1);
            over_normal.enqueue(request);
            let decisions = decide(&mut over_normal, &cfg, Duration::ZERO);
            if emergency_ceiling > normal_ceiling {
                assert!(
                    matches!(
                        decisions.as_slice(),
                        [ScheduleDecision::UpdateWait { request_id: 1, .. }]
                    ),
                    "total={total_mb} normal+1 before timeout: {decisions:?}"
                );
                let decisions = decide(&mut over_normal, &cfg, Duration::from_secs(5));
                assert!(
                    matches!(
                        decisions.as_slice(),
                        [ScheduleDecision::Grant {
                            request_id: 1,
                            workers: 1,
                            reservation_mb,
                            degraded_mode: true,
                            ..
                        }] if *reservation_mb == normal_ceiling + 1
                    ),
                    "total={total_mb} normal+1 emergency: {decisions:?}"
                );
            } else {
                let (_, _, budget) = reject_for(&decisions, 1);
                assert_eq!(
                    budget,
                    Some(AdmissionBudget {
                        needed_mb: normal_ceiling + 1,
                        ceiling_mb: emergency_ceiling,
                        suggested_workers: None,
                    }),
                    "total={total_mb}"
                );
            }

            for (origin, ceiling_mb) in [
                (IngressOrigin::CliRun, normal_ceiling),
                (IngressOrigin::DirectShim, emergency_ceiling),
            ] {
                let mut state = SchedulerState::new(pressure(total_mb, total_mb));
                let mut request = make_req(1, "over", "cargo", Priority::Normal, 0);
                request.origin = origin;
                request.explicit_workers = Some(1);
                request.memory_model = exact_model(ceiling_mb + 1);
                state.enqueue(request);
                let decisions = decide(&mut state, &cfg, Duration::ZERO);
                let (_, _, budget) = reject_for(&decisions, 1);
                assert_eq!(
                    budget,
                    Some(AdmissionBudget {
                        needed_mb: ceiling_mb + 1,
                        ceiling_mb,
                        suggested_workers: None
                    }),
                    "total={total_mb} origin={origin:?}"
                );
            }
        }
    }

    #[test]
    fn queue_timeout_clock_boundary_and_structured_timeout_reject() {
        let mut cfg = HostConfig::default();
        cfg.policy.agent_max_queue_wait_sec = 5;
        let mut state = SchedulerState::new(pressure(16_384, 14_000));
        let lock = LockKey::try_new("host:port:5432").expect("lock");

        let mut holder = make_req(1, "holder", "pytest", Priority::Normal, 0);
        holder.origin = IngressOrigin::CliRun;
        holder.explicit_workers = Some(1);
        holder.locks = vec![lock.clone()];
        state.enqueue(holder);
        assert!(matches!(
            decide(&mut state, &cfg, Duration::ZERO).as_slice(),
            [ScheduleDecision::Grant { request_id: 1, .. }]
        ));

        let mut waiter = make_req(2, "waiter", "pytest", Priority::Normal, 100);
        waiter.origin = IngressOrigin::DirectShim;
        waiter.explicit_workers = Some(1);
        waiter.locks = vec![lock];
        waiter.memory_model = model(500.0, 0.0);
        state.enqueue(waiter);

        let before_enqueue = decide(&mut state, &cfg, Duration::from_secs(99));
        assert!(matches!(
            before_enqueue.as_slice(),
            [ScheduleDecision::UpdateWait { request_id: 2, .. }]
        ));

        let before_boundary = decide(&mut state, &cfg, Duration::from_millis(104_999));
        assert!(matches!(
            before_boundary.as_slice(),
            [ScheduleDecision::UpdateWait { request_id: 2, .. }]
        ));

        let at_boundary = decide(&mut state, &cfg, Duration::from_secs(105));
        let (reason, hint, budget) = reject_for(&at_boundary, 2);
        assert!(reason.starts_with("code=admission_timeout;"), "{reason}");
        assert!(reason.contains("cause=lock_held;"), "{reason}");
        assert!(reason.contains("needed_mb=575;"), "{reason}");
        assert!(reason.contains("ceiling_mb=12288;"), "{reason}");
        assert_eq!(budget, None);
        assert!(!hint.contains("Do NOT modify code"), "{hint}");
        assert!(hint.contains("Admission deferred after 5s"), "{hint}");
        assert_eq!(state.queued_len(), 0);
    }

    #[test]
    fn configured_kernel_limits_stay_fixed_across_reservations() {
        let mut cfg = HostConfig::default();
        cfg.host.kernel_memory_high_mb = Some(900);
        cfg.host.kernel_memory_max_mb = Some(1_200);
        let mut state = SchedulerState::new(pressure(16_384, 14_000));
        let headroom_before = state.headroom_mb(&cfg);

        let mut first = make_req(1, "sess-a", "cargo", Priority::Normal, 0);
        first.explicit_workers = Some(1);
        first.memory_model = exact_model(1_150);
        let mut second = make_req(2, "sess-b", "cargo", Priority::Normal, 0);
        second.explicit_workers = Some(1);
        second.memory_model = exact_model(2_400);
        state.enqueue(first);
        state.enqueue(second);

        let decisions = decide(&mut state, &cfg, Duration::ZERO);
        let grants = decisions
            .iter()
            .filter_map(|decision| match decision {
                ScheduleDecision::Grant {
                    request_id,
                    forecast_mb,
                    reservation_mb,
                    memory_high_mb,
                    memory_max_mb,
                    ..
                } => Some((
                    *request_id,
                    *forecast_mb,
                    *reservation_mb,
                    *memory_high_mb,
                    *memory_max_mb,
                )),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(grants.len(), 2, "both requests fit: {decisions:?}");
        for (_, forecast, reservation, high, max) in &grants {
            assert_eq!(forecast, reservation);
            assert_eq!(*high, Some(900));
            assert_eq!(*max, Some(1_200));
        }
        let reservations: Vec<u64> = grants.iter().map(|grant| grant.2).collect();
        assert_ne!(reservations[0], reservations[1]);
        assert_eq!(
            state.headroom_mb(&cfg),
            headroom_before.saturating_sub(reservations.iter().sum::<u64>())
        );

        let mut default_state = SchedulerState::new(pressure(16_384, 14_000));
        let mut request = make_req(1, "sess-a", "cargo", Priority::Normal, 0);
        request.explicit_workers = Some(1);
        request.memory_model = exact_model(1_150);
        default_state.enqueue(request);
        let default_decisions = decide(&mut default_state, &HostConfig::default(), Duration::ZERO);
        assert!(matches!(
            default_decisions.as_slice(),
            [ScheduleDecision::Grant {
                reservation_mb: 1_150,
                memory_high_mb: None,
                memory_max_mb: None,
                ..
            }]
        ));
    }
}

mod conservative_backfill {
    use super::*;

    fn lock(name: &str) -> LockKey {
        LockKey::try_new(name).expect("valid lock key")
    }

    fn session(name: &str) -> SessionId {
        SessionId::try_new(name).expect("valid session")
    }

    fn exact_model(target_mb: u64) -> MemoryModel {
        let safety = crate::estimator::MEMORY_SAFETY_FACTOR;
        let mut base_mb = target_mb as f64 / safety;
        for _ in 0..8 {
            let candidate = MemoryModel {
                base_mb,
                per_worker_mb: 0.0,
                is_cold_start: false,
                is_generic_cold_start: false,
                sample_count: 10,
            };
            let estimate = candidate.estimate_mb(1);
            if estimate == target_mb {
                return candidate;
            }
            base_mb += (target_mb as f64 - estimate as f64) / safety;
        }
        panic!("could not construct a memory model estimating exactly {target_mb} MB");
    }

    fn request(
        id: u64,
        session_name: &str,
        target_mb: u64,
        locks: Vec<LockKey>,
        priority: Priority,
    ) -> QueuedRequest {
        let mut req = make_req(id, session_name, "cargo", priority, 0);
        req.origin = IngressOrigin::CliRun;
        req.explicit_workers = Some(1);
        req.memory_model = exact_model(target_mb);
        req.locks = locks;
        req
    }

    /// Grants a tiny lease that holds `lock`, returning the state and its lease ID.
    fn lock_holder(lock_name: &str) -> (HostConfig, SchedulerState, LockKey, LeaseId) {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(base_pressure(14_000));
        let held = lock(lock_name);
        let holder = request(1, "holder", 100, vec![held.clone()], Priority::Normal);
        state.enqueue(holder);
        let lease_id = match decide(&mut state, &cfg, Duration::ZERO).as_slice() {
            [
                ScheduleDecision::Grant {
                    request_id: 1,
                    lease_id,
                    ..
                },
            ] => lease_id.clone(),
            decisions => panic!("expected the lock holder grant, got {decisions:?}"),
        };
        (cfg, state, held, lease_id)
    }

    fn grants(decisions: &[ScheduleDecision]) -> Vec<(u64, u32, u64)> {
        decisions
            .iter()
            .filter_map(|decision| match decision {
                ScheduleDecision::Grant {
                    request_id,
                    workers,
                    reservation_mb,
                    ..
                } => Some((*request_id, *workers, *reservation_mb)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn surplus_grant_preserves_protected_head_reservation() {
        let (cfg, mut state, held_lock, holder_lease) = lock_holder("host:db");
        let head = request(2, "head", 4_000, vec![held_lock], Priority::Normal);
        let backfill = request(3, "backfill", 1_000, Vec::new(), Priority::Normal);
        state.enqueue(head);
        state.enqueue(backfill);

        let decisions = decide(&mut state, &cfg, Duration::from_secs(1));
        assert_eq!(
            grants(&decisions),
            vec![(3, 1, 1_000)],
            "later head must run only from surplus: {decisions:?}"
        );
        assert_eq!(
            state.session_queues[&session("head")]
                .front()
                .expect("protected head stays queued")
                .request_id,
            2
        );
        assert_eq!(
            state.running[&holder_lease].locks,
            vec![lock("host:db")],
            "backfill must not disturb the existing lock holder"
        );

        state.release_lease(&holder_lease);
        let protected = decide(&mut state, &cfg, Duration::from_secs(2));
        assert_eq!(
            grants(&protected),
            vec![(2, 1, 4_000)],
            "protected head must retain its reservation after surplus is consumed: {protected:?}"
        );
    }

    #[test]
    fn insufficient_surplus_waits_even_when_absolute_headroom_fits() {
        let (cfg, mut state, held_lock, holder_lease) = lock_holder("host:db");
        let before = state.headroom_mb(&cfg);
        assert!(before > 4_000, "fixture requires spare absolute headroom");
        let head = request(2, "head", 8_000, vec![held_lock], Priority::Normal);
        let backfill = request(3, "backfill", 4_000, Vec::new(), Priority::Normal);
        state.enqueue(head);
        state.enqueue(backfill);

        let decisions = decide(&mut state, &cfg, Duration::from_secs(1));
        assert!(
            grants(&decisions).is_empty(),
            "backfill candidate exceeds the surplus left after the protected head's 8000 MB earmark: {decisions:?}"
        );
        assert_eq!(state.session_queues[&session("backfill")].len(), 1);
        assert!(decisions.iter().any(|decision| matches!(
            decision,
            ScheduleDecision::UpdateWait {
                request_id: 3,
                reason,
                ..
            } if reason.contains("protected head #2")
                && reason.contains("surplus")
                && reason.contains("4000 MB")
        )));

        state.release_lease(&holder_lease);
        let protected = decide(&mut state, &cfg, Duration::from_secs(2));
        assert!(
            grants(&protected).contains(&(2, 1, 8_000)),
            "protected head must still be eligible: {protected:?}"
        );
    }

    #[test]
    fn lock_conflict_with_a_waiting_head_waits_while_disjoint_backfill_grants() {
        let (cfg, mut state, held_lock, holder_lease) = lock_holder("host:db");
        let wanted = lock("repo:build");
        let head = request(
            2,
            "head",
            2_000,
            vec![held_lock, wanted.clone()],
            Priority::Normal,
        );
        let conflicting = request(
            3,
            "conflicting",
            500,
            vec![wanted.clone()],
            Priority::Normal,
        );
        let disjoint = request(4, "disjoint", 500, Vec::new(), Priority::Normal);
        state.enqueue(head);
        state.enqueue(conflicting);
        state.enqueue(disjoint);

        let decisions = decide(&mut state, &cfg, Duration::from_secs(1));
        assert_eq!(
            grants(&decisions),
            vec![(4, 1, 500)],
            "only the lock-disjoint candidate may backfill: {decisions:?}"
        );
        assert_eq!(state.session_queues[&session("conflicting")].len(), 1);
        assert!(decisions.iter().any(|decision| matches!(
            decision,
            ScheduleDecision::UpdateWait {
                request_id: 3,
                reason,
                reason_group: QueueReasonGroup::Lock,
                ..
            } if reason.contains("repo:build") && reason.contains("protected head #2")
        )));

        state.release_lease(&holder_lease);
        let protected = decide(&mut state, &cfg, Duration::from_secs(2));
        assert!(
            grants(&protected).contains(&(2, 1, 2_000)),
            "protected head must acquire both requested locks: {protected:?}"
        );
    }

    #[test]
    fn same_session_fifo_is_never_bypassed_by_backfill() {
        let (cfg, mut state, held_lock, holder_lease) = lock_holder("host:db");
        let head = request(2, "same", 2_000, vec![held_lock], Priority::Normal);
        let follower = request(3, "same", 100, Vec::new(), Priority::Normal);
        let other = request(4, "other", 100, Vec::new(), Priority::Normal);
        state.enqueue(head);
        state.enqueue(follower);
        state.enqueue(other);

        let decisions = decide(&mut state, &cfg, Duration::from_secs(1));
        assert_eq!(
            grants(&decisions),
            vec![(4, 1, 100)],
            "other-session head may backfill, same-session follower must not: {decisions:?}"
        );
        let same = &state.session_queues[&session("same")];
        assert_eq!(same.len(), 2);
        assert_eq!(same[0].request_id, 2);
        assert_eq!(same[1].request_id, 3);

        state.release_lease(&holder_lease);
        let ordered = decide(&mut state, &cfg, Duration::from_secs(2));
        let ids = grants(&ordered)
            .into_iter()
            .map(|(id, _, _)| id)
            .collect::<Vec<_>>();
        assert_eq!(
            ids,
            vec![2, 3],
            "session FIFO must drain head first: {ordered:?}"
        );
    }

    #[test]
    fn backfill_is_bounded_and_protected_head_still_grants_after_release() {
        let (cfg, mut state, held_lock, holder_lease) = lock_holder("host:db");
        let head = request(2, "head", 5_000, vec![held_lock], Priority::Normal);
        state.enqueue(head);
        let mut candidate_ids = Vec::new();
        for index in 0..8u64 {
            let id = 10 + index;
            candidate_ids.push(id);
            state.enqueue(request(
                id,
                &format!("candidate-{index}"),
                100,
                Vec::new(),
                Priority::Normal,
            ));
        }

        let decisions = decide(&mut state, &cfg, Duration::from_secs(1));
        let admitted = grants(&decisions);
        assert_eq!(
            admitted.len(),
            MAX_BACKFILL_GRANTS_PER_DECIDE as usize,
            "backfill grants must stay bounded per decide call: {decisions:?}"
        );
        assert!(
            admitted
                .iter()
                .all(|(id, workers, reservation)| candidate_ids.contains(id)
                    && *workers == 1
                    && *reservation == 100)
        );
        assert_eq!(
            state.session_queues[&session("head")]
                .front()
                .map(|r| r.request_id),
            Some(2),
            "protected head must remain queued"
        );
        assert!(
            state.headroom_mb(&cfg) >= 5_000,
            "backfill must leave the protected head's reservation intact"
        );
        assert_eq!(
            state.queued_len(),
            1 + candidate_ids.len() - admitted.len(),
            "remaining candidates must stay queued"
        );

        state.release_lease(&holder_lease);
        let protected = decide(&mut state, &cfg, Duration::from_secs(2));
        assert!(
            grants(&protected).contains(&(2, 1, 5_000)),
            "protected head must grant once its blocker clears: {protected:?}"
        );
    }

    #[test]
    fn headroom_blocked_head_leaves_no_surplus_for_later_head() {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(base_pressure(14_000));
        let blocker = request(1, "blocker", 5_000, Vec::new(), Priority::Normal);
        state.enqueue(blocker);
        let blocker_decisions = decide(&mut state, &cfg, Duration::ZERO);
        let blocker_lease = match blocker_decisions.as_slice() {
            [
                ScheduleDecision::Grant {
                    request_id: 1,
                    lease_id,
                    ..
                },
            ] => lease_id.clone(),
            decisions => panic!("expected blocker grant, got {decisions:?}"),
        };

        let head = request(2, "head", 10_000, Vec::new(), Priority::Normal);
        let later = request(3, "later", 500, Vec::new(), Priority::Normal);
        state.enqueue(head);
        state.enqueue(later);

        let decisions = decide(&mut state, &cfg, Duration::from_secs(1));
        assert!(
            grants(&decisions).is_empty(),
            "later head must not consume the headroom blocked head's reservation: {decisions:?}"
        );
        assert!(decisions.iter().any(|decision| matches!(
            decision,
            ScheduleDecision::UpdateWait {
                request_id: 3,
                reason,
                ..
            } if reason.contains("surplus 0 MB")
        )));

        state.release_lease(&blocker_lease);
        let protected = decide(&mut state, &cfg, Duration::from_secs(6));
        assert!(
            grants(&protected).contains(&(2, 1, 10_000)),
            "headroom-blocked head must grant after capacity frees and stagger elapses: {protected:?}"
        );
    }
}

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
fn wfq_fairness_balances_two_concurrent_agent_sessions() {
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
fn wfq_fairness_keeps_a_burst_of_sessions_balanced() {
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
            "WFQ should keep every prefix balanced, prefix {prefix_len} has {counts:?}"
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
            decisions.as_slice().first(),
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

        // Default admission is untouched: blocked heads still hold their followers in place.
        let mut admission = state.clone();
        let decisions = decide(&mut admission, &cfg, now);
        assert!(
            decisions
                .iter()
                .all(|decision| !matches!(decision, ScheduleDecision::Grant { .. })),
            "decide() must not backfill behind a blocked head: {decisions:?}"
        );
        assert_eq!(admission.queued_len(), 4);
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

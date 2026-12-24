//! Property-based verification of the 5 core mathematical invariants of `scheduler::decide`.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use proptest::prelude::*;
use tinycorgi_core::estimator::MemoryModel;
use tinycorgi_core::scheduler::{
    HostPressureSample, QueuedRequest, ScheduleDecision, SchedulerState, decide,
};
use tinycorgi_protocol::{Fingerprint, HostConfig, IngressOrigin, LockKey, Priority, SessionId};

#[derive(Debug, Clone)]
enum SimEvent {
    Enqueue {
        session_idx: u8,
        priority_idx: u8,
        explicit_workers: Option<u32>,
        base_mb: u64,
        per_worker_mb: u64,
        lock_mask: u8,
        dt_ms: u64,
    },
    Heartbeat {
        target_idx: usize,
        usage_mb: u64,
        dt_ms: u64,
    },
    Finish {
        target_idx: usize,
        dt_ms: u64,
    },
    PressureChange {
        avail_mb: u64,
        psi_some: f64,
        dt_ms: u64,
    },
}

fn sim_event_strategy() -> impl Strategy<Value = SimEvent> {
    prop_oneof![
        (
            0u8..4,
            0u8..3,
            prop::option::of(1u32..=4),
            128u64..=1200,
            64u64..=512,
            0u8..8,
            0u64..=3000,
        )
            .prop_map(
                |(
                    session_idx,
                    priority_idx,
                    explicit_workers,
                    base_mb,
                    per_worker_mb,
                    lock_mask,
                    dt_ms,
                )| {
                    SimEvent::Enqueue {
                        session_idx,
                        priority_idx,
                        explicit_workers,
                        base_mb,
                        per_worker_mb,
                        lock_mask,
                        dt_ms,
                    }
                }
            ),
        (0usize..8, 64u64..=4096, 100u64..=2000).prop_map(|(target_idx, usage_mb, dt_ms)| {
            SimEvent::Heartbeat {
                target_idx,
                usage_mb,
                dt_ms,
            }
        }),
        (0usize..8, 100u64..=5000)
            .prop_map(|(target_idx, dt_ms)| SimEvent::Finish { target_idx, dt_ms }),
        (1024u64..=14000, 0.0f64..=25.0, 500u64..=4000).prop_map(|(avail_mb, psi_some, dt_ms)| {
            SimEvent::PressureChange {
                avail_mb,
                psi_some,
                dt_ms,
            }
        }),
    ]
}

fn lock_set_from_mask(mask: u8) -> Vec<LockKey> {
    let mut out = Vec::new();
    for bit in 0..3u8 {
        if (mask & (1 << bit)) != 0 {
            out.push(
                LockKey::try_new(format!("host:port:{}", 5432 + u16::from(bit))).expect("lock"),
            );
        }
    }
    out
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: ProptestConfig::default().cases.max(10_000),
        ..ProptestConfig::default()
    })]

    /// Verifies Budget Invariant, Mutual Exclusion, Deadlock-Free Locks, and Explicit Workers (INV-05).
    #[test]
    fn prop_scheduler_preserves_budget_locks_and_explicit_workers(
        events in prop::collection::vec(sim_event_strategy(), 1..80),
        interactive_probe in any::<bool>(),
        generic_probe in any::<bool>(),
        micro_stagger in any::<bool>(),
        adaptive_reserve in prop::option::of(0u32..10),
        known_pair in any::<bool>(),
    ) {
        let mut cfg = if interactive_probe {
            let mut toml = String::from(
                "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = 2000\n",
            );
            if generic_probe {
                toml = String::from("[policy.interactive_probe]\nrunner='generic'\ngeneric_program='/bin/true'\nmax_reservation_mb=256\n");
            }
            if micro_stagger {
                toml.push_str(
                    "[policy.interactive_probe.micro_stagger]\ndelay_ms = 3000\nmin_competing_reservation_mb = 512\n",
                );
            }
            HostConfig::from_toml_str(&toml).expect("valid interactive probe policy")
        } else {
            HostConfig::default()
        };
        cfg.policy.adaptive_cpu_reserve = adaptive_reserve;
        if !interactive_probe && known_pair {
            cfg.policy.known_test_pair_max_mb = Some(2000);
        } else if !interactive_probe && micro_stagger {
            cfg.policy.cold_cargo_pair_max_mb = Some(2000);
        }
        let initial = HostPressureSample {
            mem_total_mb: 16_384,
            mem_available_mb: 12_000,
            logical_cores: 8,
            psi_memory_some_avg10: Some(1.0),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        };
        let mut state = SchedulerState::new(initial);
        let mut now = Duration::from_secs(0);
        let mut next_req_id = 1u64;
        let mut expected_explicit: BTreeMap<u64, u32> = BTreeMap::new();

        for ev in events {
            match ev {
                SimEvent::Enqueue {
                    session_idx,
                    priority_idx,
                    explicit_workers,
                    base_mb,
                    per_worker_mb,
                    lock_mask,
                    dt_ms,
                } => {
                    now += Duration::from_millis(dt_ms);
                    let priority = match priority_idx {
                        0 => Priority::Interactive,
                        1 => Priority::Normal,
                        _ => Priority::Background,
                    };
                    let req_id = next_req_id;
                    next_req_id += 1;
                    if let Some(w) = explicit_workers {
                        expected_explicit.insert(req_id, w);
                    }
                    let generic = interactive_probe && generic_probe && session_idx % 2 == 0;
                    state.enqueue(QueuedRequest {
                        request_id: req_id,
                        session_id: SessionId::try_new(format!("sess_{session_idx}")).expect("sid"),
                        fingerprint: Fingerprint {
                            repo_id: "repo".into(),
                            runner: if generic { "generic" } else if session_idx % 2 == 0 { "pytest" } else { "cargo" }.into(),
                            subcommand: if session_idx % 2 == 0 { "run" } else { "test" }.into(),
                            normalized_target: "tests".into(),
                        },
                        priority,
                        explicit_workers,
                        max_workers_cap: 8,
                        memory_model: MemoryModel {
                            base_mb: base_mb as f64,
                            per_worker_mb: per_worker_mb as f64,
                            is_cold_start: !req_id.is_multiple_of(3),
                            is_generic_cold_start: generic && !req_id.is_multiple_of(3),
                            sample_count: if req_id.is_multiple_of(3) { 4 } else { 0 },
                        },
                        locks: lock_set_from_mask(lock_mask),
                        origin: IngressOrigin::DirectShim,
                        deadline_sec: 900,
                        enqueued_at: now,
                        generic_probe_match: generic,
                        last_wait_reason: None,
                    });
                }
                SimEvent::Heartbeat { target_idx, usage_mb, dt_ms } => {
                    now += Duration::from_millis(dt_ms);
                    if let Some(id) = state.running.keys().nth(target_idx % state.running.len().max(1)).cloned() {
                        state.record_heartbeat(&id, usage_mb, now);
                    }
                }
                SimEvent::Finish { target_idx, dt_ms } => {
                    now += Duration::from_millis(dt_ms);
                    if let Some(id) = state.running.keys().nth(target_idx % state.running.len().max(1)).cloned() {
                        state.release_lease(&id);
                    }
                }
                SimEvent::PressureChange { avail_mb, psi_some, dt_ms } => {
                    now += Duration::from_millis(dt_ms);
                    let mut sample = state.pressure;
                    sample.mem_available_mb = avail_mb;
                    sample.psi_memory_some_avg10 = Some(psi_some);
                    state.update_pressure(sample, &cfg, now);
                }
            }

            let headroom_before_tick = state.headroom_mb(&cfg);
            let unrealized_mb: u64 = state.running.values()
                .map(|lease| lease.reservation_mb.saturating_sub(lease.usage_mb))
                .sum();
            let committed_mb: u64 = state.running.values()
                .map(|lease| lease.reservation_mb.max(lease.usage_mb))
                .sum();
            let emergency_headroom_mb = state.pressure.mem_available_mb
                .saturating_sub(cfg.host.memory_reserve_mb / 2)
                .saturating_sub(unrealized_mb)
                .min((state.pressure.mem_total_mb * u64::from(cfg.host.max_managed_memory_pct) / 100)
                    .saturating_sub(committed_mb));
            let mut total_granted_mb = 0;
            let mut non_degraded_granted_mb = 0;
            state.host_hold = (now.as_secs() % 7 == 3).then(|| "I/O pressure".to_owned());
            let decisions = decide(&mut state, &cfg, now);

            for d in &decisions {
                if let ScheduleDecision::Grant {
                    request_id,
                    lease_id,
                    workers,
                    reservation_mb,
                    degraded_mode,
                    ..
                } = d
                {
                    prop_assert!(state.mark_running(lease_id, now));
                    prop_assert!(state.host_hold.is_none());
                    if let Some(&exp_w) = expected_explicit.get(request_id) {
                        prop_assert_eq!(*workers, exp_w, "explicit worker flag violated");
                    } else if let Some(reserve) = adaptive_reserve {
                        prop_assert!(*workers <= initial.logical_cores.saturating_sub(reserve).max(1));
                    }
                    total_granted_mb += *reservation_mb;
                    if !*degraded_mode {
                        non_degraded_granted_mb += *reservation_mb;
                    }
                }
            }

            // Budget Invariant: non-degraded grants in one tick never exceed available headroom.
            prop_assert!(
                non_degraded_granted_mb <= headroom_before_tick,
                "granted {non_degraded_granted_mb} MB > headroom {headroom_before_tick} MB"
            );
            prop_assert!(
                total_granted_mb <= emergency_headroom_mb,
                "granted {total_granted_mb} MB > degraded headroom {emergency_headroom_mb} MB"
            );

            // Mutual Exclusion & Deadlock-Free Lock Invariant: every held lock maps to an existing
            // running lease, and each lock appears on at most one running lease.
            let mut seen_locks: HashSet<LockKey> = HashSet::new();
            for (lease_id, lease) in &state.running {
                for lock in &lease.locks {
                    prop_assert!(
                        seen_locks.insert(lock.clone()),
                        "duplicate held lock {lock} on lease {lease_id}"
                    );
                    prop_assert_eq!(state.held_locks.get(lock), Some(lease_id));
                }
            }
            prop_assert_eq!(seen_locks.len(), state.held_locks.len());
        }
    }

    /// Verifies Bounded Starvation / Aging: any feasible queued job is admitted in finite steps
    /// once running jobs finish and host memory becomes available.
    #[test]
    fn prop_feasible_heavy_job_never_starves(
        tiny_count in 1usize..12,
        heavy_base_mb in 1500u64..=4500,
    ) {
        let cfg = HostConfig::default();
        let pressure = HostPressureSample {
            mem_total_mb: 16_384,
            mem_available_mb: 12_000,
            logical_cores: 8,
            psi_memory_some_avg10: Some(0.5),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        };
        let mut state = SchedulerState::new(pressure);
        let mut now = Duration::from_secs(0);

        // Enqueue a heavy Background job with CLI origin (no 60s bounded reject).
        state.enqueue(QueuedRequest {
            request_id: 1,
            session_id: SessionId::try_new("heavy_sess").expect("sid"),
            fingerprint: Fingerprint {
                repo_id: "r".into(),
                runner: "cargo".into(),
                subcommand: "test".into(),
                normalized_target: "all".into(),
            },
            priority: Priority::Background,
            explicit_workers: None,
            max_workers_cap: 4,
            memory_model: MemoryModel {
                base_mb: heavy_base_mb as f64,
                per_worker_mb: 256.0,
                is_cold_start: false,
                is_generic_cold_start: false,
                sample_count: 5,
            },
            locks: Vec::new(),
            origin: IngressOrigin::CliRun,
            deadline_sec: 900,
            enqueued_at: now,
            generic_probe_match: false,
            last_wait_reason: None,
        });

        // Hold memory temporarily with another running job so the heavy job must wait initially.
        state.enqueue(QueuedRequest {
            request_id: 2,
            session_id: SessionId::try_new("blocker").expect("sid"),
            fingerprint: Fingerprint {
                repo_id: "r".into(),
                runner: "cargo".into(),
                subcommand: "test".into(),
                normalized_target: "b".into(),
            },
            priority: Priority::Interactive,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_model: MemoryModel {
                base_mb: 6500.0,
                per_worker_mb: 500.0,
                is_cold_start: false,
                is_generic_cold_start: false,
                sample_count: 5,
            },
            locks: Vec::new(),
            origin: IngressOrigin::CliRun,
            deadline_sec: 900,
            enqueued_at: now,
            generic_probe_match: false,
            last_wait_reason: None,
        });

        let _ = decide(&mut state, &cfg, now);

        // Continuously arrive interactive medium jobs while advancing clock past max_wait_heavy_sec.
        let mut heavy_granted = false;
        for step in 0..20 {
            now += Duration::from_secs(5);
            if step < tiny_count {
                state.enqueue(QueuedRequest {
                    request_id: 10 + step as u64,
                    session_id: SessionId::try_new(format!("inter_{step}")).expect("sid"),
                    fingerprint: Fingerprint {
                        repo_id: "r".into(),
                        runner: "vitest".into(),
                        subcommand: "run".into(),
                        normalized_target: "unit".into(),
                    },
                    priority: Priority::Interactive,
                    explicit_workers: Some(1),
                    max_workers_cap: 1,
                    memory_model: MemoryModel {
                        base_mb: 800.0,
                        per_worker_mb: 200.0,
                        is_cold_start: false,
                        is_generic_cold_start: false,
                        sample_count: 5,
                    },
                    locks: Vec::new(),
                    origin: IngressOrigin::CliRun,
                    deadline_sec: 900,
                    enqueued_at: now,
                    generic_probe_match: false,
                    last_wait_reason: None,
                });
            }
            // Release all finished jobs after step 10 so headroom frees up while interactive jobs remain.
            if step >= 10 {
                let ids: Vec<_> = state.running.keys().cloned().collect();
                for id in ids {
                    state.release_lease(&id);
                }
            }
            for d in decide(&mut state, &cfg, now) {
                if matches!(d, ScheduleDecision::Grant { request_id: 1, .. }) {
                    heavy_granted = true;
                }
            }
            if heavy_granted {
                break;
            }
        }

        prop_assert!(heavy_granted, "feasible heavy job starved");
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: ProptestConfig::default().cases.max(512),
        ..ProptestConfig::default()
    })]

    /// Impossible heads are rejected with structured budget before drain, removed from their
    /// session queue, and let both same-session and other-session followers progress.
    #[test]
    fn prop_impossible_head_rejected_before_drain_and_followers_progress(
        total_mb in prop::sample::select(vec![4096u64, 8192, 16_384, 32_768]),
        bounded in any::<bool>(),
        explicit in prop::option::of(1u32..=4),
    ) {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(HostPressureSample {
            mem_total_mb: total_mb,
            mem_available_mb: total_mb,
            logical_cores: 8,
            psi_memory_some_avg10: Some(0.5),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        });
        let origin = if bounded {
            IngressOrigin::DirectShim
        } else {
            IngressOrigin::CliRun
        };
        let request = |request_id: u64, session: &str, base_mb: f64, explicit_workers| {
            QueuedRequest {
                request_id,
                session_id: SessionId::try_new(session).expect("sid"),
                fingerprint: Fingerprint {
                    repo_id: "repo".into(),
                    runner: "cargo".into(),
                    subcommand: "test".into(),
                    normalized_target: "all".into(),
                },
                priority: Priority::Normal,
                explicit_workers,
                max_workers_cap: 4,
                memory_model: MemoryModel {
                    base_mb,
                    per_worker_mb: 0.0,
                    is_cold_start: false,
                    is_generic_cold_start: false,
                    sample_count: 5,
                },
                locks: Vec::new(),
                origin,
                deadline_sec: 900,
                enqueued_at: Duration::ZERO,
                generic_probe_match: false,
                last_wait_reason: None,
            }
        };
        state.enqueue(request(1, "blocked", total_mb as f64, explicit));
        state.enqueue(request(2, "blocked", 64.0, Some(1)));
        state.enqueue(request(3, "other", 64.0, Some(1)));

        let decisions = decide(&mut state, &cfg, Duration::ZERO);
        let mut rejected_budget = None;
        let mut granted = HashSet::new();
        for decision in &decisions {
            match decision {
                ScheduleDecision::Reject {
                    request_id,
                    reason,
                    budget,
                    ..
                } => {
                    prop_assert_eq!(*request_id, 1, "only the impossible head may be rejected");
                    prop_assert!(reason.starts_with("code=infeasible_memory;"));
                    let budget = budget
                        .as_ref()
                        .expect("impossible rejection carries a structured budget");
                    prop_assert!(budget.needed_mb > budget.ceiling_mb);
                    rejected_budget = Some(*budget);
                }
                ScheduleDecision::Grant { request_id, .. } => {
                    granted.insert(*request_id);
                }
                ScheduleDecision::UpdateWait { .. } => {}
            }
        }
        prop_assert!(rejected_budget.is_some());
        prop_assert_eq!(state.drain_target, None);
        prop_assert!(
            !state
                .session_queues
                .values()
                .any(|queue| queue.iter().any(|req| req.request_id == 1))
        );
        prop_assert!(granted.contains(&2), "same-session follower must progress");
        prop_assert!(granted.contains(&3), "other session must progress");
    }

    /// Unknown host memory and temporarily low available RAM never trigger an immediate
    /// impossibility rejection for a request that fits the known host ceiling.
    #[test]
    fn prop_unknown_host_and_low_ram_never_false_reject(
        total_zero in any::<bool>(),
        avail_mb in 0u64..=16_384,
        base_mb in 64u64..=8000,
        explicit in prop::option::of(1u32..=4),
    ) {
        let cfg = HostConfig::default();
        let total_mb = if total_zero { 0 } else { 16_384 };
        let mut state = SchedulerState::new(HostPressureSample {
            mem_total_mb: total_mb,
            mem_available_mb: avail_mb,
            logical_cores: 8,
            psi_memory_some_avg10: Some(0.5),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        });
        state.enqueue(QueuedRequest {
            request_id: 1,
            session_id: SessionId::try_new("low-ram").expect("sid"),
            fingerprint: Fingerprint {
                repo_id: "repo".into(),
                runner: "pytest".into(),
                subcommand: "run".into(),
                normalized_target: "all".into(),
            },
            priority: Priority::Normal,
            explicit_workers: explicit,
            max_workers_cap: 8,
            memory_model: MemoryModel {
                base_mb: base_mb as f64,
                per_worker_mb: 0.0,
                is_cold_start: false,
                is_generic_cold_start: false,
                sample_count: 5,
            },
            locks: Vec::new(),
            origin: IngressOrigin::DirectShim,
            deadline_sec: 900,
            enqueued_at: Duration::ZERO,
            generic_probe_match: false,
            last_wait_reason: None,
        });
        let decisions = decide(&mut state, &cfg, Duration::ZERO);
        prop_assert!(
            decisions.iter().all(|decision| !matches!(
                decision,
                ScheduleDecision::Reject { request_id: 1, .. }
            )),
            "unexpected false reject: {decisions:?}"
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: ProptestConfig::default().cases.max(256),
        ..ProptestConfig::default()
    })]

    /// Conservative backfill never bypasses session FIFO, never grants a lock conflicting with
    /// the protected head, is bounded per decide call, leaves the protected head's explicit
    /// reservation intact, and still grants that head once its blocker releases.
    #[test]
    fn prop_conservative_backfill_preserves_fifo_locks_reservation_and_progress(
        head_base_mb in 500u64..=4000,
        head_per_worker_mb in 0u64..=800,
        candidate_base_mb in 64u64..=1500,
        candidate_per_worker_mb in 0u64..=300,
        candidate_masks in prop::collection::vec(0u8..8, 1..=10),
        ticks in 1u64..=3,
    ) {
        let cfg = HostConfig::default();
        let head_model = MemoryModel {
            base_mb: head_base_mb as f64,
            per_worker_mb: head_per_worker_mb as f64,
            is_cold_start: false,
            is_generic_cold_start: false,
            sample_count: 10,
        };
        let head_reservation = head_model.estimate_mb(1);
        let mut state = SchedulerState::new(HostPressureSample {
            mem_total_mb: 16_384,
            mem_available_mb: 14_000,
            logical_cores: 8,
            psi_memory_some_avg10: Some(0.5),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        });
        let mut now = Duration::ZERO;
        let mut holder = QueuedRequest {
            request_id: 1,
            session_id: SessionId::try_new("holder").expect("sid"),
            fingerprint: Fingerprint {
                repo_id: "repo".into(),
                runner: "cargo".into(),
                subcommand: "test".into(),
                normalized_target: "all".into(),
            },
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_model: MemoryModel {
                base_mb: 100.0,
                per_worker_mb: 0.0,
                is_cold_start: false,
                is_generic_cold_start: false,
                sample_count: 10,
            },
            locks: lock_set_from_mask(0b001),
            origin: IngressOrigin::CliRun,
            deadline_sec: 900,
            enqueued_at: now,
            generic_probe_match: false,
            last_wait_reason: None,
        };
        holder.locks = lock_set_from_mask(0b001);
        state.enqueue(holder);
        let holder_lease = match decide(&mut state, &cfg, now).as_slice() {
            [ScheduleDecision::Grant { request_id: 1, lease_id, .. }] => lease_id.clone(),
            decisions => panic!("expected holder grant, got {decisions:?}"),
        };

        let make = |id: u64, session: &str, model: MemoryModel, locks: Vec<LockKey>| QueuedRequest {
            request_id: id,
            session_id: SessionId::try_new(session).expect("sid"),
            fingerprint: Fingerprint {
                repo_id: "repo".into(),
                runner: "cargo".into(),
                subcommand: "test".into(),
                normalized_target: "all".into(),
            },
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_model: model,
            locks,
            origin: IngressOrigin::CliRun,
            deadline_sec: 900,
            enqueued_at: now,
            generic_probe_match: false,
            last_wait_reason: None,
        };

        // Head requests both lock 0 (held) and lock 1 (free), so lock 1 is reserved for it.
        state.enqueue(make(2, "head", head_model, lock_set_from_mask(0b011)));
        // Same-session follower must stay behind the head while the head is blocked.
        state.enqueue(make(3, "head", head_model, Vec::new()));
        for (index, mask) in candidate_masks.iter().enumerate() {
            let id = 10 + index as u64;
            let model = MemoryModel {
                base_mb: candidate_base_mb as f64,
                per_worker_mb: candidate_per_worker_mb as f64,
                is_cold_start: false,
                is_generic_cold_start: false,
                sample_count: 10,
            };
            state.enqueue(make(
                id,
                &format!("candidate-{index}"),
                model,
                lock_set_from_mask(*mask),
            ));
        }

        for _ in 0..ticks {
            now += Duration::from_secs(1);
            let decisions = decide(&mut state, &cfg, now);
            let mut grants_this_tick = 0u32;
            for decision in &decisions {
                if let ScheduleDecision::Grant {
                    request_id,
                    workers,
                    ..
                } = decision
                {
                    prop_assert!(*request_id >= 10, "only non-head session heads may backfill: {decision:?}");
                    let index = (*request_id - 10) as usize;
                    let mask = candidate_masks[index];
                    prop_assert_eq!(
                        mask & 0b010,
                        0,
                        "granted candidate {} took a lock reserved for the protected head",
                        request_id
                    );
                    prop_assert_eq!(
                        mask & 0b001,
                        0,
                        "granted candidate {} took a lock held by a running lease",
                        request_id
                    );
                    prop_assert_eq!(*workers, 1);
                    grants_this_tick += 1;
                }
            }
            prop_assert!(
                grants_this_tick <= 4,
                "backfill grants per decide call must stay bounded, saw {grants_this_tick}"
            );
            let head_queue = state
                .session_queues
                .get(&SessionId::try_new("head").expect("sid"))
                .expect("head session remains queued");
            prop_assert_eq!(head_queue[0].request_id, 2, "session head must stay at FIFO front");
            prop_assert!(
                head_queue.iter().any(|req| req.request_id == 3),
                "same-session follower must not be granted or removed early"
            );
            prop_assert!(
                state.headroom_mb(&cfg) >= head_reservation,
                "backfill consumed the protected head's earmarked reservation"
            );
        }

        state.release_lease(&holder_lease);
        now += Duration::from_secs(1);
        let protected = decide(&mut state, &cfg, now);
        prop_assert!(
            protected.iter().any(|decision| matches!(
                decision,
                ScheduleDecision::Grant {
                    request_id: 2,
                    workers: 1,
                    reservation_mb,
                    ..
                } if *reservation_mb == head_reservation
            )),
            "protected head must grant with its reservation after release: {protected:?}"
        );
    }

    /// A head blocked by current headroom reserves all of it from lower-ranked session heads;
    /// once the blocker releases, the head must be admitted first.
    #[test]
    fn prop_headroom_blocked_head_blocks_later_heads_until_capacity_frees(
        blocker_base_mb in 500u64..=5000,
        head_base_mb in 1000u64..=9000,
        candidate_base_mb in 64u64..=500,
    ) {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(HostPressureSample {
            mem_total_mb: 16_384,
            mem_available_mb: 14_000,
            logical_cores: 8,
            psi_memory_some_avg10: Some(0.5),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        });
        let model = |base_mb: u64| MemoryModel {
            base_mb: base_mb as f64,
            per_worker_mb: 0.0,
            is_cold_start: false,
            is_generic_cold_start: false,
            sample_count: 10,
        };
        let make = |id: u64, session: &str, base_mb: u64, enqueued_at| QueuedRequest {
            request_id: id,
            session_id: SessionId::try_new(session).expect("sid"),
            fingerprint: Fingerprint {
                repo_id: "repo".into(),
                runner: "cargo".into(),
                subcommand: "test".into(),
                normalized_target: "all".into(),
            },
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_model: model(base_mb),
            locks: Vec::new(),
            origin: IngressOrigin::CliRun,
            deadline_sec: 900,
            enqueued_at,
            generic_probe_match: false,
            last_wait_reason: None,
        };

        state.enqueue(make(1, "blocker", blocker_base_mb, Duration::ZERO));
        let blocker_lease = match decide(&mut state, &cfg, Duration::ZERO).as_slice() {
            [ScheduleDecision::Grant { request_id: 1, lease_id, .. }] => lease_id.clone(),
            decisions => panic!("expected blocker grant, got {decisions:?}"),
        };

        state.enqueue(make(2, "head", head_base_mb, Duration::ZERO));
        state.enqueue(make(3, "later", candidate_base_mb, Duration::ZERO));
        let headroom_before_tick = state.headroom_mb(&cfg);
        let decisions = decide(&mut state, &cfg, Duration::from_secs(1));
        let head_wait_reason = state
            .session_queues
            .get(&SessionId::try_new("head").expect("sid"))
            .and_then(|queue| queue.front())
            .filter(|req| req.request_id == 2)
            .and_then(|req| req.last_wait_reason.clone());
        let head_queued = head_wait_reason.is_some();
        let head_blocked_by_headroom = head_wait_reason
            .as_deref()
            .is_some_and(|reason| reason.contains("insufficient headroom"));
        if head_blocked_by_headroom {
            prop_assert!(
                decisions.iter().all(|decision| !matches!(
                    decision,
                    ScheduleDecision::Grant { request_id: 3, .. }
                        | ScheduleDecision::Reject { request_id: 2, .. }
                )),
                "a waiting headroom-blocked head must block later heads: {decisions:?}"
            );
            prop_assert!(
                state
                    .session_queues
                    .get(&SessionId::try_new("later").expect("sid"))
                    .is_some_and(|queue| queue.front().is_some_and(|req| req.request_id == 3)),
                "later head must remain queued while the head's reservation is protected"
            );
        }
        if head_queued {
            let head_reservation = model(head_base_mb).estimate_mb(1);
            let surplus_before = headroom_before_tick.saturating_sub(head_reservation);
            prop_assert!(
                state.headroom_mb(&cfg)
                    >= headroom_before_tick.saturating_sub(surplus_before),
                "later heads consumed memory reserved for the protected head"
            );
        }

        state.release_lease(&blocker_lease);
        let after_release = decide(&mut state, &cfg, Duration::from_secs(10));
        if head_queued {
            prop_assert!(
                after_release.iter().any(|decision| matches!(
                    decision,
                    ScheduleDecision::Grant {
                        request_id: 2,
                        workers: 1,
                        ..
                    }
                )),
                "headroom-blocked head must grant after the blocker releases: {after_release:?}"
            );
        }
    }
}

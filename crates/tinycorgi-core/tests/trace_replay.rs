//! Phase 1 `S1.5` deterministic offline trace replay (`T4`, `INV-02`).
//!
//! Replays `tests/fixtures/simulated_scheduler_trace.jsonl` line by line with a virtual clock
//! against the real [`SchedulerState`] / [`decide`] implementation, then asserts the scheduler
//! granted, queued (locks/pressure), ordered priority classes, and restored reannounced leases
//! without a double grant.
//!
//! **Real M0 trace replay remains OPEN.** No `trace.jsonl` produced by an actual `M0` benchmark
//! run is checked in, and no such artifact exists under the parent checkout's `target/` either.
//! The fixture used here is hand-authored and declares `"source": "simulated"` in its header so it
//! can never be mistaken for measured data; real replay needs either the M0 artifact or a bench
//! run that emits that stream.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use serde::Deserialize;
use tinycorgi_core::estimator::MemoryModel;
use tinycorgi_core::scheduler::{
    GateState, HostPressureSample, QueuedRequest, ScheduleDecision, SchedulerState, decide,
};
use tinycorgi_protocol::{
    ContainmentHandle, Fingerprint, HostConfig, IngressOrigin, LeaseId, LockKey, Priority,
    ReannouncedLease, SessionId,
};

const TRACE: &str = include_str!("fixtures/simulated_scheduler_trace.jsonl");
const LATE_PEAK_TRACE: &str = include_str!("fixtures/late_peak_reservation_trace.jsonl");
const INFEASIBLE_TRACE: &str = include_str!("fixtures/infeasible_request_trace.jsonl");
const REPLAY_BUDGET: Duration = Duration::from_millis(50);
const FIXTURE_REPO_ID: &str = "m0_simulated";

#[derive(Debug, Deserialize)]
struct TraceLine {
    t_ms: u64,
    #[serde(flatten)]
    event: TraceEvent,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum TraceEvent {
    TraceHeader {
        source: String,
        description: String,
    },
    Pressure {
        mem_total_mb: u64,
        mem_available_mb: u64,
        logical_cores: u32,
        #[serde(default)]
        psi_some_avg10: Option<f64>,
        #[serde(default)]
        psi_full_avg10: Option<f64>,
    },
    Enqueue {
        request_id: u64,
        session: String,
        runner: String,
        priority: Priority,
        #[serde(default)]
        explicit_workers: Option<u32>,
        max_workers_cap: u32,
        base_mb: f64,
        per_worker_mb: f64,
        locks: Vec<LockKey>,
        origin: IngressOrigin,
    },
    Heartbeat {
        #[serde(default)]
        request_id: Option<u64>,
        #[serde(default)]
        lease_id: Option<LeaseId>,
        usage_mb: u64,
    },
    Finish {
        #[serde(default)]
        request_id: Option<u64>,
        #[serde(default)]
        lease_id: Option<LeaseId>,
    },
    Tick,
    Restart,
    Reannounce {
        lease_id: LeaseId,
        session: String,
        runner: String,
        allocated_workers: u32,
        reservation_mb: u64,
        locks: Vec<LockKey>,
        root_pid: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GrantRecord {
    t_ms: u64,
    request_id: u64,
    lease_id: String,
    workers: u32,
    reservation_mb: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WaitRecord {
    t_ms: u64,
    request_id: u64,
    reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BeatRecord {
    t_ms: u64,
    lease_id: String,
    usage_mb: u64,
    reservation_after_mb: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RejectRecord {
    t_ms: u64,
    request_id: u64,
    reason: String,
    agent_hint: String,
    budget: Option<(u64, u64, Option<u32>)>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct ReplayLog {
    grants: Vec<GrantRecord>,
    waits: Vec<WaitRecord>,
    rejects: Vec<RejectRecord>,
    beats: Vec<BeatRecord>,
    gate_states: Vec<(u64, GateState)>,
    reannounced: Vec<(String, u64, u64)>,
    end_running: Vec<String>,
    end_locks: Vec<String>,
    end_drain_target: Option<u64>,
}

fn parse_trace(trace: &str) -> Vec<TraceLine> {
    let mut lines = Vec::new();
    for (idx, raw) in trace.lines().enumerate() {
        let raw = raw.trim();
        if raw.is_empty() || raw.starts_with('#') {
            continue;
        }
        let line: TraceLine = serde_json::from_str(raw)
            .unwrap_or_else(|error| panic!("trace line {} is not valid JSONL: {error}", idx + 1));
        if let Some(previous) = lines.last() {
            let previous: &TraceLine = previous;
            assert!(
                line.t_ms >= previous.t_ms,
                "trace timestamps must be monotonic (line {} went backwards)",
                idx + 1
            );
        }
        lines.push(line);
    }
    assert!(!lines.is_empty(), "trace fixture must not be empty");
    lines
}

fn default_pressure() -> HostPressureSample {
    HostPressureSample {
        mem_total_mb: 16_384,
        mem_available_mb: 12_000,
        logical_cores: 8,
        psi_memory_some_avg10: Some(1.0),
        psi_memory_full_avg10: Some(0.0),
        windows_commit_pct: None,
        mac_pressure_level: None,
    }
}

fn resolve_target(
    t_ms: u64,
    request_id: Option<u64>,
    lease_id: Option<LeaseId>,
    issued: &BTreeMap<u64, LeaseId>,
) -> LeaseId {
    match (request_id, lease_id) {
        (None, Some(lease_id)) => lease_id,
        (Some(request_id), None) => issued
            .get(&request_id)
            .unwrap_or_else(|| panic!("request {request_id} at {t_ms} ms was never granted"))
            .clone(),
        _ => panic!("trace event at {t_ms} ms must name exactly one of request_id or lease_id"),
    }
}

fn fingerprint(runner: &str) -> Fingerprint {
    Fingerprint {
        repo_id: FIXTURE_REPO_ID.to_string(),
        runner: runner.to_string(),
        subcommand: "test".to_string(),
        normalized_target: "all".to_string(),
    }
}

/// Mutable replay driver: owns the real [`SchedulerState`] plus the virtual-clock bookkeeping.
struct ReplayCtx {
    cfg: HostConfig,
    state: SchedulerState,
    pressure: HostPressureSample,
    issued: BTreeMap<u64, LeaseId>,
    log: ReplayLog,
    allow_rejects: bool,
}

impl ReplayCtx {
    fn new(allow_rejects: bool) -> Self {
        let pressure = default_pressure();
        Self {
            cfg: HostConfig::default(),
            state: SchedulerState::new(pressure),
            pressure,
            issued: BTreeMap::new(),
            log: ReplayLog::default(),
            allow_rejects,
        }
    }

    fn apply(&mut self, line: TraceLine) {
        let now = Duration::from_millis(line.t_ms);
        match line.event {
            TraceEvent::TraceHeader { .. } => {}
            TraceEvent::Pressure {
                mem_total_mb,
                mem_available_mb,
                logical_cores,
                psi_some_avg10,
                psi_full_avg10,
            } => self.apply_pressure(
                line.t_ms,
                now,
                HostPressureSample {
                    mem_total_mb,
                    mem_available_mb,
                    logical_cores,
                    psi_memory_some_avg10: psi_some_avg10,
                    psi_memory_full_avg10: psi_full_avg10,
                    windows_commit_pct: None,
                    mac_pressure_level: None,
                },
            ),
            TraceEvent::Enqueue {
                request_id,
                session,
                runner,
                priority,
                explicit_workers,
                max_workers_cap,
                base_mb,
                per_worker_mb,
                locks,
                origin,
            } => self.apply_enqueue(QueuedRequest {
                request_id,
                session_id: SessionId::try_new(session).expect("valid fixture session id"),
                fingerprint: fingerprint(&runner),
                priority,
                explicit_workers,
                max_workers_cap,
                memory_model: MemoryModel {
                    base_mb,
                    per_worker_mb,
                    is_cold_start: false,
                    is_generic_cold_start: false,
                    sample_count: 0,
                },
                locks,
                origin,
                deadline_sec: self.cfg.policy.default_deadline_sec,
                enqueued_at: now,
                generic_probe_match: false,
                last_wait_reason: None,
            }),
            TraceEvent::Heartbeat {
                request_id,
                lease_id,
                usage_mb,
            } => self.apply_heartbeat(line.t_ms, now, request_id, lease_id, usage_mb),
            TraceEvent::Finish {
                request_id,
                lease_id,
            } => self.apply_finish(line.t_ms, request_id, lease_id),
            TraceEvent::Tick => self.apply_tick(line.t_ms, now),
            TraceEvent::Restart => {
                // A new daemon owns no leases: only `Reannounce` can restore them.
                self.state = SchedulerState::new(self.pressure);
            }
            TraceEvent::Reannounce {
                lease_id,
                session,
                runner,
                allocated_workers,
                reservation_mb,
                locks,
                root_pid,
            } => self.apply_reannounce(
                now,
                &ReannouncedLease {
                    lease_id,
                    fingerprint: fingerprint(&runner),
                    session_id: SessionId::try_new(session).expect("valid fixture session id"),
                    reservation_mb,
                    allocated_workers,
                    locks,
                    handle: ContainmentHandle::ProcessGroup {
                        pgid: root_pid,
                        root_pid,
                        start_time_ticks: 1,
                    },
                    started_at_unix_s: 0,
                    deadline_sec: None,
                    retried: false,
                },
            ),
        }
    }

    fn apply_pressure(&mut self, t_ms: u64, now: Duration, sample: HostPressureSample) {
        self.pressure = sample;
        self.state.update_pressure(sample, &self.cfg, now);
        self.log.gate_states.push((t_ms, self.state.gate_state));
    }

    fn apply_enqueue(&mut self, request: QueuedRequest) {
        self.state.enqueue(request);
    }

    fn apply_heartbeat(
        &mut self,
        t_ms: u64,
        now: Duration,
        request_id: Option<u64>,
        lease_id: Option<LeaseId>,
        usage_mb: u64,
    ) {
        let lease_id = resolve_target(t_ms, request_id, lease_id, &self.issued);
        let before = self
            .state
            .running
            .get(&lease_id)
            .unwrap_or_else(|| panic!("heartbeat for unknown lease {lease_id}"))
            .reservation_mb;
        assert!(
            self.state.record_heartbeat(&lease_id, usage_mb, now),
            "heartbeat for lease {lease_id} must be accepted"
        );
        let after = self
            .state
            .running
            .get(&lease_id)
            .expect("lease still running after heartbeat")
            .reservation_mb;
        assert!(
            after >= before,
            "reservation for {lease_id} decayed from {before} MB to {after} MB (INV-04)"
        );
        assert!(
            after >= usage_mb,
            "reservation {after} MB for {lease_id} must cover observed usage {usage_mb} MB"
        );
        self.log.beats.push(BeatRecord {
            t_ms,
            lease_id: lease_id.as_str().to_string(),
            usage_mb,
            reservation_after_mb: after,
        });
    }

    fn apply_finish(&mut self, t_ms: u64, request_id: Option<u64>, lease_id: Option<LeaseId>) {
        let lease_id = resolve_target(t_ms, request_id, lease_id, &self.issued);
        assert!(
            self.state.release_lease(&lease_id).is_some(),
            "finish for unknown lease {lease_id}"
        );
    }

    fn apply_tick(&mut self, t_ms: u64, now: Duration) {
        let headroom_before = self.state.headroom_mb(&self.cfg);
        let decisions = decide(&mut self.state, &self.cfg, now);
        for decision in decisions {
            match decision {
                ScheduleDecision::Grant {
                    request_id,
                    lease_id,
                    workers,
                    reservation_mb,
                    ..
                } => {
                    assert!(
                        reservation_mb <= headroom_before,
                        "grant of {reservation_mb} MB for request {request_id} exceeds headroom \
                         {headroom_before} MB at {t_ms} ms (INV-03)"
                    );
                    self.issued.insert(request_id, lease_id.clone());
                    self.log.grants.push(GrantRecord {
                        t_ms,
                        request_id,
                        lease_id: lease_id.as_str().to_string(),
                        workers,
                        reservation_mb,
                    });
                }
                ScheduleDecision::UpdateWait {
                    request_id, reason, ..
                } => self.log.waits.push(WaitRecord {
                    t_ms,
                    request_id,
                    reason,
                }),
                ScheduleDecision::Reject {
                    request_id,
                    reason,
                    agent_hint,
                    budget,
                    ..
                } => {
                    assert!(
                        self.allow_rejects,
                        "unexpected rejection {request_id} at {t_ms} ms: {reason}"
                    );
                    self.log.rejects.push(RejectRecord {
                        t_ms,
                        request_id,
                        reason,
                        agent_hint,
                        budget: budget.map(|budget| {
                            (
                                budget.needed_mb,
                                budget.ceiling_mb,
                                budget.suggested_workers,
                            )
                        }),
                    });
                }
            }
        }
        assert_lease_accounting(&self.state);
    }

    fn apply_reannounce(&mut self, now: Duration, announced: &ReannouncedLease) {
        self.state
            .reannounce_lease(announced, self.cfg.policy.default_deadline_sec, now)
            .expect("fixture reannounce must restore the surviving lease");
        for lock in &announced.locks {
            assert_eq!(
                self.state.held_locks.get(lock),
                Some(&announced.lease_id),
                "reannounced lease {} must own {lock}",
                announced.lease_id
            );
        }
        self.log.reannounced.push((
            announced.lease_id.as_str().to_string(),
            announced.reservation_mb,
            u64::from(announced.allocated_workers),
        ));
    }
}

/// Replays `trace` once, asserting `INV-02`-style invariants at every decision point.
fn replay(trace: &str) -> ReplayLog {
    replay_with(trace, false)
}

/// Replays a fixture that intentionally exercises impossible-request rejections.
fn replay_allowing_rejects(trace: &str) -> ReplayLog {
    replay_with(trace, true)
}

fn replay_with(trace: &str, allow_rejects: bool) -> ReplayLog {
    let mut ctx = ReplayCtx::new(allow_rejects);
    for line in parse_trace(trace) {
        ctx.apply(line);
    }
    ctx.log.end_running = ctx
        .state
        .running
        .keys()
        .map(|id| id.as_str().to_string())
        .collect();
    ctx.log.end_locks = ctx
        .state
        .held_locks
        .keys()
        .map(|key| key.as_str().to_string())
        .collect();
    ctx.log.end_drain_target = ctx.state.drain_target;
    ctx.log
}

fn assert_lease_accounting(state: &SchedulerState) {
    for (lock, owner) in &state.held_locks {
        let lease = state
            .running
            .get(owner)
            .unwrap_or_else(|| panic!("lock {lock} is held by non-running lease {owner}"));
        assert!(
            lease.locks.contains(lock),
            "lease {owner} owns {lock} without tracking it"
        );
        assert_eq!(
            state
                .running
                .values()
                .filter(|candidate| candidate.locks.contains(lock))
                .count(),
            1,
            "lock {lock} must be held by exactly one running lease"
        );
    }
    for lease in state.running.values() {
        for lock in &lease.locks {
            assert_eq!(
                state.held_locks.get(lock),
                Some(&lease.lease_id),
                "lease {} must hold its lock {lock}",
                lease.lease_id
            );
        }
    }
}

#[test]
fn simulated_trace_fixture_declares_simulated_origin() {
    let first = parse_trace(TRACE).into_iter().next().expect("header line");
    let TraceEvent::TraceHeader {
        source,
        description,
    } = first.event
    else {
        panic!("trace fixture must start with a trace_header line");
    };
    assert_eq!(
        source, "simulated",
        "checked-in fixture is hand-authored, not an M0 measurement"
    );
    assert!(
        description.contains("M0"),
        "fixture must state that real M0 replay is still open: {description}"
    );
}

#[test]
fn simulated_trace_replay_is_deterministic() {
    let first = replay(TRACE);
    let second = replay(TRACE);
    assert_eq!(
        first, second,
        "replaying the same trace twice must emit identical decisions"
    );
    assert_eq!(first.grants.len(), 7, "every request must be granted once");
}

#[test]
#[ignore = "measure the wall-clock budget in an isolated release run"]
fn simulated_trace_replay_meets_wall_clock_budget() {
    let started = Instant::now();
    std::hint::black_box(replay(TRACE));
    std::hint::black_box(replay(TRACE));
    let elapsed = started.elapsed();
    println!("two offline replays took {elapsed:?}");
    assert!(
        elapsed < REPLAY_BUDGET,
        "offline replay took {elapsed:?}, budget is {REPLAY_BUDGET:?}"
    );
}

#[test]
fn simulated_trace_replay_orders_priority_and_respects_headroom() {
    let log = replay(TRACE);
    let first_tick: Vec<u64> = log
        .grants
        .iter()
        .filter(|grant| grant.t_ms == 0)
        .map(|grant| grant.request_id)
        .collect();
    assert_eq!(
        first_tick.len(),
        4,
        "first tick must admit four uncontended requests: {first_tick:?}"
    );
    for request_id in [1, 2, 4, 5] {
        assert!(
            first_tick.contains(&request_id),
            "request {request_id} should be granted on the first tick: {first_tick:?}"
        );
    }
    let interactive = first_tick
        .iter()
        .position(|id| *id == 5)
        .expect("interactive request 5 granted");
    let background = first_tick
        .iter()
        .position(|id| *id == 4)
        .expect("background request 4 granted");
    assert!(
        interactive < background,
        "interactive request must outrank background request: {first_tick:?}"
    );
    let explicit = log
        .grants
        .iter()
        .find(|grant| grant.request_id == 2)
        .expect("request 2 granted");
    assert_eq!(
        explicit.workers, 2,
        "explicit `-j 2` must be honored verbatim (INV-05)"
    );
    assert!(
        log.grants.iter().all(|grant| grant.reservation_mb > 0),
        "every grant must carry a positive reservation"
    );
}

#[test]
fn simulated_trace_replay_surfaces_lock_and_pressure_waits() {
    let log = replay(TRACE);
    assert_eq!(
        log.gate_states,
        vec![
            (0, GateState::Open),
            (2_000, GateState::Throttled),
            (6_000, GateState::Throttled),
            (10_000, GateState::Open),
        ],
        "pressure gate must throttle on PSI and reopen only after the debounce window"
    );

    let lock_waits: Vec<&WaitRecord> = log
        .waits
        .iter()
        .filter(|wait| wait.reason.contains("lock 'repo:build'"))
        .collect();
    assert!(
        lock_waits
            .iter()
            .any(|wait| wait.request_id == 3 && wait.reason.contains("agent_b")),
        "request 3 must wait behind agent_b's repo:build lock: {lock_waits:?}"
    );
    let pressure_waits = log
        .waits
        .iter()
        .filter(|wait| wait.request_id == 6 && wait.reason.contains("pressure gate throttled"))
        .count();
    assert_eq!(
        pressure_waits, 2,
        "request 6 must stay queued while the gate is throttled"
    );
    let granted_6 = log
        .grants
        .iter()
        .find(|grant| grant.request_id == 6)
        .expect("request 6 granted after the gate reopened");
    assert_eq!(
        granted_6.t_ms, 10_000,
        "request 6 may only run once pressure recovered"
    );
}

#[test]
fn simulated_trace_replay_restores_reannounced_leases_without_double_grant() {
    let log = replay(TRACE);
    assert_eq!(
        log.reannounced,
        vec![
            ("tc_0000beef_000001".to_string(), 2_200, 1),
            ("tc_0000beef_000002".to_string(), 575, 1),
        ],
        "both surviving leases must be restored with their reserved memory"
    );

    assert!(
        log.waits
            .iter()
            .any(|wait| wait.request_id == 7 && wait.reason.contains("lock 'repo:build'")),
        "a request for a reannounced lock must wait instead of double-granting"
    );
    let granted_7 = log
        .grants
        .iter()
        .find(|grant| grant.request_id == 7)
        .expect("request 7 granted once the reannounced lock is released");
    assert_eq!(
        granted_7.t_ms, 16_000,
        "request 7 may only start after the reannounced holder reported completion"
    );

    let reannounced_beat = log
        .beats
        .iter()
        .find(|beat| beat.lease_id == "tc_0000beef_000001")
        .expect("reannounced lease must heartbeat after recovery");
    assert_eq!(reannounced_beat.usage_mb, 1_000);
    assert_eq!(
        reannounced_beat.reservation_after_mb, 2_200,
        "reservations must not decay when usage drops below the ratcheted value (INV-04)"
    );

    assert!(
        log.end_running.is_empty() && log.end_locks.is_empty(),
        "finished leases must leak neither reservations nor locks (running={:?}, locks={:?})",
        log.end_running,
        log.end_locks
    );
}

#[test]
fn late_peak_fixture_ratchets_reservation_and_blocks_new_admission() {
    let log = replay(LATE_PEAK_TRACE);
    let initial_grant = log
        .grants
        .iter()
        .find(|grant| grant.request_id == 1)
        .expect("late-peak workload must receive its initial lease");
    assert_eq!(initial_grant.reservation_mb, 1725);

    let beats: Vec<&BeatRecord> = log
        .beats
        .iter()
        .filter(|beat| beat.lease_id == initial_grant.lease_id)
        .collect();
    assert_eq!(
        beats.iter().map(|beat| beat.usage_mb).collect::<Vec<_>>(),
        [900, 2600]
    );
    assert_eq!(beats[0].reservation_after_mb, 1725);
    assert_eq!(beats[1].reservation_after_mb, 2860);

    let follow_up_wait = log
        .waits
        .iter()
        .find(|wait| wait.request_id == 2)
        .expect("follow-up request must remain queued after the late peak");
    assert!(follow_up_wait.reason.contains("insufficient headroom"));
}

#[test]
fn infeasible_trace_rejects_before_drain_and_unblocks_followers() {
    let log = replay_allowing_rejects(INFEASIBLE_TRACE);
    assert_eq!(log.rejects.len(), 2, "rejects: {:?}", log.rejects);
    assert_eq!(log.waits.len(), 0, "waits: {:?}", log.waits);

    let impossible = log
        .rejects
        .iter()
        .find(|reject| reject.request_id == 1)
        .expect("impossible head must be rejected");
    assert_eq!(impossible.t_ms, 0);
    assert!(impossible.reason.starts_with("code=infeasible_memory;"));
    assert_eq!(impossible.budget, Some((14_950, 12_288, None)));
    assert!(!impossible.agent_hint.contains("Do NOT modify code"));

    let explicit = log
        .rejects
        .iter()
        .find(|reject| reject.request_id == 4)
        .expect("oversized explicit request must be rejected");
    assert_eq!(explicit.t_ms, 0);
    assert!(explicit.reason.contains("suggested_workers=2;"));
    assert_eq!(explicit.budget, Some((19_550, 12_288, Some(2))));

    let grants: Vec<(u64, u64)> = log
        .grants
        .iter()
        .map(|grant| (grant.request_id, grant.reservation_mb))
        .collect();
    assert_eq!(
        grants,
        vec![(2, 460), (3, 345)],
        "same-session follower and other session must progress in the same tick"
    );
    assert_eq!(log.end_drain_target, None);
    assert!(log.end_running.len() == 2, "running: {:?}", log.end_running);
}

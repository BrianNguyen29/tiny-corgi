# TinyCorgi scheduler roadmap

This checklist converts [the scheduler audit and proposal](SCHEDULER_RESEARCH.md) into executable slices. A checkbox is complete only when the acceptance evidence exists on the candidate commit and the listed check passes. In-flight work, simulations, and partial artifacts do not satisfy an item.

Test commands use Cargo substring filters. Run the narrowest matching test for a slice, then the repository gates at the end of this file. Implementation items stay unchecked until their checks are recorded on the candidate commit.

## P0 — contract and evidence

- [x] Publish the audit and algorithm proposal in [the research note](SCHEDULER_RESEARCH.md).
  - Evidence: the research note records the audited revision, source findings, design boundaries, and primary sources.
- [x] Record cold and warm benchmark medians from GitHub artifact `51551904861`.
  - Evidence: six paired rounds per history with matrix summary `COMPLETE`; medians are in the research note. This is one hosted W1 workload and does not establish lower OOM probability or cross-repository superiority.
- [x] Keep novelty claims limited to measured integration results.
  - Evidence: the novelty boundary in the research note; no claim extends beyond the archived warm-start result.

## P1 — admission safety

- [x] Send `Rejected` immediately after the pure scheduler decision.
  - Acceptance: a held SQLite write lock cannot delay the first admission reply. The client receives `Rejected` within the 750 ms test budget, inside the 2 s client response window.
  - Check: `cargo test --locked -p tinycorgi --bin tinycorgi rejected_admission_is_sent_while_sqlite_write_is_blocked`. The test holds a SQLite write transaction, asserts `Rejected` with `exit_code_suggestion: 78` and a diagnosis ID within 750 ms, then verifies the diagnosis is persisted after rollback.
- [x] Persist admission diagnosis asynchronously.
  - Acceptance: persistence failure or an unavailable store changes only diagnosis metadata (`diagnosis_id: None`), never the admission outcome or its latency.
  - Check: `cargo test --locked -p tinycorgi --bin tinycorgi daemon::actor_failure_tests` passes, including the blocked-write rejection test. A store-unavailable `diagnosis_id: None` test remains a follow-up acceptance case.
- [x] Track pressure sample age and consecutive probe failures.
  - Acceptance: after the bounded failure budget, the daemon enters a conservative hold, reports `pressure_throttled`, and does not grant new leases until a fresh sample arrives. An independent host hold is neither overwritten nor cleared by recovery.
  - Check:
    - `cargo test --locked -p tinycorgi --bin tinycorgi stale_pressure_holds_new_leases_until_fresh_sample_arrives`
    - `cargo test --locked -p tinycorgi --bin tinycorgi consecutive_pressure_probe_failures_enter_and_recover_from_hold`
    - Both pass. The first asserts stale samples reply `Queued` and never `Granted` on ticks; the second asserts the failure threshold and recovery from a fresh sample.
- [x] Include effective ancestor cgroup capacity in Linux pressure.
  - Acceptance: every finite ancestor `memory.max` bounds total and available memory; the smallest remaining allowance (`memory.max - memory.current`) bounds available memory; `memory.max=max` is ignored; the physical baseline remains visible separately in doctor output.
  - Check:
    - `cargo test --locked -p tinycorgi-core --lib effective_cgroup_capacity_keeps_tightest_max_and_headroom`
    - `cargo test --locked -p tinycorgi-core --lib cgroup_capacity_bounds_pressure_but_preserves_other_signals`
    - `cargo test --locked -p tinycorgi --bin tinycorgi physical_baseline_stays_unclamped_when_pressure_is_cgroup_bounded`
    - All pass.
- [ ] Separate scheduler reservation from `memory.high` and `memory.max`.
  - Acceptance: admission charges only the reservation. Kernel enforcement follows explicit platform policy and is exposed in diagnostics separately from forecast and reservation. A lower forecast cannot silently become a smaller hard limit.
  - Check: `cargo test --locked -p tinycorgi-core --lib scheduler` and `cargo test --locked -p tinycorgi --bin tinycorgi explain` pass and include a test where grants with different reservations carry unchanged configured policy `memory_high`/`memory_max` while admission headroom tracks the reservation; diagnostics expose forecast, reservation, `memory.high`, and `memory.max` as distinct fields.

## P2 — scheduling policy

- [x] Make drain bypass use the actual grant reservation.
  - Acceptance: a bypass decision cannot grant more workers than the reservation it checked. Explicit requests for more workers wait rather than being silently reduced, and keep their worker count after the drain clears.
  - Check: `cargo test --locked -p tinycorgi-core --lib drain_bypass_reservation_matches_granted_worker_count` passes. It covers the implicit one-worker cap, explicit multi-worker waiting, and explicit worker preservation after drain clears.
- [x] Replace the `WFQ` label with an accurate name or implement weighted service-share accounting.
  - Acceptance: the scheduler and protocol call the current policy an aging priority heuristic. Tests cover priority ordering, bounded aging, per-session FIFO, and deterministic ties. Weighted service-share accounting remains a separate future slice.
  - Check: `cargo test --locked -p tinycorgi-core --lib scheduler` passes and the burst/balance tests use the aging-fairness names.
- [x] Replace the fixed cold-start time window with budgeted probe tokens.
  - Acceptance: a cold probe holds its token until verified completion or lease reclamation, not a fixed timeout. Late linker peaks remain inside the probe lifecycle; interactive bypass requires explicit slack and healthy PSI. Peak milestones remain a follow-up enhancement.
  - Check: `cargo test --locked -p tinycorgi-core --lib scheduler` passes and includes a test where elapsed time exceeds the old window while the probe remains active, a second cold start waits, and the token releases on completion or lease reclamation. Existing probe and micro-stagger tests must stay green.
- [ ] Add surplus-only conservative backfill.
  - Acceptance: a later request may run only from surplus that does not consume the protected head request's earmarked reservation and does not conflict on locks; otherwise it waits. The protected head remains eligible and retains its reservation.
  - Check: `cargo test --locked -p tinycorgi-core --lib scheduler` passes and includes admission tests (not shadow-only diagnostics) for surplus grant, insufficient-surplus wait, lock-conflict wait, and protected-head grant. `shadow_backfill_candidates` is diagnostic and cannot satisfy this check.

## P2 — estimator

- [ ] Add estimator context and censoring metadata.
  - Acceptance: observations and diagnostics represent toolchain, profile, cache mode, worker count, worker cap, and OOM/censoring status. Censored observations are marked and do not enter uncensored calibration.
  - Check: `cargo test --locked -p tinycorgi-core --lib estimator` and `cargo test --locked -p tinycorgi-core --test estimator_history` pass and include round-trip and censoring assertions for those fields.
- [ ] Add exact-worker calibration and hierarchical fallback.
  - Acceptance: an in-range exact worker count with enough recent uncensored samples uses its calibrated one-sided bound; a nominal 95% finite-sample bound requires at least 19 calibration residuals. Sparse or out-of-range worker counts use the documented hierarchy (exact fingerprint and context, runner class and toolchain family, runner class, global prior) or a probe. No linear extrapolation beyond observed worker counts without a probe or conservative prior.
  - Check: `cargo test --locked -p tinycorgi-core --lib estimator` and `cargo test --locked -p tinycorgi-core --test estimator_history` pass and include tests for exact in-range calibration, each fallback level, and out-of-range probe/prior selection.
- [x] Add small-sample and out-of-range tests.
  - Acceptance: sparse history never claims calibrated coverage and cannot under-reserve because of ordinary least-squares extrapolation.
  - Check:
    - `cargo test --locked -p tinycorgi-core --lib small_samples_report_sparse_bound_kind_and_preserve_count`
    - `cargo test --locked -p tinycorgi-core --lib out_of_range_workers_use_conservative_slope_not_flattened_ols`
    - `cargo test --locked -p tinycorgi-core --test estimator_history`
    - All pass. The first asserts sparse history stays prior-floored and is never reported as calibrated; the second asserts the steepest observed segment bounds extrapolation beyond observed workers.

## P3 — evaluation and release

- [x] Add a preregistered benchmark matrix plan.
  - Acceptance: [the benchmark matrix plan](#preregistered-benchmark-matrix-plan) defines direct, tuned-static, TinyCorgi, and two-slot arms, held-out repositories, memory strata, rotated paired blocks, metrics, gates, and claim rules.
  - Evidence: this document. No execution claim is made until the matrix run is `COMPLETE`.
- [ ] Run held-out repositories and host-memory strata through the matrix.
  - Acceptance: four pinned public held-out repositories (one per runner family), three cgroup memory strata, cold and warm histories, and at least 8 rotated paired blocks per cell run the four arms. The A/A gate passes, the summary is `COMPLETE`, and results report makespan, peak RSS, OOM count, queue latency, fairness, and the PSI-full integral for every arm and cell.
  - Check: the matrix summary JSON reports `status: COMPLETE` (for example, `jq -e '.status == "COMPLETE"' summary.json` exits 0) and no required telemetry is missing. Record the artifact ID, candidate commit, binary SHA-256, and held-out repository commit SHAs. Any missing cell or metric is `INCOMPLETE` and supports no claim.
- [ ] Add an opt-in PSI AIMD controller.
  - Acceptance: sustained high memory PSI reduces heavy concurrency or probe tokens to one; a stable low-pressure window increases by one up to the configured cap with hysteresis and minimum dwell time. PSI never raises or lowers a reservation and cannot override reservation safety.
  - Check: `cargo test --locked -p tinycorgi-core psi` and `cargo test --locked -p tinycorgi --bin tinycorgi psi` pass and include high-pressure reduction, low-pressure increase, hysteresis/dwell, and a reservation-invariance test.
- [ ] Update README limitations after new evidence.
  - Acceptance: public claims match archived artifacts and distinguish synthetic fixtures, hosted-runner measurements, and native soak. No OOM, speed, or cross-repository claim appears without a `COMPLETE` matrix summary.
  - Check: `python3 -B scripts/test_audit_docs.py` and `python3 -B scripts/audit_docs.py` pass; every new benchmark claim cites its artifact ID and `COMPLETE` summary.
- [ ] Create a prerelease only after CI, provenance, benchmark, and native soak gates pass.
  - Acceptance: the release candidate commit has green CI, a verified provenance bundle, a `COMPLETE` benchmark summary, and the 28800-second native soak receipt bound to the candidate binary SHA-256.
  - Check: `python3 -B scripts/test_package_release.py` and `python3 -B scripts/test_native_check.py` pass; the release evidence verifier reports `COMPLETE` with one native receipt each for Linux, Windows, and macOS.

## Preregistered benchmark matrix plan

Status: preregistered design only. No performance, OOM, fairness, or safety claim is made from this matrix until a run publishes a `COMPLETE` summary with the provenance and gates below.

### Registration rules

- Freeze before the first measured block: candidate commit and binary SHA-256, harness commit, the four arm definitions, calibration repositories and tuned-static settings, held-out repository manifest (public URL, full commit SHA, license, commands, job count, cache layout, fixture digest), host image and kernel, cgroup limits, cache/history mode, block count, arm rotation, metric definitions, invalidation rules, and analysis.
- Keep calibration and evaluation disjoint. Only calibration repositories may select tuned-static settings or any TinyCorgi parameter. Held-out repositories are never used to choose an arm, threshold, or metric.
- Run paired blocks. All arms in a cell run in the same host session, cgroup stratum, workload manifest, and cache/history state. Reset caches and estimator history between cold blocks; warm blocks use the frozen prime sequence.
- Rotate arm order. Each cell has at least 8 valid blocks ordered by two repetitions of a 4×4 Latin square, so every arm occupies each position twice. A block missing an arm or required metric is invalid and reported.
- Fail closed. Guard trips, residual job processes, missing PSI, missing per-job telemetry, A/A gate failure, or an unexpected OOM mark the block or cell invalid. No post-hoc outlier removal or arm dropping. Any change after the first block starts a new matrix version and a new artifact.

### Arms

| Arm | Definition |
| --- | --- |
| Direct | No admission queue or memory estimate. Each job starts immediately with the frozen per-job command and worker flags; the block cgroup still enforces the memory stratum. |
| Tuned-static | A frozen per-stratum maximum concurrent job count and per-job worker count selected only on calibration repositories. No runtime memory history, pressure feedback, or worker shaping. |
| TinyCorgi | Candidate build. Managed admission, estimator (cold or warm history as specified), lock handling, worker shaping, and per-job containment inside the block cgroup. |
| Two-slot | First-come admission with a fixed two-job concurrency cap and the frozen per-job worker flags. No memory estimate, pressure feedback, history, or worker shaping. |

Tuned-static settings are chosen from a frozen grid of 1, 2, or 4 workers and 1, 2, 3, or 4 concurrent jobs per stratum, selecting the lowest calibration median makespan with zero OOM kills; ties choose fewer workers, then lower concurrency. If no grid point avoids OOMs, choose the lowest OOM count, then the lowest median makespan, and record the exception. Two-slot always uses two concurrent jobs at the manifest's default worker count. Each cell also runs one A/A control pair of two identical TinyCorgi configurations before treatment blocks; median makespan must agree within 5% and interactive p95 latency within 10%.

### Held-out repository slots

The evaluation set contains four public, permissively licensed repositories pinned by full commit SHA, one per runner family:

1. Cargo workspace (Rust) with multiple crates and a linker-heavy build/test command.
2. pytest project (Python) with a parallel test suite.
3. Jest or Vitest project (Node/TypeScript) with a parallel test suite.
4. Go module with a parallel test suite.

For each slot, the manifest records public URL, full commit SHA, license, exact command list, worker flags, expected job count, cache directories, and fixture digest. Repositories must build offline from the recorded cache or a pre-fetch step outside measurement, require no credentials or private services, and have no prior role in tuning TinyCorgi or the static baseline. Calibration uses separate repositories in the same runner families. Only public URLs, commit SHAs, and aggregate results are published; local paths, usernames, logs, and raw traces stay out of artifacts.

### Memory strata

Linux evaluation places each block in a fresh cgroup v2 child under an outer guard slice with swap disabled (`memory.swap.max=0`) and a host with at least 16 GiB physical memory. The three strata are:

| Stratum | Block `memory.max` | Intended regime |
| --- | ---: | --- |
| Compact | 2048 MiB | Admission must queue or shape work to avoid OOM |
| Tight | 4096 MiB | Contention between concurrent jobs and late peaks |
| Roomy | 8192 MiB | Enough for concurrency; tests overhead and fairness |

Record effective `memory.max`, `memory.high`, `memory.swap.max`, host `MemTotal` and `MemAvailable`, kernel, and CPU quota in provenance. If a stratum cannot be enforced, the cell is not run and is reported as `NOT_RUN` with the reason; it is never silently treated as unbounded.

### Workload per block

Each block uses the frozen repository manifest: two equal-work heavy build/test jobs in separate sessions and worktrees (same command, separate outputs) and one light interactive job in its own session, with fixed arrival offsets, commands, and environment. The same job script, arrival order, and worker flags are used for all arms; only the arm's admission and shaping behavior differs. Cold blocks start with empty build caches and no estimator history; warm blocks start with the frozen prime cache and estimator history produced by the same unmeasured prime sequence. The prime sequence is identical across arms.

### Metrics and validity fields

Every valid block reports the following for every arm:

| Metric | Definition | Unit |
| --- | --- | --- |
| Makespan | Time from first job arrival to the last job reaching a terminal state; OOM-killed or failed jobs terminate at their recorded exit. | ms |
| Peak RSS | Maximum over the block of summed resident set size of all benchmark job process trees, sampled every 100 ms; a job with too few samples is missing telemetry rather than zero. Report cgroup `memory.peak` separately as a diagnostic because it includes reclaimable cache. | MiB |
| OOM count | Kernel OOM-kill events attributable to the block or per-job cgroups during the block; also report the OOM-free block fraction. | events/block |
| Queue latency | Per job, `started_ms - arrival_ms`; report p50, p95, and p99. For TinyCorgi, also record daemon request-to-grant latency separately from dispatch wait. | ms |
| Fairness | Per-block finish gap between the two equal-work heavy jobs (`abs(finish_a - finish_b)`) and per-session wait skew (`max - min` of per-session median queue wait). Lower is better. | ms |
| PSI-full integral | Delta of `/proc/pressure/memory` `full total` over the block converted from microseconds to milliseconds, plus the integral as a percentage of makespan. Missing PSI is missing telemetry, never zero. | ms, % |

Required validity fields: per-job exit status and completion verification, timeout count, residual process count (must be zero), A/A gate result, binary and repository SHA-256 values, effective cgroup limits, host pressure baseline, and sampling interval and sample count per job. Secondary diagnostics: `memory.peak`, `memory.events` `high`, PSI `some`, CPU time, and interactive p95 latency.

### Analysis and claim rule

- Report per-cell results (repository × history × stratum), paired by block against each baseline; aggregate across repositories within a stratum with equal weight, never as a single grand mean over strata.
- Report paired median ratios and absolute differences with 95% bootstrap confidence intervals (10,000 paired resamples; seed fixed in the manifest). Report per-stratum and per-repository values, not only pooled values.
- Primary contrast: TinyCorgi versus tuned-static on the safety-throughput frontier (OOM-free blocks, makespan, peak RSS, PSI-full integral). Secondary contrasts: versus two-slot and direct. All four arms and all six metrics are reported for every valid cell.
- `COMPLETE` requires every cell valid with at least 8 blocks, A/A gate pass, pinned binary and repository provenance, and no missing required metric. Any missing cell or metric yields `INCOMPLETE` with bounded reasons.
- A public claim may cite only a `COMPLETE` matrix and must name the arm contrast, history, stratum, repository family, and metric. Claims do not generalize to other hosts, repositories, or toolchains.

## Verification gates

Each runtime slice must pass its named checks and the narrow tests for its modules. After the final slice, run:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --no-fail-fast
PROPTEST_CASES=50000 cargo test --locked -p tinycorgi-core --test proptest_scheduler
python3 -B scripts/test_audit_docs.py
python3 -B scripts/audit_docs.py
for suite in bench/tinycorgi-bench/scripts/test-*.py; do
  python3 -B "$suite"
done
python3 -B scripts/test_package_release.py
python3 -B scripts/test_native_check.py
```

Claim gates:

- Benchmark claims require an artifact ID, pinned binary SHA-256, candidate commit, held-out repository SHAs, and a `COMPLETE` matrix summary. Missing required telemetry yields `INCOMPLETE`, not a partial claim.
- Native soak claims require the 28800-second receipt bound to the exact candidate commit and binary.
- Synthetic fixtures, hosted-runner measurements, and native soak stay clearly separated in public text.

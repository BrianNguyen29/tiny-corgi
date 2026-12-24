# TinyCorgi scheduler audit and improvement proposal

Status: evidence-based design review for `0.3.1-rc.2` at commit `4ab91af7`.

## Executive assessment

TinyCorgi has a credible local admission-control architecture. The strongest verified properties are pure scheduler decisions, explicit-worker preservation, two-bound memory headroom, monotonic reservation ratcheting, scoped locks, bounded admission waits, and fail-closed benchmark reporting.

The current benchmark is positive for warm history and negative for cold history. Recomputed medians from the six-round GitHub artifact `51551904861` are as follows.

| History | Direct | Static `-j2` | CoreSlot | Two-slot `-j1` | TinyCorgi |
|---|---:|---:|---:|---:|---:|
| Cold makespan | 8.291 s | 8.310 s | 8.358 s | 5.504 s | 10.834 s |
| Warm makespan | 8.294 s | 8.317 s | 8.359 s | 5.513 s | 5.570 s |

The artifact contains six rounds per history and the matrix summary is `COMPLETE`. This demonstrates a warm-start result for this workload. It does not establish lower OOM probability or superiority over a tuned static policy across repositories and hosts.

## Findings confirmed from source

### 1. The fairness implementation is aging plus a memory penalty

The current fairness ranking scores session heads with

```text
priority_base + 2.0 * waited_seconds - 0.005 * active_memory_mb
```

It has deterministic tie-breaking and preserves per-session FIFO. It does not implement classical Weighted Fair Queuing because there is no virtual finish time or service-share accounting. The code and documentation should call this an aging priority heuristic, or the implementation should move to an explicit weighted service model.

### 2. The estimator is conservative in structure, with weak small-sample guarantees

The estimator uses per-worker p90 values, ordinary least squares across worker buckets, a 1.15 safety factor, hard-coded runner priors, and a maximum history window. This is explainable and cheap. A p90 calculated from one to three observations cannot be described as a reliable 90% upper bound. The model also extrapolates beyond observed worker counts and can mix observations that differ in toolchain, profile, cache state, or source tree.

### 3. Admission and persistence are coupled on the rejection path

The rejection path writes the admission diagnosis through the persistence worker before sending the rejection to the client. The SQLite store uses a three-second busy timeout. The client waits two seconds for the first daemon response.

This creates a real risk path. A scheduler rejection can arrive after the client response deadline if the SQLite worker is blocked. The client may then apply the configured daemon-unavailable policy. The complete end-to-end behavior still needs a deterministic lock-injection test.

The admission decision should be sent immediately. Persistence should be best effort and asynchronous. The response must not depend on SQLite success or latency.

### 4. Pressure samples can become stale for admission

The daemon samples pressure every second and ignores a failed sample. The last sample timestamp is attached to diagnosis evidence, but the scheduler admission path does not reject or degrade solely because the sample age exceeds a bound. A probe outage can therefore leave the scheduler using an old pressure snapshot.

Use an explicit sample age in scheduler state. After a short failure budget, stop granting new leases or enter a conservative mode. Keep the previous snapshot for diagnosis, but do not treat it as current capacity evidence.

### 5. Linux capacity is host-oriented

The Linux probe reads `MemTotal` and `MemAvailable` from `/proc/meminfo`. It also uses cgroup containment for individual leases. The scheduler should additionally compute effective capacity from the ancestor cgroup limits when the daemon itself is inside a memory-limited cgroup. Linux cgroup v2 defines `memory.current`, `memory.max`, `memory.high`, and `memory.events` as the relevant control and observation points.

### 6. Drain bypass uses a one-worker estimate

The drain bypass decides whether a request is tiny using a one-worker estimate. The later grant path can select more workers. This can let a request pass a bypass check with a one-worker estimate and receive a larger reservation. The bypass check should use the reservation at the worker count that will actually be granted, or cap the bypass to one worker.

### 7. Reservation and kernel enforcement are separate policies

The grant path now keeps the forecast, admission reservation, and kernel enforcement limits distinct. `forecast` is the model output. `reservation` is the amount charged to scheduler admission. `memory_high` is an optional pressure threshold. `memory_max` is an optional hard enforcement limit selected by host policy. Repository hints cannot set either kernel limit, and the legacy Windows fallback remains available when no explicit limit is configured.

Admission success does not imply that the forecast is a security boundary. Kernel limits remain platform policy and are exposed separately in diagnostics.

## Proposed scheduler design

The recommended design is a layered admission controller. It combines established mechanisms and should be described as an engineering synthesis. It is not a new scheduling theory result by itself.

### Layer 1. Forecast with honest uncertainty

For a request context `x` and worker count `w`, produce an upper reservation bound.

```text
forecast(x, w) -> estimate, calibration_count, bound_kind
```

Use exact-worker calibration when enough recent, uncensored samples exist. A one-sided conformal upper bound is a suitable option when calibration observations are exchangeable. Require at least 19 calibration residuals for a nominal 95% finite-sample bound. Below that count, use hierarchical pooling and a documented runner prior.

Pool in this order.

1. Exact fingerprint, toolchain, profile, cache mode, and worker count.
2. Runner class and toolchain family.
3. Runner class.
4. Global prior.

Do not extrapolate linearly beyond observed worker counts without a probe or a conservative prior. Record censoring when a cgroup cap, timeout, or OOM prevented observing the true peak.

### Layer 2. Request-based admission

Use the uncertainty-aware reservation for `H_os` and `H_pool`. Keep the existing invariant that only unrealized reservation is subtracted from OS headroom. Treat the reservation as a scheduling request, similar to a Kubernetes resource request.

The admission rule is

```text
admit if reservation <= min(H_os, H_pool)
```

A separate platform policy chooses enforcement thresholds. Admission success must never imply that the forecast is a security boundary.

### Layer 3. Budgeted cold-start probing

Replace the time-only single probe slot and accumulating special-case exceptions with probe tokens.

- A cold fingerprint receives one heavy-class probe token.
- The probe runs at a safe worker count.
- The token is released on a peak milestone or verified completion.
- Late linker peaks remain part of the probe lifecycle.
- Interactive bypass is allowed only when the reservation fits the explicit slack bound and current PSI is healthy.

This preserves cold-start safety while avoiding a fixed wall-clock rule that can expire before the workload reaches its peak.

### Layer 4. Fairness and safe backfill

Keep session FIFO, then rank session heads using weighted dominant service share. A practical local approximation is memory-time service divided by a priority weight.

```text
share(session) = integral(max(reservation, usage) dt) / priority_weight
```

Use aging as a bounded wait term. Protect the head request with an earmarked reservation. Admit a later request only from surplus that cannot consume the head's earmark, and only when locks do not conflict. This is conservative backfill. It improves utilization without silently delaying the protected head.

This approach is related to Dominant Resource Fairness, Weighted Fair Queuing, and EASY-style conservative backfill. TinyCorgi has integer workers, unknown durations, and intentional priority classes, so the documentation should state that its guarantees are adapted operational properties rather than classical theorem guarantees.

### Layer 5. PSI feedback as an outer control loop

Use Linux PSI and cgroup events to adjust the number of probe tokens or the maximum concurrent heavy class. PSI should modulate concurrency and admission conservatism. It must not override the hard reservation invariant.

A simple AIMD policy is sufficient for a first implementation.

- On sustained high `memory.some` or `memory.full`, reduce heavy concurrency to one.
- On a stable low-pressure window, increase it by one up to the configured cap.
- Require hysteresis and a minimum dwell time.

## Novelty boundary

The individual mechanisms are established. DRF provides multi-resource fairness, WFQ provides service-share scheduling, Linux PSI and cgroup v2 provide pressure signals and enforcement controls, Kubernetes separates resource requests from limits, and conservative backfill protects a waiting head job.

The defensible TinyCorgi contribution is their integration for local coding-agent workloads with process containment, runner adapters, historical memory calibration, scoped locks, and evidence-oriented diagnostics. A novelty claim should be reserved for a measured, reproducible policy that improves the safety-throughput frontier under mixed local workloads. The current W1 benchmark is insufficient for that claim.

## Priority roadmap

[The scheduler roadmap](SCHEDULER_ROADMAP.md) turns these priorities into executable slices with named checks. [The benchmark matrix plan](SCHEDULER_ROADMAP.md#preregistered-benchmark-matrix-plan) preregisters the evaluation design.

### P1

1. Decouple admission rejection from SQLite persistence.
2. Add a deterministic SQLite-lock fault-injection test that asserts rejection arrives within the client response budget.
3. Track pressure sample age and stop new grants after a bounded probe-failure budget.
4. Include effective ancestor cgroup capacity in Linux host pressure.
5. Separate reservation from kernel hard limit.

### P2

1. Rename the current fairness implementation or replace it with weighted service-share accounting.
2. Replace the one-worker drain bypass check with the actual grant reservation.
3. Run the preregistered held-out benchmark matrix.
4. Add an opt-in PSI AIMD outer loop.

The implemented estimator now records bounded workload context, censoring status, exact-worker calibration metadata, and deterministic hierarchical fallback. The implemented scheduler now performs surplus-only conservative backfill with session FIFO, protected-head reservations, lock checks, and a bounded grant count. These are adapted operational guarantees for local workloads, not classical WFQ or EASY-backfill theorem guarantees.

### P3

1. Add an opt-in PSI AIMD outer loop.
2. Execute the preregistered matrix with direct, tuned-static, TinyCorgi, and two-slot baselines, held-out repositories, host-memory strata, cold and warm history, and rotated paired blocks.
3. Report makespan, peak RSS, OOM count, queue latency, fairness, and the PSI-full integral for every arm and cell.
4. Require the native long-duration soak before production claims.

## Primary sources

- Ghodsi et al., *Dominant Resource Fairness*, NSDI 2011. https://www.usenix.org/conference/nsdi11/dominant-resource-fairness-fair-allocation-multiple-resource-types
- Parekh and Gallager, *A Generalized Processor Sharing Approach to Flow Control*, IEEE/ACM TON 1993. https://doi.org/10.1109/90.234856
- Mu'alem and Feitelson, *Utilization, Predictability, Workloads, and User Runtime Estimates in Scheduling the IBM SP2 with Backfilling*, IEEE TPDS 2001. https://doi.org/10.1109/71.932708
- Linux PSI documentation. https://docs.kernel.org/accounting/psi.html
- Linux cgroup v2 documentation. https://docs.kernel.org/admin-guide/cgroup-v2.html
- Kubernetes resource requests and limits. https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/
- Kubernetes memory resources. https://kubernetes.io/docs/tasks/configure-pod-container/assign-memory-resource
- Shafer and Vovk, *A Tutorial on Conformal Prediction*, JMLR 2008. http://jmlr.org/papers/volume9/shafer08a/shafer08a.pdf
- Rzadca et al., *Autopilot*, EuroSys 2020. https://doi.org/10.1145/3342195.3387524

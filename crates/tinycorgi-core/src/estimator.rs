//! Historical peak-memory regression estimator `P_hat(W) = safety * (b + w * W)`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
pub use tinycorgi_protocol::{ObservationContext, ObservationStatus};

/// Historical run measurement used to train [`MemoryModel`] for a single fingerprint.
///
/// The context fields and censoring status are optional on older serialized observations: absent
/// values default to an empty context and [`ObservationStatus::Success`], matching the historic
/// loader semantics where only clean positive-peak completions were persisted into the estimator.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct HistoricalRunSample {
    /// Worker count allocated during that historical run.
    pub allocated_workers: u32,
    /// Observed peak memory in megabytes; `0` denotes a missing positive peak.
    pub peak_mb: u64,
}

impl HistoricalRunSample {
    /// Builds an uncensored clean-success sample with no context metadata.
    #[must_use]
    pub const fn uncensored(allocated_workers: u32, peak_mb: u64) -> Self {
        Self {
            allocated_workers,
            peak_mb,
            context: ObservationContext {
                toolchain: None,
                profile: None,
                cache_mode: None,
                worker_cap: None,
            },
            status: ObservationStatus::Success,
        }
    }

    /// Reports whether this sample may enter uncensored calibration.
    ///
    /// A positive peak is required, and every censored or failed observation is excluded.
    #[must_use]
    pub const fn is_calibratable(&self) -> bool {
        self.peak_mb > 0 && self.status.is_uncensored()
    }

    /// Calibration weight: `1` for uncensored clean successes, `0` for censored or missing peaks.
    #[must_use]
    pub const fn calibration_weight(&self) -> u32 {
        if self.is_calibratable() {
            self.status.calibration_weight()
        } else {
            0
        }
    }
}

fn historical_context_is_empty(context: &ObservationContext) -> bool {
    context.is_empty()
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn historical_status_is_success(status: &ObservationStatus) -> bool {
    status.is_uncensored()
}

/// Linear memory footprint model parameterized by fixed base memory `b` and per-worker cost `w`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MemoryModel {
    /// Fixed process/master/compiler baseline in megabytes.
    pub base_mb: f64,
    /// Incremental cost per parallel worker in megabytes.
    pub per_worker_mb: f64,
    /// `true` when derived purely from cold-start priors/hints without empirical history.
    pub is_cold_start: bool,
    /// `true` for unclassified generic commands that should not scale `W` blindly on cold start.
    pub is_generic_cold_start: bool,
    /// Number of historical samples consumed.
    pub sample_count: usize,
}

/// Safety multiplier applied to predicted p90 memory (`ADMISSION_POLICY.md` §3.2).
pub const MEMORY_SAFETY_FACTOR: f64 = 1.15;
const MIN_BASE_MB: f64 = 64.0;
const MIN_PER_WORKER_MB: f64 = 32.0;
/// Number of observations required before history is reported as empirical evidence rather
/// than a sparse, prior-floored bound.
pub const MIN_CALIBRATED_SAMPLES: usize = 3;
/// Number of most recent positive-peak observations used to fit and summarize history.
const MODEL_SAMPLE_WINDOW: usize = 30;

/// Honest provenance of a memory bound. None of these variants imply finite-sample
/// conformal coverage; `EmpiricalHistory` only means enough observations exist to use
/// historical p90 floors instead of a sparse prior fallback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BoundKind {
    /// No usable empirical history; the runner prior (optionally hint-adjusted) applies.
    ColdStartPrior,
    /// Fewer than [`MIN_CALIBRATED_SAMPLES`] observations; prior floors apply and the
    /// result must not be described as calibrated coverage.
    SparseHistory,
    /// Empirical history with at least [`MIN_CALIBRATED_SAMPLES`] observations.
    EmpiricalHistory,
}

/// Empirical p90 for one exact worker count, with its honest sample count and bound kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoricalBound {
    /// Nearest-rank p90 peak memory in megabytes for the exact worker bucket.
    pub peak_mb: u64,
    /// Number of positive observations in that exact worker bucket (capped by the window).
    pub sample_count: u32,
    /// Whether the bucket is sparse or has enough observations to be empirical evidence.
    pub kind: BoundKind,
}

/// Provenance of the worker-count calibration selected for a reservation.
///
/// The variants identify which arithmetic source was chosen. They are not statistical coverage
/// levels; only an exact adequately sampled bucket is described as exact-worker calibration, and
/// nearby or global fallbacks remain conservative engineering heuristics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CalibrationScope {
    /// At least [`MIN_CALIBRATED_SAMPLES`] positive observations exist at the requested workers.
    ExactWorker,
    /// No adequately sampled exact bucket existed; the nearest adequately sampled worker bucket
    /// produced a bound at least as conservative as the global model.
    NearbyWorker {
        /// Observed worker count whose bucket supplied the fallback bound.
        observed_workers: u32,
    },
    /// No adequately sampled exact or nearby bucket governed; the global fitted model or runner
    /// prior supplied a conservative fallback reservation.
    GlobalConservative,
}

/// Memory reservation for one worker count together with explicit calibration provenance.
///
/// `kind` shares [`BoundKind`]'s honest labels: [`BoundKind::EmpiricalHistory`] does not imply
/// finite-sample conformal coverage, and [`BoundKind::SparseHistory`] or
/// [`BoundKind::ColdStartPrior`] never claim calibrated coverage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CalibratedReservation {
    /// Requested worker count, normalized to at least one.
    pub workers: u32,
    /// Reserved memory in megabytes, including [`MEMORY_SAFETY_FACTOR`].
    pub reservation_mb: u64,
    /// Number of positive observations backing the selected calibration source.
    pub sample_count: u32,
    /// Honest strength label for the selected source.
    pub kind: BoundKind,
    /// Which hierarchy level produced `reservation_mb`.
    pub scope: CalibrationScope,
}

impl MemoryModel {
    /// Reports whether this model is a cold-start prior, sparse history, or empirical history.
    #[must_use]
    pub const fn bound_kind(&self) -> BoundKind {
        if self.is_cold_start {
            BoundKind::ColdStartPrior
        } else if self.sample_count < MIN_CALIBRATED_SAMPLES {
            BoundKind::SparseHistory
        } else {
            BoundKind::EmpiricalHistory
        }
    }
    /// Fits a [`MemoryModel`] from historical runs, or falls back to hints / runner priors.
    #[must_use]
    pub fn from_history_or_prior(
        runner: &str,
        samples: &[HistoricalRunSample],
        memory_mb_hint: Option<u64>,
        max_workers_cap: u32,
        unknown_job_mb: u64,
    ) -> Self {
        if let Some(fitted) = fit_from_samples(runner, samples, unknown_job_mb) {
            return fitted;
        }

        let mut prior = runner_prior_model(runner, unknown_job_mb);
        if let Some(hint_mb) = memory_mb_hint {
            let w_ref = if prior.is_generic_cold_start {
                1
            } else {
                max_workers_cap.max(1)
            };
            let at_reference = prior.base_mb + prior.per_worker_mb * f64::from(w_ref);
            // Keep the trusted runner slope so the hint cannot under-reserve a reduced or
            // explicit worker count. The hint describes a footprint before the safety factor.
            prior.base_mb += (hint_mb as f64 - at_reference).max(0.0);
        }
        prior
    }

    /// Predicts the memory reservation (in MB) required when running with `workers` parallel workers.
    #[must_use]
    pub fn estimate_mb(&self, workers: u32) -> u64 {
        let effective_w = if self.is_generic_cold_start {
            1
        } else {
            workers.max(1)
        };
        let raw = self.base_mb + self.per_worker_mb * f64::from(effective_w);
        (raw * MEMORY_SAFETY_FACTOR).round().max(MIN_BASE_MB) as u64
    }
}

/// Computes the nearest-rank 90th percentile of `peak_mb` at `workers` from historical samples.
#[must_use]
pub fn historical_p90_at(samples: &[HistoricalRunSample], workers: u32) -> Option<(u64, u32)> {
    historical_bound_at(samples, workers).map(|bound| (bound.peak_mb, bound.sample_count))
}

/// Computes the nearest-rank p90 at `workers` together with honest sample-count metadata.
#[must_use]
pub fn historical_bound_at(
    samples: &[HistoricalRunSample],
    workers: u32,
) -> Option<HistoricalBound> {
    let mut matching: Vec<u64> = samples
        .iter()
        .rev()
        .filter(|s| s.allocated_workers == workers && s.is_calibratable())
        .take(MODEL_SAMPLE_WINDOW)
        .map(|s| s.peak_mb)
        .collect();
    if matching.is_empty() {
        return None;
    }
    matching.sort_unstable();
    let sample_count = matching.len() as u32;
    let kind = if (sample_count as usize) < MIN_CALIBRATED_SAMPLES {
        BoundKind::SparseHistory
    } else {
        BoundKind::EmpiricalHistory
    };
    Some(HistoricalBound {
        peak_mb: nearest_rank_p90(&matching),
        sample_count,
        kind,
    })
}

fn fit_from_samples(
    runner: &str,
    samples: &[HistoricalRunSample],
    unknown_job_mb: u64,
) -> Option<MemoryModel> {
    let mut by_workers: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
    // Rings are persisted oldest-to-newest, so walk backwards to keep only the newest valid
    // observations regardless of where the caller's window starts.
    for sample in samples
        .iter()
        .rev()
        .filter(|s| s.is_calibratable())
        .take(MODEL_SAMPLE_WINDOW)
    {
        by_workers
            .entry(sample.allocated_workers.max(1))
            .or_default()
            .push(sample.peak_mb);
    }

    if by_workers.is_empty() {
        return None;
    }

    let sample_count: usize = by_workers.values().map(Vec::len).sum();
    let points: Vec<(f64, f64)> = by_workers
        .into_iter()
        .map(|(workers, mut peaks)| {
            peaks.sort_unstable();
            (f64::from(workers), nearest_rank_p90(&peaks) as f64)
        })
        .collect();

    let mut model = if points.len() == 1 {
        let (w_obs, p90) = points[0];
        MemoryModel {
            base_mb: (0.25 * p90).max(MIN_BASE_MB),
            per_worker_mb: ((0.75 * p90) / w_obs).max(MIN_PER_WORKER_MB),
            is_cold_start: false,
            is_generic_cold_start: false,
            sample_count,
        }
    } else {
        // Multiple distinct worker counts: compute p90 per W_i and fit ordinary least squares.
        let n = points.len() as f64;
        let mean_x = points.iter().map(|(x, _)| *x).sum::<f64>() / n;
        let mean_y = points.iter().map(|(_, y)| *y).sum::<f64>() / n;
        let var_x: f64 = points.iter().map(|(x, _)| (x - mean_x).powi(2)).sum();
        let cov_xy: f64 = points
            .iter()
            .map(|(x, y)| (x - mean_x) * (y - mean_y))
            .sum();

        let raw_w = if var_x > f64::EPSILON {
            cov_xy / var_x
        } else {
            MIN_PER_WORKER_MB
        };
        let w = raw_w.max(MIN_PER_WORKER_MB);
        let b = (mean_y - w * mean_x).max(MIN_BASE_MB);

        MemoryModel {
            base_mb: b,
            per_worker_mb: w,
            is_cold_start: false,
            is_generic_cold_start: false,
            sample_count,
        }
    };

    // One or two observations are too sparse to trust below the runner prior; keep the
    // trusted prior baseline and slope as floors so lower worker counts cannot under-reserve.
    if sample_count < 3 {
        let prior = runner_prior_model(runner, unknown_job_mb);
        if prior.is_generic_cold_start {
            // The generic prior is a per-job amount, independent of the worker count.
            model.base_mb = model
                .base_mb
                .max(prior.base_mb + prior.per_worker_mb - model.per_worker_mb);
        } else {
            model.base_mb = model.base_mb.max(prior.base_mb);
            model.per_worker_mb = model.per_worker_mb.max(prior.per_worker_mb);
        }
    }

    // OLS can pass below a bucket when its p90 is an outlier or the slope is clamped upward;
    // raise the intercept so every observed worker count reserves at least its historical p90.
    let observed_base = points
        .iter()
        .map(|(workers, p90)| p90 - model.per_worker_mb * workers)
        .fold(MIN_BASE_MB, f64::max);
    model.base_mb = model.base_mb.max(observed_base);

    // Linear extrapolation beyond the observed worker counts must not use a slope flatter
    // than observed growth. OLS is a weighted average and can understate the steepest
    // observed increment; a single bucket has no increment, so use its average per-worker
    // peak as the upper slope bound. Raising only the slope keeps every prior estimate a
    // lower bound, so previously covered worker counts stay covered.
    let extrapolation_slope = if points.len() == 1 {
        let (workers, p90) = points[0];
        p90 / workers.max(1.0)
    } else {
        points
            .windows(2)
            .filter_map(|pair| {
                let delta_workers = pair[1].0 - pair[0].0;
                (delta_workers > f64::EPSILON).then_some((pair[1].1 - pair[0].1) / delta_workers)
            })
            .fold(0.0, f64::max)
    };
    model.per_worker_mb = model
        .per_worker_mb
        .max(extrapolation_slope)
        .max(MIN_PER_WORKER_MB);

    Some(model)
}

fn runner_prior_model(runner: &str, unknown_job_mb: u64) -> MemoryModel {
    match runner {
        "cargo" | "nextest" | "cargo-nextest" => MemoryModel {
            base_mb: 512.0,
            per_worker_mb: 512.0,
            is_cold_start: true,
            is_generic_cold_start: false,
            sample_count: 0,
        },
        "jest" | "vitest" => MemoryModel {
            base_mb: 384.0,
            per_worker_mb: 448.0,
            is_cold_start: true,
            is_generic_cold_start: false,
            sample_count: 0,
        },
        "pytest" => MemoryModel {
            base_mb: 256.0,
            per_worker_mb: 320.0,
            is_cold_start: true,
            is_generic_cold_start: false,
            sample_count: 0,
        },
        "go" => MemoryModel {
            base_mb: 256.0,
            per_worker_mb: 256.0,
            is_cold_start: true,
            is_generic_cold_start: false,
            sample_count: 0,
        },
        _ => {
            let half = (unknown_job_mb as f64) * 0.5;
            MemoryModel {
                base_mb: half.max(MIN_BASE_MB),
                per_worker_mb: half.max(MIN_PER_WORKER_MB),
                is_cold_start: true,
                is_generic_cold_start: true,
                sample_count: 0,
            }
        }
    }
}

fn reservation_for_p90(p90_mb: u64) -> u64 {
    ((p90_mb as f64) * MEMORY_SAFETY_FACTOR)
        .round()
        .max(MIN_BASE_MB) as u64
}

fn nearest_rank_p90(sorted_ascending: &[u64]) -> u64 {
    debug_assert_ne!(sorted_ascending.len(), 0);
    let len = sorted_ascending.len();
    let rank = ((0.90 * (len as f64)).ceil() as usize).clamp(1, len);
    sorted_ascending[rank - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimator_cold_start_priors_match_spec_table() {
        let cargo = MemoryModel::from_history_or_prior("cargo", &[], None, 8, 2048);
        assert_eq!(cargo.estimate_mb(1), 1178);
        assert_eq!(cargo.estimate_mb(4), 2944);

        let vitest = MemoryModel::from_history_or_prior("vitest", &[], None, 8, 2048);
        assert_eq!(vitest.estimate_mb(1), 957);
        assert_eq!(vitest.estimate_mb(4), 2502);

        let pytest = MemoryModel::from_history_or_prior("pytest", &[], None, 8, 2048);
        assert_eq!(pytest.estimate_mb(1), 662);
        assert_eq!(pytest.estimate_mb(4), 1766);

        let go = MemoryModel::from_history_or_prior("go", &[], None, 8, 2048);
        assert_eq!(go.estimate_mb(1), 589);
        assert_eq!(go.estimate_mb(4), 1472);

        let generic = MemoryModel::from_history_or_prior("generic", &[], None, 8, 2048);
        assert_eq!(generic.estimate_mb(1), 2355);
    }

    #[test]
    fn estimator_single_and_multi_worker_regression() {
        let single_w = vec![
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 2000,
                ..Default::default()
            },
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 2000,
                ..Default::default()
            },
        ];
        let model_single = MemoryModel::from_history_or_prior("pytest", &single_w, None, 8, 2048);
        assert!(!model_single.is_cold_start);
        assert!((model_single.base_mb - 500.0).abs() < 1e-6);
        // A single bucket uses its average per-worker peak as the conservative extrapolation
        // slope instead of the old 75% split.
        assert!((model_single.per_worker_mb - 500.0).abs() < 1e-6);

        // Two worker counts: P(2) = 1200, P(6) = 2800 -> slope = 400, base = 400.
        let multi_w = vec![
            HistoricalRunSample {
                allocated_workers: 2,
                peak_mb: 1200,
                ..Default::default()
            },
            HistoricalRunSample {
                allocated_workers: 6,
                peak_mb: 2800,
                ..Default::default()
            },
        ];
        let model_multi = MemoryModel::from_history_or_prior("pytest", &multi_w, None, 8, 2048);
        assert!((model_multi.per_worker_mb - 400.0).abs() < 1e-6);
        assert!((model_multi.base_mb - 400.0).abs() < 1e-6);
        assert_eq!(model_multi.estimate_mb(4), 2300);
    }

    #[test]
    fn client_memory_hints_cannot_lower_the_trusted_runner_prior() {
        let prior = MemoryModel::from_history_or_prior("cargo", &[], None, 8, 2048);
        let hinted = MemoryModel::from_history_or_prior("cargo", &[], Some(64), 8, 2048);
        assert_eq!(prior, hinted);
        let increased = MemoryModel::from_history_or_prior("cargo", &[], Some(8192), 8, 2048);
        assert_eq!(increased.estimate_mb(8), 9421);
        assert!(increased.estimate_mb(1) > prior.estimate_mb(1));
        assert!(increased.estimate_mb(12) > prior.estimate_mb(12));
        let generic = MemoryModel::from_history_or_prior("generic", &[], Some(4096), 8, 2048);
        assert_eq!(generic.estimate_mb(4), generic.estimate_mb(1));
    }

    #[test]
    fn late_peak_at_the_requested_worker_count_raises_the_p90_reservation() {
        let samples = [
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 800,
            },
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 820,
            },
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 840,
            },
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 4_000,
            },
        ];

        assert_eq!(historical_p90_at(&samples, 4), Some((4_000, 4)));
        let model = MemoryModel::from_history_or_prior("cargo", &samples, None, 8, 2048);
        assert!(!model.is_cold_start);
        assert_eq!(model.estimate_mb(4), 5_750);
    }

    #[test]
    fn restart_ring_uses_newest_30_positive_samples_in_old_to_new_order() {
        // Oldest 30 high outliers, then invalid zero-peak rows, then 30 newest low observations.
        let mut samples = vec![
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 4_000,
                ..Default::default()
            };
            30
        ];
        samples.extend(std::iter::repeat_n(
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 0,
            },
            30,
        ));
        samples.extend(std::iter::repeat_n(
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 800,
            },
            30,
        ));

        let model = MemoryModel::from_history_or_prior("cargo", &samples, None, 8, 2048);
        assert_eq!(model.sample_count, 30);
        assert!((model.base_mb - 200.0).abs() < 1e-6);
        assert!((model.per_worker_mb - 200.0).abs() < 1e-6);
        assert_eq!(model.estimate_mb(4), 1_150);
        assert_eq!(historical_p90_at(&samples, 4), Some((800, 30)));
    }

    #[test]
    fn sparse_history_keeps_the_trusted_prior_as_a_floor() {
        let prior = MemoryModel::from_history_or_prior("cargo", &[], None, 8, 2048);
        let samples = [HistoricalRunSample {
            allocated_workers: 8,
            peak_mb: 1_000,
        }];
        let model = MemoryModel::from_history_or_prior("cargo", &samples, None, 8, 2048);

        assert!(!model.is_cold_start);
        assert_eq!(model.sample_count, 1);
        for workers in [1, 2, 4, 8, 16] {
            assert!(
                model.estimate_mb(workers) >= prior.estimate_mb(workers),
                "sparse fit at {workers} workers must not undercut the cold-start prior"
            );
        }
        assert_eq!(model.estimate_mb(1), 1_178);
        assert_eq!(model.estimate_mb(8), 5_299);
    }

    #[test]
    fn repository_hints_only_affect_cold_starts() {
        let samples: Vec<_> = (1..=4)
            .map(|workers| HistoricalRunSample {
                allocated_workers: workers,
                peak_mb: 800 + u64::from(workers) * 300,
            })
            .collect();
        let estimate = |history: &[HistoricalRunSample], hint| {
            MemoryModel::from_history_or_prior("cargo", history, hint, 8, 2048)
        };
        let high = (12_288.0 / MEMORY_SAFETY_FACTOR) as u64;
        assert!(estimate(&[], Some(high)).estimate_mb(8) > estimate(&[], None).estimate_mb(8));
        for history in [&samples[..1], &samples[..]] {
            let observed = estimate(history, None);
            assert!(!observed.is_cold_start);
            for hint in [64, high] {
                assert_eq!(estimate(history, Some(hint)), observed);
            }
        }
    }
    #[test]
    fn clamped_hints_at_or_below_the_prior_reference_never_lower_the_prior() {
        let prior = MemoryModel::from_history_or_prior("cargo", &[], None, 8, 2048);
        let pool_cap_mb = 8_192_u64;
        for hint in [0, 64, 1_024, 4_608] {
            let clamped = hint.min((pool_cap_mb as f64 / MEMORY_SAFETY_FACTOR) as u64);
            let hinted = MemoryModel::from_history_or_prior("cargo", &[], Some(clamped), 8, 2048);
            assert_eq!(
                hinted, prior,
                "hint {hint} clamped to {clamped} must not lower prior"
            );
            for workers in [1, 4, 8] {
                assert!(hinted.estimate_mb(workers) >= prior.estimate_mb(workers));
            }
        }
    }

    #[test]
    fn observed_buckets_never_undershoot_their_historical_p90() {
        // OLS alone places W=4 at ~1879 MB, below the observed 2500 MB p90 at that bucket.
        let samples = [
            HistoricalRunSample {
                allocated_workers: 2,
                peak_mb: 1_000,
            },
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 2_500,
            },
            HistoricalRunSample {
                allocated_workers: 8,
                peak_mb: 2_600,
            },
        ];

        let model = MemoryModel::from_history_or_prior("pytest", &samples, None, 8, 2048);
        assert_eq!(model.sample_count, 3);
        // The steepest observed adjacent increment (W=2 -> 4) is 750 MB/worker, so
        // extrapolation cannot fall back to the flatter OLS slope of ~232 MB/worker.
        assert!((model.per_worker_mb - 750.0).abs() < 1e-6);
        assert!((model.base_mb - 11_000.0 / 7.0).abs() < 1e-6);
        assert_eq!(model.estimate_mb(4), 5_257);
        for (workers, p90) in [(2, 1_000), (4, 2_500), (8, 2_600)] {
            assert_eq!(historical_p90_at(&samples, workers), Some((p90, 1)));
            assert!(model.estimate_mb(workers) >= p90 * MEMORY_SAFETY_FACTOR as u64);
        }
    }

    #[test]
    fn one_vs_many_worker_buckets_extrapolate_conservatively() {
        let single_bucket = vec![
            HistoricalRunSample {
                allocated_workers: 8,
                peak_mb: 2_000,
                ..Default::default()
            };
            10
        ];
        let many_buckets = [
            HistoricalRunSample {
                allocated_workers: 2,
                peak_mb: 1_200,
            },
            HistoricalRunSample {
                allocated_workers: 2,
                peak_mb: 1_200,
            },
            HistoricalRunSample {
                allocated_workers: 2,
                peak_mb: 1_200,
            },
            HistoricalRunSample {
                allocated_workers: 2,
                peak_mb: 1_200,
            },
            HistoricalRunSample {
                allocated_workers: 2,
                peak_mb: 1_200,
            },
            HistoricalRunSample {
                allocated_workers: 6,
                peak_mb: 2_800,
            },
            HistoricalRunSample {
                allocated_workers: 6,
                peak_mb: 2_800,
            },
            HistoricalRunSample {
                allocated_workers: 6,
                peak_mb: 2_800,
            },
            HistoricalRunSample {
                allocated_workers: 6,
                peak_mb: 2_800,
            },
            HistoricalRunSample {
                allocated_workers: 6,
                peak_mb: 2_800,
            },
        ];

        let one = MemoryModel::from_history_or_prior("pytest", &single_bucket, None, 8, 2048);
        assert_eq!(one.sample_count, 10);
        assert_eq!(
            [1, 4, 8, 16].map(|workers| one.estimate_mb(workers)),
            [862, 1_725, 2_875, 5_175]
        );

        let many = MemoryModel::from_history_or_prior("pytest", &many_buckets, None, 8, 2048);
        assert_eq!(many.sample_count, 10);
        assert_eq!(
            [1, 2, 4, 6, 8, 16].map(|workers| many.estimate_mb(workers)),
            [920, 1_380, 2_300, 3_220, 4_140, 7_820]
        );
        assert!(many.estimate_mb(16) > many.estimate_mb(8));
        assert!(many.estimate_mb(8) > many.estimate_mb(6));
    }

    #[test]
    fn small_samples_report_sparse_bound_kind_and_preserve_count() {
        let empty = MemoryModel::from_history_or_prior("pytest", &[], None, 8, 2048);
        assert_eq!(empty.bound_kind(), BoundKind::ColdStartPrior);
        assert_eq!(empty.sample_count, 0);
        assert!(historical_bound_at(&[], 4).is_none());

        let prior = MemoryModel::from_history_or_prior("cargo", &[], None, 8, 2048);
        for count in 1..MIN_CALIBRATED_SAMPLES {
            let samples = vec![
                HistoricalRunSample {
                    allocated_workers: 4,
                    peak_mb: 800,
                    ..Default::default()
                };
                count
            ];
            let bound = historical_bound_at(&samples, 4).expect("exact worker bucket");
            assert_eq!(bound.peak_mb, 800);
            assert_eq!(bound.sample_count, count as u32);
            assert_eq!(bound.kind, BoundKind::SparseHistory);

            let model = MemoryModel::from_history_or_prior("cargo", &samples, None, 8, 2048);
            assert!(!model.is_cold_start);
            assert_eq!(model.sample_count, count);
            assert_eq!(model.bound_kind(), BoundKind::SparseHistory);
            for workers in [1, 2, 4, 8, 16] {
                assert!(
                    model.estimate_mb(workers) >= prior.estimate_mb(workers),
                    "sparse history at {workers} workers must stay prior-floored"
                );
            }
        }

        let enough = vec![
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 800,
                ..Default::default()
            };
            MIN_CALIBRATED_SAMPLES
        ];
        let bound = historical_bound_at(&enough, 4).expect("exact worker bucket");
        assert_eq!(bound.sample_count, MIN_CALIBRATED_SAMPLES as u32);
        assert_eq!(bound.kind, BoundKind::EmpiricalHistory);
        assert!(historical_bound_at(&enough, 2).is_none());

        let model = MemoryModel::from_history_or_prior("cargo", &enough, None, 8, 2048);
        assert_eq!(model.bound_kind(), BoundKind::EmpiricalHistory);
        assert!(model.estimate_mb(4) >= 800 * MEMORY_SAFETY_FACTOR as u64);
    }

    #[test]
    fn out_of_range_workers_use_conservative_slope_not_flattened_ols() {
        let samples = [
            HistoricalRunSample {
                allocated_workers: 2,
                peak_mb: 1_000,
            },
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 2_500,
            },
            HistoricalRunSample {
                allocated_workers: 8,
                peak_mb: 2_600,
            },
        ];
        let model = MemoryModel::from_history_or_prior("pytest", &samples, None, 8, 2048);
        let prior = MemoryModel::from_history_or_prior("pytest", &[], None, 8, 2048);
        assert_eq!(model.sample_count, 3);
        assert_eq!(model.bound_kind(), BoundKind::EmpiricalHistory);

        for (workers, p90) in [(2, 1_000), (4, 2_500), (8, 2_600)] {
            let calibrated = (f64::from(p90) * MEMORY_SAFETY_FACTOR).round() as u64;
            assert!(model.estimate_mb(workers) >= calibrated);
        }

        // OLS slope is ~232 MB/worker and would reserve only ~6.1 GiB at W=16. Extending the
        // steepest observed segment (W=2 -> 4) requires at least 13_225 MB at W=16.
        let steepest_extrapolation =
            ((1_000.0 + 750.0 * 14.0) * MEMORY_SAFETY_FACTOR).round() as u64;
        assert!(model.estimate_mb(16) >= steepest_extrapolation);
        assert!(model.estimate_mb(16) >= prior.estimate_mb(16));
        assert!(model.estimate_mb(1) >= prior.estimate_mb(1));
    }
}

//! Historical peak-memory regression estimator `P_hat(W) = safety * (b + w * W)`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Historical run measurement used to train [`MemoryModel`] for a single fingerprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoricalRunSample {
    /// Worker count allocated during that historical run.
    pub allocated_workers: u32,
    /// Observed peak memory in megabytes.
    pub peak_mb: u64,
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

impl MemoryModel {
    /// Fits a [`MemoryModel`] from historical runs, or falls back to hints / runner priors.
    #[must_use]
    pub fn from_history_or_prior(
        runner: &str,
        samples: &[HistoricalRunSample],
        memory_mb_hint: Option<u64>,
        max_workers_cap: u32,
        unknown_job_mb: u64,
    ) -> Self {
        if let Some(fitted) = fit_from_samples(samples) {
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
    let mut matching: Vec<u64> = samples
        .iter()
        .filter(|s| s.allocated_workers == workers && s.peak_mb > 0)
        .map(|s| s.peak_mb)
        .collect();
    if matching.is_empty() {
        return None;
    }
    matching.sort_unstable();
    let count = matching.len() as u32;
    Some((nearest_rank_p90(&matching), count))
}

fn fit_from_samples(samples: &[HistoricalRunSample]) -> Option<MemoryModel> {
    let mut by_workers: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
    for sample in samples.iter().take(30) {
        if sample.peak_mb == 0 {
            continue;
        }
        by_workers
            .entry(sample.allocated_workers.max(1))
            .or_default()
            .push(sample.peak_mb);
    }

    if by_workers.is_empty() {
        return None;
    }

    let sample_count: usize = by_workers.values().map(Vec::len).sum();
    if by_workers.len() == 1 {
        let (&w_obs, peaks) = by_workers.iter().next()?;
        let mut sorted = peaks.clone();
        sorted.sort_unstable();
        let p90 = nearest_rank_p90(&sorted) as f64;
        return Some(MemoryModel {
            base_mb: (0.25 * p90).max(MIN_BASE_MB),
            per_worker_mb: ((0.75 * p90) / f64::from(w_obs)).max(MIN_PER_WORKER_MB),
            is_cold_start: false,
            is_generic_cold_start: false,
            sample_count,
        });
    }

    // Multiple distinct worker counts: compute p90 per W_i and fit ordinary least squares.
    let points: Vec<(f64, f64)> = by_workers
        .into_iter()
        .map(|(w, mut peaks)| {
            peaks.sort_unstable();
            (f64::from(w), nearest_rank_p90(&peaks) as f64)
        })
        .collect();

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

    Some(MemoryModel {
        base_mb: b,
        per_worker_mb: w,
        is_cold_start: false,
        is_generic_cold_start: false,
        sample_count,
    })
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
            },
            HistoricalRunSample {
                allocated_workers: 4,
                peak_mb: 2000,
            },
        ];
        let model_single = MemoryModel::from_history_or_prior("pytest", &single_w, None, 8, 2048);
        assert!(!model_single.is_cold_start);
        assert!((model_single.base_mb - 500.0).abs() < 1e-6);
        assert!((model_single.per_worker_mb - 375.0).abs() < 1e-6);

        // Two worker counts: P(2) = 1200, P(6) = 2800 -> slope = 400, base = 400.
        let multi_w = vec![
            HistoricalRunSample {
                allocated_workers: 2,
                peak_mb: 1200,
            },
            HistoricalRunSample {
                allocated_workers: 6,
                peak_mb: 2800,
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
        assert_eq!(model.estimate_mb(4), 4_600);
    }
}

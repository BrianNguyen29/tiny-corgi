//! Offline comparison of fixed start offsets using sampled cgroup working profiles.

use std::fs::File;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use anyhow::{Context, ensure};
use clap::Args;
use serde::{Deserialize, Serialize};
use serde_json::Value;

const STEP_MS: u64 = 250;
const MAX_GAP_MS: u64 = 3 * STEP_MS;
const MAX_PROFILE_MS: u64 = 10_000 * STEP_MS;

#[derive(Debug, Args)]
pub(crate) struct PhaseShadowArgs {
    /// W1 three-way report for choosing an offset, using only its specified finite arm.
    calibration_report: PathBuf,
    /// Independently collected W1 three-way report for evaluating the chosen offset.
    evaluation_report: PathBuf,
    /// Only use profiles taken at this per-job `MemoryHigh`.
    #[arg(long, default_value = "3900")]
    high_mib: NonZeroU64,
    /// Aggregate charge budget after subtracting any operator-selected guard.
    #[arg(long)]
    budget_mib: NonZeroU64,
    /// Candidate delay in ms. Baseline zero is always included.
    #[arg(long, value_delimiter = ',', required = true)]
    offsets_ms: Vec<NonZeroU64>,
    /// Maximum empirical fraction of calibration pairs allowed to exceed the budget.
    #[arg(long, default_value = "0.0")]
    risk: f64,
}

#[derive(Deserialize)]
struct Report {
    program: PathBuf,
    args: Vec<String>,
    workers: Option<u32>,
    fixture_parameters: Option<Value>,
    #[serde(default)]
    shared_slice_smoke: bool,
    configured_memory_max_mib: u64,
    configured_memory_swap_max_mib: u64,
    shared_limits: Value,
    cpu_weight: u64,
    arms: Vec<Arm>,
}

#[derive(Deserialize)]
struct Arm {
    configured_high_mib: Option<u64>,
    second_job_offset_ms: Option<u64>,
    successful_makespan_ms: Option<u64>,
    ancestor_limits_confirmed: Option<bool>,
    phase_trace: Option<Trace>,
    jobs: Option<[Option<Job>; 2]>,
}

#[derive(Deserialize)]
struct Job {
    started_ms: u64,
    exited_ms: u64,
}

#[derive(Deserialize)]
struct Trace {
    samples: Vec<Sample>,
    truncated: bool,
}

#[derive(Deserialize)]
struct Sample {
    elapsed_ms: u64,
    shared: Option<Charge>,
    jobs: [Option<Charge>; 2],
}

#[derive(Deserialize)]
struct Charge {
    current_mib: Option<u64>,
}

struct Profile {
    duration_ms: u64,
    samples: Vec<(u64, u64)>,
}

impl Profile {
    fn from_trace(job: &Job, trace: &Trace, index: usize) -> Option<Self> {
        let duration_ms = job.exited_ms.checked_sub(job.started_ms)?;
        if !(STEP_MS..=MAX_PROFILE_MS).contains(&duration_ms) || trace.truncated {
            return None;
        }
        let samples = trace
            .samples
            .iter()
            .filter_map(|sample| {
                let since_start = sample.elapsed_ms.checked_sub(job.started_ms)?;
                let value = sample.jobs[index].as_ref()?.current_mib?;
                (since_start <= duration_ms).then_some((since_start, value))
            })
            .collect::<Vec<_>>();
        if samples.len() < 2
            || samples.first()?.0 > MAX_GAP_MS
            || duration_ms.saturating_sub(samples.last()?.0) > MAX_GAP_MS
            || samples.windows(2).any(|pair| {
                pair[1]
                    .0
                    .checked_sub(pair[0].0)
                    .is_none_or(|gap| gap == 0 || gap > MAX_GAP_MS)
            })
        {
            return None;
        }
        Some(Self {
            duration_ms,
            samples,
        })
    }

    fn charge_at(&self, time_ms: u64) -> u64 {
        if time_ms >= self.duration_ms {
            return 0;
        }
        let right = self.samples.partition_point(|sample| sample.0 <= time_ms);
        let left_peak = right.checked_sub(1).map_or(0, |left| self.samples[left].1);
        left_peak.max(self.samples.get(right).map_or(0, |sample| sample.1))
    }
}

struct PhasePair {
    jobs: [Profile; 2],
    observed_parent_peak: Option<SampledPeak>,
}

fn profiles(report: &Report, high_mib: u64) -> (Vec<PhasePair>, usize) {
    let candidates = report.arms.iter().filter(|arm| {
        arm.configured_high_mib == Some(high_mib) && arm.second_job_offset_ms.unwrap_or(0) == 0
    });
    let mut skipped = 0;
    let profiles = candidates
        .filter_map(|arm| {
            let result = (|| {
                if arm.successful_makespan_ms.is_none()
                    || arm.ancestor_limits_confirmed != Some(true)
                {
                    return None;
                }
                let [Some(first), Some(second)] = arm.jobs.as_ref()? else {
                    return None;
                };
                let trace = arm.phase_trace.as_ref()?;
                let observed_parent_peak = trace
                    .samples
                    .iter()
                    .filter_map(|sample| {
                        let elapsed_ms = sample
                            .elapsed_ms
                            .checked_sub(first.started_ms.min(second.started_ms))?;
                        if sample.elapsed_ms > first.exited_ms.max(second.exited_ms) {
                            return None;
                        }
                        Some(SampledPeak {
                            elapsed_ms,
                            charge_mib: sample.shared.as_ref()?.current_mib?,
                        })
                    })
                    .max_by_key(SampledPeak::rank);
                Some(PhasePair {
                    jobs: [
                        Profile::from_trace(first, trace, 0)?,
                        Profile::from_trace(second, trace, 1)?,
                    ],
                    observed_parent_peak,
                })
            })();
            skipped += usize::from(result.is_none());
            result
        })
        .collect();
    (profiles, skipped)
}

#[derive(Clone, Copy, Default, Debug, Serialize)]
struct SampledPeak {
    charge_mib: u64,
    elapsed_ms: u64,
}

impl SampledPeak {
    fn rank(&self) -> (u64, std::cmp::Reverse<u64>) {
        (self.charge_mib, std::cmp::Reverse(self.elapsed_ms))
    }
}

fn aggregate_peak([first, second]: &[Profile; 2], offset_ms: u64) -> SampledPeak {
    // Each profile is piecewise constant between samples and at release/exit boundaries.
    [
        0,
        offset_ms,
        first.duration_ms,
        offset_ms + second.duration_ms,
    ]
    .into_iter()
    .chain(first.samples.iter().map(|sample| sample.0))
    .chain(second.samples.iter().map(|sample| offset_ms + sample.0))
    .map(|elapsed_ms| SampledPeak {
        elapsed_ms,
        charge_mib: first.charge_at(elapsed_ms).saturating_add(
            elapsed_ms
                .checked_sub(offset_ms)
                .map_or(0, |since_start| second.charge_at(since_start)),
        ),
    })
    .max_by_key(SampledPeak::rank)
    .unwrap_or_default()
}

#[derive(Debug, Serialize)]
struct OffsetScore {
    offset_ms: u64,
    pairs: usize,
    excess_pairs: usize,
    sampled_peaks_mib: Vec<u64>,
    sampled_peak_times_ms: Vec<u64>,
}

impl OffsetScore {
    fn score(profiles: &[PhasePair], offset_ms: u64, budget_mib: u64) -> Self {
        let (sampled_peaks_mib, sampled_peak_times_ms): (Vec<_>, Vec<_>) = profiles
            .iter()
            .map(|pair| aggregate_peak(&pair.jobs, offset_ms))
            .map(|peak| (peak.charge_mib, peak.elapsed_ms))
            .unzip();
        Self {
            offset_ms,
            pairs: sampled_peaks_mib.len(),
            excess_pairs: sampled_peaks_mib
                .iter()
                .filter(|&&peak| peak > budget_mib)
                .count(),
            sampled_peaks_mib,
            sampled_peak_times_ms,
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn fits(&self, risk: f64) -> bool {
        self.pairs > 0 && self.excess_pairs as f64 / self.pairs as f64 <= risk
    }
}

pub(crate) fn run(args: &PhaseShadowArgs) -> anyhow::Result<()> {
    let input = |path: &Path| -> anyhow::Result<Report> {
        let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
        serde_json::from_reader(std::io::BufReader::new(file))
            .with_context(|| format!("decode {}", path.display()))
    };
    ensure!((0.0..1.0).contains(&args.risk), "risk must be in [0, 1)");
    ensure!(
        args.offsets_ms.len() <= 64
            && args
                .offsets_ms
                .iter()
                .all(|offset| offset.get() <= MAX_PROFILE_MS),
        "too many or too large candidate offsets"
    );
    ensure!(
        args.calibration_report.canonicalize()? != args.evaluation_report.canonicalize()?,
        "calibration and evaluation reports must be separate runs"
    );
    let (cal, eval) = (
        input(&args.calibration_report)?,
        input(&args.evaluation_report)?,
    );
    ensure!(
        cal.program == eval.program
            && cal.args == eval.args
            && cal.workers == eval.workers
            && cal.fixture_parameters == eval.fixture_parameters
            && cal.configured_memory_max_mib == eval.configured_memory_max_mib
            && cal.configured_memory_swap_max_mib == eval.configured_memory_swap_max_mib
            && cal.shared_limits == eval.shared_limits
            && cal.cpu_weight == eval.cpu_weight,
        "calibration and evaluation must use matched workload and job limits"
    );
    let (calibration, skipped_calibration) = profiles(&cal, args.high_mib.get());
    let (evaluation, skipped_evaluation) = profiles(&eval, args.high_mib.get());
    let mut offsets = args
        .offsets_ms
        .iter()
        .map(|offset| offset.get())
        .collect::<Vec<_>>();
    offsets.push(0);
    offsets.sort_unstable();
    offsets.dedup();
    let score = |profiles: &[PhasePair], offset| {
        OffsetScore::score(profiles, offset, args.budget_mib.get())
    };
    let calibration_scores = offsets
        .into_iter()
        .map(|offset| score(&calibration, offset))
        .collect::<Vec<_>>();
    let chosen = calibration_scores
        .iter()
        .find(|score| score.fits(args.risk))
        .map(|score| score.offset_ms);
    let report = serde_json::json!({
        "schema_version": 1,
        "method": "shadow superposition of sampled per-job curves; excludes sibling overhead and any contention-induced phase changes",
        "calibration_report": args.calibration_report,
        "evaluation_report": args.evaluation_report,
        "calibration_smoke": cal.shared_slice_smoke,
        "evaluation_smoke": eval.shared_slice_smoke,
        "evaluation_zero_peak_errors": evaluation.iter().map(|pair| {
            pair.observed_parent_peak.map(|observed| {
                let predicted = aggregate_peak(&pair.jobs, 0);
                serde_json::json!({
                    "observed_parent": observed,
                    "predicted": predicted,
                    "absolute_charge_error_mib": observed.charge_mib.abs_diff(predicted.charge_mib),
                    "absolute_time_error_ms": observed.elapsed_ms.abs_diff(predicted.elapsed_ms),
                })
            })
        }).collect::<Vec<_>>(),
        "configured_high_mib": args.high_mib,
        "budget_mib": args.budget_mib,
        "empirical_risk_limit": args.risk,
        "skipped_calibration_pairs": skipped_calibration,
        "skipped_evaluation_pairs": skipped_evaluation,
        "calibration_scores": calibration_scores,
        "selected_offset_ms": chosen,
        "evaluation_zero": score(&evaluation, 0),
        "evaluation_selected": chosen.map(|offset| score(&evaluation, offset)),
    });
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn separated_sampled_peaks_reduce_aggregate_peak() {
        let pair = PhasePair {
            jobs: std::array::from_fn(|_| Profile {
                duration_ms: 1000,
                samples: vec![(0, 1), (250, 2), (500, 20), (750, 2)],
            }),
            observed_parent_peak: None,
        };
        assert_eq!(aggregate_peak(&pair.jobs, 0).charge_mib, 40);
        assert_eq!(aggregate_peak(&pair.jobs, 750).charge_mib, 20);
        assert!(!OffsetScore::score(std::slice::from_ref(&pair), 0, 25).fits(0.0));
        assert!(OffsetScore::score(std::slice::from_ref(&pair), 750, 25).fits(0.0));
        assert!(!OffsetScore::score(&[], 750, 25).fits(0.0));
    }

    #[test]
    fn missing_middle_samples_exclude_a_profile() {
        let sample = |elapsed_ms| Sample {
            elapsed_ms,
            shared: None,
            jobs: [
                Some(Charge {
                    current_mib: Some(20),
                }),
                None,
            ],
        };
        let job = Job {
            started_ms: 10,
            exited_ms: 1010,
        };
        let trace = Trace {
            samples: vec![sample(11), sample(1000)],
            truncated: false,
        };
        assert!(Profile::from_trace(&job, &trace, 0).is_none());
    }
}

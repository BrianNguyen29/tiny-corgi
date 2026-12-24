//! Offline shadow comparison of reservation models over a documented run chronology (`R5`).
//!
//! The command is read-only: it never calls the scheduler, requests a lease, or writes the SQLite
//! history store, so grants and history schemas stay untouched. It compares four candidate
//! reservations over a JSONL chronology of past runs, one JSON object per line, oldest first:
//!
//! ```json
//! {"observed_at_unix_s":1700000000,"fingerprint":{"repo_id":"fixture","runner":"cargo","subcommand":"test","normalized_target":"all"},"cache_hint":"warm","workers":4,"outcome":"completed","observed_peak_mb":3210}
//! ```
//!
//! `outcome` is one of `completed`, `local_oom`, `ancestor_oom` or `timeout`, and
//! `observed_peak_mb` is optional. A peak is evidence only when positive: limited runs keep their
//! observed peak in the report but are never imputed from the job's `memory.max`, never scored
//! against a prediction, and never enter calibration.
//!
//! The chronology is split once by line order into a calibration window and a later evaluation
//! window, so every prediction uses only observations that precede it. The context key is the
//! fingerprint, the cache hint and the actual worker count.
//!
//! - `prior`: the cold-start runner prior from [`MemoryModel::from_history_or_prior`] at the
//!   observation's worker count, including its `1.15` safety factor.
//! - `p90_exact_workers`: the nearest-rank p90 of calibration peaks for the same fingerprint at
//!   exactly the same worker count, pooling cache hints the way
//!   `HistoryStore::load_samples_for_fingerprint` does ([`historical_p90_at`]).
//! - `split_conformal_95`: the one-sided split-conformal bound over the calibration peaks of the
//!   context. `R5.2` only allows the finite bound when `ceil((n + 1) * 0.95) <= n`, i.e. at least
//!   19 calibration peaks per context; otherwise the prediction is counted as missing.
//! - `online_aci_95`: an ACI-inspired update seeded from the same calibration peaks and
//!   `alpha = 0.05`. After every scored evaluation observation it applies
//!   `alpha <- clip(alpha + gamma * (0.05 - miss), 0.01, 0.5)`. A missing prediction carries no
//!   feedback, so `alpha` stays frozen and no bound is fabricated; a miss lowers `alpha`, which
//!   raises the sample count the rank rule needs, so the method reports missing predictions until
//!   the context accumulates enough scores.
//!
//! Reported coverage is *observed marginal coverage* over scored evaluation observations only. It
//! is not a guarantee for future runs, and it is not a per-context or conditional claim.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, ensure};
use clap::Args;
use serde::{Deserialize, Serialize};
use tinycorgi_core::estimator::{HistoricalRunSample, MemoryModel, historical_p90_at};
use tinycorgi_protocol::Fingerprint;

/// Schema version of the JSON shadow report.
const SCHEMA_VERSION: u32 = 1;
/// Target miss rate of the one-sided bound; `R5.2` fixes the level at 95%.
const ALPHA_TARGET: f64 = 0.05;
/// Reported confidence level, derived so the report cannot disagree with the rank rule.
const CONFIDENCE: f64 = 1.0 - ALPHA_TARGET;
/// `HostConfig::default().host.unknown_job_mb`, the prior budget for generic commands.
const PRIOR_UNKNOWN_JOB_MB: u64 = 2048;
/// Default ACI learning rate. A miss lowers alpha by 0.019 before clipping.
const DEFAULT_ACI_GAMMA: f64 = 0.02;
/// Lower clip of the online miss target, keeping the adaptive bound finite.
const ACI_ALPHA_FLOOR: f64 = 0.01;
/// Upper clip of the online miss target; above `0.5` the bound stops being a reservation.
const ACI_ALPHA_CEIL: f64 = 0.5;
/// Advisory drift threshold between calibration and evaluation medians of a context. The factor
/// reuses the `1.5x` p90 regression ratio of `OomKilled.SuspectedMemoryRegression`; it only flags a
/// report entry and never retunes a model.
const DRIFT_RATIO: f64 = 1.5;
/// Upper bound of the search for the smallest fitting calibration count.
const MAX_MIN_CALIBRATION_SEARCH: usize = 10_000;

/// CLI options for `tinycorgi-bench reservation-shadow`.
#[derive(Debug, Args)]
pub(crate) struct ReservationShadowArgs {
    /// JSONL chronology of past runs, oldest first (one object per line).
    ///
    /// Required keys: `observed_at_unix_s`, `fingerprint` (`repo_id`, `runner`,
    /// `subcommand`, `normalized_target`), `cache_hint`, `workers` and `outcome`.
    /// `outcome` is `completed`, `local_oom`, `ancestor_oom` or `timeout`.
    /// Optional `observed_peak_mb` must be positive when present; blank lines are ignored.
    chronology: PathBuf,
    /// Share of the chronology, by line order, used as the calibration window.
    #[arg(long, default_value_t = 0.5)]
    calibration_fraction: f64,
    /// Learning rate for the online ACI-inspired shadow method.
    #[arg(long, default_value_t = DEFAULT_ACI_GAMMA)]
    aci_gamma: f64,
    /// Optional path for the JSON shadow report.
    #[arg(long)]
    json_out: Option<PathBuf>,
}

/// One documented chronology line.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    /// Chronology key in Unix seconds; the file must not move backwards in time.
    observed_at_unix_s: u64,
    /// Normalized command fingerprint shared with the daemon and the history store.
    fingerprint: Fingerprint,
    /// Build cache state of the run (`cold`, `warm`, ...), compared verbatim after trimming.
    cache_hint: String,
    /// Actual worker count the run used.
    workers: u32,
    /// Documented outcome label of the run.
    outcome: OutcomeLabel,
    /// Observed peak memory in MiB; only meaningful when positive.
    #[serde(default)]
    observed_peak_mb: Option<u64>,
}

/// Documented outcome label of a chronology line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum OutcomeLabel {
    /// Command exited with status `0`; the peak is usable calibration evidence when positive.
    Completed,
    /// The job's own scope hit its memory cap.
    LocalOom,
    /// An ancestor cgroup hit its memory cap, so the job's own peak is censored.
    AncestorOom,
    /// The job exceeded its lease deadline, so the job's own peak is censored.
    Timeout,
}

impl OutcomeLabel {
    /// Stable report label matching the chronology spelling.
    const fn label(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::LocalOom => "local_oom",
            Self::AncestorOom => "ancestor_oom",
            Self::Timeout => "timeout",
        }
    }
}

impl Observation {
    /// Rejects lines the comparison cannot interpret unambiguously.
    fn validate(&self, line: usize) -> anyhow::Result<()> {
        ensure!(self.workers >= 1, "line {line}: workers must be at least 1");
        ensure!(
            !self.cache_hint.trim().is_empty(),
            "line {line}: cache_hint must not be empty"
        );
        if let Some(peak_mb) = self.observed_peak_mb {
            ensure!(
                peak_mb > 0,
                "line {line}: observed_peak_mb must be positive when present"
            );
        }
        Ok(())
    }

    /// Returns the observed peak only when it is valid calibration evidence.
    fn calibration_peak_mb(&self) -> Option<u64> {
        match self.outcome {
            OutcomeLabel::Completed => self.observed_peak_mb,
            OutcomeLabel::LocalOom | OutcomeLabel::AncestorOom | OutcomeLabel::Timeout => None,
        }
    }

    /// Returns the comparison context: fingerprint, cache hint and actual worker count.
    fn context(&self) -> ContextKey {
        ContextKey {
            fingerprint: self.fingerprint.clone(),
            cache_hint: self.cache_hint.trim().to_string(),
            workers: self.workers,
        }
    }

    /// Returns the non-scoring label that keeps this run's observed evidence.
    fn limited_kind(&self) -> LimitedKind {
        match self.outcome {
            OutcomeLabel::Completed => LimitedKind::CompletedWithoutPeak,
            OutcomeLabel::LocalOom => LimitedKind::LocalOom,
            OutcomeLabel::AncestorOom => LimitedKind::AncestorOom,
            OutcomeLabel::Timeout => LimitedKind::Timeout,
        }
    }
}

/// Context key that all conditional shadow models are evaluated against.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
struct ContextKey {
    /// Normalized command fingerprint.
    fingerprint: Fingerprint,
    /// Build cache state of the run.
    cache_hint: String,
    /// Actual worker count of the run.
    workers: u32,
}

impl ContextKey {
    /// Orders contexts by every component so report output is deterministic.
    fn sort_fields(&self) -> (&str, &str, &str, &str, &str, u32) {
        (
            &self.fingerprint.repo_id,
            &self.fingerprint.runner,
            &self.fingerprint.subcommand,
            &self.fingerprint.normalized_target,
            &self.cache_hint,
            self.workers,
        )
    }
}

impl Ord for ContextKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.sort_fields().cmp(&other.sort_fields())
    }
}

impl PartialOrd for ContextKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Fingerprint plus exact worker count, the pool key of the production `run_history` p90 lookup.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FingerprintWorkers {
    /// Canonical repository identity.
    repo_id: String,
    /// Normalized runner name.
    runner: String,
    /// Runner subcommand.
    subcommand: String,
    /// Target selector with worker flags stripped.
    normalized_target: String,
    /// Exact worker count of the observation.
    workers: u32,
}

impl FingerprintWorkers {
    /// Builds the p90 pool key, deliberately ignoring `cache_hint`.
    fn from_observation(observation: &Observation) -> Self {
        Self {
            repo_id: observation.fingerprint.repo_id.clone(),
            runner: observation.fingerprint.runner.clone(),
            subcommand: observation.fingerprint.subcommand.clone(),
            normalized_target: observation.fingerprint.normalized_target.clone(),
            workers: observation.workers,
        }
    }
}

/// Candidate reservation models compared in the shadow report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShadowModel {
    /// Cold-start runner prior at the observation's worker count.
    Prior,
    /// Nearest-rank p90 of calibration peaks at the same fingerprint and worker count.
    ExactWorkerP90,
    /// One-sided split-conformal bound over the context's calibration peaks.
    SplitConformal,
    /// ACI-inspired online bound over the context's running score history.
    OnlineAci,
}

impl ShadowModel {
    /// Models in report order; `index` matches this declaration order.
    const ALL: [Self; 4] = [
        Self::Prior,
        Self::ExactWorkerP90,
        Self::SplitConformal,
        Self::OnlineAci,
    ];

    /// Stable report label.
    const fn label(self) -> &'static str {
        match self {
            Self::Prior => "prior",
            Self::ExactWorkerP90 => "p90_exact_workers",
            Self::SplitConformal => "split_conformal_95",
            Self::OnlineAci => "online_aci_95",
        }
    }

    /// Index into per-context tally arrays and per-run prediction arrays.
    const fn index(self) -> usize {
        self as usize
    }
}

/// Non-scoring outcome labels whose observed evidence is retained but never calibrated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LimitedKind {
    /// Run completed but reported no positive peak.
    CompletedWithoutPeak,
    /// The job's own scope hit its memory cap.
    LocalOom,
    /// An ancestor cgroup hit its memory cap.
    AncestorOom,
    /// The run exceeded its lease deadline.
    Timeout,
}

impl LimitedKind {
    /// Kinds in report order; `index` matches this declaration order.
    const ALL: [Self; 4] = [
        Self::CompletedWithoutPeak,
        Self::LocalOom,
        Self::AncestorOom,
        Self::Timeout,
    ];

    /// Stable report label.
    const fn label(self) -> &'static str {
        match self {
            Self::CompletedWithoutPeak => "completed_without_peak",
            Self::LocalOom => "local_oom",
            Self::AncestorOom => "ancestor_oom",
            Self::Timeout => "timeout",
        }
    }

    /// Index into per-context limited-evidence arrays.
    const fn index(self) -> usize {
        self as usize
    }
}

/// Accumulates prediction outcomes for one model inside one scope.
#[derive(Debug, Default, Clone)]
struct ModelTally {
    predictions: usize,
    missing: usize,
    scored: usize,
    misses: usize,
    held_excess_mb_total: u64,
    max_overshoot_mb: u64,
    max_under_prediction_mb: u64,
}

impl ModelTally {
    /// Records one evaluation observation; `peak_mb` is `None` for censored or limited runs.
    fn record(&mut self, prediction_mb: Option<u64>, peak_mb: Option<u64>) {
        let Some(prediction_mb) = prediction_mb else {
            self.missing += 1;
            return;
        };
        self.predictions += 1;
        let Some(peak_mb) = peak_mb else {
            return;
        };
        self.scored += 1;
        if peak_mb > prediction_mb {
            self.misses += 1;
            self.max_under_prediction_mb =
                self.max_under_prediction_mb.max(peak_mb - prediction_mb);
        } else {
            let excess_mb = prediction_mb - peak_mb;
            self.held_excess_mb_total = self.held_excess_mb_total.saturating_add(excess_mb);
            self.max_overshoot_mb = self.max_overshoot_mb.max(excess_mb);
        }
    }

    /// Folds another tally of the same model into this one.
    fn merge(&mut self, other: &Self) {
        self.predictions += other.predictions;
        self.missing += other.missing;
        self.scored += other.scored;
        self.misses += other.misses;
        self.held_excess_mb_total = self
            .held_excess_mb_total
            .saturating_add(other.held_excess_mb_total);
        self.max_overshoot_mb = self.max_overshoot_mb.max(other.max_overshoot_mb);
        self.max_under_prediction_mb = self
            .max_under_prediction_mb
            .max(other.max_under_prediction_mb);
    }

    /// Renders the report entry, keeping miss rate, overshoot and held excess separate.
    fn summary(&self, model: ShadowModel) -> ModelSummary {
        let non_missed = self.scored - self.misses;
        ModelSummary {
            model: model.label(),
            predictions: self.predictions,
            missing_predictions: self.missing,
            scored_evaluations: self.scored,
            misses: self.misses,
            miss_rate: share(self.misses, self.scored),
            observed_marginal_coverage: share(non_missed, self.scored),
            held_excess_mb_total: self.held_excess_mb_total,
            mean_held_excess_mb: mean(self.held_excess_mb_total, self.scored),
            max_overshoot_mb: self.max_overshoot_mb,
            mean_overshoot_mb: mean(self.held_excess_mb_total, non_missed),
            max_under_prediction_mb: self.max_under_prediction_mb,
        }
    }
}

/// Retained observed evidence for one non-scoring outcome label.
#[derive(Debug, Default, Clone, Copy)]
struct LimitedEvidence {
    runs: usize,
    runs_with_observed_peak: usize,
    max_observed_peak_mb: u64,
}

impl LimitedEvidence {
    /// Folds another evidence entry of the same label into this one.
    fn merge(&mut self, other: &Self) {
        self.runs += other.runs;
        self.runs_with_observed_peak += other.runs_with_observed_peak;
        self.max_observed_peak_mb = self.max_observed_peak_mb.max(other.max_observed_peak_mb);
    }
}

/// Evaluation-side tally for one context.
#[derive(Debug, Default, Clone)]
struct ContextTally {
    evaluation_observations: usize,
    known: usize,
    limited: [LimitedEvidence; 4],
    models: [ModelTally; 4],
}

impl ContextTally {
    /// Number of evaluation observations without a comparable peak.
    fn unknown(&self) -> usize {
        self.limited.iter().map(|evidence| evidence.runs).sum()
    }

    /// Retains the observed evidence of a limited run without scoring or calibrating it.
    fn record_limited(&mut self, observation: &Observation) {
        let evidence = &mut self.limited[observation.limited_kind().index()];
        evidence.runs += 1;
        if let Some(peak_mb) = observation.observed_peak_mb {
            evidence.runs_with_observed_peak += 1;
            evidence.max_observed_peak_mb = evidence.max_observed_peak_mb.max(peak_mb);
        }
    }

    /// Folds another context tally into this one.
    fn merge(&mut self, other: &Self) {
        self.evaluation_observations += other.evaluation_observations;
        self.known += other.known;
        for (slot, evidence) in self.limited.iter_mut().zip(other.limited.iter()) {
            slot.merge(evidence);
        }
        for (slot, tally) in self.models.iter_mut().zip(other.models.iter()) {
            slot.merge(tally);
        }
    }
}

/// Online ACI-inspired state for one context.
#[derive(Debug, Clone)]
struct AciState {
    /// Observed peaks of the context in ascending order; calibration peaks seed the prior phase.
    scores: Vec<u64>,
    /// Current miss target, clipped to `[ACI_ALPHA_FLOOR, ACI_ALPHA_CEIL]`.
    alpha: f64,
}

impl Default for AciState {
    fn default() -> Self {
        Self {
            scores: Vec::new(),
            alpha: ALPHA_TARGET,
        }
    }
}

impl AciState {
    /// Seeds the prior phase from the context's calibration peaks.
    fn seeded(sorted_scores: &[u64]) -> Self {
        Self {
            scores: sorted_scores.to_vec(),
            alpha: ALPHA_TARGET,
        }
    }

    /// Returns the one-sided bound at the current `alpha`, or `None` when the rank does not fit.
    fn prediction_mb(&self) -> Option<u64> {
        bound_from_scores(&self.scores, self.alpha)
    }

    /// Records a scored observation and applies the clipped ACI update.
    ///
    /// `miss` is `None` when no prediction was made, which freezes `alpha` instead of inventing
    /// feedback for a run the method could not score.
    fn observe(&mut self, peak_mb: u64, miss: Option<bool>, gamma: f64) {
        let index = self.scores.partition_point(|score| *score <= peak_mb);
        self.scores.insert(index, peak_mb);
        let Some(miss) = miss else {
            return;
        };
        let error = if miss { 1.0 } else { 0.0 };
        self.alpha =
            (self.alpha + gamma * (ALPHA_TARGET - error)).clamp(ACI_ALPHA_FLOOR, ACI_ALPHA_CEIL);
    }
}

/// Rolling state of one evaluation context, kept in first-appearance order.
#[derive(Debug)]
struct ContextState {
    context: ContextKey,
    aci: AciState,
    tally: ContextTally,
    evaluation_scores: Vec<u64>,
}

/// Calibration/evaluation split and online learning rate of one comparison.
#[derive(Debug, Clone, Copy)]
struct ShadowConfig {
    calibration_fraction: f64,
    aci_gamma: f64,
}

/// Report entry of one model.
#[derive(Debug, Serialize)]
struct ModelSummary {
    model: &'static str,
    predictions: usize,
    missing_predictions: usize,
    scored_evaluations: usize,
    misses: usize,
    miss_rate: Option<f64>,
    observed_marginal_coverage: Option<f64>,
    held_excess_mb_total: u64,
    mean_held_excess_mb: Option<f64>,
    max_overshoot_mb: u64,
    mean_overshoot_mb: Option<f64>,
    max_under_prediction_mb: u64,
}

/// Report entry retaining the observed evidence of one non-scoring outcome label.
#[derive(Debug, Serialize)]
struct LimitedEvidenceReport {
    outcome: &'static str,
    runs: usize,
    runs_with_observed_peak: usize,
    max_observed_peak_mb: u64,
}

/// Report entry of one context key.
#[derive(Debug, Serialize)]
struct ContextReport {
    #[serde(flatten)]
    context: ContextKey,
    calibration_peaks: usize,
    evaluation_observations: usize,
    known_evaluations: usize,
    unknown_evaluations: usize,
    calibration_median_mb: Option<f64>,
    evaluation_median_mb: Option<f64>,
    drift_ratio: Option<f64>,
    drift_suspected: bool,
    models: Vec<ModelSummary>,
}

/// Per-run shadow predictions, kept so chronology and drift claims stay auditable.
#[derive(Debug, Serialize)]
struct EvaluationRow {
    observed_at_unix_s: u64,
    context_index: usize,
    outcome: &'static str,
    observed_peak_mb: Option<u64>,
    known_peak: bool,
    /// Predictions in [`ShadowModel::ALL`] order; `null` is a counted missing prediction.
    predictions_mb: [Option<u64>; 4],
}

/// Full JSON shadow report.
#[derive(Debug, Serialize)]
struct ShadowReport {
    schema_version: u32,
    chronology: String,
    observations: usize,
    split_index: usize,
    calibration_observations: usize,
    evaluation_observations: usize,
    calibration_fraction: f64,
    confidence: f64,
    conformal_min_calibration: usize,
    aci_alpha_target: f64,
    aci_gamma: f64,
    aci_alpha_clip: [f64; 2],
    prior_unknown_job_mb: u64,
    known_evaluations: usize,
    unknown_evaluations: usize,
    limited_evidence: Vec<LimitedEvidenceReport>,
    models: Vec<ModelSummary>,
    contexts: Vec<ContextReport>,
    evaluations: Vec<EvaluationRow>,
}

/// Runs the offline shadow comparison and prints the JSON report.
pub(crate) fn run(args: &ReservationShadowArgs) -> anyhow::Result<()> {
    ensure!(
        args.calibration_fraction > 0.0 && args.calibration_fraction < 1.0,
        "--calibration-fraction must be inside (0, 1)"
    );
    ensure!(
        (0.0..=1.0).contains(&args.aci_gamma),
        "--aci-gamma must be inside [0, 1]"
    );
    let observations = load_chronology(&args.chronology)?;
    let config = ShadowConfig {
        calibration_fraction: args.calibration_fraction,
        aci_gamma: args.aci_gamma,
    };
    let report = compare(
        &observations,
        &config,
        &args.chronology.display().to_string(),
    )?;
    let json = serde_json::to_string_pretty(&report)?;
    if let Some(path) = &args.json_out {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut file = options
            .open(path)
            .with_context(|| format!("create new shadow report {}", path.display()))?;
        writeln!(file, "{json}")
            .with_context(|| format!("write shadow report {}", path.display()))?;
    }
    println!("{json}");
    Ok(())
}

/// Reads and validates the chronology file.
fn load_chronology(path: &Path) -> anyhow::Result<Vec<Observation>> {
    let file = File::open(path).with_context(|| format!("open chronology {}", path.display()))?;
    parse_chronology(BufReader::new(file))
}

/// Parses the chronology, enforcing documented labels, positive peaks and forward time.
fn parse_chronology(input: impl BufRead) -> anyhow::Result<Vec<Observation>> {
    let mut observations: Vec<Observation> = Vec::new();
    for (index, line) in input.lines().enumerate() {
        let line_no = index + 1;
        let line = line.with_context(|| format!("read chronology line {line_no}"))?;
        if line.trim().is_empty() {
            continue;
        }
        let observation: Observation = serde_json::from_str(&line)
            .with_context(|| format!("decode chronology line {line_no}"))?;
        observation.validate(line_no)?;
        if let Some(previous) = observations.last() {
            ensure!(
                observation.observed_at_unix_s >= previous.observed_at_unix_s,
                "chronology line {line_no} moved backwards in time: {} < {}",
                observation.observed_at_unix_s,
                previous.observed_at_unix_s
            );
        }
        observations.push(observation);
    }
    ensure!(
        !observations.is_empty(),
        "chronology contains no observations"
    );
    Ok(observations)
}

/// Compares the models over an already validated chronology.
fn compare(
    observations: &[Observation],
    config: &ShadowConfig,
    chronology: &str,
) -> anyhow::Result<ShadowReport> {
    let split_index = split_index(observations.len(), config.calibration_fraction);
    compare_at_split(observations, split_index, config, chronology)
}

/// Builds the calibration pools: per-context scores and the production-style exact-worker p90 pool.
fn calibration_pools(
    calibration: &[Observation],
) -> (
    BTreeMap<ContextKey, Vec<u64>>,
    BTreeMap<FingerprintWorkers, Vec<HistoricalRunSample>>,
) {
    let mut calibration_scores: BTreeMap<ContextKey, Vec<u64>> = BTreeMap::new();
    let mut p90_pool: BTreeMap<FingerprintWorkers, Vec<HistoricalRunSample>> = BTreeMap::new();
    for observation in calibration {
        let Some(peak_mb) = observation.calibration_peak_mb() else {
            continue;
        };
        calibration_scores
            .entry(observation.context())
            .or_default()
            .push(peak_mb);
        p90_pool
            .entry(FingerprintWorkers::from_observation(observation))
            .or_default()
            .push(HistoricalRunSample {
                allocated_workers: observation.workers,
                peak_mb,
                ..Default::default()
            });
    }
    for scores in calibration_scores.values_mut() {
        scores.sort_unstable();
    }
    (calibration_scores, p90_pool)
}

/// Returns the rolling state index of `context`, creating it on first evaluation appearance.
fn context_state_index(
    context: &ContextKey,
    states: &mut Vec<ContextState>,
    index_of: &mut BTreeMap<ContextKey, usize>,
    calibration_scores: &BTreeMap<ContextKey, Vec<u64>>,
) -> usize {
    if let Some(index) = index_of.get(context) {
        return *index;
    }
    let aci = calibration_scores
        .get(context)
        .map_or_else(AciState::default, |scores| AciState::seeded(scores));
    states.push(ContextState {
        context: context.clone(),
        aci,
        tally: ContextTally::default(),
        evaluation_scores: Vec::new(),
    });
    let index = states.len() - 1;
    index_of.insert(context.clone(), index);
    index
}

/// Compares the models with an explicit calibration/evaluation split position.
fn compare_at_split(
    observations: &[Observation],
    split_index: usize,
    config: &ShadowConfig,
    chronology: &str,
) -> anyhow::Result<ShadowReport> {
    ensure!(
        split_index <= observations.len(),
        "split index {split_index} exceeds {} observations",
        observations.len()
    );
    let (calibration, evaluation) = observations.split_at(split_index);
    let (calibration_scores, p90_pool) = calibration_pools(calibration);

    let mut states: Vec<ContextState> = Vec::new();
    let mut index_of: BTreeMap<ContextKey, usize> = BTreeMap::new();
    let mut evaluations = Vec::with_capacity(evaluation.len());
    for observation in evaluation {
        let context = observation.context();
        let index = context_state_index(&context, &mut states, &mut index_of, &calibration_scores);

        let prior_mb = prior_prediction_mb(&observation.fingerprint.runner, observation.workers);
        let p90_mb = p90_pool
            .get(&FingerprintWorkers::from_observation(observation))
            .and_then(|samples| historical_p90_at(samples, observation.workers))
            .map(|(p90_mb, _sample_count)| p90_mb);
        let conformal_mb = calibration_scores
            .get(&context)
            .and_then(|scores| bound_from_scores(scores, ALPHA_TARGET));

        let state = &mut states[index];
        let aci_mb = state.aci.prediction_mb();
        // Same order as `ShadowModel::ALL`, which `model_labels_follow_declaration_order` pins.
        let predictions_mb = [Some(prior_mb), p90_mb, conformal_mb, aci_mb];
        let peak_mb = observation.calibration_peak_mb();
        state.tally.evaluation_observations += 1;
        for model in ShadowModel::ALL {
            state.tally.models[model.index()].record(predictions_mb[model.index()], peak_mb);
        }
        match peak_mb {
            Some(peak_mb) => {
                state.tally.known += 1;
                state.evaluation_scores.push(peak_mb);
                let miss = aci_mb.map(|prediction_mb| peak_mb > prediction_mb);
                state.aci.observe(peak_mb, miss, config.aci_gamma);
            }
            None => state.tally.record_limited(observation),
        }
        evaluations.push(EvaluationRow {
            observed_at_unix_s: observation.observed_at_unix_s,
            context_index: index,
            outcome: observation.outcome.label(),
            observed_peak_mb: observation.observed_peak_mb,
            known_peak: peak_mb.is_some(),
            predictions_mb,
        });
    }

    // Report contexts in key order and remap the per-run rows so both stay consistent.
    let mut order: Vec<usize> = (0..states.len()).collect();
    order.sort_by(|left, right| states[*left].context.cmp(&states[*right].context));
    let mut remap = vec![0; states.len()];
    for (new_index, old_index) in order.iter().enumerate() {
        remap[*old_index] = new_index;
    }
    for row in &mut evaluations {
        row.context_index = remap[row.context_index];
    }

    let mut overall = ContextTally::default();
    let mut contexts = Vec::with_capacity(states.len());
    for old_index in order {
        let state = &states[old_index];
        overall.merge(&state.tally);
        contexts.push(context_report(state, &calibration_scores));
    }

    Ok(ShadowReport {
        schema_version: SCHEMA_VERSION,
        chronology: chronology.to_string(),
        observations: observations.len(),
        split_index,
        calibration_observations: calibration.len(),
        evaluation_observations: evaluation.len(),
        calibration_fraction: config.calibration_fraction,
        confidence: CONFIDENCE,
        conformal_min_calibration: conformal_min_calibration(),
        aci_alpha_target: ALPHA_TARGET,
        aci_gamma: config.aci_gamma,
        aci_alpha_clip: [ACI_ALPHA_FLOOR, ACI_ALPHA_CEIL],
        prior_unknown_job_mb: PRIOR_UNKNOWN_JOB_MB,
        known_evaluations: overall.known,
        unknown_evaluations: overall.unknown(),
        limited_evidence: LimitedKind::ALL
            .iter()
            .zip(overall.limited.iter())
            .map(|(kind, evidence)| LimitedEvidenceReport {
                outcome: kind.label(),
                runs: evidence.runs,
                runs_with_observed_peak: evidence.runs_with_observed_peak,
                max_observed_peak_mb: evidence.max_observed_peak_mb,
            })
            .collect(),
        models: ShadowModel::ALL
            .iter()
            .zip(overall.models.iter())
            .map(|(model, tally)| tally.summary(*model))
            .collect(),
        contexts,
        evaluations,
    })
}

/// Builds the report entry of one context, including the advisory drift check.
fn context_report(
    state: &ContextState,
    calibration_scores: &BTreeMap<ContextKey, Vec<u64>>,
) -> ContextReport {
    let calibration = calibration_scores
        .get(&state.context)
        .map_or(&[][..], Vec::as_slice);
    let mut evaluation = state.evaluation_scores.clone();
    evaluation.sort_unstable();
    let calibration_median = median(calibration);
    let evaluation_median = median(&evaluation);
    let drift_ratio = match (calibration_median, evaluation_median) {
        (Some(calibration_median), Some(evaluation_median)) if calibration_median > 0.0 => {
            Some(evaluation_median / calibration_median)
        }
        _ => None,
    };
    ContextReport {
        context: state.context.clone(),
        calibration_peaks: calibration.len(),
        evaluation_observations: state.tally.evaluation_observations,
        known_evaluations: state.tally.known,
        unknown_evaluations: state.tally.unknown(),
        calibration_median_mb: calibration_median.map(round4),
        evaluation_median_mb: evaluation_median.map(round4),
        drift_ratio: drift_ratio.map(round4),
        drift_suspected: drift_ratio
            .is_some_and(|ratio| ratio >= DRIFT_RATIO || ratio <= 1.0 / DRIFT_RATIO),
        models: ShadowModel::ALL
            .iter()
            .zip(state.tally.models.iter())
            .map(|(model, tally)| tally.summary(*model))
            .collect(),
    }
}

/// Returns the calibration/evaluation split position for a chronology length.
fn split_index(len: usize, calibration_fraction: f64) -> usize {
    let raw = (len as f64 * calibration_fraction).floor();
    raw.clamp(0.0, len as f64) as usize
}

/// Returns the cold-start runner prior at `workers`, including the estimator safety factor.
fn prior_prediction_mb(runner: &str, workers: u32) -> u64 {
    MemoryModel::from_history_or_prior(runner, &[], None, workers.max(1), PRIOR_UNKNOWN_JOB_MB)
        .estimate_mb(workers)
}

/// Returns the 1-based nearest-rank index of the `1 - alpha` upper quantile.
///
/// The finite-sample rule `ceil((n + 1) * (1 - alpha)) <= n` is the `R5.2` guard: for
/// `alpha = 0.05` it needs at least 19 calibration scores, so smaller contexts report a missing
/// prediction instead of an unsupported bound.
fn upper_rank(calibration_count: usize, alpha: f64) -> Option<usize> {
    if calibration_count == 0 {
        return None;
    }
    let rank = ((calibration_count + 1) as f64 * (1.0 - alpha)).ceil() as usize;
    (rank <= calibration_count).then_some(rank)
}

/// Returns the one-sided bound of a sorted score history, or `None` when the rank does not fit.
fn bound_from_scores(sorted_scores: &[u64], alpha: f64) -> Option<u64> {
    upper_rank(sorted_scores.len(), alpha).map(|rank| sorted_scores[rank - 1])
}

/// Smallest calibration count whose 95% rank fits (`19` for `alpha = 0.05`).
fn conformal_min_calibration() -> usize {
    (1..=MAX_MIN_CALIBRATION_SEARCH)
        .find(|count| upper_rank(*count, ALPHA_TARGET).is_some())
        .expect("the 95% rank rule fits for a finite calibration count")
}

/// Returns the median of an ascending slice.
fn median(sorted: &[u64]) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let middle = sorted.len() / 2;
    if sorted.len().is_multiple_of(2) {
        Some((sorted[middle - 1] + sorted[middle]) as f64 / 2.0)
    } else {
        Some(sorted[middle] as f64)
    }
}

/// Returns `part / whole` rounded for reporting, or `None` for an empty denominator.
fn share(part: usize, whole: usize) -> Option<f64> {
    (whole > 0).then(|| round4(part as f64 / whole as f64))
}

/// Returns `total / count` rounded for reporting, or `None` for an empty count.
fn mean(total: u64, count: usize) -> Option<f64> {
    (count > 0).then(|| round4(total as f64 / count as f64))
}

/// Rounds a reported ratio or median to four decimals.
fn round4(value: f64) -> f64 {
    (value * 10_000.0).round() / 10_000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observation_line(
        timestamp: u64,
        workers: u32,
        outcome: &str,
        peak_mb: Option<u64>,
    ) -> String {
        let peak = peak_mb.map_or_else(|| "null".to_string(), |peak_mb| peak_mb.to_string());
        format!(
            "{{\"observed_at_unix_s\":{timestamp},\"fingerprint\":{{\"repo_id\":\"fixture\",\"runner\":\"cargo\",\"subcommand\":\"test\",\"normalized_target\":\"all\"}},\"cache_hint\":\"warm\",\"workers\":{workers},\"outcome\":\"{outcome}\",\"observed_peak_mb\":{peak}}}"
        )
    }

    fn parse(lines: &[String]) -> anyhow::Result<Vec<Observation>> {
        parse_chronology(lines.join("\n").as_bytes())
    }

    fn config() -> ShadowConfig {
        ShadowConfig {
            calibration_fraction: 0.5,
            aci_gamma: DEFAULT_ACI_GAMMA,
        }
    }

    fn compare_split(lines: &[String], split_index: usize) -> anyhow::Result<ShadowReport> {
        compare_at_split(&parse(lines)?, split_index, &config(), "<inline>")
    }

    fn model<'a>(report: &'a ShadowReport, label: &str) -> &'a ModelSummary {
        report
            .models
            .iter()
            .find(|summary| summary.model == label)
            .expect("model summary must be reported")
    }

    fn assert_close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-12,
            "expected {expected}, got {actual}"
        );
    }

    fn context_model<'a>(context: &'a ContextReport, label: &str) -> &'a ModelSummary {
        context
            .models
            .iter()
            .find(|summary| summary.model == label)
            .expect("model summary must be reported")
    }

    #[test]
    fn chronology_requires_forward_time_and_documented_labels() -> anyhow::Result<()> {
        let same_second = vec![
            observation_line(10, 4, "completed", Some(100)),
            observation_line(10, 4, "timeout", None),
        ];
        assert_eq!(parse(&same_second)?.len(), 2);

        let backwards = vec![
            observation_line(11, 4, "completed", Some(100)),
            observation_line(10, 4, "completed", Some(100)),
        ];
        let error = parse(&backwards).expect_err("time must not move backwards");
        assert!(
            error.to_string().contains("moved backwards in time"),
            "{error}"
        );

        let unknown_outcome = vec![observation_line(1, 4, "oom_killed", Some(100))];
        assert!(
            parse(&unknown_outcome)
                .expect_err("unknown labels are rejected")
                .to_string()
                .contains("decode chronology line 1")
        );

        let non_positive_peak = vec![observation_line(1, 4, "completed", Some(0))];
        assert!(
            parse(&non_positive_peak)
                .expect_err("zero is not an observed peak")
                .to_string()
                .contains("must be positive")
        );

        let mut unknown_key = observation_line(1, 4, "completed", Some(100));
        unknown_key.insert_str(1, "\"extra\":1,");
        assert!(
            parse(&[unknown_key])
                .expect_err("unknown keys are rejected")
                .to_string()
                .contains("decode chronology line 1")
        );

        assert!(
            parse(&[])
                .expect_err("empty chronology")
                .to_string()
                .contains("no observations")
        );
        Ok(())
    }

    #[test]
    fn conformal_rank_needs_nineteen_calibration_scores() {
        assert_eq!(upper_rank(0, ALPHA_TARGET), None);
        assert_eq!(upper_rank(18, ALPHA_TARGET), None);
        assert_eq!(upper_rank(19, ALPHA_TARGET), Some(19));
        assert_eq!(upper_rank(20, ALPHA_TARGET), Some(20));
        assert_eq!(conformal_min_calibration(), 19);
        assert_eq!(bound_from_scores(&[100; 19], ALPHA_TARGET), Some(100));
        assert_eq!(bound_from_scores(&[100; 18], ALPHA_TARGET), None);
    }

    #[test]
    fn split_index_is_chronological_and_bounded() {
        assert_eq!(split_index(0, 0.5), 0);
        assert_eq!(split_index(9, 0.5), 4);
        assert_eq!(split_index(10, 0.5), 5);
        assert_eq!(split_index(10, 0.99), 9);
        assert_eq!(split_index(10, 0.01), 0);
    }

    #[test]
    fn model_labels_follow_declaration_order() {
        let labels: Vec<&str> = ShadowModel::ALL.iter().map(|model| model.label()).collect();
        assert_eq!(
            labels,
            [
                "prior",
                "p90_exact_workers",
                "split_conformal_95",
                "online_aci_95"
            ]
        );
        for (index, model) in ShadowModel::ALL.iter().enumerate() {
            assert_eq!(model.index(), index);
        }
        let limited: Vec<&str> = LimitedKind::ALL.iter().map(|kind| kind.label()).collect();
        assert_eq!(
            limited,
            [
                "completed_without_peak",
                "local_oom",
                "ancestor_oom",
                "timeout"
            ]
        );
        for (index, kind) in LimitedKind::ALL.iter().enumerate() {
            assert_eq!(kind.index(), index);
        }
    }

    #[test]
    fn baselines_reuse_estimator_prior_and_exact_worker_p90() -> anyhow::Result<()> {
        let mut lines = Vec::new();
        let mut timestamp = 1;
        for peak_mb in 100..110 {
            lines.push(observation_line(timestamp, 4, "completed", Some(peak_mb)));
            timestamp += 1;
        }
        for peak_mb in 900..907 {
            lines.push(observation_line(timestamp, 8, "completed", Some(peak_mb)));
            timestamp += 1;
        }
        lines.push(observation_line(timestamp, 4, "local_oom", Some(5000)));
        timestamp += 1;
        lines.push(observation_line(timestamp, 8, "completed", Some(907)));
        timestamp += 1;
        lines.push(observation_line(timestamp, 4, "completed", Some(120)));
        timestamp += 1;
        lines.push(observation_line(timestamp, 8, "completed", Some(950)));
        let report = compare_split(&lines, 18)?;

        assert_eq!(report.calibration_observations, 18);
        assert_eq!(report.known_evaluations, 3);
        assert_eq!(report.unknown_evaluations, 0);
        assert_eq!(report.contexts.len(), 2);

        let w4 = &report.contexts[0];
        assert_eq!(w4.context.workers, 4);
        assert_eq!(w4.calibration_peaks, 10);
        assert_eq!(context_model(w4, "p90_exact_workers").misses, 1);
        assert_eq!(
            context_model(w4, "p90_exact_workers").max_under_prediction_mb,
            12,
            "p90 of 100..=109 is 108 and the local_oom peak stays out of the pool"
        );
        assert_eq!(
            context_model(w4, "prior").max_overshoot_mb,
            prior_prediction_mb("cargo", 4) - 120
        );
        assert_eq!(
            context_model(w4, "split_conformal_95").missing_predictions,
            1,
            "10 calibration peaks are below the 19-sample conformal minimum"
        );

        let w8 = &report.contexts[1];
        assert_eq!(w8.context.workers, 8);
        assert_eq!(w8.calibration_peaks, 7);
        assert_eq!(context_model(w8, "p90_exact_workers").predictions, 2);
        assert_eq!(context_model(w8, "p90_exact_workers").misses, 2);
        assert_eq!(
            context_model(w8, "p90_exact_workers").max_under_prediction_mb,
            44,
            "p90 at W=8 is 906 and the last peak is 950"
        );
        Ok(())
    }

    #[test]
    fn limited_runs_keep_evidence_without_calibration_or_scoring() -> anyhow::Result<()> {
        let mut lines = Vec::new();
        for timestamp in 1..=19 {
            lines.push(observation_line(
                timestamp,
                4,
                "completed",
                Some(100 + timestamp),
            ));
        }
        lines.push(observation_line(20, 4, "local_oom", Some(9999)));
        lines.push(observation_line(21, 4, "ancestor_oom", None));
        lines.push(observation_line(22, 4, "timeout", None));
        lines.push(observation_line(23, 4, "completed", Some(110)));
        let report = compare_split(&lines, 19)?;

        assert_eq!(report.known_evaluations, 1);
        assert_eq!(report.unknown_evaluations, 3);
        let local_oom = report
            .limited_evidence
            .iter()
            .find(|evidence| evidence.outcome == "local_oom")
            .expect("local_oom evidence");
        assert_eq!(local_oom.runs, 1);
        assert_eq!(local_oom.runs_with_observed_peak, 1);
        assert_eq!(local_oom.max_observed_peak_mb, 9999);
        let timeout = report
            .limited_evidence
            .iter()
            .find(|evidence| evidence.outcome == "timeout")
            .expect("timeout evidence");
        assert_eq!(timeout.runs, 1);
        assert_eq!(
            timeout.max_observed_peak_mb, 0,
            "a censored run never invents a peak"
        );

        let conformal = model(&report, "split_conformal_95");
        assert_eq!(
            conformal.predictions, 4,
            "predictions are made for limited runs too"
        );
        assert_eq!(conformal.scored_evaluations, 1);
        assert_eq!(conformal.misses, 0);
        assert_eq!(
            conformal.max_overshoot_mb, 9,
            "the 119 MiB bound is not widened by the 9999 MiB OOM evidence"
        );
        Ok(())
    }

    #[test]
    fn later_spike_does_not_change_earlier_predictions() -> anyhow::Result<()> {
        let mut calibration = Vec::new();
        for (offset, peak_mb) in (100..119).enumerate() {
            calibration.push(observation_line(
                offset as u64 + 1,
                4,
                "completed",
                Some(peak_mb),
            ));
        }
        let mut without_spike = calibration.clone();
        without_spike.push(observation_line(100, 4, "completed", Some(120)));
        let mut with_spike = calibration;
        with_spike.push(observation_line(100, 4, "completed", Some(120)));
        with_spike.push(observation_line(101, 4, "completed", Some(20_000)));

        let baseline = compare_split(&without_spike, 19)?;
        let spiked = compare_split(&with_spike, 19)?;
        assert_eq!(baseline.known_evaluations, 1);
        assert_eq!(spiked.known_evaluations, 2);
        assert_eq!(
            baseline.evaluations[0].predictions_mb, spiked.evaluations[0].predictions_mb,
            "a later observation must not change an earlier prediction"
        );
        assert!(
            spiked.evaluations[1].predictions_mb[ShadowModel::SplitConformal.index()]
                < Some(20_000),
            "the spike is a miss, not a silent widening of the frozen bound"
        );
        Ok(())
    }

    #[test]
    fn report_separates_misses_overshoot_and_held_excess() -> anyhow::Result<()> {
        let mut lines = Vec::new();
        for timestamp in 1..=19 {
            lines.push(observation_line(timestamp, 4, "completed", Some(100)));
        }
        lines.push(observation_line(20, 4, "completed", Some(90)));
        lines.push(observation_line(21, 4, "completed", Some(120)));
        let report = compare_split(&lines, 19)?;

        let conformal = model(&report, "split_conformal_95");
        assert_eq!(conformal.scored_evaluations, 2);
        assert_eq!(conformal.misses, 1);
        assert_eq!(conformal.miss_rate, Some(0.5));
        assert_eq!(conformal.observed_marginal_coverage, Some(0.5));
        assert_eq!(conformal.held_excess_mb_total, 10);
        assert_eq!(conformal.mean_held_excess_mb, Some(5.0));
        assert_eq!(conformal.max_overshoot_mb, 10);
        assert_eq!(conformal.mean_overshoot_mb, Some(10.0));
        assert_eq!(conformal.max_under_prediction_mb, 20);

        let prior = model(&report, "prior");
        assert_eq!(prior.missing_predictions, 0);
        assert_eq!(prior.scored_evaluations, 2);
        Ok(())
    }

    #[test]
    fn contexts_without_enough_calibration_report_missing_predictions() -> anyhow::Result<()> {
        let mut lines = Vec::new();
        for timestamp in 1..=19 {
            lines.push(observation_line(timestamp, 4, "completed", Some(100)));
        }
        let report = compare_split(&lines, 18)?;

        assert_eq!(report.conformal_min_calibration, 19);
        let conformal = model(&report, "split_conformal_95");
        assert_eq!(conformal.predictions, 0);
        assert_eq!(conformal.missing_predictions, 1);
        assert_eq!(conformal.scored_evaluations, 0);
        assert_eq!(conformal.miss_rate, None);
        assert_eq!(model(&report, "online_aci_95").missing_predictions, 1);
        assert_eq!(model(&report, "prior").missing_predictions, 0);
        assert_eq!(model(&report, "p90_exact_workers").missing_predictions, 0);
        assert!(report.evaluations[0].known_peak);
        Ok(())
    }

    #[test]
    fn unseen_context_only_has_the_cold_start_prior() -> anyhow::Result<()> {
        let mut lines = Vec::new();
        for timestamp in 1..=19 {
            lines.push(observation_line(timestamp, 4, "completed", Some(100)));
        }
        let cold_start = observation_line(20, 8, "completed", Some(4000));
        lines.push(cold_start);
        let report = compare_split(&lines, 19)?;

        assert_eq!(report.contexts.len(), 1);
        assert_eq!(report.contexts[0].calibration_peaks, 0);
        let row = &report.evaluations[0];
        assert_eq!(
            row.predictions_mb[ShadowModel::Prior.index()],
            Some(prior_prediction_mb("cargo", 8))
        );
        for model in [
            ShadowModel::ExactWorkerP90,
            ShadowModel::SplitConformal,
            ShadowModel::OnlineAci,
        ] {
            assert_eq!(row.predictions_mb[model.index()], None, "{}", model.label());
        }
        assert_eq!(model(&report, "split_conformal_95").missing_predictions, 1);
        assert_eq!(model(&report, "prior").scored_evaluations, 1);
        Ok(())
    }

    #[test]
    fn drift_guard_flags_level_shift_between_windows() -> anyhow::Result<()> {
        let mut stable = Vec::new();
        for timestamp in 1..=19 {
            stable.push(observation_line(timestamp, 4, "completed", Some(100)));
        }
        for timestamp in 20..=23 {
            stable.push(observation_line(timestamp, 4, "completed", Some(100)));
        }
        let stable_report = compare_split(&stable, 19)?;
        assert!(!stable_report.contexts[0].drift_suspected);
        assert_eq!(stable_report.contexts[0].drift_ratio, Some(1.0));
        assert_eq!(model(&stable_report, "split_conformal_95").misses, 0);

        let mut shifted = Vec::new();
        for timestamp in 1..=19 {
            shifted.push(observation_line(timestamp, 4, "completed", Some(100)));
        }
        for timestamp in 20..=23 {
            shifted.push(observation_line(timestamp, 4, "completed", Some(200)));
        }
        let shifted_report = compare_split(&shifted, 19)?;
        assert!(shifted_report.contexts[0].drift_suspected);
        assert_eq!(shifted_report.contexts[0].drift_ratio, Some(2.0));
        assert_eq!(
            model(&shifted_report, "split_conformal_95").misses,
            4,
            "the drift flag is advisory: the frozen window still bounds the shifted runs"
        );
        Ok(())
    }

    #[test]
    fn aci_update_is_one_sided_and_clipped() {
        let mut state = AciState::default();
        assert_eq!(state.prediction_mb(), None);

        for _ in 0..100 {
            state.observe(100, Some(true), 1.0);
        }
        assert_close(state.alpha, ACI_ALPHA_FLOOR);

        for _ in 0..100 {
            state.observe(100, Some(false), 1.0);
        }
        assert_close(state.alpha, ACI_ALPHA_CEIL);

        let frozen = state.alpha;
        state.observe(100, None, 1.0);
        assert_close(state.alpha, frozen);
        assert_eq!(state.scores.len(), 201);
        assert!(state.prediction_mb().is_some());
    }

    #[test]
    fn aci_miss_widens_the_required_sample_count() {
        let mut state = AciState::seeded(&[100; 19]);
        assert_eq!(state.prediction_mb(), Some(100));
        state.observe(500, Some(true), DEFAULT_ACI_GAMMA);
        assert!(state.alpha < ALPHA_TARGET);
        assert_eq!(
            state.prediction_mb(),
            None,
            "a lower alpha needs more than the available scores"
        );
        assert_eq!(state.scores.len(), 20);
    }
}

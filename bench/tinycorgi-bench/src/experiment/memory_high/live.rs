//! Opt-in R3 live-memory treatments for the shared-slice `MemoryHigh` comparison.
//!
//! Benchmark-only: nothing here runs in the daemon, changes lease admission or touches a
//! production containment path. Each treatment is paired against the same static
//! `--memory-high-mib` arm and acts only on the two `tinycorgi-<lease>.scope` units this arm
//! created under the shared slice. Every action records the sysfs values it read, the decision
//! it made, the kernel call it issued and what sysfs reported afterwards.
//!
//! The treatments are deliberately conservative:
//!
//! * `SoftLimit` raises one owned scope's `memory.high` inside the headroom left under the
//!   tightest finite ancestor cap, minus a reserve, and spends the shared slack at most once.
//! * `Reclaim` asks the kernel to reclaim a bounded number of bytes only after that scope has
//!   already recorded `memory.events high` throttling and holds inactive file charge. A kernel
//!   `EAGAIN` is reported as "nothing reclaimable", not as an applied action.
//! * `Freeze` pauses the owned scope that retains less charge, and only when the sibling's full
//!   bound plus that retained charge still fits the headroom under the binding ancestor cap.
//!   The scope is thawed at the end of the bounded freeze, on a stop request, or by the arm's
//!   scope reap.
//!
//! The controller runs as its own task on a fixed pulse, so the arm's job deadline and cancel
//! path never wait on a sysfs call. Every kernel call is bounded by an action timeout, a freeze
//! is bounded by the pulse interval (rejected by argument validation otherwise), and the arm
//! stops the controller with a bounded grace period. A scope that cannot be confirmed thawed is
//! reported as `thaw_failed`; the arm then reaps it, and no restart or daemon guarantee is
//! implied by this benchmark-only path.

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::ValueEnum;
use serde::Serialize;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::watch;

use super::CompareMemoryHighArgs;

const MIB: u64 = 1024 * 1024;
/// Production cgroup v2 mount root; the comparator passes it as `LiveConfig::cgroup_root`.
pub(super) const CGROUP_ROOT: &str = "/sys/fs/cgroup";
/// Smallest accepted step, so a pulse never spends sysfs calls on noise.
pub(super) const MIN_STEP_MIB: u64 = 16;
const MIN_STEP_BYTES: u64 = MIN_STEP_MIB * MIB;
/// Inactive file charge that counts as cold-page evidence for a reclaim request.
const MIN_COLD_PAGES_BYTES: u64 = MIB;
/// Issued actions per arm, independent of pre-peak policy refusals.
const MAX_ACTIONS_PER_ARM: usize = 32;
const MAX_REFUSAL_RECORDS: usize = 32;
/// Total proactive reclaim budget of one arm, as a multiple of the per-action step.
const RECLAIM_BUDGET_STEPS: u64 = 4;
/// Bound on the wait for a stopped controller to thaw and report.
pub(super) const LIVE_STOP_GRACE: Duration = Duration::from_secs(5);
/// Bound on the wait for a killed reclaim writer to be reaped.
const REAP_GRACE: Duration = Duration::from_millis(500);
const FREEZE_CONFIRM_POLL: Duration = Duration::from_millis(20);

/// Which opt-in live-memory treatment an R3 comparison arm runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum LiveTreatment {
    /// Pool-aware upward `memory.high` raise inside the remaining ancestor headroom.
    SoftLimit,
    /// Bounded proactive `memory.reclaim` after throttling and cold pages are observed.
    Reclaim,
    /// Bounded `cgroup.freeze`, guarded by the capacity left under the ancestor hard cap.
    Freeze,
}

impl LiveTreatment {
    /// Report slug for this treatment.
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::SoftLimit => "soft_limit",
            Self::Reclaim => "reclaim",
            Self::Freeze => "freeze",
        }
    }

    /// The scope interface this treatment needs from the host.
    const fn requires(self) -> Required {
        match self {
            // `memory.high` and `cgroup.freeze` are set through the user systemd manager, which
            // owns the transient scopes; the cgroup files themselves are root-owned here.
            Self::SoftLimit | Self::Freeze => Required::Systemctl,
            Self::Reclaim => Required::Reclaim,
        }
    }
}

impl fmt::Display for LiveTreatment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.label())
    }
}

/// CLI-derived knobs shared by every live arm of one run.
#[derive(Debug, Clone, Copy)]
pub(super) struct LiveArm {
    pub(super) treatment: LiveTreatment,
    pub(super) reserve_bytes: u64,
    pub(super) max_step_bytes: u64,
    pub(super) pulse: Duration,
    pub(super) freeze_duration: Duration,
    pub(super) action_timeout: Duration,
}

impl LiveArm {
    /// Resolves the live-controller flags for one arm, when the run opted in.
    pub(super) fn from_args(args: &CompareMemoryHighArgs) -> Option<Self> {
        let treatment = args.live_controller?;
        let pulse = Duration::from_millis(args.live_pulse_ms.get());
        Some(Self {
            treatment,
            reserve_bytes: args.live_reserve_mib.get() * MIB,
            max_step_bytes: args.live_max_step_mib.get() * MIB,
            pulse,
            freeze_duration: Duration::from_millis(args.live_freeze_ms.get()),
            action_timeout: Duration::from_secs(2),
        })
    }
}

/// One arm's live controller, resolved against the scopes it is allowed to act on.
#[derive(Debug, Clone)]
pub(super) struct LiveConfig {
    pub(super) treatment: LiveTreatment,
    pub(super) slice: PathBuf,
    /// Set after the client sees the expected cgroup and captures its initial limits.
    pub(super) ready_scopes: Arc<[AtomicBool; 2]>,
    /// Mount root of the hierarchy the scopes live under; the ancestor walk stops here.
    pub(super) cgroup_root: PathBuf,
    /// Unit names of the two scopes this arm created, in job order.
    pub(super) units: [String; 2],
    /// User `systemctl` used for `memory.high` and freeze/thaw, when it is installed.
    pub(super) systemctl: Option<PathBuf>,
    /// POSIX shell used to issue `memory.reclaim` in a bounded child, when one is installed.
    pub(super) shell: Option<PathBuf>,
    pub(super) job_hard_bytes: u64,
    pub(super) reserve_bytes: u64,
    pub(super) max_step_bytes: u64,
    pub(super) pulse: Duration,
    pub(super) freeze_duration: Duration,
    pub(super) action_timeout: Duration,
}

/// A cgroup v2 memory limit as sysfs reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Bound {
    /// `max`: this level does not bound the pool.
    Unlimited,
    Bytes(u64),
    /// The file was missing or unparsable, so no decision may rely on it.
    Unreadable,
}

impl Bound {
    fn read(raw: Option<&str>) -> Self {
        match raw {
            None => Self::Unreadable,
            Some("max") => Self::Unlimited,
            Some(bytes) => bytes.trim().parse().map_or(Self::Unreadable, Bound::Bytes),
        }
    }

    const fn bytes(self) -> Option<u64> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            Self::Unlimited | Self::Unreadable => None,
        }
    }
}

/// The sysfs evidence one owned scope reports at a pulse.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(super) struct SysfsMemory {
    pub(super) current_bytes: Option<u64>,
    pub(super) high: Option<String>,
    pub(super) max: Option<String>,
    pub(super) high_events: Option<u64>,
    pub(super) inactive_file_bytes: Option<u64>,
    pub(super) file_refaults: Option<u64>,
    pub(super) swap_bytes: Option<u64>,
    pub(super) frozen: Option<bool>,
}

impl SysfsMemory {
    fn read(scope: &Path) -> Self {
        let events = read_trim(&scope.join("memory.events"));
        let stat = read_trim(&scope.join("memory.stat"));
        Self {
            current_bytes: read_u64(&scope.join("memory.current")),
            high: read_trim(&scope.join("memory.high")),
            max: read_trim(&scope.join("memory.max")),
            high_events: events.as_deref().and_then(|raw| stat_value(raw, "high")),
            inactive_file_bytes: stat
                .as_deref()
                .and_then(|raw| stat_value(raw, "inactive_file")),
            file_refaults: stat
                .as_deref()
                .and_then(|raw| stat_value(raw, "workingset_refault_file")),
            swap_bytes: read_u64(&scope.join("memory.swap.current")),
            frozen: read_trim(&scope.join("cgroup.events"))
                .as_deref()
                .and_then(frozen_flag),
        }
    }

    fn high_bound(&self) -> Bound {
        Bound::read(self.high.as_deref())
    }

    fn max_bound(&self) -> Bound {
        Bound::read(self.max.as_deref())
    }

    fn charge(&self) -> Option<u64> {
        self.current_bytes.filter(|bytes| *bytes > 0)
    }
}

/// One ancestor cgroup of an owned scope, with the limits that bound the shared pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Ancestor {
    pub(super) path: PathBuf,
    pub(super) hard: Bound,
    pub(super) current_bytes: u64,
}

/// Headroom left under the tightest finite ancestor hard cap.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct Headroom {
    pub(super) binding: PathBuf,
    pub(super) hard_bytes: u64,
    pub(super) current_bytes: u64,
    pub(super) bytes: u64,
}

/// Why a treatment refused to act. Each code is stable report evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    /// The owned scope directory is gone, so the arm has nothing to act on.
    ScopeAbsent,
    /// No ancestor publishes a finite `memory.max`.
    NoAncestorCap,
    /// The reserve plus a minimum step does not fit the ancestor headroom.
    InsufficientHeadroom,
    /// The scope already sits at its own hard cap minus the reserve.
    AlreadyAtCap,
    /// The shared slack this arm may spend is exhausted or too small.
    NoSlackLeft,
    /// `memory.high` is already `max`, so an upward raise is meaningless.
    AlreadyUnlimited,
    /// A required sysfs value was missing or unparsable.
    MissingEvidence,
    /// The kernel has not recorded `memory.events high` yet.
    NoPressureEvidence,
    /// The scope holds too little inactive file charge to count as cold pages.
    NoColdPages,
    /// This arm already spent its bounded reclaim budget.
    BudgetExhausted,
    /// The sibling scope has no finite `memory.max`, so its bound cannot be guarded.
    SiblingUnbounded,
    /// A freeze needs a non-zero bounded duration.
    FreezeTooShort,
    /// Both owned scopes must be charged before one can be paused safely.
    NoOverlappingCharge,
    /// The host does not expose the kernel interface this treatment needs.
    CapabilityMissing,
}

impl Refusal {
    /// Stable report code for this refusal.
    pub(super) const fn code(self) -> &'static str {
        match self {
            Self::ScopeAbsent => "owned_scope_absent",
            Self::NoAncestorCap => "no_finite_ancestor_cap",
            Self::InsufficientHeadroom => "insufficient_ancestor_headroom",
            Self::AlreadyAtCap => "already_at_hard_ceiling",
            Self::NoSlackLeft => "no_shared_slack_left",
            Self::AlreadyUnlimited => "memory_high_already_unlimited",
            Self::MissingEvidence => "missing_sysfs_evidence",
            Self::NoPressureEvidence => "no_kernel_throttling_evidence",
            Self::NoColdPages => "no_cold_page_evidence",
            Self::BudgetExhausted => "reclaim_budget_exhausted",
            Self::SiblingUnbounded => "sibling_scope_unbounded",
            Self::FreezeTooShort => "freeze_duration_too_short",
            Self::NoOverlappingCharge => "no_overlapping_charge",
            Self::CapabilityMissing => "capability_missing",
        }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.code())
    }
}

/// Inputs of the pool-aware upward soft-limit decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SoftLimitInput {
    pub(super) job_hard_bytes: u64,
    pub(super) current_high: Bound,
    pub(super) headroom_bytes: u64,
    pub(super) reserve_bytes: u64,
    /// Shared slack already granted to the pool by earlier pulses of this arm.
    pub(super) granted_bytes: u64,
    pub(super) max_step_bytes: u64,
}

/// Target and step of one soft-limit raise, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SoftLimitPlan {
    pub(super) target_bytes: u64,
    pub(super) step_bytes: u64,
}

/// Inputs of the bounded proactive reclaim decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReclaimInput {
    pub(super) high_events_baseline: u64,
    pub(super) high_events_now: u64,
    pub(super) inactive_file_bytes: u64,
    /// Bytes already requested by earlier pulses of this arm.
    pub(super) requested_bytes: u64,
    pub(super) budget_bytes: u64,
    pub(super) max_step_bytes: u64,
}

/// Inputs of the freeze capacity guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FreezeInput {
    pub(super) hard_cap_bytes: u64,
    pub(super) ancestor_current_bytes: u64,
    pub(super) sibling_bound: Bound,
    pub(super) sibling_current_bytes: u64,
    /// Charge the frozen scope keeps while it is paused.
    pub(super) retained_bytes: u64,
    pub(super) reserve_bytes: u64,
    pub(super) duration: Duration,
}

/// Binding ancestor and its remaining headroom across all finite ancestor caps.
pub(super) fn ancestor_headroom(ancestors: &[Ancestor]) -> Result<Headroom, Refusal> {
    if ancestors
        .iter()
        .any(|ancestor| ancestor.hard == Bound::Unreadable)
    {
        return Err(Refusal::MissingEvidence);
    }
    let (binding, hard_bytes) = ancestors
        .iter()
        .filter_map(|ancestor| ancestor.hard.bytes().map(|hard| (ancestor, hard)))
        .min_by_key(|(ancestor, hard)| hard.saturating_sub(ancestor.current_bytes))
        .ok_or(Refusal::NoAncestorCap)?;
    Ok(Headroom {
        binding: binding.path.clone(),
        hard_bytes,
        current_bytes: binding.current_bytes,
        bytes: hard_bytes.saturating_sub(binding.current_bytes),
    })
}

/// Plans one upward `memory.high` raise inside the pool headroom and the job's own ceiling.
pub(super) fn plan_soft_limit(input: &SoftLimitInput) -> Result<SoftLimitPlan, Refusal> {
    let current = match input.current_high {
        Bound::Bytes(current) => current,
        Bound::Unlimited => return Err(Refusal::AlreadyUnlimited),
        Bound::Unreadable => return Err(Refusal::MissingEvidence),
    };
    let ceiling = input.job_hard_bytes.saturating_sub(input.reserve_bytes);
    if current >= ceiling {
        return Err(Refusal::AlreadyAtCap);
    }
    let slack = input
        .headroom_bytes
        .saturating_sub(input.reserve_bytes)
        .saturating_sub(input.granted_bytes);
    if slack < MIN_STEP_BYTES {
        return Err(Refusal::InsufficientHeadroom);
    }
    let target = (current + slack.min(input.max_step_bytes)).min(ceiling);
    let step = target - current;
    if step < MIN_STEP_BYTES {
        return Err(Refusal::NoSlackLeft);
    }
    Ok(SoftLimitPlan {
        target_bytes: target,
        step_bytes: step,
    })
}

/// Plans one bounded reclaim request, or reports why the kernel should not be asked.
pub(super) fn plan_reclaim(input: &ReclaimInput) -> Result<u64, Refusal> {
    if input.high_events_now <= input.high_events_baseline {
        return Err(Refusal::NoPressureEvidence);
    }
    if input.inactive_file_bytes < MIN_COLD_PAGES_BYTES {
        return Err(Refusal::NoColdPages);
    }
    let remaining = input.budget_bytes.saturating_sub(input.requested_bytes);
    let step = remaining
        .min(input.max_step_bytes)
        .min(input.inactive_file_bytes / 2);
    if step < MIN_COLD_PAGES_BYTES {
        return Err(Refusal::BudgetExhausted);
    }
    Ok(step)
}

/// Checks the freeze capacity guard before a scope is paused.
pub(super) fn plan_freeze(input: &FreezeInput) -> Result<(), Refusal> {
    if input.duration.is_zero() {
        return Err(Refusal::FreezeTooShort);
    }
    let sibling_bound = match input.sibling_bound {
        Bound::Bytes(bound) => bound,
        Bound::Unlimited => return Err(Refusal::SiblingUnbounded),
        Bound::Unreadable => return Err(Refusal::MissingEvidence),
    };
    // The ancestor already includes both scopes' current charges. Guard against measurement skew
    // and leave room for the sibling's additional growth to its hard cap.
    let charged = input.ancestor_current_bytes.max(
        input
            .retained_bytes
            .saturating_add(input.sibling_current_bytes),
    );
    let headroom = input.hard_cap_bytes.saturating_sub(charged);
    if sibling_bound
        .saturating_sub(input.sibling_current_bytes)
        .saturating_add(input.reserve_bytes)
        > headroom
    {
        return Err(Refusal::InsufficientHeadroom);
    }
    Ok(())
}

/// The owned scope holding the most inactive file charge, when cold pages are present.
pub(super) fn reclaim_target(memories: &[SysfsMemory; 2]) -> Option<usize> {
    if memories.iter().any(|memory| memory.current_bytes.is_none()) {
        return None;
    }
    (0..memories.len())
        .max_by_key(|&index| memories[index].inactive_file_bytes.unwrap_or(0))
        .filter(|&index| memories[index].inactive_file_bytes.unwrap_or(0) >= MIN_COLD_PAGES_BYTES)
}

/// The charged owned scope that would retain the least memory while paused.
pub(super) fn freeze_target(memories: &[SysfsMemory; 2]) -> Option<usize> {
    let first = memories[0].charge()?;
    let second = memories[1].charge()?;
    Some(usize::from(second < first))
}

/// The exact cgroup path of an owned scope: a direct child of the shared slice whose directory
/// name is a `tinycorgi-<lease>.scope` unit this arm created.
pub(super) fn owned_scope_path(slice: &Path, unit: &str) -> Option<PathBuf> {
    let plain = unit
        .strip_prefix("tinycorgi-")
        .and_then(|rest| rest.strip_suffix(".scope"))
        .is_some_and(|lease| {
            !lease.is_empty()
                && lease
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
        });
    if !plain {
        return None;
    }
    Some(slice.join(unit))
}

fn read_trim(path: &Path) -> Option<String> {
    fs::read_to_string(path)
        .ok()
        .map(|raw| raw.trim().to_owned())
}

fn read_u64(path: &Path) -> Option<u64> {
    read_trim(path)?.parse().ok()
}

fn stat_value(raw: &str, name: &str) -> Option<u64> {
    raw.lines().find_map(|line| {
        let (key, value) = line.split_once(' ')?;
        if key == name {
            value.trim().parse().ok()
        } else {
            None
        }
    })
}

fn frozen_flag(raw: &str) -> Option<bool> {
    stat_value(raw, "frozen").map(|frozen| frozen == 1)
}

fn read_ancestors(scope: &Path, root: &Path) -> Vec<Ancestor> {
    scope
        .ancestors()
        .skip(1)
        .take_while(|path| path.starts_with(root) && *path != root)
        .map(|path| {
            let hard = Bound::read(read_trim(&path.join("memory.max")).as_deref());
            let current = read_u64(&path.join("memory.current"));
            Ancestor {
                path: path.to_path_buf(),
                hard: if hard.bytes().is_some() && current.is_none() {
                    Bound::Unreadable
                } else {
                    hard
                },
                current_bytes: current.unwrap_or(0),
            }
        })
        .collect()
}

/// Stops the two named benchmark scopes if the owner closes its pipe or dies.
/// Normal completion closes the pipe after containment cleanup, so there is nothing to stop.
pub(super) struct ScopeWatchdog(tokio::process::Child);

impl ScopeWatchdog {
    pub(super) fn start(slice: &Path, units: &[String; 2]) -> anyhow::Result<Self> {
        let shell = shell_program().context("find shell for live-arm scope watchdog")?;
        let systemctl =
            systemctl_program().context("find systemctl for live-arm scope watchdog")?;
        let timeout =
            program_on_path("timeout").context("find timeout for live-arm scope watchdog")?;
        let paths = units.each_ref().map(|unit| owned_scope_path(slice, unit));
        let [Some(first), Some(second)] = paths else {
            anyhow::bail!("live-arm watchdog needs exact owned scope paths");
        };
        let mut command = Command::new(shell);
        command
            .arg("-c")
            .arg(
                r#"
                IFS= read -r message || :
                if [ -d "$3" ] && [ -d "$5" ]; then
                    exec "$1" --kill-after=1s 3s "$2" --user --no-block stop "$4" "$6"
                elif [ -d "$3" ]; then
                    exec "$1" --kill-after=1s 3s "$2" --user --no-block stop "$4"
                elif [ -d "$5" ]; then
                    exec "$1" --kill-after=1s 3s "$2" --user --no-block stop "$6"
                fi
            "#,
            )
            .arg("tinycorgi-live-watchdog")
            .arg(timeout)
            .arg(systemctl)
            .arg(first)
            .arg(&units[0])
            .arg(second)
            .arg(&units[1])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0);
        command
            .spawn()
            .map(Self)
            .context("start live-arm scope watchdog")
    }

    pub(super) async fn finish(self) -> anyhow::Result<()> {
        self.finish_within(LIVE_STOP_GRACE).await
    }

    async fn finish_within(mut self, grace: Duration) -> anyhow::Result<()> {
        drop(self.0.stdin.take());
        let Ok(result) = tokio::time::timeout(grace, self.0.wait()).await else {
            self.0
                .start_kill()
                .context("kill timed-out live-arm scope watchdog")?;
            tokio::time::timeout(REAP_GRACE, self.0.wait())
                .await
                .context("reap timed-out live-arm scope watchdog")??;
            anyhow::bail!("live-arm scope watchdog timed out and was reaped");
        };
        let result = result?;
        anyhow::ensure!(
            result.success(),
            "live-arm scope watchdog exited with {result}"
        );
        Ok(())
    }
}

/// The first `systemctl` on `PATH`, or `None` when the host has none.
pub(super) fn systemctl_program() -> Option<PathBuf> {
    program_on_path("systemctl")
}

/// The first POSIX shell on `PATH`, or `None` when the host has none.
pub(super) fn shell_program() -> Option<PathBuf> {
    program_on_path("sh")
}

fn program_on_path(name: &str) -> Option<PathBuf> {
    let paths = std::env::var_os("PATH")?;
    std::env::split_paths(&paths)
        .map(|dir| dir.join(name))
        .find(|candidate| candidate.is_file())
}

/// Host interface the selected treatment needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Required {
    Systemctl,
    Reclaim,
}

/// What this host exposes for the live treatments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct LiveCapabilities {
    pub(super) systemctl: bool,
    pub(super) reclaim_file: bool,
    pub(super) shell: bool,
    /// Interfaces the selected treatment needs but the host does not expose.
    pub(super) missing: Vec<&'static str>,
}

impl LiveCapabilities {
    fn probe(config: &LiveConfig) -> Self {
        let systemctl = config.systemctl.is_some();
        let reclaim_file = config.slice.join("memory.reclaim").is_file();
        let shell = config.shell.is_some();
        let mut missing = Vec::new();
        match config.treatment.requires() {
            Required::Systemctl if !systemctl => {
                missing.push("systemctl user manager interface");
            }
            Required::Reclaim => {
                if !reclaim_file {
                    missing.push("delegated memory.reclaim file");
                }
                if !shell {
                    missing.push("POSIX shell for memory.reclaim");
                }
            }
            Required::Systemctl => {}
        }
        Self {
            systemctl,
            reclaim_file,
            shell,
            missing,
        }
    }

    fn ready(&self) -> bool {
        self.missing.is_empty()
    }
}

/// Outcome of one kernel call issued by the controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ActionStatus {
    /// The kernel call succeeded and sysfs confirmed it.
    Applied,
    /// The kernel reported an incomplete reclaim request (`EAGAIN`).
    ReclaimPartialOrUnavailable,
    /// The scope was frozen, confirmed, and thawed again.
    FrozenThawed,
    /// The policy refused to act; `refusal` names the reason.
    Refused,
    /// The host does not expose the interface this treatment needs.
    Unsupported,
    /// The kernel call or its sysfs confirmation failed.
    Failed,
    /// The kernel call did not return inside the bounded action timeout.
    Timeout,
}

/// One recorded decision and its sysfs evidence.
#[derive(Debug, Clone, Serialize)]
pub(super) struct LiveAction {
    pub(super) pulse: usize,
    pub(super) elapsed_ms: u64,
    pub(super) treatment: LiveTreatment,
    pub(super) unit: String,
    pub(super) status: ActionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) refusal: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) requested_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) headroom: Option<Headroom>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) before: Option<SysfsMemory>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) after: Option<SysfsMemory>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) frozen_ms: Option<u64>,
    pub(super) duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) error: Option<String>,
}

/// Whether a scope the controller touched was left frozen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ThawState {
    NotFrozen,
    Thawed,
    ScopeGone,
    ThawFailed(String),
}

/// Structured evidence of one live arm: capabilities, decisions, timings and final thaw state.
#[derive(Debug, Clone, Serialize)]
pub(super) struct LiveControllerReport {
    pub(super) treatment: LiveTreatment,
    pub(super) capabilities: LiveCapabilities,
    pub(super) pulse_ms: u64,
    pub(super) pulses: usize,
    /// Why the controller stopped: `finished`, `cancelled`, `action_budget`, `capability_missing`
    /// or `stop_timeout` from the arm side.
    pub(super) stopped: &'static str,
    pub(super) actions: Vec<LiveAction>,
    pub(super) refusal_counts: BTreeMap<&'static str, usize>,
    pub(super) granted_bytes: u64,
    /// Reclaim bytes the controller asked the kernel for; the kernel reports no completion count.
    pub(super) reclaim_requested_bytes: u64,
    pub(super) longest_freeze_ms: u64,
    pub(super) thaw: [ThawState; 2],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) error: Option<String>,
}

impl LiveControllerReport {
    fn aborted(treatment: LiveTreatment, error: String) -> Self {
        Self {
            treatment,
            capabilities: LiveCapabilities {
                systemctl: false,
                reclaim_file: false,
                shell: false,
                missing: Vec::new(),
            },
            pulse_ms: 0,
            pulses: 0,
            stopped: "not_started",
            actions: Vec::new(),
            refusal_counts: BTreeMap::new(),
            granted_bytes: 0,
            reclaim_requested_bytes: 0,
            longest_freeze_ms: 0,
            thaw: [ThawState::NotFrozen, ThawState::NotFrozen],
            error: Some(error),
        }
    }
}

/// Handle to the detached live-controller task of one arm.
#[derive(Debug)]
pub(super) struct LiveControllerTask {
    treatment: LiveTreatment,
    cancel: watch::Sender<bool>,
    join: tokio::task::JoinHandle<LiveControllerReport>,
}

impl LiveControllerTask {
    /// Starts pulsing the controller for one arm. It only ever reads or writes the owned scopes.
    pub(super) fn spawn(config: LiveConfig) -> Self {
        let treatment = config.treatment;
        let (cancel, cancel_rx) = watch::channel(false);
        let join = tokio::spawn(run(config, cancel_rx));
        Self {
            treatment,
            cancel,
            join,
        }
    }

    /// Stops the controller, waits a bounded grace period for its final thaw, and reports.
    pub(super) async fn finish(self, grace: Duration) -> LiveControllerReport {
        let _ = self.cancel.send(true);
        let mut join = self.join;
        match tokio::time::timeout(grace, &mut join).await {
            Ok(Ok(report)) => report,
            Ok(Err(error)) => {
                LiveControllerReport::aborted(self.treatment, format!("task failed: {error}"))
            }
            Err(_) => {
                join.abort();
                // The arm still reaps both scopes, but the report must not claim a confirmed thaw.
                let mut report = LiveControllerReport::aborted(
                    self.treatment,
                    "live controller did not stop inside the grace period".into(),
                );
                report.stopped = "stop_timeout";
                report.thaw = [
                    ThawState::ThawFailed("controller stop timed out".into()),
                    ThawState::ThawFailed("controller stop timed out".into()),
                ];
                report
            }
        }
    }
}

async fn run(config: LiveConfig, mut cancel: watch::Receiver<bool>) -> LiveControllerReport {
    let mut state = ControllerState::start(&config);
    if !state.capabilities.ready() {
        state.stop_reason = "capability_missing";
        let missing = state.capabilities.missing.join(", ");
        let action = state
            .action(
                &config,
                0,
                ActionStatus::Unsupported,
                Some(Refusal::CapabilityMissing.code()),
                Evidence::default(),
            )
            .with_error(Some(missing));
        state.push(action);
        return state.finish(&config).await;
    }
    let mut tick = tokio::time::interval(config.pulse);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    loop {
        tokio::select! {
            () = wait_for_stop(&mut cancel) => {
                state.stop_reason = "cancelled";
                break;
            }
            _ = tick.tick() => {
                if state.issued_actions >= MAX_ACTIONS_PER_ARM {
                    state.stop_reason = "action_budget";
                    break;
                }
                state.pulses += 1;
                state.pulse(&config).await;
            }
        }
    }
    state.finish(&config).await
}

async fn wait_for_stop(cancel: &mut watch::Receiver<bool>) {
    let _ = cancel.wait_for(|stopped| *stopped).await;
}

/// The sysfs values recorded around one action.
#[derive(Debug, Clone, Default)]
struct Evidence {
    requested_bytes: Option<u64>,
    headroom: Option<Headroom>,
    before: Option<SysfsMemory>,
    after: Option<SysfsMemory>,
    frozen_ms: Option<u64>,
    duration_ms: u64,
    error: Option<String>,
}

struct ControllerState {
    started: Instant,
    capabilities: LiveCapabilities,
    pulses: usize,
    actions: Vec<LiveAction>,
    issued_actions: usize,
    refusal_records: usize,
    refusal_counts: BTreeMap<&'static str, usize>,
    /// Last `memory.events high` count per scope: the reclaim pressure baseline.
    high_events: [Option<u64>; 2],
    granted_bytes: u64,
    reclaim_requested_bytes: u64,
    longest_freeze_ms: u64,
    frozen: Option<usize>,
    thaw_state: [ThawState; 2],
    absent_noted: [bool; 2],
    stop_reason: &'static str,
}

impl ControllerState {
    fn start(config: &LiveConfig) -> Self {
        Self {
            started: Instant::now(),
            capabilities: LiveCapabilities::probe(config),
            pulses: 0,
            actions: Vec::new(),
            issued_actions: 0,
            refusal_records: 0,
            refusal_counts: BTreeMap::new(),
            high_events: [None, None],
            granted_bytes: 0,
            reclaim_requested_bytes: 0,
            longest_freeze_ms: 0,
            frozen: None,
            thaw_state: [ThawState::NotFrozen, ThawState::NotFrozen],
            absent_noted: [false, false],
            stop_reason: "finished",
        }
    }

    fn push(&mut self, action: LiveAction) {
        if action.status == ActionStatus::Refused {
            *self
                .refusal_counts
                .entry(action.refusal.unwrap_or("unspecified"))
                .or_default() += 1;
            if self.refusal_records >= MAX_REFUSAL_RECORDS
                || self.actions.last().is_some_and(|last| {
                    last.status == action.status
                        && last.unit == action.unit
                        && last.refusal == action.refusal
                })
            {
                return;
            }
            self.refusal_records += 1;
        } else {
            self.issued_actions += 1;
        }
        self.actions.push(action);
    }

    fn scope(config: &LiveConfig, index: usize) -> Option<PathBuf> {
        if !config.ready_scopes[index].load(Ordering::Acquire) {
            return None;
        }
        owned_scope_path(&config.slice, &config.units[index]).filter(|path| path.is_dir())
    }

    fn observe(config: &LiveConfig) -> [SysfsMemory; 2] {
        [0, 1].map(|index| {
            Self::scope(config, index)
                .map_or_else(SysfsMemory::default, |path| SysfsMemory::read(&path))
        })
    }

    fn action(
        &self,
        config: &LiveConfig,
        index: usize,
        status: ActionStatus,
        refusal: Option<&'static str>,
        evidence: Evidence,
    ) -> LiveAction {
        LiveAction {
            pulse: self.pulses,
            elapsed_ms: self.elapsed_ms(),
            treatment: config.treatment,
            unit: config.units[index].clone(),
            status,
            refusal,
            requested_bytes: evidence.requested_bytes,
            headroom: evidence.headroom,
            before: evidence.before,
            after: evidence.after,
            frozen_ms: evidence.frozen_ms,
            duration_ms: evidence.duration_ms,
            error: evidence.error,
        }
    }

    fn refuse(
        &mut self,
        config: &LiveConfig,
        index: usize,
        refusal: Refusal,
        memories: &[SysfsMemory; 2],
        headroom: Option<Headroom>,
    ) {
        let evidence = Evidence {
            headroom,
            before: Some(memories[index].clone()),
            ..Evidence::default()
        };
        let action = self.action(
            config,
            index,
            ActionStatus::Refused,
            Some(refusal.code()),
            evidence,
        );
        self.push(action);
    }

    /// Records a scope that disappeared, once per scope, so a quiet arm still explains itself.
    fn note_absent(&mut self, config: &LiveConfig, memories: &[SysfsMemory; 2]) {
        let Some(index) = (0..2).find(|&index| {
            config.ready_scopes[index].load(Ordering::Acquire)
                && memories[index].current_bytes.is_none()
                && !self.absent_noted[index]
        }) else {
            return;
        };
        self.absent_noted[index] = true;
        self.refuse(config, index, Refusal::ScopeAbsent, memories, None);
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    async fn pulse(&mut self, config: &LiveConfig) {
        match config.treatment {
            LiveTreatment::SoftLimit => self.pulse_soft_limit(config).await,
            LiveTreatment::Reclaim => self.pulse_reclaim(config).await,
            LiveTreatment::Freeze => self.pulse_freeze(config).await,
        }
    }

    async fn pulse_soft_limit(&mut self, config: &LiveConfig) {
        let memories = Self::observe(config);
        self.note_absent(config, &memories);
        // Raise the scope that already carries the most charge: the one the static high throttles.
        let Some(index) = busiest(&memories) else {
            return;
        };
        let Some(scope) = Self::scope(config, index) else {
            return;
        };
        let ancestors = read_ancestors(&scope, &config.cgroup_root);
        let headroom = match ancestor_headroom(&ancestors) {
            Ok(headroom) => headroom,
            Err(refusal) => {
                self.refuse(config, index, refusal, &memories, None);
                return;
            }
        };
        let input = SoftLimitInput {
            job_hard_bytes: config.job_hard_bytes,
            current_high: memories[index].high_bound(),
            headroom_bytes: headroom.bytes,
            reserve_bytes: config.reserve_bytes,
            granted_bytes: self.granted_bytes,
            max_step_bytes: config.max_step_bytes,
        };
        let plan = match plan_soft_limit(&input) {
            Ok(plan) => plan,
            Err(refusal) => {
                self.refuse(config, index, refusal, &memories, Some(headroom));
                return;
            }
        };
        let started = Instant::now();
        let property = format!("MemoryHigh={}", plan.target_bytes);
        let result = systemctl(
            config,
            config.action_timeout,
            &[
                "--user",
                "--runtime",
                "set-property",
                &config.units[index],
                &property,
            ],
        )
        .await;
        let duration_ms = millis(started.elapsed());
        let after = Self::scope(config, index).map(|path| SysfsMemory::read(&path));
        let (status, error) =
            result.map_or_else(CallFailure::into_status, |()| (ActionStatus::Applied, None));
        // A timed-out property request may still take effect in the service manager.
        self.granted_bytes = self.granted_bytes.saturating_add(plan.step_bytes);
        let evidence = Evidence {
            requested_bytes: Some(plan.step_bytes),
            headroom: Some(headroom),
            before: Some(memories[index].clone()),
            after,
            duration_ms,
            error,
            ..Evidence::default()
        };
        let action = self.action(config, index, status, None, evidence);
        self.push(action);
    }

    async fn pulse_reclaim(&mut self, config: &LiveConfig) {
        let memories = Self::observe(config);
        self.note_absent(config, &memories);
        let Some(index) = reclaim_target(&memories).or_else(|| busiest(&memories)) else {
            return;
        };
        let now = memories[index].high_events;
        let baseline = *self.high_events[index].get_or_insert(now.unwrap_or(0));
        let input = ReclaimInput {
            high_events_baseline: baseline,
            high_events_now: now.unwrap_or(0),
            inactive_file_bytes: memories[index].inactive_file_bytes.unwrap_or(0),
            requested_bytes: self.reclaim_requested_bytes,
            budget_bytes: config.max_step_bytes.saturating_mul(RECLAIM_BUDGET_STEPS),
            max_step_bytes: config.max_step_bytes,
        };
        let bytes = match plan_reclaim(&input) {
            Ok(bytes) => bytes,
            Err(refusal) => {
                self.refuse(config, index, refusal, &memories, None);
                return;
            }
        };
        let Some(scope) = Self::scope(config, index) else {
            return;
        };
        let started = Instant::now();
        let (status, error) = request_reclaim(config, &scope, bytes, config.action_timeout).await;
        let duration_ms = millis(started.elapsed());
        let after = Self::scope(config, index).map(|path| SysfsMemory::read(&path));
        self.reclaim_requested_bytes = self.reclaim_requested_bytes.saturating_add(bytes);
        let evidence = Evidence {
            requested_bytes: Some(bytes),
            before: Some(memories[index].clone()),
            after,
            duration_ms,
            error,
            ..Evidence::default()
        };
        let action = self.action(config, index, status, None, evidence);
        self.push(action);
    }

    async fn pulse_freeze(&mut self, config: &LiveConfig) {
        let memories = Self::observe(config);
        self.note_absent(config, &memories);
        let Some(index) = freeze_target(&memories) else {
            // Both owned scopes must be charged: pausing a released scope would freeze nothing
            // and the sibling would keep growing into the cap alone.
            if let Some(index) = memories
                .iter()
                .position(|memory| memory.current_bytes.is_some())
            {
                self.refuse(config, index, Refusal::NoOverlappingCharge, &memories, None);
            }
            return;
        };
        let Some(scope) = Self::scope(config, index) else {
            return;
        };
        let ancestors = read_ancestors(&scope, &config.cgroup_root);
        let headroom = ancestor_headroom(&ancestors);
        let input = match &headroom {
            Ok(headroom) => Some(FreezeInput {
                hard_cap_bytes: headroom.hard_bytes,
                ancestor_current_bytes: headroom.current_bytes,
                sibling_bound: memories[1 - index].max_bound(),
                sibling_current_bytes: memories[1 - index].current_bytes.unwrap_or(0),
                retained_bytes: memories[index].current_bytes.unwrap_or(0),
                reserve_bytes: config.reserve_bytes,
                duration: config.freeze_duration,
            }),
            Err(_) => None,
        };
        let refusal = headroom
            .as_ref()
            .err()
            .copied()
            .or_else(|| input.as_ref().and_then(|input| plan_freeze(input).err()));
        if let Some(refusal) = refusal {
            self.refuse(config, index, refusal, &memories, headroom.ok());
            return;
        }
        let (status, frozen_ms, error) = self.pause_and_thaw(config, index).await;
        if let Some(frozen_ms) = frozen_ms {
            self.longest_freeze_ms = self.longest_freeze_ms.max(frozen_ms);
        }
        let after = Self::scope(config, index).map(|path| SysfsMemory::read(&path));
        let evidence = Evidence {
            headroom: headroom.ok(),
            before: Some(memories[index].clone()),
            after,
            frozen_ms,
            error,
            ..Evidence::default()
        };
        let action = self.action(config, index, status, None, evidence);
        self.push(action);
    }

    async fn pause_and_thaw(
        &mut self,
        config: &LiveConfig,
        index: usize,
    ) -> (ActionStatus, Option<u64>, Option<String>) {
        self.frozen = Some(index);
        let freeze = systemctl(
            config,
            config.action_timeout,
            &["--user", "freeze", &config.units[index]],
        )
        .await;
        if let Err(failure) = freeze {
            // A failed or timed-out freeze may still have paused the cgroup, so the arm always
            // issues a thaw before it reports the failure.
            let unthawed = self.thaw(config, index).await.err();
            let (status, error) = failure.into_status();
            return (status, None, error.or(unthawed));
        }
        let Some(scope) = Self::scope(config, index) else {
            self.frozen = None;
            self.thaw_state[index] = ThawState::ScopeGone;
            return (
                ActionStatus::Failed,
                None,
                Some("owned scope disappeared after freeze".into()),
            );
        };
        if !wait_frozen(&scope, true, config.action_timeout).await {
            let unconfirmed = self
                .thaw(config, index)
                .await
                .err()
                .unwrap_or_else(|| "kernel did not confirm cgroup.freeze".into());
            return (ActionStatus::Failed, None, Some(unconfirmed));
        }
        let confirmed_at = Instant::now();
        tokio::time::sleep(config.freeze_duration).await;
        let thaw = self.thaw(config, index).await;
        let paused_ms = millis(confirmed_at.elapsed());
        match thaw {
            Ok(()) => (ActionStatus::FrozenThawed, Some(paused_ms), None),
            Err(error) => (ActionStatus::Failed, Some(paused_ms), Some(error)),
        }
    }

    /// Thaws one owned scope, records whether the kernel confirmed it, and keeps the frozen
    /// marker while the thaw is unconfirmed so the arm report or a later pulse retries it.
    async fn thaw(&mut self, config: &LiveConfig, index: usize) -> Result<(), String> {
        let failure = systemctl(
            config,
            config.action_timeout,
            &["--user", "thaw", &config.units[index]],
        )
        .await
        .err()
        .and_then(|failure| failure.into_status().1);
        match Self::scope(config, index) {
            None => {
                self.frozen = None;
                self.thaw_state[index] = ThawState::ScopeGone;
                Ok(())
            }
            Some(scope) if wait_frozen(&scope, false, config.action_timeout).await => {
                self.frozen = None;
                self.thaw_state[index] = ThawState::Thawed;
                Ok(())
            }
            Some(_) => {
                let error = failure.unwrap_or_else(|| "cgroup.events still reports frozen".into());
                self.thaw_state[index] = ThawState::ThawFailed(error.clone());
                Err(error)
            }
        }
    }

    async fn finish(mut self, config: &LiveConfig) -> LiveControllerReport {
        if let Some(index) = self.frozen
            && let Err(error) = self.thaw(config, index).await
        {
            self.thaw_state[index] = ThawState::ThawFailed(error);
        }
        LiveControllerReport {
            treatment: config.treatment,
            capabilities: self.capabilities,
            pulse_ms: millis(config.pulse),
            pulses: self.pulses,
            stopped: self.stop_reason,
            actions: self.actions,
            refusal_counts: self.refusal_counts,
            granted_bytes: self.granted_bytes,
            reclaim_requested_bytes: self.reclaim_requested_bytes,
            longest_freeze_ms: self.longest_freeze_ms,
            thaw: self.thaw_state,
            error: None,
        }
    }
}

impl LiveAction {
    fn with_error(mut self, error: Option<String>) -> Self {
        self.error = error;
        self
    }
}

/// The charged scope carrying the most memory, when both scopes are charged.
fn busiest(memories: &[SysfsMemory; 2]) -> Option<usize> {
    let first = memories[0].charge()?;
    let second = memories[1].charge()?;
    Some(usize::from(second > first))
}

async fn wait_frozen(scope: &Path, frozen: bool, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if frozen_flag(&read_trim(&scope.join("cgroup.events")).unwrap_or_default()) == Some(frozen)
        {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(FREEZE_CONFIRM_POLL).await;
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Why a bounded kernel call could not be recorded as applied.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CallFailure {
    MissingInterface,
    Timeout,
    Refused(String),
}

impl CallFailure {
    fn into_status(self) -> (ActionStatus, Option<String>) {
        match self {
            Self::MissingInterface => (
                ActionStatus::Unsupported,
                Some("kernel interface not available".into()),
            ),
            Self::Timeout => (
                ActionStatus::Timeout,
                Some("kernel call exceeded the action timeout".into()),
            ),
            Self::Refused(message) => (ActionStatus::Failed, Some(message)),
        }
    }
}

async fn systemctl(config: &LiveConfig, limit: Duration, args: &[&str]) -> Result<(), CallFailure> {
    let Some(program) = &config.systemctl else {
        return Err(CallFailure::MissingInterface);
    };
    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(CallFailure::MissingInterface);
        }
        Err(error) => return Err(CallFailure::Refused(error.to_string())),
    };
    match tokio::time::timeout(limit, child.wait()).await {
        Ok(Ok(status)) if status.success() => Ok(()),
        Ok(Ok(_)) => Err(CallFailure::Refused(read_child_message(&mut child).await)),
        Ok(Err(error)) => Err(CallFailure::Refused(error.to_string())),
        Err(_) => {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(REAP_GRACE, child.wait()).await;
            Err(CallFailure::Timeout)
        }
    }
}

/// Issues one bounded `memory.reclaim` request through a dedicated child command.
///
/// The kernel can block inside this write, so it must not run on a runtime thread or in a
/// runtime-owned blocking task: on timeout the child is killed with `kill_on_drop` semantics and
/// reaped here, and the arm's scope reap remains the final backstop. The child receives the exact
/// path of the confirmed owned scope as a positional argument, so a late write can only ever name
/// that scope, and a killed child performs no further write at all.
async fn request_reclaim(
    config: &LiveConfig,
    scope: &Path,
    bytes: u64,
    limit: Duration,
) -> (ActionStatus, Option<String>) {
    let path = scope.join("memory.reclaim");
    if fs::symlink_metadata(&path).is_err() {
        return (
            ActionStatus::Failed,
            Some("owned scope disappeared before the reclaim request".into()),
        );
    }
    let Some(shell) = &config.shell else {
        return (
            ActionStatus::Unsupported,
            Some("no POSIX shell to issue memory.reclaim".into()),
        );
    };
    let mut command = Command::new(shell);
    command
        .arg("-c")
        .arg("printf '%s\\n' \"$1\" > \"$2\"")
        .arg("tinycorgi-reclaim")
        .arg(bytes.to_string())
        .arg(&path)
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return (
                ActionStatus::Unsupported,
                Some(format!("no POSIX shell to issue memory.reclaim: {error}")),
            );
        }
        Err(error) => return (ActionStatus::Failed, Some(error.to_string())),
    };
    match tokio::time::timeout(limit, child.wait()).await {
        Ok(Ok(status)) => {
            let message = read_child_message(&mut child).await;
            classify_reclaim(status.success(), &message)
        }
        Ok(Err(error)) => (ActionStatus::Failed, Some(error.to_string())),
        Err(_) => {
            let _ = child.start_kill();
            let reaped = tokio::time::timeout(REAP_GRACE, child.wait()).await.is_ok();
            (
                ActionStatus::Timeout,
                Some(if reaped {
                    "memory.reclaim exceeded the action timeout; the writer was killed and reaped"
                        .into()
                } else {
                    "memory.reclaim exceeded the action timeout and its writer did not exit".into()
                }),
            )
        }
    }
}

/// Reads the short message a reclaim writer left on stderr after it exited.
async fn read_child_message(child: &mut tokio::process::Child) -> String {
    let Some(mut stderr) = child.stderr.take() else {
        return String::new();
    };
    let mut message = String::new();
    let _ = tokio::time::timeout(REAP_GRACE, stderr.read_to_string(&mut message)).await;
    message.trim().to_owned()
}

/// Keeps the shell's raw failure message. `EAGAIN` can mean partial reclamation.
fn classify_reclaim(success: bool, message: &str) -> (ActionStatus, Option<String>) {
    if success {
        return (ActionStatus::Applied, None);
    }
    let lowered = message.to_ascii_lowercase();
    let detail = (!message.is_empty()).then(|| message.to_owned());
    if lowered.contains("permission denied") {
        return (ActionStatus::Unsupported, detail);
    }
    if lowered.contains("try again") || lowered.contains("temporarily unavailable") {
        return (
            ActionStatus::ReclaimPartialOrUnavailable,
            Some(match detail {
                Some(message) => format!("kernel did not reclaim the full request: {message}"),
                None => "kernel produced no pages".into(),
            }),
        );
    }
    (ActionStatus::Failed, detail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// A disposable on-disk stand-in for the shared slice and its two owned scopes: the real
    /// cgroup files are replaced by ordinary files the fake user manager can rewrite.
    struct FakePool {
        _dir: tempfile::TempDir,
        slice: PathBuf,
        units: [String; 2],
    }

    impl FakePool {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("temp dir");
            let slice = dir.path().join("tinycorgi_r3.slice");
            fs::create_dir(&slice).expect("slice dir");
            write_mib(&slice.join("memory.max"), 768);
            write_mib(&slice.join("memory.current"), 100);
            fs::write(slice.join("memory.reclaim"), "").expect("reclaim file");
            let units = [
                "tinycorgi-tc_live_test_0.scope".to_owned(),
                "tinycorgi-tc_live_test_1.scope".to_owned(),
            ];
            // Scope 0 carries the cold pages, scope 1 retains the smaller charge.
            for (index, (charge, cold)) in [(40_u64, 8_u64), (30, 1)].into_iter().enumerate() {
                let scope = slice.join(&units[index]);
                fs::create_dir(&scope).expect("scope dir");
                write_mib(&scope.join("memory.current"), charge);
                write_mib(&scope.join("memory.high"), 64);
                write_mib(&scope.join("memory.max"), 96);
                fs::write(scope.join("memory.events"), events(0)).expect("events");
                fs::write(
                    scope.join("memory.stat"),
                    format!("inactive_file {}\n", cold * MIB),
                )
                .expect("stat");
                fs::write(scope.join("cgroup.events"), "populated 1\nfrozen 0\n")
                    .expect("cgroup events");
                fs::write(scope.join("memory.reclaim"), "").expect("scope reclaim file");
            }
            Self {
                _dir: dir,
                slice,
                units,
            }
        }

        fn scope(&self, index: usize) -> PathBuf {
            self.slice.join(&self.units[index])
        }

        fn config(&self, treatment: LiveTreatment, systemctl: Option<PathBuf>) -> LiveConfig {
            LiveConfig {
                treatment,
                slice: self.slice.clone(),
                ready_scopes: Arc::new([AtomicBool::new(true), AtomicBool::new(true)]),
                cgroup_root: self.slice.parent().expect("slice parent").to_path_buf(),
                units: self.units.clone(),
                systemctl,
                shell: shell_program(),
                job_hard_bytes: 96 * MIB,
                reserve_bytes: 16 * MIB,
                max_step_bytes: 16 * MIB,
                pulse: Duration::from_millis(10),
                freeze_duration: Duration::from_millis(10),
                action_timeout: Duration::from_secs(2),
            }
        }

        /// A user manager stand-in: it answers freeze/thaw and `MemoryHigh` on the fake scopes.
        fn fake_systemctl(&self) -> PathBuf {
            let path = self.slice.join("fake-systemctl");
            let script = format!(
                "#!/bin/sh\nset -e\ndir='{slice}'\ncase \"$2\" in\n  freeze) printf 'populated 1\\nfrozen 1\\n' > \"$dir/$3/cgroup.events\" ;;\n  thaw) printf 'populated 1\\nfrozen 0\\n' > \"$dir/$3/cgroup.events\" ;;\nesac\nif [ \"$3\" = \"set-property\" ]; then printf '%s\\n' \"${{5#MemoryHigh=}}\" > \"$dir/$4/memory.high\"; fi\nprintf '%s %s\\n' \"$2\" \"$3\" >> '{slice}/systemctl.log'\n",
                slice = self.slice.display(),
            );
            fs::write(&path, script).expect("write fake systemctl");
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755))
                .expect("make fake systemctl executable");
            path
        }
    }

    fn write_mib(path: &Path, mib: u64) {
        fs::write(path, format!("{}\n", mib * MIB)).expect("write memory limit");
    }

    fn events(high: u64) -> String {
        format!("low 0\nhigh {high}\nmax 0\noom 0\noom_kill 0\n")
    }

    fn statuses(report: &LiveControllerReport) -> Vec<ActionStatus> {
        report.actions.iter().map(|action| action.status).collect()
    }

    #[tokio::test]
    async fn soft_limit_arm_raises_the_owned_high_up_to_its_ceiling() {
        let pool = FakePool::new();
        let controller = LiveControllerTask::spawn(
            pool.config(LiveTreatment::SoftLimit, Some(pool.fake_systemctl())),
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        let report = controller.finish(Duration::from_secs(2)).await;
        assert!(report.capabilities.ready(), "{:?}", report.capabilities);
        let applied = report
            .actions
            .iter()
            .find(|action| action.status == ActionStatus::Applied)
            .expect("one applied raise");
        assert_eq!(applied.requested_bytes, Some(16 * MIB));
        assert_eq!(
            applied.after.as_ref().and_then(|after| after.high.clone()),
            Some((80 * MIB).to_string())
        );
        assert_eq!(
            report.granted_bytes,
            16 * MIB,
            "the shared slack is spent once"
        );
        assert!(
            report
                .actions
                .iter()
                .any(|action| action.refusal == Some(Refusal::AlreadyAtCap.code())),
            "the raise stops at the hard ceiling: {:?}",
            statuses(&report)
        );
        assert_eq!(report.thaw, [ThawState::NotFrozen, ThawState::NotFrozen]);
    }

    #[tokio::test]
    async fn freeze_arm_pauses_then_thaws_the_owned_scope() {
        let pool = FakePool::new();
        let controller = LiveControllerTask::spawn(
            pool.config(LiveTreatment::Freeze, Some(pool.fake_systemctl())),
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        let report = controller.finish(Duration::from_secs(2)).await;
        assert!(
            report
                .actions
                .iter()
                .any(|action| action.status == ActionStatus::FrozenThawed
                    && action.frozen_ms.is_some()),
            "no confirmed freeze/thaw pair: {:?}",
            statuses(&report)
        );
        assert_eq!(
            report.thaw[1],
            ThawState::Thawed,
            "the scope retaining less charge is paused and thawed"
        );
        let frozen = read_trim(&pool.scope(1).join("cgroup.events"))
            .as_deref()
            .and_then(frozen_flag);
        assert_eq!(frozen, Some(false), "no owned scope may stay frozen");
    }

    #[tokio::test]
    async fn reclaim_arm_waits_for_throttling_evidence_before_asking_the_kernel() {
        let pool = FakePool::new();
        let mut config = pool.config(LiveTreatment::Reclaim, None);
        config.max_step_bytes = MIB;
        let controller = LiveControllerTask::spawn(config);
        tokio::time::sleep(Duration::from_millis(40)).await;
        // The static high only starts throttling after the arm is already running.
        fs::write(pool.scope(0).join("memory.events"), events(2)).expect("record throttling");
        tokio::time::sleep(Duration::from_millis(120)).await;
        let report = controller.finish(Duration::from_secs(2)).await;
        assert!(
            report
                .actions
                .iter()
                .any(|action| action.refusal == Some(Refusal::NoPressureEvidence.code())),
            "a silent scope is never reclaimed: {:?}",
            statuses(&report)
        );
        let applied = report
            .actions
            .iter()
            .find(|action| action.status == ActionStatus::Applied)
            .expect("one applied reclaim");
        assert_eq!(applied.requested_bytes, Some(MIB));
        assert!(report.reclaim_requested_bytes >= MIB);
    }

    fn written_bytes(path: &Path) -> String {
        fs::read_to_string(path)
            .unwrap_or_default()
            .trim()
            .to_owned()
    }

    #[tokio::test]
    async fn reclaim_writer_targets_only_the_confirmed_scope() {
        let pool = FakePool::new();
        let config = pool.config(LiveTreatment::Reclaim, None);
        fs::write(pool.scope(0).join("memory.reclaim"), "sentinel-0\n").expect("sentinel 0");
        fs::write(pool.scope(1).join("memory.reclaim"), "sentinel-1\n").expect("sentinel 1");
        let (status, error) =
            request_reclaim(&config, &pool.scope(0), 2 * MIB, config.action_timeout).await;
        assert_eq!(status, ActionStatus::Applied, "{error:?}");
        assert_eq!(
            written_bytes(&pool.scope(0).join("memory.reclaim")),
            (2 * MIB).to_string()
        );
        assert_eq!(
            written_bytes(&pool.scope(1).join("memory.reclaim")),
            "sentinel-1",
            "a late or repeated action must never reach the sibling scope"
        );
    }

    #[tokio::test]
    async fn reclaim_writer_kills_and_reaps_a_blocked_child() {
        let pool = FakePool::new();
        let mut config = pool.config(LiveTreatment::Reclaim, None);
        let blocker = pool.slice.join("blocking-shell");
        fs::write(&blocker, "#!/bin/sh\nsleep 30\n").expect("blocking shell");
        fs::set_permissions(&blocker, fs::Permissions::from_mode(0o755)).expect("chmod");
        config.shell = Some(blocker);
        config.action_timeout = Duration::from_millis(50);
        let started = Instant::now();
        let (status, error) =
            request_reclaim(&config, &pool.scope(0), MIB, config.action_timeout).await;
        let elapsed = started.elapsed();
        assert_eq!(status, ActionStatus::Timeout, "{error:?}");
        assert!(
            error
                .as_deref()
                .is_some_and(|message| message.contains("killed and reaped")),
            "{error:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "the bounded writer returned after {elapsed:?}"
        );
        assert_eq!(
            written_bytes(&pool.scope(0).join("memory.reclaim")),
            "",
            "the killed writer issued no request"
        );
        assert_eq!(written_bytes(&pool.scope(1).join("memory.reclaim")), "");
    }

    #[tokio::test]
    async fn reclaim_writer_refuses_a_scope_that_already_left() {
        let pool = FakePool::new();
        let config = pool.config(LiveTreatment::Reclaim, None);
        fs::remove_dir_all(pool.scope(0)).expect("remove the owned scope");
        let (status, error) =
            request_reclaim(&config, &pool.scope(0), MIB, config.action_timeout).await;
        assert_eq!(status, ActionStatus::Failed);
        assert!(
            error
                .as_deref()
                .is_some_and(|message| message.contains("disappeared")),
            "{error:?}"
        );
    }

    #[test]
    fn reclaim_writer_classifies_kernel_shortfall_and_permissions() {
        let partial = "printf: Resource temporarily unavailable";
        assert_eq!(
            classify_reclaim(false, partial),
            (
                ActionStatus::ReclaimPartialOrUnavailable,
                Some(format!(
                    "kernel did not reclaim the full request: {partial}"
                )),
            )
        );
        assert_eq!(
            classify_reclaim(false, "printf: I/O error"),
            (ActionStatus::Failed, Some("printf: I/O error".into()))
        );
        assert_eq!(
            classify_reclaim(
                false,
                "sh: cannot create /x/memory.reclaim: Permission denied"
            ),
            (
                ActionStatus::Unsupported,
                Some("sh: cannot create /x/memory.reclaim: Permission denied".into())
            )
        );
        assert_eq!(classify_reclaim(true, ""), (ActionStatus::Applied, None));
        assert_eq!(
            classify_reclaim(false, "sh: out of memory"),
            (ActionStatus::Failed, Some("sh: out of memory".into()))
        );
    }

    fn ancestor(path: &str, hard: Bound, current_bytes: u64) -> Ancestor {
        Ancestor {
            path: PathBuf::from(path),
            hard,
            current_bytes,
        }
    }

    fn memory(current: Option<u64>, inactive_file: Option<u64>) -> SysfsMemory {
        SysfsMemory {
            current_bytes: current,
            high: Some("3690987520".into()),
            max: Some("4630507520".into()),
            high_events: Some(0),
            inactive_file_bytes: inactive_file,
            frozen: Some(false),
            ..SysfsMemory::default()
        }
    }

    fn refusal<T: std::fmt::Debug>(decision: Result<T, Refusal>) -> Refusal {
        decision.expect_err("expected a refusal")
    }

    #[test]
    fn headroom_uses_the_ancestor_with_the_least_remaining_capacity() {
        let ancestors = [
            ancestor(
                "/sys/fs/cgroup/user.slice/user@1000.service/tinycorgi_r3.slice",
                Bound::Unlimited,
                1_024,
            ),
            ancestor(
                "/sys/fs/cgroup/user.slice/user@1000.service",
                Bound::Bytes(6_000),
                2_000,
            ),
            ancestor("/sys/fs/cgroup/user.slice", Bound::Bytes(8_000), 6_000),
        ];
        let headroom = ancestor_headroom(&ancestors).expect("finite ancestor cap");
        assert_eq!(headroom.hard_bytes, 8_000);
        assert_eq!(headroom.current_bytes, 6_000);
        assert_eq!(headroom.bytes, 2_000);
        assert_eq!(headroom.binding, PathBuf::from("/sys/fs/cgroup/user.slice"));
        assert_eq!(
            refusal(ancestor_headroom(&[ancestor(
                "/sys/fs/cgroup",
                Bound::Unlimited,
                0
            )])),
            Refusal::NoAncestorCap
        );
        assert_eq!(
            refusal(ancestor_headroom(&[ancestor(
                "/sys/fs/cgroup",
                Bound::Unreadable,
                0
            )])),
            Refusal::MissingEvidence
        );
    }

    #[test]
    fn soft_limit_stays_inside_headroom_slack_and_the_hard_ceiling() {
        let input = SoftLimitInput {
            job_hard_bytes: 4_416 * MIB,
            current_high: Bound::Bytes(3_532 * MIB),
            headroom_bytes: 1_024 * MIB,
            reserve_bytes: 256 * MIB,
            granted_bytes: 0,
            max_step_bytes: 256 * MIB,
        };
        // 1_024 - 256 MiB of slack, capped by the 256 MiB step: 3_532 + 256 MiB.
        assert_eq!(
            plan_soft_limit(&input),
            Ok(SoftLimitPlan {
                target_bytes: 3_788 * MIB,
                step_bytes: 256 * MIB
            })
        );
        // A step below the minimum is refused rather than spent on a sysfs call.
        assert_eq!(
            refusal(plan_soft_limit(&SoftLimitInput {
                max_step_bytes: 8 * MIB,
                ..input
            })),
            Refusal::NoSlackLeft
        );
        let near_ceiling = SoftLimitInput {
            job_hard_bytes: 3_900 * MIB,
            ..input
        };
        // The reserve keeps the raise below the job's own hard cap.
        assert_eq!(
            plan_soft_limit(&near_ceiling),
            Ok(SoftLimitPlan {
                target_bytes: 3_644 * MIB,
                step_bytes: 112 * MIB
            })
        );
        assert_eq!(
            refusal(plan_soft_limit(&SoftLimitInput {
                job_hard_bytes: 3_788 * MIB,
                ..near_ceiling
            })),
            Refusal::AlreadyAtCap
        );
    }

    #[test]
    fn soft_limit_refuses_without_shared_slack_or_a_finite_high() {
        let base = SoftLimitInput {
            job_hard_bytes: 4_416 * MIB,
            current_high: Bound::Bytes(3_532 * MIB),
            headroom_bytes: 1_024 * MIB,
            reserve_bytes: 512 * MIB,
            granted_bytes: 0,
            max_step_bytes: 256 * MIB,
        };
        // Slack already spent by earlier pulses of this arm.
        assert_eq!(
            refusal(plan_soft_limit(&SoftLimitInput {
                granted_bytes: 500 * MIB,
                ..base
            })),
            Refusal::InsufficientHeadroom
        );
        assert_eq!(
            refusal(plan_soft_limit(&SoftLimitInput {
                headroom_bytes: 512 * MIB,
                ..base
            })),
            Refusal::InsufficientHeadroom
        );
        assert_eq!(
            refusal(plan_soft_limit(&SoftLimitInput {
                current_high: Bound::Unlimited,
                ..base
            })),
            Refusal::AlreadyUnlimited
        );
        assert_eq!(
            refusal(plan_soft_limit(&SoftLimitInput {
                current_high: Bound::Unreadable,
                ..base
            })),
            Refusal::MissingEvidence
        );
    }

    #[test]
    fn reclaim_needs_throttling_evidence_cold_pages_and_budget() {
        let base = ReclaimInput {
            high_events_baseline: 3,
            high_events_now: 9,
            inactive_file_bytes: 4 * MIB,
            requested_bytes: 0,
            budget_bytes: 4 * MIB,
            max_step_bytes: 64 * MIB,
        };
        // Half of the cold-page charge, inside the per-action step and the arm budget.
        assert_eq!(plan_reclaim(&base), Ok(2 * MIB));
        assert_eq!(
            refusal(plan_reclaim(&ReclaimInput {
                high_events_now: 3,
                ..base
            })),
            Refusal::NoPressureEvidence
        );
        assert_eq!(
            refusal(plan_reclaim(&ReclaimInput {
                inactive_file_bytes: MIB / 2,
                ..base
            })),
            Refusal::NoColdPages
        );
        assert_eq!(
            refusal(plan_reclaim(&ReclaimInput {
                requested_bytes: 4 * MIB,
                ..base
            })),
            Refusal::BudgetExhausted
        );
        // A request never exceeds the per-action step even when the budget is larger.
        assert_eq!(
            plan_reclaim(&ReclaimInput {
                inactive_file_bytes: 512 * MIB,
                budget_bytes: 512 * MIB,
                ..base
            }),
            Ok(64 * MIB)
        );
    }

    #[test]
    fn freeze_guard_refuses_when_sibling_bound_and_retained_charge_exceed_headroom() {
        let base = FreezeInput {
            hard_cap_bytes: 9_600 * MIB,
            ancestor_current_bytes: 3_000 * MIB,
            sibling_bound: Bound::Bytes(1_500 * MIB),
            sibling_current_bytes: 500 * MIB,
            retained_bytes: 1_000 * MIB,
            reserve_bytes: 256 * MIB,
            duration: Duration::from_millis(50),
        };
        // The sibling needs at most 1,000 MiB of additional memory plus the reserve.
        assert_eq!(plan_freeze(&base), Ok(()));
        assert_eq!(
            refusal(plan_freeze(&FreezeInput {
                sibling_bound: Bound::Bytes(4_416 * MIB),
                retained_bytes: 2_000 * MIB,
                ancestor_current_bytes: 6_000 * MIB,
                ..base
            })),
            Refusal::InsufficientHeadroom
        );
        assert_eq!(
            refusal(plan_freeze(&FreezeInput {
                ancestor_current_bytes: 9_000 * MIB,
                ..base
            })),
            Refusal::InsufficientHeadroom
        );
        assert_eq!(
            refusal(plan_freeze(&FreezeInput {
                sibling_bound: Bound::Unlimited,
                ..base
            })),
            Refusal::SiblingUnbounded
        );
        assert_eq!(
            refusal(plan_freeze(&FreezeInput {
                sibling_bound: Bound::Unreadable,
                ..base
            })),
            Refusal::MissingEvidence
        );
        assert_eq!(
            refusal(plan_freeze(&FreezeInput {
                duration: Duration::ZERO,
                ..base
            })),
            Refusal::FreezeTooShort
        );
    }

    #[test]
    fn targets_prefer_cold_pages_and_the_smaller_retained_charge() {
        let both = [
            memory(Some(900), Some(64 * MIB)),
            memory(Some(300), Some(2 * MIB)),
        ];
        assert_eq!(reclaim_target(&both), Some(0));
        assert_eq!(freeze_target(&both), Some(1));
        let cold = [memory(Some(900), Some(MIB / 2)), memory(Some(300), Some(0))];
        assert_eq!(reclaim_target(&cold), None, "no cold-page evidence");
        let missing = [memory(None, Some(64 * MIB)), memory(Some(300), Some(MIB))];
        assert_eq!(reclaim_target(&missing), None);
        assert_eq!(freeze_target(&missing), None);
        let released = [memory(Some(0), Some(0)), memory(Some(300), Some(MIB))];
        assert_eq!(freeze_target(&released), None, "no overlapping charge");
    }

    #[test]
    fn owned_scope_paths_are_direct_children_of_the_shared_slice() {
        let slice = Path::new("/sys/fs/cgroup/user.slice/user-1000.slice/tinycorgi_r3.slice");
        assert_eq!(
            owned_scope_path(slice, "tinycorgi-tc_high_pair_1_1_0_0.scope"),
            Some(slice.join("tinycorgi-tc_high_pair_1_1_0_0.scope"))
        );
        for rejected in [
            "tinycorgi-../escape.scope",
            "tinycorgi-a/b.scope",
            "other-tc_1.scope",
            "tinycorgi-tc_1",
            "tinycorgi-.scope",
        ] {
            assert_eq!(owned_scope_path(slice, rejected), None, "{rejected}");
        }
    }

    #[test]
    fn bound_parsing_keeps_unlimited_and_unreadable_apart() {
        assert_eq!(Bound::read(Some("max")), Bound::Unlimited);
        assert_eq!(Bound::read(Some("3690987520")), Bound::Bytes(3_690_987_520));
        assert_eq!(Bound::read(None), Bound::Unreadable);
        assert_eq!(Bound::read(Some("not-a-number")), Bound::Unreadable);
    }

    #[test]
    fn sysfs_counters_and_the_frozen_flag_are_read_by_name() {
        let events = "low 0\nhigh 12\nmax 1\noom 0\noom_kill 0\n";
        assert_eq!(stat_value(events, "high"), Some(12));
        assert_eq!(stat_value(events, "oom_kill"), Some(0));
        assert_eq!(stat_value(events, "pgscan"), None);
        assert_eq!(frozen_flag("populated 1\nfrozen 0\n"), Some(false));
        assert_eq!(frozen_flag("populated 1\nfrozen 1\n"), Some(true));
        assert_eq!(frozen_flag("populated 1\n"), None);
    }

    #[tokio::test]
    async fn stalled_scope_watchdog_is_killed_and_reaped() {
        let process = Command::new("sleep")
            .arg("60")
            .kill_on_drop(true)
            .spawn()
            .expect("start stalled fixture");
        let pid = process.id().expect("fixture PID");
        let error = ScopeWatchdog(process)
            .finish_within(Duration::from_millis(20))
            .await
            .expect_err("must time out");
        assert!(error.to_string().contains("timed out and was reaped"));
        assert!(!Path::new(&format!("/proc/{pid}")).exists());
    }

    #[test]
    fn repeated_refusals_preserve_the_action_budget() {
        let pool = FakePool::new();
        let config = pool.config(LiveTreatment::Freeze, None);
        let mut state = ControllerState::start(&config);
        for _ in 0..100 {
            let action = state.action(
                &config,
                0,
                ActionStatus::Refused,
                Some(Refusal::InsufficientHeadroom.code()),
                Evidence::default(),
            );
            state.push(action);
        }
        assert_eq!(state.issued_actions, 0);
        assert_eq!(state.actions.len(), 1);
        assert_eq!(
            state.refusal_counts[Refusal::InsufficientHeadroom.code()],
            100
        );
    }

    #[test]
    fn report_carries_action_status_refusal_and_thaw_evidence() {
        let report = LiveControllerReport {
            treatment: LiveTreatment::Freeze,
            capabilities: LiveCapabilities {
                systemctl: true,
                reclaim_file: false,
                shell: true,
                missing: Vec::new(),
            },
            pulse_ms: 250,
            pulses: 4,
            stopped: "cancelled",
            actions: vec![
                LiveAction {
                    pulse: 1,
                    elapsed_ms: 900,
                    treatment: LiveTreatment::Freeze,
                    unit: "tinycorgi-tc_high_pair_1_1_0_0.scope".into(),
                    status: ActionStatus::Refused,
                    refusal: Some(Refusal::InsufficientHeadroom.code()),
                    requested_bytes: None,
                    headroom: Some(Headroom {
                        binding: PathBuf::from("/sys/fs/cgroup/user.slice"),
                        hard_bytes: 10_066_329_600,
                        current_bytes: 9_000_000_000,
                        bytes: 1_066_329_600,
                    }),
                    before: Some(memory(Some(900), Some(0))),
                    after: None,
                    frozen_ms: None,
                    duration_ms: 0,
                    error: None,
                },
                LiveAction {
                    pulse: 2,
                    elapsed_ms: 1_400,
                    treatment: LiveTreatment::Freeze,
                    unit: "tinycorgi-tc_high_pair_1_1_1_0.scope".into(),
                    status: ActionStatus::FrozenThawed,
                    refusal: None,
                    requested_bytes: None,
                    headroom: None,
                    before: Some(memory(Some(300), Some(0))),
                    after: Some(SysfsMemory {
                        frozen: Some(false),
                        ..memory(Some(300), Some(0))
                    }),
                    frozen_ms: Some(50),
                    duration_ms: 71,
                    error: None,
                },
            ],
            refusal_counts: BTreeMap::from([(Refusal::InsufficientHeadroom.code(), 1)]),
            granted_bytes: 0,
            reclaim_requested_bytes: 0,
            longest_freeze_ms: 50,
            thaw: [ThawState::NotFrozen, ThawState::Thawed],
            error: None,
        };
        let value = serde_json::to_value(&report).expect("serialize the live report");
        assert_eq!(value["treatment"], "freeze");
        assert_eq!(value["actions"][0]["status"], "refused");
        assert_eq!(
            value["actions"][0]["refusal"],
            "insufficient_ancestor_headroom"
        );
        assert_eq!(
            value["actions"][0]["headroom"]["binding"],
            "/sys/fs/cgroup/user.slice"
        );
        assert_eq!(value["actions"][1]["status"], "frozen_thawed");
        assert_eq!(value["actions"][1]["frozen_ms"], 50);
        assert_eq!(value["actions"][1]["after"]["frozen"], false);
        assert_eq!(value["thaw"], serde_json::json!(["not_frozen", "thawed"]));
        assert!(value["actions"][0].get("after").is_none());
    }

    #[test]
    fn missing_capability_is_reported_instead_of_acting() {
        let capabilities = LiveCapabilities {
            systemctl: false,
            reclaim_file: false,
            shell: false,
            missing: vec!["systemctl user manager interface"],
        };
        assert!(!capabilities.ready());
        let value = serde_json::to_value(&capabilities).expect("serialize capabilities");
        assert_eq!(value["missing"][0], "systemctl user manager interface");
        assert_eq!(
            Refusal::CapabilityMissing.code(),
            "capability_missing",
            "a missing interface is reported instead of a silent no-op"
        );
    }
}

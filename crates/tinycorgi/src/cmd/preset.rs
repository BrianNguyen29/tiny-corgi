//! Read-only recommendations for parallel commands and runner worker counts.

use std::path::PathBuf;

use clap::Args;
use serde_json::json;
use tinycorgi_core::estimator::MemoryModel;
use tinycorgi_protocol::HostBudgetConfig;

use crate::config::load_host_config;

#[derive(Debug, Args)]
pub struct PresetArgs {
    /// Choose how much CPU to leave available for other work.
    #[arg(long, value_enum, default_value_t = Mode::Balanced)]
    mode: Mode,
    /// Render recommendations as versioned JSON.
    #[arg(long)]
    json: bool,
    /// Host policy used as input to the recommendations.
    #[arg(long)]
    config: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Safe,
    Balanced,
    Interactive,
    Performance,
    Ci,
}

impl Mode {
    fn cpu_budget(self, cores: u32) -> u32 {
        match self {
            Self::Safe => 1,
            Self::Balanced => cores.saturating_sub(1).max(1),
            Self::Interactive => cores.saturating_sub(2).max(1),
            Self::Performance | Self::Ci => cores.max(1),
        }
    }
}

const COMPILE_PEAK_FLOOR_MIB: u64 = 4_096;
const COMPILE_PER_WORKER_MIB: u64 = 512;
const INTEGRATION_PEAK_FLOOR_MIB: u64 = 2_048;
const INTEGRATION_PER_WORKER_MIB: u64 = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Profile {
    Compile,
    Test,
    Integration,
}

impl Profile {
    const ALL: [Self; 3] = [Self::Compile, Self::Test, Self::Integration];

    const fn label(self) -> &'static str {
        match self {
            Self::Compile => "compile",
            Self::Test => "test",
            Self::Integration => "integration",
        }
    }

    const fn worker_cap(self, cores: u32) -> u32 {
        match self {
            Self::Compile => cores.div_ceil(2),
            Self::Test => {
                if cores < 4 {
                    cores
                } else {
                    4
                }
            }
            Self::Integration => 1,
        }
    }

    fn peak_mib(self, workers: u32, policy: &HostBudgetConfig) -> u64 {
        match self {
            Self::Compile => COMPILE_PEAK_FLOOR_MIB + COMPILE_PER_WORKER_MIB * u64::from(workers),
            Self::Integration => {
                INTEGRATION_PEAK_FLOOR_MIB + INTEGRATION_PER_WORKER_MIB * u64::from(workers)
            }
            Self::Test => ["cargo-nextest", "pytest", "vitest", "go"]
                .into_iter()
                .map(|runner| {
                    MemoryModel::from_history_or_prior(
                        runner,
                        &[],
                        None,
                        workers,
                        policy.unknown_job_mb,
                    )
                    .estimate_mb(workers)
                })
                .max()
                .unwrap_or_default(),
        }
    }

    fn commands(self, workers: u32) -> Vec<String> {
        match self {
            Self::Compile => vec![format!("cargo build -j {workers}")],
            Self::Test => vec![
                format!("cargo test -j {workers} -- --test-threads={workers}"),
                format!("cargo nextest run --build-jobs={workers} --test-threads={workers}"),
                format!("pytest -n {workers}"),
                format!("vitest run --maxWorkers={workers}"),
                format!("go test -p {workers} ./..."),
            ],
            Self::Integration => vec![
                format!("cargo nextest run --build-jobs={workers} --test-threads={workers}"),
                format!("cargo test -j {workers} -- --test-threads={workers}"),
                format!("vitest run --maxWorkers={workers}"),
            ],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Recommendation {
    workers: u32,
    command_slots: u32,
    estimated_peak_mib: u64,
}

fn recommendations(
    profile: Profile,
    cpu_budget: u32,
    memory_budget_mib: u64,
    policy: &HostBudgetConfig,
) -> Option<Recommendation> {
    let cap = profile
        .worker_cap(cpu_budget)
        .min(policy.default_max_workers);
    (1..=cap).rev().find_map(|workers| {
        let estimated_peak_mib = profile.peak_mib(workers, policy);
        if estimated_peak_mib > memory_budget_mib {
            return None;
        }
        let memory_slots = memory_budget_mib / estimated_peak_mib;
        let command_slots = if profile == Profile::Integration {
            1
        } else {
            (cpu_budget / workers).min(u32::try_from(memory_slots).unwrap_or(u32::MAX))
        };
        Some(Recommendation {
            workers,
            command_slots,
            estimated_peak_mib,
        })
    })
}

fn memory_budget(total_mib: u64, policy: &HostBudgetConfig) -> u64 {
    let pool_cap = total_mib.saturating_mul(u64::from(policy.max_managed_memory_pct)) / 100;
    pool_cap.min(total_mib.saturating_sub(policy.memory_reserve_mb))
}

fn report(
    mode: Mode,
    logical_cores: u32,
    usable_cores: u32,
    total_mib: u64,
    available_mib: u64,
    memory_high_headroom_mib: Option<u64>,
    policy: &HostBudgetConfig,
) -> serde_json::Value {
    let cpu_budget = mode.cpu_budget(usable_cores);
    let budget_mib = memory_budget(total_mib, policy);
    let launch_headroom_mib = available_mib
        .saturating_sub(policy.memory_reserve_mb)
        .min(budget_mib)
        .min(memory_high_headroom_mib.unwrap_or(u64::MAX));
    let profiles: Vec<_> = Profile::ALL.into_iter().map(|profile| {
        let mut recommendation = recommendations(profile, cpu_budget, budget_mib, policy);
        if mode == Mode::Performance && let Some(settings) = &mut recommendation {
            settings.command_slots = 1;
        }
        let current = recommendations(profile, cpu_budget, launch_headroom_mib, policy);
        let commands = recommendation.map_or_else(Vec::new, |settings| profile.commands(settings.workers));
        json!({
            "profile": profile.label(),
            "workers_per_command": recommendation.map(|settings| settings.workers),
            "command_slots": recommendation.map(|settings| settings.command_slots),
            "estimated_peak_mib": recommendation.map(|settings| settings.estimated_peak_mib),
            "current_command_slots": recommendation.map(|settings| u64::from(settings.command_slots).min(launch_headroom_mib / settings.estimated_peak_mib)),
            "current_workers_per_command": current.map(|settings| settings.workers),
            "fits_current_available_memory": recommendation.map(|settings| settings.estimated_peak_mib <= launch_headroom_mib),
            "current_commands": current.map_or_else(Vec::new, |settings| profile.commands(settings.workers)),
            "commands": commands,
        })
    }).collect();
    json!({
        "schema": "tinycorgi.preset",
        "mode": mode,
        "schema_version": 1,
        "cpu_budget": cpu_budget,
        "logical_cores": logical_cores,
        "usable_cores": usable_cores,
        "effective_memory_total_mib": total_mib,
        "effective_memory_available_mib": available_mib,
        "reserve_mib": policy.memory_reserve_mb,
        "memory_budget_mib": budget_mib,
        "current_launch_headroom_mib": launch_headroom_mib,
        "memory_high_headroom_mib": memory_high_headroom_mib,
        "profiles": profiles,
        "notes": [
            "The profiles are alternatives. Use one host-wide command-slot budget at a time.",
            "Memory sizing uses generic starting estimates. Confirm peaks on your workload and enforce slots separately.",
            "The examples assume the named runner is installed. The pytest example requires pytest-xdist.",
            "Keep explicit worker flags already present. Use separate resources or a shared lock for integration fixtures.",
        ],
    })
}

fn print_report(report: &serde_json::Value) {
    println!(
        "tinycorgi presets · {} logical CPUs · {} usable · {} MiB memory budget · {} MiB current headroom",
        report["logical_cores"],
        report["usable_cores"],
        report["memory_budget_mib"],
        report["current_launch_headroom_mib"],
    );
    println!(
        "Mode {} · {} CPU slots",
        report["mode"].as_str().unwrap_or_default(),
        report["cpu_budget"]
    );
    for profile in report["profiles"].as_array().into_iter().flatten() {
        let label = profile["profile"].as_str().unwrap_or_default();
        let Some(workers) = profile["workers_per_command"].as_u64() else {
            println!("\n{label} · estimated minimum exceeds the memory budget");
            continue;
        };
        println!(
            "\n{label} · {workers} workers per command · {} command slot(s) · {} MiB estimated peak",
            profile["command_slots"], profile["estimated_peak_mib"]
        );
        println!(
            "  Slots at this worker count with current headroom · {}",
            profile["current_command_slots"]
        );
        if profile["fits_current_available_memory"] == false {
            if let Some(current) = profile["current_workers_per_command"].as_u64() {
                println!(
                    "  For one command now, try {current} worker(s) if the worker count is unset."
                );
            } else {
                println!(
                    "  Current headroom is below the estimated peak. Wait for more memory before starting this profile."
                );
            }
        }
        for command in profile["current_commands"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
        {
            println!("  {command}");
        }
    }
    if let Some(runners) = report["runner_paths"].as_object() {
        let missing: Vec<_> = runners
            .iter()
            .filter(|(_, path)| path.is_null())
            .map(|(name, _)| name.as_str())
            .collect();
        if !missing.is_empty() {
            println!("\nUnavailable on PATH: {}", missing.join(", "));
        }
    }
    println!();
    for note in report["notes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
    {
        println!("{note}");
    }
}

pub async fn execute(args: PresetArgs) -> anyhow::Result<()> {
    let config = load_host_config(args.config.as_deref())?;
    let resources = super::doctor::sample_resources().await?;
    let configured_cores = resources
        .effective_cpu_cores
        .map_or(resources.logical_cores, |quota| {
            // The kernel reports fractional quotas. Round down before reserving a CPU for interaction.
            #[allow(
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                reason = "finite positive quota is bounded by the OS core count"
            )]
            let whole_cores = quota as u32;
            whole_cores.max(1)
        });
    let allowed_cores = std::thread::available_parallelism()
        .ok()
        .and_then(|cores| u32::try_from(cores.get()).ok())
        .unwrap_or(configured_cores);
    let mut report = report(
        args.mode,
        resources.logical_cores,
        configured_cores.min(allowed_cores),
        resources.effective_memory_total_mb,
        resources.effective_memory_available_mb,
        resources.memory_high_headroom_mb,
        &config.host,
    );
    report["windows_commit_pct"] = json!(resources.windows_commit_pct);
    report["runner_paths"] = json!(super::doctor::runner_paths(&[
        "cargo",
        "cargo-nextest",
        "pytest",
        "vitest",
        "go"
    ]));
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_report(&report);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modes_respect_small_hosts_and_bound_parallel_commands() {
        let policy = HostBudgetConfig::default();
        assert_eq!(Mode::Interactive.cpu_budget(1), 1);
        assert_eq!(Mode::Interactive.cpu_budget(6), 4);
        assert_eq!(Mode::Balanced.cpu_budget(6), 5);
        let run = |mode| report(mode, 8, 8, 64000, 60000, None, &policy);
        assert_eq!(run(Mode::Safe)["cpu_budget"], 1);
        assert_eq!(run(Mode::Performance)["profiles"][1]["command_slots"], 1);
        assert!(
            run(Mode::Ci)["profiles"][1]["command_slots"]
                .as_u64()
                .unwrap_or(0)
                >= 2
        );
    }

    #[test]
    fn presets_are_bounded_by_cpu_memory_and_host_policy() {
        let policy = HostBudgetConfig::default();
        for (cores, total) in [(4_u32, 12_000), (8, 16_000), (1, 5_000), (32, 65_000)] {
            let cpu_budget = cores.saturating_sub(1_u32).max(1);
            let budget = memory_budget(total, &policy);
            for profile in Profile::ALL {
                if let Some(settings) = recommendations(profile, cpu_budget, budget, &policy) {
                    assert!(settings.workers > 0 && settings.command_slots > 0);
                    assert!(settings.command_slots * settings.workers <= cpu_budget);
                    assert!(settings.workers <= policy.default_max_workers);
                    assert!(
                        u64::from(settings.command_slots) * settings.estimated_peak_mib <= budget
                    );
                } else {
                    assert!(profile.peak_mib(1, &policy) > budget);
                }
            }
        }
        let two_workers = HostBudgetConfig {
            default_max_workers: 2,
            ..policy
        };
        let peak = Profile::Test.peak_mib(2, &two_workers);
        assert_eq!(
            recommendations(Profile::Test, 7, peak, &two_workers),
            Some(Recommendation {
                workers: 2,
                command_slots: 1,
                estimated_peak_mib: peak
            })
        );
        assert_eq!(
            recommendations(Profile::Compile, 3, 4_096, &two_workers),
            None
        );
    }

    #[test]
    fn current_pressure_is_a_warning_and_unfit_profiles_have_no_commands() {
        let policy = HostBudgetConfig::default();
        let low_free = report(Mode::Balanced, 4, 4, 12_000, 2_000, None, &policy);
        assert_eq!(low_free["profiles"][0]["workers_per_command"], 2);
        assert_eq!(
            low_free["profiles"][0]["fits_current_available_memory"],
            false
        );
        assert_eq!(low_free["profiles"][1]["commands"][2], "pytest -n 3");
        assert_eq!(low_free["profiles"][2]["command_slots"], 1);
        let small_host = report(Mode::Balanced, 4, 4, 4_000, 4_000, None, &policy);
        let constrained_cpu = report(Mode::Balanced, 8, 2, 12_000, 12_000, None, &policy);
        let constrained_high = report(Mode::Balanced, 4, 4, 12_000, 9_000, Some(128), &policy);
        assert_eq!(constrained_high["current_launch_headroom_mib"], 128);
        assert_eq!(constrained_high["profiles"][0]["current_command_slots"], 0);
        assert!(constrained_high["profiles"][0]["current_workers_per_command"].is_null());
        assert_eq!(
            constrained_high["profiles"][0]["current_commands"],
            json!([])
        );
        let peak = Profile::Test.peak_mib(2, &policy);
        let limited = report(Mode::Balanced, 6, 6, 12_000, 9_000, Some(peak), &policy);
        assert_eq!(limited["profiles"][1]["current_workers_per_command"], 2);
        assert_eq!(limited["profiles"][1]["commands"][2], "pytest -n 4");
        assert_eq!(limited["profiles"][1]["current_commands"][2], "pytest -n 2");
        assert_eq!(limited["profiles"][1]["current_command_slots"], 0);
        assert_eq!(
            constrained_high["profiles"][1]["fits_current_available_memory"],
            false
        );
        assert_eq!(
            low_free["profiles"][1]["commands"][1],
            "cargo nextest run --build-jobs=3 --test-threads=3"
        );
        assert_eq!(constrained_cpu["profiles"][1]["workers_per_command"], 1);
        assert!(small_host["profiles"][0]["workers_per_command"].is_null());
        assert_eq!(small_host["profiles"][0]["commands"], json!([]));
    }
}

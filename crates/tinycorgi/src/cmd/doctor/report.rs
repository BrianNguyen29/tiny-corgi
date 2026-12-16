//! Versioned JSON and human-readable rendering for the doctor report.

use std::fmt::Write as _;

use serde_json::{Value, json};
use tinycorgi_core::scheduler::HostPressureSample;

use super::host_probe::{CgroupLimits, CgroupV2Report, REQUIRED_CONTROLLERS, SwapUsage};
use super::{
    BenchmarkReport, Check, CheckStatus, DoctorReport, EffectiveResources, EnvironmentSummary,
    HostReport, IpcReport, P5eEligibility, PreflightState, PreflightStep, PressureSummary,
    ReadinessReport, ShimsReport, WorkspaceReport, yes_no,
};

/// Schema identifier written into every `--json` report.
const REPORT_SCHEMA: &str = "tinycorgi.doctor";
/// Schema revision of the `--json` payload, bumped on any breaking field change.
const REPORT_SCHEMA_VERSION: u32 = 1;
/// Schema identifier for `doctor --readiness --json`.
const READINESS_SCHEMA: &str = "tinycorgi.readiness";
/// Schema identifier for `doctor --benchmark --json`.
const BENCHMARK_SCHEMA: &str = "tinycorgi.benchmark";
pub(super) fn report_to_json(report: &DoctorReport) -> Value {
    json!({
        "schema": REPORT_SCHEMA,
        "schema_version": REPORT_SCHEMA_VERSION,
        "tool": {
            "name": "tinycorgi",
            "version": report.tool_version,
            "protocol_version": report.protocol_version,
        },
        "status": report.status,
        "platform": {
            "os_name": report.platform.os_name,
            "os_family": report.platform.capabilities.os_family,
            "kernel": report.platform.kernel,
            "architecture": report.platform.architecture,
            "is_wsl": report.platform.is_wsl,
            "capability_level": report.platform.capabilities.level,
            "capability_label": report.platform.capabilities.level.to_string(),
            "capabilities": {
                "has_kernel_memory_high": report.platform.capabilities.has_kernel_memory_high,
                "has_kernel_memory_max": report.platform.capabilities.has_kernel_memory_max,
                "memory_limit_is_commit_based":
                    report.platform.capabilities.memory_limit_is_commit_based,
                "has_psi_pressure": report.platform.capabilities.has_psi_pressure,
                "has_atomic_tree_kill": report.platform.capabilities.has_atomic_tree_kill,
                "degradation_reasons": report.platform.capabilities.degradation_reasons,
            },
        },
        "host": host_json(&report.host),
        "cgroup": report.cgroup.as_ref().map(cgroup_json),
        "workspace": workspace_json(&report.workspace),
        "ipc": ipc_json(&report.ipc),
        "shims": shims_json(&report.shims),
        "checks": report.checks.iter().map(check_json).collect::<Vec<_>>(),
    })
}

pub(super) fn readiness_to_json(report: &ReadinessReport) -> Value {
    json!({
        "schema": READINESS_SCHEMA,
        "schema_version": REPORT_SCHEMA_VERSION,
        "tool": {
            "name": "tinycorgi",
            "version": report.tool_version,
            "protocol_version": report.protocol_version,
        },
        "status": report.status,
        "effective_resources": effective_json(&report.effective),
        "environment": environment_json(&report.environment),
        "pressure": pressure_json(&report.pressure),
        "p5e": p5e_json(&report.p5e),
        "checks": report.checks.iter().map(check_json).collect::<Vec<_>>(),
    })
}

pub(super) fn benchmark_to_json(report: &BenchmarkReport) -> Value {
    let preflight = report
        .p5e
        .preflight
        .iter()
        .map(preflight_step_json)
        .collect::<Vec<_>>();
    json!({
        "schema": BENCHMARK_SCHEMA,
        "schema_version": REPORT_SCHEMA_VERSION,
        "tool": {
            "name": "tinycorgi",
            "version": report.tool_version,
            "protocol_version": report.protocol_version,
        },
        "status": report.status,
        "benchmark": "p5e",
        "effective_resources": effective_json(&report.effective),
        "environment": environment_json(&report.environment),
        "pressure": pressure_json(&report.pressure),
        "p5e": p5e_json(&report.p5e),
        "preflight": preflight,
    })
}

fn effective_json(effective: &EffectiveResources) -> Value {
    json!({
        "measured": effective.measured,
        "logical_cores": effective.logical_cores,
        "effective_cpu_cores": effective.effective_cpu_cores,
        "cpu_quota_cores": effective.cpu_quota_cores,
        "cgroup_limited": effective.cgroup_limited,
        "total_memory_mb": effective.total_memory_mb,
        "available_memory_mb": effective.available_memory_mb,
        "memory_max_mb": effective.memory_max_mb,
        "memory_high_mb": effective.memory_high_mb,
        "memory_high_headroom_mb": effective.memory_high_headroom_mb,
        "max_managed_pool_mb": effective.max_managed_pool_mb,
        "safety_reserve_mb": effective.safety_reserve_mb,
        "worker_cap": effective.worker_cap,
        "unknown_job_mb": effective.unknown_job_mb,
    })
}

fn environment_json(environment: &EnvironmentSummary) -> Value {
    json!({
        "os_name": environment.os_name,
        "os_family": environment.os_family,
        "is_wsl": environment.is_wsl,
        "capability_level": environment.capability_level,
        "l3_contain": environment.l3_contain,
        "cgroup_v2_mounted": environment.cgroup_v2_mounted,
        "required_controllers_delegated": environment.required_controllers_delegated,
        "systemd_user_active": environment.systemd_user_active,
        "systemd_delegation_path": environment.systemd_delegation_path,
        "cpu_psi_readable": environment.cpu_psi_readable,
        "workspace_windows_mount": environment.workspace_windows_mount,
    })
}

fn pressure_json(pressure: &PressureSummary) -> Value {
    json!({
        "state": pressure.state,
        "throttled": pressure.throttled,
        "available_mb": pressure.available_mb,
        "safety_reserve_mb": pressure.safety_reserve_mb,
        "available_above_reserve_mb": pressure.available_above_reserve_mb,
        "below_reserve": pressure.below_reserve,
        "psi_memory_some_avg10": pressure.psi_memory_some_avg10,
        "psi_memory_full_avg10": pressure.psi_memory_full_avg10,
        "windows_commit_pct": pressure.windows_commit_pct,
        "mac_pressure_level": pressure.mac_pressure_level,
        "cgroup_memory_high_headroom_mb": pressure.cgroup_memory_high_headroom_mb,
    })
}

fn p5e_json(p5e: &P5eEligibility) -> Value {
    json!({
        "status": p5e.status,
        "min_effective_cores": p5e.min_effective_cores,
        "effective_cores": p5e.effective_cores,
        "reasons": p5e.reasons,
        "pending": p5e.pending,
        "preflight": p5e.preflight.iter().map(preflight_step_json).collect::<Vec<_>>(),
    })
}

fn preflight_step_json(step: &PreflightStep) -> Value {
    json!({
        "id": step.id,
        "state": step.state.as_str(),
        "detail": step.detail,
    })
}

fn cpu_pressure() -> Option<f64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let text = std::fs::read_to_string("/proc/pressure/cpu").ok()?;
    text.lines()
        .find_map(|line| line.strip_prefix("some avg10="))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn host_json(host: &HostReport) -> Value {
    let snapshot = &host.snapshot;
    json!({
        "physical": {
            "total_memory_mb": snapshot.physical_total_mb,
            "available_memory_mb": snapshot.physical_available_mb,
            "logical_cores": snapshot.physical_cores,
        },
        "effective": {
            "total_memory_mb": snapshot.effective_total_mb,
            "available_memory_mb": snapshot.effective_available_mb,
            "cpu_cores": snapshot.effective_cpu_cores,
            "cpu_budget_cores": snapshot.effective_cpu_cores.unwrap_or(f64::from(snapshot.physical_cores)),
            "cgroup_limited": snapshot.effective_total_mb < snapshot.physical_total_mb,
        },
        "swap": snapshot.swap.map(|swap| json!({
            "total_mb": swap.total_mb,
            "used_mb": swap.used_mb,
        })),
        "pressure": {
            "psi_cpu_some_avg10": cpu_pressure(),
            "psi_memory_some_avg10": snapshot.pressure.psi_memory_some_avg10,
            "psi_memory_full_avg10": snapshot.pressure.psi_memory_full_avg10,
            "windows_commit_pct": snapshot.pressure.windows_commit_pct,
            "mac_pressure_level": snapshot.pressure.mac_pressure_level,
        },
        "budget": {
            "safety_reserve_mb": host.budget.safety_reserve_mb,
            "max_managed_memory_pct": host.budget.max_managed_memory_pct,
            "max_managed_pool_mb": host.budget.max_managed_pool_mb,
            "worker_cap": host.budget.worker_cap,
            "unknown_job_mb": host.budget.unknown_job_mb,
        },
        "cgroup_limits": limits_json(&snapshot.cgroup_limits),
    })
}

fn limits_json(limits: &CgroupLimits) -> Value {
    json!({
        "memory_max_mb": limits.memory_max_mb,
        "memory_high_mb": limits.memory_high_mb,
        "memory_current_mb": limits.memory_current_mb,
        "memory_headroom_mb": limits.memory_headroom_mb,
        "memory_high_headroom_mb": limits.memory_high_headroom_mb,
        "cpu_quota_cores": limits.cpu_quota_cores,
        "memory_source_group": limits.memory_source_group,
        "cpu_source_group": limits.cpu_source_group,
    })
}

fn cgroup_json(cgroup: &CgroupV2Report) -> Value {
    let has = |name: &str| cgroup.available_controllers.iter().any(|item| item == name);
    json!({
        "version": "v2",
        "mounted": cgroup.mounted,
        "mount_root": cgroup.mount_root,
        "delegation_path": cgroup.delegation_path,
        "current_group": cgroup.current_group,
        "pid1_is_systemd": cgroup.pid1_is_systemd,
        "controllers": {
            "required": {
                "memory": has("memory"),
                "cpu": has("cpu"),
                "pids": has("pids"),
                "all_present": REQUIRED_CONTROLLERS.iter().all(|name| has(name)),
            },
            "optional": {
                "io": has("io"),
            },
            "available": cgroup.available_controllers,
            "enabled_for_children": cgroup.enabled_controllers,
        },
        "memory_peak_supported": cgroup.memory_peak_supported,
        "cgroup_kill_supported": cgroup.cgroup_kill_supported,
        "psi": {
            "memory": cgroup.psi_memory,
            "cpu": cgroup.psi_cpu,
            "io": cgroup.psi_io,
        },
        "latency_controls": {
            "io_weight_exposed": cgroup.latency_controls.io_weight_exposed,
            "io_latency_exposed": cgroup.latency_controls.io_latency_exposed,
            "io_stat_readable": cgroup.latency_controls.io_stat_readable,
            "workspace_block_device": cgroup.latency_controls.workspace_block_device,
            "workspace_queue_device": cgroup.latency_controls.workspace_queue_device,
            "workspace_queue_scheduler": cgroup.latency_controls.workspace_queue_scheduler,
            "workspace_io_cost_enabled": cgroup.latency_controls.workspace_io_cost_enabled,
            "workspace_io_cost_model": cgroup.latency_controls.workspace_io_cost_model,
            "sched_ext_state": cgroup.latency_controls.sched_ext_state,
            "sched_ext_ops": cgroup.latency_controls.sched_ext_ops,
        },
        "effective_limits": limits_json(&cgroup.limits),
    })
}

fn workspace_json(workspace: &WorkspaceReport) -> Value {
    json!({
        "cwd": workspace.cwd,
        "filesystem": if workspace.is_windows_mount() { "windows_mount" } else { "native" },
        "windows_mount": workspace.windows_mount,
    })
}

fn ipc_json(ipc: &IpcReport) -> Value {
    json!({
        "transport": ipc.transport,
        "endpoint": ipc.endpoint,
        "status": ipc.status.as_str(),
        "detail": ipc.detail,
        "transport_verified": ipc.transport_verified,
        "daemon": ipc.daemon.map(|daemon| json!({
            "headroom_mb": daemon.headroom_mb,
            "pressure_throttled": daemon.pressure_throttled,
            "running": daemon.running,
            "queued": daemon.queued,
            "locks": daemon.locks,
        })),
    })
}

fn shims_json(shims: &ShimsReport) -> Value {
    json!({
        "directory": shims.directory,
        "directory_exists": shims.directory_exists,
        "on_path": shims.on_path,
        "first_in_path": shims.first_in_path,
        "active_shims": shims.active_shims,
        "runners": shims.runners.iter().map(|runner| json!({
            "name": runner.name,
            "kind": runner.kind,
            "path": runner.path,
        })).collect::<Vec<_>>(),
    })
}

fn check_json(check: &Check) -> Value {
    json!({
        "id": check.id,
        "status": check.status.as_str(),
        "summary": check.summary,
        "fix": check.fix,
    })
}

pub(super) fn render_text(report: &DoctorReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "tinycorgi doctor {} (protocol v{})",
        report.tool_version, report.protocol_version
    );
    let _ = writeln!(out, "{}", "=".repeat(52));
    render_summary(&mut out, report);
    render_check_rows(&mut out, &report.checks);
    render_fix_rows(&mut out, &report.checks);
    let next = if report
        .checks
        .iter()
        .any(|check| check.status == CheckStatus::Fail)
    {
        "Resolve failed checks above and rerun `tinycorgi doctor`."
    } else if report.host.snapshot.effective_available_mb <= report.host.budget.safety_reserve_mb {
        "Available memory is within the safety reserve. Wait for memory to free up, then run `tinycorgi preset`."
    } else {
        "Run `tinycorgi preset` for worker limits. For managed execution use `tinycorgi run -- <command>`."
    };
    let _ = writeln!(out, "\n{next}");
    render_status_line(&mut out, report);
    out
}

/// Host/platform summary block of the text report.
fn render_summary(out: &mut String, report: &DoctorReport) {
    let platform = &report.platform;
    let capabilities = &platform.capabilities;
    let _ = writeln!(
        out,
        "{:<19}: {} {} ({})",
        "OS / Kernel",
        os_label(&platform.os_name),
        platform.kernel.as_deref().unwrap_or("unknown"),
        platform.architecture
    );
    let environment = if platform.is_wsl {
        "WSL2"
    } else {
        os_label(&capabilities.os_family)
    };
    let _ = writeln!(out, "{:<19}: {environment}", "Environment");
    let _ = writeln!(out, "{:<19}: {}", "Capability Level", capabilities.level);
    if !capabilities.degradation_reasons.is_empty() {
        let _ = writeln!(
            out,
            "{:<19}: {}",
            "Degraded because",
            capabilities.degradation_reasons.join("; ")
        );
    }

    let snapshot = &report.host.snapshot;
    let _ = writeln!(
        out,
        "{:<19}: {} MB total | {} MB available | {} logical cores",
        "Host Memory",
        snapshot.physical_total_mb,
        snapshot.physical_available_mb,
        snapshot.physical_cores
    );
    if let Some(pressure) = cpu_pressure() {
        let cores = snapshot
            .effective_cpu_cores
            .unwrap_or(f64::from(snapshot.physical_cores));
        let _ = writeln!(
            out,
            "CPU budget {cores:.2} cores · CPU PSI some avg10 {pressure:.2}%"
        );
    }
    let quota = snapshot
        .effective_cpu_cores
        .map_or_else(String::new, |cores| format!(" | {cores:.2} core quota"));
    let _ = writeln!(
        out,
        "{:<19}: {} MB total | {} MB available{quota}",
        "Effective Memory", snapshot.effective_total_mb, snapshot.effective_available_mb
    );
    let _ = writeln!(
        out,
        "{:<19}: {} MB safety reserve | {} MB max managed pool | {} worker cap",
        "Host Budget",
        report.host.budget.safety_reserve_mb,
        report.host.budget.max_managed_pool_mb,
        report.host.budget.worker_cap
    );
    let _ = writeln!(out, "{:<19}: {}", "Swap / Commit", swap_line(snapshot.swap));
    let _ = writeln!(
        out,
        "{:<19}: {}",
        "Pressure",
        pressure_line(&snapshot.pressure)
    );
    if let Some(cgroup) = report.cgroup.as_ref() {
        let _ = writeln!(out, "{:<19}: {}", "Cgroup v2", cgroup_line(cgroup));
    }
    let mount_note = report
        .workspace
        .windows_mount
        .as_ref()
        .map_or_else(String::new, |mount| {
            format!(" (Windows drive mount {mount})")
        });
    let _ = writeln!(
        out,
        "{:<19}: {}{mount_note}",
        "Workspace", report.workspace.cwd
    );
    let _ = writeln!(
        out,
        "{:<19}: {} ({})",
        "Local IPC",
        report.ipc.endpoint,
        report.ipc.status.as_str()
    );
    let _ = writeln!(
        out,
        "{:<19}: {} ({} shim(s) active)",
        "PATH Shims",
        report.shims.directory.as_deref().unwrap_or("<unknown>"),
        report.shims.active_shims
    );
}

fn render_check_rows(out: &mut String, checks: &[Check]) {
    let _ = writeln!(out);
    let _ = writeln!(out, "Checks");
    let _ = writeln!(out, "------");
    for check in checks {
        let _ = writeln!(
            out,
            "{} {:<27} {}",
            check.status.tag(),
            check.id,
            check.summary
        );
    }
}

fn render_fix_rows(out: &mut String, checks: &[Check]) {
    let fixes: Vec<&Check> = checks.iter().filter(|check| check.fix.is_some()).collect();
    if fixes.is_empty() {
        return;
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "Fixes");
    let _ = writeln!(out, "-----");
    for check in fixes {
        if let Some(fix) = check.fix.as_deref() {
            let _ = writeln!(out, "- {}: {fix}", check.id);
        }
    }
}

fn render_status_line(out: &mut String, report: &DoctorReport) {
    let failures = report
        .checks
        .iter()
        .filter(|check| check.status == CheckStatus::Fail)
        .count();
    let warnings = report
        .checks
        .iter()
        .filter(|check| check.status == CheckStatus::Warn)
        .count();
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "Status: {} ({failures} failure(s), {warnings} warning(s))",
        report.status.to_uppercase()
    );
}

/// Human-readable OS name for the text report (`linux` -> `Linux`).
fn os_label(os: &str) -> &str {
    match os {
        "linux" => "Linux",
        "windows" => "Windows",
        "macos" => "macOS",
        other => other,
    }
}

fn swap_line(swap: Option<SwapUsage>) -> String {
    swap.map_or_else(
        || "swap disabled or not inspected on this platform".to_string(),
        |swap| format!("{} MB used of {} MB", swap.used_mb, swap.total_mb),
    )
}

fn pressure_line(pressure: &HostPressureSample) -> String {
    let mut parts = Vec::new();
    if let (Some(some), Some(full)) = (
        pressure.psi_memory_some_avg10,
        pressure.psi_memory_full_avg10,
    ) {
        parts.push(format!("PSI memory some {some:.2}% / full {full:.2}%"));
    }
    if let Some(pct) = pressure.windows_commit_pct {
        parts.push(format!("commit charge {pct}%"));
    }
    if let Some(level) = pressure.mac_pressure_level {
        parts.push(format!("macOS pressure level {level}"));
    }
    if parts.is_empty() {
        "unavailable".to_string()
    } else {
        parts.join("; ")
    }
}

fn cgroup_line(cgroup: &CgroupV2Report) -> String {
    let mut line = format!(
        "{} (delegation {}; {} active)",
        if cgroup.mounted {
            "unified"
        } else {
            "not mounted"
        },
        cgroup.delegation_path.as_deref().unwrap_or("absent"),
        cgroup.delegation_summary()
    );
    if let Some(max_mb) = cgroup.limits.memory_max_mb {
        let _ = write!(
            line,
            " | memory.max {max_mb} MB from {}",
            cgroup
                .limits
                .memory_source_group
                .as_deref()
                .unwrap_or("unknown")
        );
    }
    if let Some(cores) = cgroup.limits.cpu_quota_cores {
        let _ = write!(line, " | cpu.max {cores:.2} cores");
    }
    let latency = &cgroup.latency_controls;
    let _ = write!(
        line,
        " | io.weight {} | io.latency {} | sched_ext {}",
        yes_no(latency.io_weight_exposed),
        yes_no(latency.io_latency_exposed),
        latency.sched_ext_state.as_deref().unwrap_or("unavailable")
    );
    if let Some(ops) = &latency.sched_ext_ops {
        let _ = write!(line, " ({ops})");
    }
    if let Some(queue) = &latency.workspace_queue_device {
        let enabled = match latency.workspace_io_cost_enabled {
            Some(true) => "enabled",
            Some(false) => "disabled",
            None => "unknown",
        };
        let _ = write!(line, " | IOCost {enabled} on queue {queue}");
        if let Some(scheduler) = &latency.workspace_queue_scheduler {
            let _ = write!(line, " ({scheduler})");
        }
    } else if cgroup.mounted {
        line.push_str(" | IOCost unknown (workspace queue unresolved)");
    }
    line
}

impl CgroupV2Report {
    /// Comma-joined delegated controllers for text output.
    pub(super) fn delegation_summary(&self) -> String {
        if self.available_controllers.is_empty() {
            "none".to_string()
        } else {
            self.available_controllers.join(", ")
        }
    }
}

pub(super) fn render_readiness_text(report: &ReadinessReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "tinycorgi doctor --readiness {} (protocol v{})",
        report.tool_version, report.protocol_version
    );
    let _ = writeln!(out, "{}", "=".repeat(60));
    let _ = writeln!(out, "Status: {}", report.status.to_uppercase());
    render_effective_lines(&mut out, &report.effective);
    render_environment_lines(&mut out, &report.environment);
    render_pressure_lines(&mut out, &report.pressure);
    if report
        .pressure
        .available_above_reserve_mb
        .is_some_and(|free| free < report.effective.unknown_job_mb)
    {
        let _ = writeln!(
            out,
            "Memory above reserve is below the unknown job estimate. Inspect queued work with `tinycorgi status --verbose` and check `tinycorgi preset --mode safe` before starting more jobs."
        );
    }
    render_p5e_summary(&mut out, &report.p5e);
    render_check_rows(&mut out, &report.checks);
    render_fix_rows(&mut out, &report.checks);
    let next = match report.status {
        "ready" => {
            "Host is ready for managed runs. Use `tinycorgi run -- <command>` or enable the PATH shims."
        }
        "degraded" => {
            "Resolve warnings above; managed runs remain available but some safeguards or integrations are degraded."
        }
        _ => {
            "Resolve failed checks above before relying on managed containment; rerun `tinycorgi doctor --readiness`."
        }
    };
    let _ = writeln!(out, "\n{next}");
    out
}

pub(super) fn render_benchmark_text(report: &BenchmarkReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "tinycorgi doctor --benchmark {} (protocol v{})",
        report.tool_version, report.protocol_version
    );
    let _ = writeln!(out, "{}", "=".repeat(60));
    let _ = writeln!(
        out,
        "Status: {} (P5e benchmark eligibility)",
        report.status.to_uppercase()
    );
    render_effective_lines(&mut out, &report.effective);
    render_environment_lines(&mut out, &report.environment);
    render_pressure_lines(&mut out, &report.pressure);
    render_p5e_block(&mut out, &report.p5e);
    render_preflight_rows(&mut out, &report.p5e.preflight);
    let next = match report.status {
        "eligible" => {
            "Observed conditions and preflight pass. Record this host in the campaign manifest before running workloads."
        }
        "pending" => {
            "Observed prerequisites pass; complete the pending live preflight steps before declaring the host eligible."
        }
        _ => "Host is not eligible for the P5e pilot; resolve the failed preflight steps first.",
    };
    let _ = writeln!(out, "\n{next}");
    out
}

fn mb_or_unavailable(value: Option<u64>) -> String {
    value.map_or_else(|| "unavailable".to_string(), |mb| format!("{mb} MB"))
}

fn render_effective_lines(out: &mut String, effective: &EffectiveResources) {
    let _ = writeln!(
        out,
        "{:<19}: {}",
        "Effective resources",
        if effective.measured {
            "measured"
        } else {
            "unavailable (host probe failed)"
        }
    );
    if !effective.measured {
        let _ = writeln!(
            out,
            "  CPU and memory measurements unavailable; no values inferred"
        );
        let _ = writeln!(
            out,
            "  Max managed pool: unavailable | worker cap {}",
            effective.worker_cap
        );
        return;
    }
    let logical = effective
        .logical_cores
        .map_or_else(|| "unavailable".to_string(), |cores| cores.to_string());
    let cores = effective
        .effective_cpu_cores
        .map_or_else(|| "unavailable".to_string(), |cores| format!("{cores:.2}"));
    let quota = effective
        .cpu_quota_cores
        .map_or_else(|| "unlimited".to_string(), |cores| format!("{cores:.2}"));
    let _ = writeln!(
        out,
        "  CPU: logical {logical} | effective {cores} | quota {quota} | cgroup-limited {}",
        yes_no(effective.cgroup_limited)
    );
    let _ = writeln!(
        out,
        "  Memory: total {} | available {} | max managed pool {} | safety reserve {} MB | worker cap {} | unknown job {} MB",
        mb_or_unavailable(effective.total_memory_mb),
        mb_or_unavailable(effective.available_memory_mb),
        mb_or_unavailable(effective.max_managed_pool_mb),
        effective.safety_reserve_mb,
        effective.worker_cap,
        effective.unknown_job_mb
    );
    let mut limits = Vec::new();
    if let Some(max_mb) = effective.memory_max_mb {
        limits.push(format!("memory.max {max_mb} MB"));
    }
    if let Some(high_mb) = effective.memory_high_mb {
        limits.push(format!("memory.high {high_mb} MB"));
    }
    if let Some(headroom_mb) = effective.memory_high_headroom_mb {
        limits.push(format!("memory.high headroom {headroom_mb} MB"));
    }
    if !limits.is_empty() {
        let _ = writeln!(out, "  Cgroup limits: {}", limits.join("; "));
    }
}

fn render_environment_lines(out: &mut String, environment: &EnvironmentSummary) {
    let environment_label = if environment.is_wsl {
        "WSL2"
    } else {
        os_label(&environment.os_name)
    };
    let _ = writeln!(
        out,
        "{:<19}: {} ({}) | capability {} | L3 {}",
        "Environment",
        environment_label,
        environment.os_family,
        environment.capability_level,
        yes_no(environment.l3_contain)
    );
    let cgroup = match (
        environment.cgroup_v2_mounted,
        environment.required_controllers_delegated,
    ) {
        (Some(mounted), Some(required)) => format!(
            "mounted {} | required controllers {}",
            yes_no(mounted),
            yes_no(required)
        ),
        (Some(mounted), None) => {
            format!("mounted {} | required controllers unknown", yes_no(mounted))
        }
        _ => "not observed".to_string(),
    };
    let systemd = match environment.systemd_user_active {
        Some(true) => format!(
            "active ({})",
            environment
                .systemd_delegation_path
                .as_deref()
                .unwrap_or("delegation observed")
        ),
        Some(false) => "inactive".to_string(),
        None => "not observed".to_string(),
    };
    let psi = environment.cpu_psi_readable.map_or_else(
        || "not observed".to_string(),
        |readable| yes_no(readable).to_string(),
    );
    let _ = writeln!(
        out,
        "{:<19}: cgroup v2 {cgroup} | systemd user {systemd} | CPU PSI {psi}",
        "WSL / L3"
    );
    if let Some(mount) = &environment.workspace_windows_mount {
        let _ = writeln!(out, "  Workspace on Windows drive mount {mount}");
    }
}

fn render_pressure_lines(out: &mut String, pressure: &PressureSummary) {
    let _ = writeln!(
        out,
        "{:<19}: {} | available {}",
        "Pressure",
        pressure.state,
        mb_or_unavailable(pressure.available_mb)
    );
    let above_reserve = pressure
        .available_above_reserve_mb
        .map_or_else(|| "unavailable".to_string(), |mb| format!("{mb} MB"));
    let _ = writeln!(
        out,
        "  Safety reserve {} MB | above reserve {above_reserve}",
        pressure.safety_reserve_mb
    );
    let mut telemetry = Vec::new();
    if let (Some(some), Some(full)) = (
        pressure.psi_memory_some_avg10,
        pressure.psi_memory_full_avg10,
    ) {
        telemetry.push(format!("PSI memory some {some:.2}% / full {full:.2}%"));
    }
    if let Some(pct) = pressure.windows_commit_pct {
        telemetry.push(format!("commit charge {pct}%"));
    }
    if let Some(level) = pressure.mac_pressure_level {
        telemetry.push(format!("macOS pressure level {level}"));
    }
    if let Some(headroom) = pressure.cgroup_memory_high_headroom_mb {
        telemetry.push(format!("memory.high headroom {headroom} MB"));
    }
    if telemetry.is_empty() {
        telemetry.push("no pressure telemetry observed".to_string());
    }
    let _ = writeln!(out, "  {}", telemetry.join("; "));
}

fn render_p5e_summary(out: &mut String, p5e: &P5eEligibility) {
    let cores = p5e.effective_cores.map_or_else(
        || "unavailable".to_string(),
        |cores| format!("{cores:.2} observed"),
    );
    let _ = writeln!(
        out,
        "{:<19}: {} | minimum {} effective cores | {cores}",
        "P5e benchmark", p5e.status, p5e.min_effective_cores
    );
    for reason in &p5e.reasons {
        let _ = writeln!(out, "  blocker: {reason}");
    }
    if !p5e.pending.is_empty() {
        let _ = writeln!(out, "  pending preflight: {}", p5e.pending.join(", "));
    }
}

fn render_p5e_block(out: &mut String, p5e: &P5eEligibility) {
    let cores = p5e
        .effective_cores
        .map_or_else(|| "unavailable".to_string(), |cores| format!("{cores:.2}"));
    let _ = writeln!(out, "{:<19}: {}", "P5e eligibility", p5e.status);
    let _ = writeln!(
        out,
        "  Minimum effective cores {} | observed {cores}",
        p5e.min_effective_cores
    );
    if p5e.reasons.is_empty() {
        let _ = writeln!(out, "  Observed blockers: none");
    } else {
        for reason in &p5e.reasons {
            let _ = writeln!(out, "  Observed blocker: {reason}");
        }
    }
}

fn render_preflight_rows(out: &mut String, steps: &[PreflightStep]) {
    let _ = writeln!(out);
    let _ = writeln!(out, "Preflight");
    let _ = writeln!(out, "---------");
    for step in steps {
        let tag = match step.state {
            PreflightState::Pass => "[pass]  ",
            PreflightState::Fail => "[fail]  ",
            PreflightState::Pending => "[pending]",
        };
        let _ = writeln!(out, "{tag} {:<38} {}", step.id, step.detail);
    }
}

impl CheckStatus {
    const fn tag(self) -> &'static str {
        match self {
            Self::Ok => "[ok]  ",
            Self::Warn => "[warn]",
            Self::Fail => "[fail]",
        }
    }
}

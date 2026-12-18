//! Exercise the installed CLI with a private daemon and a fresh managed-client trace.
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, ensure};
use serde_json::{Value, json};
use tinycorgi_core::platform::current_backend;
use tinycorgi_protocol::{CapabilityLevel, LeaseId};
use tokio::process::Command;
use tokio::time::{sleep, timeout};

use super::{IpcStatus, probe_ipc};

#[derive(Default)]
pub(super) struct Report {
    level: Option<CapabilityLevel>,
    daemon_ready: bool,
    workload_exit: Option<i32>,
    lease_verified: bool,
    cleanup_verified: bool,
    failure: Option<String>,
}

impl Report {
    pub(super) fn passed(&self) -> bool {
        self.failure.is_none()
            && self.daemon_ready
            && self.workload_exit == Some(0)
            && self.lease_verified
            && self.cleanup_verified
    }

    fn status(&self) -> &'static str {
        if self.passed() { "passed" } else { "failed" }
    }

    fn detail(&self) -> &str {
        self.failure
            .as_deref()
            .unwrap_or("Managed workload completed, lease reclaimed and temporary daemon stopped.")
    }

    pub(super) fn to_json(&self) -> Value {
        json!({
            "schema": "tinycorgi.doctor.smoke",
            "version": 1,
            "status": self.status(),
            "capability_level": self.level.map(|level| level.to_string()),
            "degraded": self.level.map(|level| level != CapabilityLevel::L3Contain),
            "daemon_ready": self.daemon_ready,
            "lease_verified": self.lease_verified,
            "workload_exit": self.workload_exit,
            "cleanup_verified": self.cleanup_verified,
            "detail": self.detail(),
        })
    }

    pub(super) fn to_text(&self) -> String {
        format!(
            "tinycorgi doctor --smoke\nstatus: {}\ncapability: {}\ndaemon ready: {}\nlease verified: {}\nworkload exit: {}\ncleanup verified: {}\ndetail: {}\n",
            self.status(),
            self.level
                .map_or_else(|| "unknown".into(), |level| level.to_string()),
            self.daemon_ready,
            self.lease_verified,
            self.workload_exit
                .map_or_else(|| "unavailable".into(), |code| code.to_string()),
            self.cleanup_verified,
            self.detail()
        )
    }
}

pub(super) async fn run() -> Report {
    let mut report = Report::default();
    if let Err(error) = exercise(&mut report).await {
        report.failure = Some(format!("{error:#}"));
    }
    report
}

async fn exercise(report: &mut Report) -> anyhow::Result<()> {
    let sandbox = tempfile::tempdir().context("check temporary directory permissions")?;
    let root = sandbox.path();
    let binary = std::env::current_exe()?;
    let config = root.join("config.toml");
    let socket = crate::config::resolve_socket_path(Some(&root.join("d.sock")));
    let trace = root.join("trace.json");
    std::fs::write(
        &config,
        "[host]\nmemory_reserve_mb = 128\nunknown_job_mb = 128\ndefault_max_workers = 1\n[policy]\non_daemon_unavailable = 'fail'\n",
    )?;
    let slice = format!(
        "tinycorgi_smoke_{}.slice",
        root.file_name().unwrap_or_default().to_string_lossy()
    );
    let command = || {
        let mut child = Command::new(&binary);
        for (key, _) in std::env::vars_os() {
            if key
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("TINYCORGI_")
            {
                child.env_remove(key);
            }
        }
        child
            .current_dir(root)
            .env("TINYCORGI_SLICE", &slice)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        child
    };
    report.level = Some(
        timeout(
            Duration::from_secs(3),
            current_backend().probe_capabilities(),
        )
        .await
        .context("capability probe timed out")?
        .level,
    );
    let mut daemon = command();
    daemon
        .args(["daemon", "--config"])
        .arg(&config)
        .arg("--socket")
        .arg(&socket)
        .arg("--db")
        .arg(root.join("history.db"));
    let mut client = command();
    client
        .args(["run", "--no-autostart", "--config"])
        .arg(config)
        .arg("--socket")
        .arg(&socket)
        .args(["--max-workers", "1", "--lock", "host:doctor-smoke", "--"])
        .arg(binary)
        .arg("--version")
        .env("TINYCORGI_BENCH_JOB_TRACE", &trace);
    supervise(report, daemon, client, &socket, &trace).await?;
    sandbox
        .close()
        .context("could not remove temporary smoke state")?;
    report.cleanup_verified = true;
    Ok(())
}

async fn supervise(
    report: &mut Report,
    mut daemon: Command,
    mut client: Command,
    socket: &Path,
    trace: &Path,
) -> anyhow::Result<()> {
    let mut daemon = daemon
        .spawn()
        .context("cannot start smoke daemon, check executable permissions")?;
    let result = async {
        timeout(Duration::from_secs(3), async {
            loop {
                ensure!(
                    daemon.try_wait()?.is_none(),
                    "daemon exited before readiness, check IPC and temporary directory permissions"
                );
                if probe_ipc(socket).await.status == IpcStatus::Reachable {
                    return Ok::<(), anyhow::Error>(());
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .context("daemon readiness timed out after 3 seconds")??;
        report.daemon_ready = true;
        let mut workload = client.spawn().context("cannot start smoke client")?;
        let Ok(status) = timeout(Duration::from_secs(10), workload.wait()).await else {
            workload.kill().await?;
            let _ = workload.wait().await;
            anyhow::bail!("managed client timed out, check doctor --readiness");
        };
        report.workload_exit = status?.code();
        ensure!(
            report.workload_exit == Some(0),
            "managed command failed, check doctor --readiness"
        );
        verify_trace(report, trace)?;
        let after = probe_ipc(socket).await;
        ensure!(
            after.status == IpcStatus::Reachable
                && after.daemon.is_some_and(|state| state.running == 0
                    && state.queued == 0
                    && state.locks == 0),
            "could not confirm an empty daemon queue, running set and lock table"
        );
        Ok(())
    }
    .await;
    if daemon.try_wait()?.is_none() {
        daemon.kill().await.context("could not stop smoke daemon")?;
    }
    let _ = daemon.wait().await;
    result
}

fn verify_trace(report: &mut Report, trace: &Path) -> anyhow::Result<()> {
    let record: Value =
        serde_json::from_slice(&std::fs::read(trace).context("missing managed lease trace")?)?;
    let id = record["lease_id"].as_str().unwrap_or_default();
    ensure!(
        id.starts_with("tc_")
            && LeaseId::try_new(id).is_ok()
            && record["grant_us"].is_u64()
            && record["attachment_us"].is_u64()
            && record["workload_exited_us"].is_u64()
            && record["exit_code"] == 0,
        "managed lease and workload exit could not be verified"
    );
    report.lease_verified = true;
    ensure!(
        record["reclaim_confirmed"] == true && record["cleanup_finished_us"].is_u64(),
        "workload cleanup unconfirmed"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn daemon_start_failure_is_a_failed_smoke() {
        let temp = tempfile::tempdir().expect("sandbox");
        let missing = temp.path().join("missing");
        let mut report = Report::default();
        let error = supervise(
            &mut report,
            Command::new(&missing),
            Command::new(&missing),
            &missing,
            &missing,
        )
        .await
        .expect_err("missing daemon");
        assert!(error.to_string().contains("cannot start smoke daemon"));
        assert_eq!(report.to_json()["status"], "failed");
        assert!(!report.daemon_ready);
        assert_eq!(report.workload_exit, None);
    }

    #[tokio::test]
    async fn daemon_permission_denied_cannot_pass() {
        let sandbox = tempfile::tempdir().expect("sandbox");
        let mut report = Report::default();
        let path = sandbox.path();
        let error = supervise(
            &mut report,
            Command::new(path),
            Command::new(path),
            path,
            path,
        )
        .await
        .expect_err("a directory is not executable");
        assert!(error.to_string().contains("permissions"));
        assert!(!report.passed());
    }

    #[test]
    fn degraded_capability_is_distinct_from_lease_failure() {
        let mut report = Report {
            level: Some(CapabilityLevel::L2Shape),
            daemon_ready: true,
            workload_exit: Some(0),
            cleanup_verified: true,
            ..Report::default()
        };
        assert_eq!(report.to_json()["degraded"], true);
        assert!(!report.passed());
        report.lease_verified = true;
        assert!(report.passed());
        assert!(report.to_text().contains("L2 Shape"));
        report.level = Some(CapabilityLevel::L3Contain);
        assert_eq!(report.to_json()["degraded"], false);
    }
}

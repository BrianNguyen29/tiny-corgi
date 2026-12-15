//! Opt-in client trace read by the reservation and admission benchmarks.

use std::path::{Path, PathBuf};
use std::time::Instant;

use tinycorgi_core::platform::ContainmentStats;
use tinycorgi_protocol::LeaseId;

const JOB_TRACE_ENV: &str = "TINYCORGI_BENCH_JOB_TRACE";

/// Opt-in per-job benchmark trace (`TINYCORGI_BENCH_JOB_TRACE`).
///
/// Every `*_us` field is an offset in microseconds from the start of the managed client path
/// and stays `None` (serialized as `null`) until its milestone is reached. The existing `*_ms`
/// fields keep their names and milestones; each is `*_us / 1000`, so both units share the same
/// single monotonic origin. `record_json` is the wire contract consumed by `tinycorgi-bench`;
/// keep field names and types stable.
pub(super) struct JobTrace {
    path: PathBuf,
    origin: Instant,
    client_us: Option<u64>,
    config_us: Option<u64>,
    ipc_us: Option<u64>,
    fingerprint_us: Option<u64>,
    request_us: Option<u64>,
    grant_us: Option<u64>,
    prepare_us: Option<u64>,
    spawn_us: Option<u64>,
    attachment_us: Option<u64>,
    capture_us: Option<u64>,
    workload_started_us: Option<u64>,
    workload_exited_us: Option<u64>,
    reclaim_finished_us: Option<u64>,
    reclaim_confirmed: Option<bool>,
    cleanup_finished_us: Option<u64>,
    allocated_workers: u32,
    lease_id: String,
    queue_reasons: Vec<String>,
}

impl JobTrace {
    /// Returns the opt-in trace path when `TINYCORGI_BENCH_JOB_TRACE` names a non-empty file.
    pub(super) fn path_from_env() -> Option<PathBuf> {
        std::env::var_os(JOB_TRACE_ENV)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    }

    /// Names the retry attempt's sibling artifact so the first attempt keeps the configured path.
    pub(super) fn retry_path(path: &Path) -> PathBuf {
        let mut name = path.as_os_str().to_os_string();
        name.push(".retry");
        PathBuf::from(name)
    }

    pub(super) fn at_path(path: PathBuf) -> Self {
        Self {
            path,
            origin: Instant::now(),
            client_us: Some(0),
            config_us: None,
            ipc_us: None,
            fingerprint_us: None,
            request_us: None,
            grant_us: None,
            prepare_us: None,
            spawn_us: None,
            attachment_us: None,
            capture_us: None,
            workload_started_us: None,
            workload_exited_us: None,
            reclaim_finished_us: None,
            reclaim_confirmed: None,
            cleanup_finished_us: None,
            allocated_workers: 0,
            lease_id: String::new(),
            queue_reasons: Vec::new(),
        }
    }

    /// Returns the configured artifact path; the retry attempt appends its suffix to this path.
    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    fn offset_us(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_micros()).unwrap_or(u64::MAX)
    }

    pub(super) fn mark_config(&mut self) {
        self.config_us = Some(self.offset_us());
    }

    pub(super) fn mark_ipc(&mut self) {
        self.ipc_us = Some(self.offset_us());
    }

    pub(super) fn mark_fingerprint(&mut self) {
        self.fingerprint_us = Some(self.offset_us());
    }

    pub(super) fn mark_request(&mut self) {
        self.request_us = Some(self.offset_us());
    }

    pub(super) fn mark_granted(&mut self, lease_id: &LeaseId, allocated_workers: u32) {
        self.grant_us = Some(self.offset_us());
        lease_id.as_str().clone_into(&mut self.lease_id);
        self.allocated_workers = allocated_workers;
    }

    pub(super) fn mark_prepare(&mut self) {
        self.prepare_us = Some(self.offset_us());
    }

    pub(super) fn mark_spawn(&mut self) {
        self.spawn_us = Some(self.offset_us());
    }

    pub(super) fn mark_attachment(&mut self) {
        self.attachment_us = Some(self.offset_us());
    }

    pub(super) fn mark_capture(&mut self) {
        self.capture_us = Some(self.offset_us());
    }

    pub(super) fn mark_workload_started(&mut self) {
        self.workload_started_us = Some(self.offset_us());
    }

    pub(super) fn mark_workload_exited(&mut self) {
        self.workload_exited_us = Some(self.offset_us());
    }

    pub(super) fn mark_reclaim_finished(&mut self, confirmed: bool) {
        self.reclaim_finished_us = Some(self.offset_us());
        self.reclaim_confirmed = Some(confirmed);
    }

    pub(super) fn mark_cleanup_finished(&mut self) {
        self.cleanup_finished_us = Some(self.offset_us());
    }

    /// Records each distinct queue reason once, preserving first-seen order.
    pub(super) fn observe_queue_reason(&mut self, reason: &str) {
        if !self.queue_reasons.iter().any(|seen| seen == reason) {
            self.queue_reasons.push(reason.to_owned());
        }
    }

    /// Builds the contract record; `client_finished_ms` and `client_finished_us` are offsets at
    /// serialization time. The oldest milestone keeps `*_ms` as `floor(*_us / 1000)`.
    fn record_json(&self, exit_code: i32, stats: &ContainmentStats) -> serde_json::Value {
        let client_finished_us = self.offset_us();
        serde_json::json!({
            "attachment_us": self.attachment_us,
            "capture_us": self.capture_us,
            "cgroup_stats_finish_usec": stats.cgroup_stats_finish.map(|d| d.as_micros()),
            "systemd_oom_check_usec": stats.systemd_oom_check.map(|d| d.as_micros()),
            "reclaim_finished_us": self.reclaim_finished_us,
            "reclaim_confirmed": self.reclaim_confirmed,
            "cleanup_finished_ms": ms_from_us(self.cleanup_finished_us),
            "cleanup_finished_us": self.cleanup_finished_us,
            "client_finished_ms": client_finished_us / 1_000,
            "client_finished_us": client_finished_us,
            "client_us": self.client_us,
            "config_us": self.config_us,
            "cpu_usage_usec": stats.scope_cpu.map(|v| v.0),
            "cpu_nr_throttled": stats.scope_cpu.and_then(|v| v.1),
            "cpu_throttled_usec": stats.scope_cpu.and_then(|v| v.2),
            "fingerprint_us": self.fingerprint_us,
            "grant_ms": ms_from_us(self.grant_us),
            "grant_us": self.grant_us,
            "ipc_us": self.ipc_us,
            "peak_mb": stats.peak_mb,
            "prepare_us": self.prepare_us,
            "request_ms": ms_from_us(self.request_us),
            "request_us": self.request_us,
            "spawn_us": self.spawn_us,
            "workload_started_ms": ms_from_us(self.workload_started_us),
            "workload_started_us": self.workload_started_us,
            "workload_exited_ms": ms_from_us(self.workload_exited_us),
            "workload_exited_us": self.workload_exited_us,
            "allocated_workers": self.allocated_workers,
            "lease_id": self.lease_id,
            "queue_reasons": self.queue_reasons,
            "memory_high_events": stats.cgroup_memory_high_events,
            "oom_kills": stats.cgroup_oom_kills,
            "exit_code": exit_code,
        })
    }

    /// Writes one JSON object best-effort; telemetry failures never change the job outcome.
    pub(super) fn finish(self, exit_code: i32, stats: &ContainmentStats) {
        let record = self.record_json(exit_code, stats);
        match serde_json::to_vec(&record) {
            Ok(bytes) => {
                use std::io::Write;

                let result = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&self.path)
                    .and_then(|mut file| file.write_all(&bytes));
                if let Err(error) = result {
                    tracing::debug!(
                        path = %self.path.display(),
                        %error,
                        "bench job trace write failed"
                    );
                }
            }
            Err(error) => {
                tracing::debug!(
                    path = %self.path.display(),
                    %error,
                    "bench job trace serialization failed"
                );
            }
        }
    }
}

fn ms_from_us(us: Option<u64>) -> Option<u64> {
    us.map(|value| value / 1_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn test_trace() -> JobTrace {
        JobTrace::at_path(PathBuf::from("unused-bench-job-trace.json"))
    }

    #[test]
    fn queue_reasons_are_unique_in_first_seen_order() {
        let mut trace = test_trace();
        trace.observe_queue_reason("lock_conflict:repo:build");
        trace.observe_queue_reason("memory_headroom");
        trace.observe_queue_reason("lock_conflict:repo:build");
        trace.observe_queue_reason("fairness_aging");
        assert_eq!(
            trace.queue_reasons,
            [
                "lock_conflict:repo:build",
                "memory_headroom",
                "fairness_aging"
            ]
        );
    }

    #[test]
    fn record_json_uses_benchmark_contract_fields() {
        let mut trace = test_trace();
        trace.request_us = Some(4_900);
        trace.grant_us = Some(9_900);
        trace.lease_id = "lease_trace_probe".to_owned();
        trace.allocated_workers = 3;
        trace.observe_queue_reason("memory_headroom");
        let stats = ContainmentStats {
            cgroup_memory_high_events: 7,
            cgroup_oom_kills: 2,
            cgroup_stats_finish: Some(std::time::Duration::from_micros(123)),
            ..ContainmentStats::default()
        };

        let record = trace.record_json(0, &stats);
        let mut keys: Vec<&str> = record
            .as_object()
            .expect("trace record is an object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "allocated_workers",
                "attachment_us",
                "capture_us",
                "cgroup_stats_finish_usec",
                "cleanup_finished_ms",
                "cleanup_finished_us",
                "client_finished_ms",
                "client_finished_us",
                "client_us",
                "config_us",
                "cpu_nr_throttled",
                "cpu_throttled_usec",
                "cpu_usage_usec",
                "exit_code",
                "fingerprint_us",
                "grant_ms",
                "grant_us",
                "ipc_us",
                "lease_id",
                "memory_high_events",
                "oom_kills",
                "peak_mb",
                "prepare_us",
                "queue_reasons",
                "reclaim_confirmed",
                "reclaim_finished_us",
                "request_ms",
                "request_us",
                "spawn_us",
                "systemd_oom_check_usec",
                "workload_exited_ms",
                "workload_exited_us",
                "workload_started_ms",
                "workload_started_us",
            ]
        );
        assert_eq!(record["client_us"], 0);
        assert_eq!(record["cgroup_stats_finish_usec"], 123);
        assert!(record["systemd_oom_check_usec"].is_null());
        assert!(record["reclaim_confirmed"].is_null());
        assert!(record["config_us"].is_null());
        assert!(record["ipc_us"].is_null());
        assert!(record["fingerprint_us"].is_null());
        assert_eq!(record["request_ms"], 4);
        assert_eq!(record["request_us"], 4_900);
        assert_eq!(record["grant_ms"], 9);
        assert_eq!(record["grant_us"], 9_900);
        assert!(record["prepare_us"].is_null());
        assert!(record["spawn_us"].is_null());
        assert!(record["attachment_us"].is_null());
        assert!(record["capture_us"].is_null());
        assert!(record["workload_started_ms"].is_null());
        assert!(record["workload_started_us"].is_null());
        assert!(record["workload_exited_ms"].is_null());
        assert!(record["workload_exited_us"].is_null());
        assert!(record["cleanup_finished_ms"].is_null());
        assert!(record["cleanup_finished_us"].is_null());
        let finished_us = record["client_finished_us"]
            .as_u64()
            .expect("client_finished_us");
        assert_eq!(
            record["client_finished_ms"].as_u64(),
            Some(finished_us / 1_000)
        );
        assert_eq!(record["allocated_workers"], 3);
        assert_eq!(record["lease_id"], "lease_trace_probe");
        assert_eq!(
            record["queue_reasons"],
            serde_json::json!(["memory_headroom"])
        );
        assert_eq!(record["memory_high_events"], 7);
        assert_eq!(record["oom_kills"], 2);
        assert_eq!(record["exit_code"], 0);
    }

    #[test]
    fn milestones_share_one_origin_and_ms_derive_from_us() {
        let mut trace = test_trace();
        trace.mark_config();
        trace.mark_ipc();
        trace.mark_fingerprint();
        trace.mark_request();
        let lease_id = LeaseId::try_new("lease_trace_order").expect("lease id");
        trace.mark_granted(&lease_id, 2);
        trace.mark_prepare();
        trace.mark_spawn();
        trace.mark_attachment();
        trace.mark_capture();
        trace.mark_workload_started();
        trace.mark_workload_exited();
        trace.mark_cleanup_finished();

        let record = trace.record_json(0, &ContainmentStats::default());
        let us_keys = [
            "client_us",
            "config_us",
            "ipc_us",
            "fingerprint_us",
            "request_us",
            "grant_us",
            "prepare_us",
            "spawn_us",
            "attachment_us",
            "capture_us",
            "workload_started_us",
            "workload_exited_us",
            "cleanup_finished_us",
            "client_finished_us",
        ];
        let offsets: Vec<u64> = us_keys
            .iter()
            .map(|key| {
                record[*key]
                    .as_u64()
                    .unwrap_or_else(|| panic!("missing {key}: {record}"))
            })
            .collect();
        assert_eq!(offsets[0], 0, "client starts at the trace origin");
        assert!(
            offsets.windows(2).all(|pair| pair[0] <= pair[1]),
            "milestones must be monotonic from one origin: {offsets:?}"
        );
        for (us_key, ms_key) in [
            ("request_us", "request_ms"),
            ("grant_us", "grant_ms"),
            ("workload_started_us", "workload_started_ms"),
            ("workload_exited_us", "workload_exited_ms"),
            ("cleanup_finished_us", "cleanup_finished_ms"),
        ] {
            let us = record[us_key]
                .as_u64()
                .unwrap_or_else(|| panic!("missing {us_key}: {record}"));
            let ms = record[ms_key]
                .as_u64()
                .unwrap_or_else(|| panic!("missing {ms_key}: {record}"));
            assert_eq!(ms, us / 1_000, "{us_key} and {ms_key} share one origin");
        }
        let finished_us = record["client_finished_us"]
            .as_u64()
            .expect("client_finished_us");
        assert_eq!(
            record["client_finished_ms"].as_u64(),
            Some(finished_us / 1_000),
            "client_finished_ms must mirror client_finished_us"
        );
        assert_eq!(record["lease_id"], "lease_trace_order");
        assert_eq!(record["allocated_workers"], 2);
    }

    #[test]
    fn unreached_milestones_stay_null_in_partial_records() {
        let mut trace = test_trace();
        trace.mark_config();
        trace.mark_ipc();
        trace.mark_fingerprint();
        trace.mark_request();

        let record = trace.record_json(75, &ContainmentStats::default());
        for key in [
            "client_us",
            "config_us",
            "ipc_us",
            "fingerprint_us",
            "request_us",
        ] {
            assert!(
                record[key].is_u64(),
                "reached milestone {key} must be observable: {record}"
            );
        }
        for key in [
            "grant_us",
            "prepare_us",
            "spawn_us",
            "attachment_us",
            "capture_us",
            "workload_started_us",
            "workload_exited_us",
            "cleanup_finished_us",
            "grant_ms",
            "workload_started_ms",
            "workload_exited_ms",
            "cleanup_finished_ms",
        ] {
            assert!(
                record[key].is_null(),
                "unreached milestone {key} must stay null: {record}"
            );
        }
        assert_eq!(record["lease_id"], "");
        assert_eq!(record["allocated_workers"], 0);
        assert_eq!(record["exit_code"], 75);
        assert!(record["client_finished_us"].is_u64());
        assert!(record["client_finished_ms"].is_u64());
    }

    #[test]
    fn retry_path_keeps_configured_path_and_appends_suffix() {
        let configured = PathBuf::from("/tmp/job-trace.json");
        let retry = JobTrace::retry_path(&configured);
        assert_eq!(retry, PathBuf::from("/tmp/job-trace.json.retry"));
        assert_ne!(retry, configured);
        let trace = JobTrace::at_path(configured.clone());
        assert_eq!(trace.path(), configured.as_path());
    }

    #[test]
    fn finish_writes_json_once_and_keeps_the_first_attempt() {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let pid = std::process::id();
        let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("tinycorgi-job-trace-{pid}-{sequence}.json"));
        let _ = std::fs::remove_file(&path);

        let mut first = JobTrace::at_path(path.clone());
        first.mark_request();
        first.mark_workload_exited();
        first.finish(137, &ContainmentStats::default());
        let first_bytes = std::fs::read(&path).expect("read first trace");
        let record: serde_json::Value =
            serde_json::from_slice(&first_bytes).expect("trace is one JSON object");
        assert_eq!(record["exit_code"], 137);
        assert!(record["request_us"].is_u64());
        assert!(record["workload_exited_us"].is_u64());

        let second = JobTrace::at_path(path.clone());
        second.finish(0, &ContainmentStats::default());
        let second_bytes = std::fs::read(&path).expect("read trace after second finish");
        assert_eq!(
            second_bytes, first_bytes,
            "the retry artifact uses its own path and must not overwrite the first attempt"
        );
        let _ = std::fs::remove_file(&path);
    }
}

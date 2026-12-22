use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fmt::Write;
use tinycorgi_protocol::{ActiveJobView, HeldLockView, HostStatusSnapshot, LeaseId, QueuedJobView};

pub const PAGES: [&str; 6] = ["Overview", "Agents", "Jobs", "Queue", "Locks", "History"];
const LIMIT: usize = 120;

pub struct Entry {
    pub key: String,
    pub lease: Option<LeaseId>,
    pub fields: Vec<String>,
    pub detail: String,
    pub age: u64,
    pub attention: bool,
}
// Independent dashboard toggles can be combined in any order.
#[allow(clippy::struct_excessive_bools)]
#[derive(Default)]
pub struct Model {
    pub data: Option<HostStatusSnapshot>,
    pub samples: VecDeque<u64>,
    pub history: VecDeque<ActiveJobView>,
    pub page: usize,
    pub selected: usize,
    pub query: String,
    pub searching: bool,
    pub oldest: bool,
    pub attention: bool,
    pub paused: bool,
    pub stale: bool,
    pub demo: bool,
    pub message: String,
    pub popup: Option<String>,
    pub confirm: Option<LeaseId>,
    pub rows: Vec<Entry>,
}
pub fn clean(value: &str) -> String {
    value
        .chars()
        .filter(|c| !c.is_control() && !matches!(c,'\u{202a}'..='\u{202e}'|'\u{2066}'..='\u{2069}'))
        .collect()
}
fn job_row(job: &ActiveJobView, history: bool) -> Entry {
    let cpu = job
        .cpu_millicores
        .filter(|v| *v > 0)
        .map_or_else(|| "—".into(), |v| format!("{:.2}", f64::from(v) / 1000.));
    let state = if history {
        "Last seen"
    } else if job.cleanup.as_ref().is_some_and(|c| c.stalled) {
        "Stalled"
    } else if job.cleanup.is_some() {
        "Cleanup"
    } else {
        "Running"
    };
    let mut detail = format!(
        "{}  ·  {}\n{}  ·  {}s  ·  {} workers\n{} MiB in use  /  {} MiB reserved\nCPU  {} cores",
        job.session_id,
        job.lease_id,
        job.runner,
        job.elapsed_sec,
        job.allocated_workers,
        job.usage_mb,
        job.reservation_mb,
        cpu
    );
    if let Some(c) = &job.cleanup {
        let next = c
            .retry_in_sec
            .map_or_else(|| "in progress".into(), |s| format!("retry in {s}s"));
        let _ = write!(
            detail,
            "\n{state} · {} failures · {next} · mismatch {}",
            c.failures, c.handle_mismatch
        );
    }
    Entry {
        key: job.lease_id.to_string(),
        lease: Some(job.lease_id.clone()),
        fields: vec![
            job.session_id.to_string(),
            job.runner.clone(),
            state.into(),
            format!("{}s", job.elapsed_sec),
            format!("{} / {}", job.usage_mb, job.reservation_mb),
            cpu,
            job.allocated_workers.to_string(),
            job.lease_id.to_string(),
        ],
        detail,
        age: job.elapsed_sec,
        attention: job.cleanup.is_some() || job.usage_mb > job.reservation_mb,
    }
}
fn session_rows(data: &HostStatusSnapshot) -> Vec<Entry> {
    #[derive(Default)]
    struct Counts {
        running: usize,
        queued: usize,
        workers: u64,
        usage: u64,
        longest: u64,
        cleanup: usize,
    }
    let mut groups = BTreeMap::new();
    for job in &data.running {
        let group = groups
            .entry(&job.session_id)
            .or_insert_with(Counts::default);
        group.running += 1;
        group.cleanup += usize::from(job.cleanup.is_some());
        group.workers += u64::from(job.allocated_workers);
        group.usage = group.usage.saturating_add(job.usage_mb);
    }
    for job in &data.queued {
        let group = groups.entry(&job.session_id).or_default();
        group.queued += 1;
        group.longest = group.longest.max(job.waited_sec);
    }
    groups.into_iter().map(|(session, counts)| {
        let Counts {running,queued,longest,workers,usage,cleanup}=counts;
        Entry {
            key: session.to_string(),
            lease: None,
            fields: vec![session.to_string(),running.to_string(),queued.to_string(),format!("{longest}s"),workers.to_string(),usage.to_string()],
            detail: format!("{session}\n{running} active · {cleanup} in cleanup · {queued} waiting\nLongest wait {longest}s · {workers} workers · {usage} MiB"),
            age: longest,
            attention: queued>0 || cleanup>0,
        }
    }).collect()
}
impl Model {
    pub fn update(&mut self, data: HostStatusSnapshot) {
        if let Some(previous) = self.data.take() {
            let active: HashSet<_> = data.running.iter().map(|j| &j.lease_id).collect();
            for job in previous.running {
                if !active.contains(&job.lease_id) {
                    self.history.push_front(job);
                    self.history.truncate(LIMIT);
                }
            }
        }
        if self.samples.len() == LIMIT {
            self.samples.pop_front();
        }
        self.samples.push_back(data.headroom_mb);
        self.stale = false;
        self.data = Some(data);
        self.rebuild();
    }
    pub fn rebuild(&mut self) {
        let Some(data) = &self.data else { return };
        let key = self.rows.get(self.selected).map(|r| r.key.clone());
        let mut rows: Vec<_> = match self.page {
            1 => session_rows(data),
            3 => data
                .queued
                .iter()
                .map(|j| Entry {
                    key: format!("{}:{}:{}", j.session_id, j.runner, j.position),
                    lease: None,
                    fields: vec![
                        j.position.to_string(),
                        j.session_id.to_string(),
                        j.runner.clone(),
                        format!("{}s", j.waited_sec),
                        j.reason.clone(),
                    ],
                    detail: format!(
                        "{} · {} · #{}\nWaiting {}s · {}",
                        j.session_id, j.runner, j.position, j.waited_sec, j.reason
                    ),
                    age: j.waited_sec,
                    attention: true,
                })
                .collect(),
            4 => data
                .locks
                .iter()
                .map(|l| Entry {
                    key: l.lock.to_string(),
                    lease: Some(l.lease_id.clone()),
                    fields: vec![
                        l.lock.to_string(),
                        l.session_id.to_string(),
                        l.lease_id.to_string(),
                    ],
                    detail: format!("{}\n{} · {}", l.lock, l.session_id, l.lease_id),
                    age: 0,
                    attention: false,
                })
                .collect(),
            5 => self.history.iter().map(|j| job_row(j, true)).collect(),
            _ => data.running.iter().map(|j| job_row(j, false)).collect(),
        };
        let query = self.query.to_lowercase();
        rows.retain(|row| {
            (!self.attention || row.attention)
                && (query.is_empty()
                    || row.fields.iter().any(|s| s.to_lowercase().contains(&query)))
        });
        if self.oldest {
            rows.sort_by_key(|row| std::cmp::Reverse(row.age));
        }
        self.selected = rows
            .iter()
            .position(|r| Some(&r.key) == key.as_ref())
            .unwrap_or_else(|| self.selected.min(rows.len().saturating_sub(1)));
        self.rows = rows;
    }
    pub fn change_page(&mut self, page: usize) {
        self.page = page % PAGES.len();
        self.rows.clear();
        self.selected = 0;
        self.rebuild();
    }
    pub fn selected_lease(&self) -> Option<&LeaseId> {
        self.rows.get(self.selected)?.lease.as_ref()
    }
    pub fn details(&self) -> Option<String> {
        let row = self.rows.get(self.selected)?;
        let mut text = row.detail.clone();
        if let (Some(lease), Some(data)) = (&row.lease, &self.data) {
            for lock in data.locks.iter().filter(|l| &l.lease_id == lease).take(5) {
                let _ = write!(text, "\nLock  {}", lock.lock);
            }
        }
        Some(text)
    }
    pub fn demo() -> Self {
        let mut model = Self {
            demo: true,
            ..Self::default()
        };
        model.samples.extend([
            3030, 2850, 3100, 2980, 3700, 3470, 2880, 2300, 1960, 2170, 2230, 2510, 2280, 2930,
            3560, 3900, 3480, 3400, 3200, 3630, 3120, 2860, 2860, 2950, 3210, 3630, 3810, 3970,
            3740, 3510,
        ]);
        let jobs = [
            ("codex/ui", "cargo", 2, 1460, 2048, 1740, 84),
            ("pi/api", "pytest", 1, 412, 768, 850, 26),
            ("claude/web", "vitest", 2, 726, 1024, 1210, 18),
            ("gemini/docs", "go", 1, 198, 512, 320, 9),
        ];
        let running: Vec<_> = jobs
            .into_iter()
            .enumerate()
            .map(
                |(
                    i,
                    (
                        session,
                        runner,
                        allocated_workers,
                        usage_mb,
                        reservation_mb,
                        cpu,
                        elapsed_sec,
                    ),
                )| ActiveJobView {
                    session_id: session.parse().expect("valid demo identifier"),
                    lease_id: format!("tc_demo_{i}")
                        .parse()
                        .expect("valid demo identifier"),
                    runner: runner.into(),
                    allocated_workers,
                    usage_mb,
                    reservation_mb,
                    cpu_millicores: Some(cpu),
                    elapsed_sec,
                    cleanup: None,
                },
            )
            .collect();
        let locks = vec![HeldLockView {
            lock: "cargo:ui".parse().expect("valid demo identifier"),
            lease_id: running[0].lease_id.clone(),
            session_id: running[0].session_id.clone(),
        }];
        let queued = vec![QueuedJobView {
            position: 1,
            session_id: "opencode/ui".parse().expect("valid demo identifier"),
            runner: "cargo".into(),
            waited_sec: 12,
            reason: "Exclusive lock · cargo:ui".into(),
            memory_samples: None,
            cpu_shadow_workers: None,
            reason_group: None,
        }];
        model.update(HostStatusSnapshot {
            running,
            locks,
            queued,
            mem_total_mb: 16384,
            mem_available_mb: 6532,
            headroom_mb: 3420,
            pressure_throttled: false,
            cpu_total_cores: None,
            cpu_available_cores: None,
            pressure_memory_some_avg10: None,
        });
        model
    }
}

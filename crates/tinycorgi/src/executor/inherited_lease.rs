//! Shared validation for an inherited `TINYCORGI_LEASE` (`INV-07`).
//!
//! Nested runners inside a managed workload may pass through without daemon IPC, but a lease
//! left over in the environment must not bypass scheduling. A lease is accepted only when the
//! current process is inside that lease's OS containment (where the platform exposes it) or it
//! descends from the live managing client that issued the lease.

use std::collections::BTreeMap;

use tinycorgi_core::platform::process_start_time;
use tinycorgi_protocol::LeaseId;

/// Environment variable carrying the active managed lease identifier.
pub(crate) const LEASE_ENV: &str = "TINYCORGI_LEASE";
/// Environment variable carrying the workers allocated to the active managed lease.
pub(crate) const WORKERS_ENV: &str = "TINYCORGI_WORKERS";
/// Internal identity of the managing client process that issued the inherited lease.
pub(crate) const OWNER_PID_ENV: &str = "TINYCORGI_LEASE_OWNER_PID";
/// Start-time identity of the managing client, guarding against PID reuse.
pub(crate) const OWNER_START_ENV: &str = "TINYCORGI_LEASE_OWNER_START";

const MAX_ANCESTRY_STEPS: usize = 64;

/// Relationship between the current process containment and an inherited lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Containment {
    /// The current process is contained under this exact lease.
    Matches,
    /// The current process is contained under a different tinycorgi lease.
    OtherLease,
    /// No matching lease containment is observable on this host.
    Unknown,
}

/// Whether the owner marker was absent, valid for this process ancestry, or contradictory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerState {
    Absent,
    Valid,
    Mismatch,
}

/// Returns the inherited lease only when it is valid for this process and its live ancestry.
pub(crate) fn inherited_lease() -> Option<LeaseId> {
    let raw_lease = std::env::var(LEASE_ENV).ok()?;
    let owner_pid = std::env::var(OWNER_PID_ENV).ok();
    let owner_start = std::env::var(OWNER_START_ENV).ok();
    validate(
        Some(&raw_lease),
        owner_pid.as_deref(),
        owner_start.as_deref(),
        std::process::id(),
        containment_state,
        process_start_time,
        parent_pid,
    )
}

/// Adds the managing-client identity that descendants use to validate inherited leases.
pub(crate) fn annotate_workload_env(env: &mut BTreeMap<String, String>) {
    let pid = std::process::id();
    env.insert(OWNER_PID_ENV.to_string(), pid.to_string());
    if let Some(start) = process_start_time(pid) {
        env.insert(OWNER_START_ENV.to_string(), start.to_string());
    } else {
        env.remove(OWNER_START_ENV);
    }
}

/// Parses a syntactically valid lease identifier from an environment value.
pub(crate) fn lease_id_from_value(raw: Option<&str>) -> Option<LeaseId> {
    raw.and_then(|raw| LeaseId::try_new(raw).ok())
}

/// Reject conflicting process identities even when the lease ID is well formed.
fn validate(
    raw_lease: Option<&str>,
    raw_owner_pid: Option<&str>,
    raw_owner_start: Option<&str>,
    current_pid: u32,
    containment: impl FnOnce(&LeaseId) -> Containment,
    live_start: impl Fn(u32) -> Option<u64>,
    parent_of: impl Fn(u32) -> Option<u32>,
) -> Option<LeaseId> {
    let lease = lease_id_from_value(raw_lease)?;
    let containment = containment(&lease);
    if containment == Containment::OtherLease {
        return None;
    }
    let owner = owner_state(
        raw_owner_pid,
        raw_owner_start,
        current_pid,
        &live_start,
        &parent_of,
    );
    if matches!(owner, OwnerState::Mismatch) {
        return None;
    }
    (containment == Containment::Matches || owner == OwnerState::Valid).then_some(lease)
}

fn owner_state(
    raw_owner_pid: Option<&str>,
    raw_owner_start: Option<&str>,
    current_pid: u32,
    live_start: &impl Fn(u32) -> Option<u64>,
    parent_of: &impl Fn(u32) -> Option<u32>,
) -> OwnerState {
    if raw_owner_pid.is_none() && raw_owner_start.is_none() {
        return OwnerState::Absent;
    }
    let (Some(raw_pid), Some(raw_start)) = (raw_owner_pid, raw_owner_start) else {
        return OwnerState::Mismatch;
    };
    let (Ok(owner_pid), Ok(owner_start)) = (raw_pid.parse::<u32>(), raw_start.parse::<u64>())
    else {
        return OwnerState::Mismatch;
    };
    if owner_pid == 0 || owner_pid == current_pid || owner_start == 0 {
        return OwnerState::Mismatch;
    }
    if live_start(owner_pid) != Some(owner_start) {
        return OwnerState::Mismatch;
    }
    if let Some(current_start) = live_start(current_pid)
        && owner_start > current_start
    {
        return OwnerState::Mismatch;
    }
    let mut cursor = current_pid;
    for _ in 0..MAX_ANCESTRY_STEPS {
        let Some(parent) = parent_of(cursor) else {
            return OwnerState::Mismatch;
        };
        if parent == 0 || parent == cursor {
            return OwnerState::Mismatch;
        }
        if parent == owner_pid {
            return OwnerState::Valid;
        }
        cursor = parent;
    }
    OwnerState::Mismatch
}

fn containment_state(lease: &LeaseId) -> Containment {
    #[cfg(target_os = "linux")]
    {
        let Ok(raw) = std::fs::read_to_string("/proc/self/cgroup") else {
            return Containment::Unknown;
        };
        let unit = format!("tinycorgi-{}.scope", lease.as_str());
        let mut other = false;
        for line in raw.lines() {
            let Some((_, path)) = line.rsplit_once(':') else {
                continue;
            };
            for part in path.split('/') {
                if part == unit {
                    return Containment::Matches;
                }
                if part.starts_with("tinycorgi-") && part.strip_suffix(".scope").is_some() {
                    other = true;
                }
            }
        }
        if other {
            Containment::OtherLease
        } else {
            Containment::Unknown
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Foundation::{CloseHandle, FALSE};
        use windows_sys::Win32::System::JobObjects::{IsProcessInJob, OpenJobObjectW};
        use windows_sys::Win32::System::SystemServices::JOB_OBJECT_QUERY;
        use windows_sys::Win32::System::Threading::GetCurrentProcess;

        let name = format!("Local\\tinycorgi-{}", lease.as_str());
        let wide = std::ffi::OsStr::new(&name)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect::<Vec<_>>();
        // SAFETY: `wide` is NUL-terminated and the returned handle is closed after the query.
        let raw = unsafe { OpenJobObjectW(JOB_OBJECT_QUERY, FALSE, wide.as_ptr()) };
        if raw.is_null() {
            return Containment::Unknown;
        }
        let mut in_job = 0i32;
        // SAFETY: both handles are valid for this call and `in_job` is a valid out pointer.
        let matched = unsafe { IsProcessInJob(GetCurrentProcess(), raw, &raw mut in_job) } != 0
            && in_job != 0;
        // SAFETY: `raw` is an owned handle from `OpenJobObjectW` and is not used afterward.
        unsafe { CloseHandle(raw) };
        if matched {
            Containment::Matches
        } else {
            Containment::Unknown
        }
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = lease;
        Containment::Unknown
    }
}

fn parent_pid(pid: u32) -> Option<u32> {
    #[cfg(any(target_os = "linux", all(unix, not(target_os = "macos"))))]
    {
        // `/proc/<pid>/stat` keeps the command name in parentheses, which can contain spaces or
        // parentheses, so split at the final `)` before reading the state and parent fields.
        let raw = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let mut fields = raw.rsplit_once(')')?.1.split_whitespace();
        let _state = fields.next()?;
        fields.next()?.parse::<u32>().ok()
    }
    #[cfg(target_os = "macos")]
    {
        let pid = i32::try_from(pid).ok()?;
        let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let size = i32::try_from(std::mem::size_of::<libc::proc_bsdinfo>()).ok()?;
        // SAFETY: `info` is a valid writable `proc_bsdinfo` and `size` matches it.
        let read = unsafe {
            libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 1, (&raw mut info).cast(), size)
        };
        if read != size {
            return None;
        }
        Some(info.pbi_ppid)
    }
    #[cfg(windows)]
    {
        use std::mem::{size_of, zeroed};
        use std::os::windows::io::{FromRawHandle, OwnedHandle};
        use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
        use windows_sys::Win32::System::Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
            TH32CS_SNAPPROCESS,
        };

        // SAFETY: `CreateToolhelp32Snapshot` returns a valid owned handle or an invalid one.
        let raw = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
        if raw == INVALID_HANDLE_VALUE || raw.is_null() {
            return None;
        }
        // SAFETY: `raw` is a valid snapshot handle owned by this function.
        let _snapshot = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
        let mut entry: PROCESSENTRY32W = unsafe { zeroed() };
        entry.dwSize = u32::try_from(size_of::<PROCESSENTRY32W>()).ok()?;
        // SAFETY: `entry.dwSize` is initialized and `raw` is a live snapshot handle.
        if unsafe { Process32FirstW(raw, &raw mut entry) } == 0 {
            return None;
        }
        loop {
            if entry.th32ProcessID == pid {
                return Some(entry.th32ParentProcessID);
            }
            // SAFETY: `entry` remains valid for the next record in the same snapshot.
            if unsafe { Process32NextW(raw, &raw mut entry) } == 0 {
                return None;
            }
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_lease() -> &'static str {
        "tc_01J8Z9K4M2"
    }

    #[test]
    fn accepts_a_live_ancestor_that_issued_the_lease() {
        let lease = validate(
            Some(valid_lease()),
            Some("100"),
            Some("10"),
            200,
            |_| Containment::Unknown,
            |pid| match pid {
                100 => Some(10),
                200 => Some(20),
                _ => None,
            },
            |pid| match pid {
                200 => Some(150),
                150 => Some(100),
                100 => Some(1),
                _ => None,
            },
        );
        assert_eq!(lease.as_ref().map(LeaseId::as_str), Some(valid_lease()));
    }

    #[test]
    fn accepts_matching_containment_without_an_owner_marker() {
        let lease = validate(
            Some(valid_lease()),
            None,
            None,
            200,
            |_| Containment::Matches,
            |_| None,
            |_| None,
        );
        assert_eq!(lease.as_ref().map(LeaseId::as_str), Some(valid_lease()));
    }

    #[test]
    fn rejects_different_lease_containment_and_stale_owner_identities() {
        let other_cgroup = validate(
            Some(valid_lease()),
            Some("100"),
            Some("10"),
            200,
            |_| Containment::OtherLease,
            |pid| (pid == 100).then_some(10),
            |_| Some(100),
        );
        assert!(
            other_cgroup.is_none(),
            "a different known containment must win over the owner marker"
        );

        let stale_owner = validate(
            Some(valid_lease()),
            Some("100"),
            Some("10"),
            200,
            |_| Containment::Matches,
            |pid| match pid {
                100 => Some(999),
                200 => Some(20),
                _ => None,
            },
            |pid| (pid == 200).then_some(100),
        );
        assert!(
            stale_owner.is_none(),
            "a confirmed stale owner marker must not fall back to containment"
        );

        let unrelated = validate(
            Some(valid_lease()),
            Some("100"),
            Some("10"),
            200,
            |_| Containment::Unknown,
            |pid| (pid == 100).then_some(10),
            |_| Some(1),
        );
        assert!(unrelated.is_none(), "owner is not in the process ancestry");

        let missing_owner = validate(
            Some(valid_lease()),
            None,
            None,
            200,
            |_| Containment::Unknown,
            |pid| (pid == 200).then_some(20),
            |pid| (pid == 200).then_some(100),
        );
        assert!(
            missing_owner.is_none(),
            "env alone must not bypass scheduling"
        );
    }

    #[test]
    fn rejects_invalid_lease_identifiers() {
        for raw in [Some("not a lease"), Some(""), None] {
            let lease = validate(
                raw,
                Some("100"),
                Some("10"),
                200,
                |_| Containment::Matches,
                |_| Some(10),
                |_| Some(100),
            );
            assert!(lease.is_none(), "unexpected lease for {raw:?}");
        }
    }
}

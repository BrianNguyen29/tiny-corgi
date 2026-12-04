//! Derives a scheduling session from explicit settings, process ancestry, or the terminal.

use std::path::Path;

use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};
use tinycorgi_protocol::SessionId;

use crate::fingerprint::stable_hash;
use crate::locks::worktree_identity;
use crate::platform::process_start_time;

const MAX_ANCESTORS: usize = 8;
const AGENTS: &[&str] = &[
    "claude",
    "codex",
    "cursor",
    "cursor-agent",
    "aider",
    "windsurf",
    "opencode",
];
const RUNTIME_SESSIONS: &[(&str, &str)] = &[
    ("CLAUDE_CODE_SESSION_ID", "claude"),
    ("CODEX_THREAD_ID", "codex"),
    ("CURSOR_SESSION_ID", "cursor"),
];

/// Resolves the current process's scheduling session without starting subprocesses.
///
/// Explicit session IDs take precedence. Runtime IDs are hashed before entering IPC and history.
/// The default groups commands in the same terminal and worktree, while a recognized agent process
/// groups its descendants across worktrees. This is a local coordination identifier.
#[must_use]
pub fn resolve_session(cwd: &Path) -> SessionId {
    resolve(
        cwd,
        |key| std::env::var(key).ok(),
        agent_ancestor,
        terminal_identity,
    )
}

fn resolve(
    cwd: &Path,
    env: impl Fn(&str) -> Option<String>,
    ancestor: impl FnOnce() -> Option<SessionId>,
    terminal: impl FnOnce() -> String,
) -> SessionId {
    if let Some(id) = env("TINYCORGI_SESSION").and_then(|value| SessionId::try_new(value).ok()) {
        return id;
    }
    if let Some(id) = env("TINYCORGI_SESSION_ID").and_then(|value| legacy_id(&value)) {
        return id;
    }
    for &(key, agent) in RUNTIME_SESSIONS {
        if let Some(value) = env(key).filter(|value| !value.trim().is_empty()) {
            return generated(format!("{agent}-session-{:016x}", stable_hash(&value)));
        }
    }
    ancestor()
        .unwrap_or_else(|| generated(format!("cli_{}_{}", worktree_identity(cwd), terminal())))
}

fn legacy_id(raw: &str) -> Option<SessionId> {
    // Preserve the byte-wise normalization used by clients before session discovery.
    let cleaned: String = raw
        .bytes()
        .take(120)
        .filter(|b| !b.is_ascii_control() && !b.is_ascii_whitespace())
        .map(char::from)
        .collect();
    if cleaned.is_empty() {
        return None;
    }
    Some(SessionId::try_new(cleaned).unwrap_or_else(|_| generated("cli_default".into())))
}

fn generated(value: String) -> SessionId {
    SessionId::try_new(value).expect("generated session IDs fit the protocol identifier limit")
}

struct ProcessIdentity {
    parent: Option<Pid>,
    agent: Option<&'static str>,
    started: u64,
}

fn ancestor_session(
    current: Pid,
    mut process: impl FnMut(Pid) -> Option<ProcessIdentity>,
) -> Option<SessionId> {
    let mut child = process(current)?;
    let mut visited = Vec::with_capacity(MAX_ANCESTORS + 1);
    visited.push(current);
    for _ in 0..MAX_ANCESTORS {
        let parent = child.parent?;
        if visited.contains(&parent) {
            return None;
        }
        visited.push(parent);
        let ancestor = process(parent)?;
        if ancestor.started > child.started {
            return None;
        }
        if let Some(agent) = ancestor.agent {
            return Some(generated(format!(
                "{agent}-pid-{parent}-{}",
                ancestor.started
            )));
        }
        child = ancestor;
    }
    None
}

fn agent_ancestor() -> Option<SessionId> {
    let mut sys = System::new().ok()?;
    ancestor_session(Pid::from_u32(std::process::id()), |pid| {
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing().with_exe(UpdateKind::Always),
        );
        let process = sys.process(pid)?;
        let agent = process
            .exe()
            .and_then(Path::file_stem)
            .and_then(std::ffi::OsStr::to_str)
            .and_then(|name| {
                AGENTS
                    .iter()
                    .copied()
                    .find(|agent| name.eq_ignore_ascii_case(agent))
            });
        let started = process_start_time(pid.as_u32())?;
        Some(ProcessIdentity {
            parent: process.parent(),
            agent,
            started,
        })
    })
}

fn terminal_identity() -> String {
    #[cfg(unix)]
    if let Ok(session) = nix::unistd::getsid(None) {
        return session.to_string();
    }
    #[cfg(windows)]
    if let Ok(mut sys) = System::new() {
        let current = Pid::from_u32(std::process::id());
        sys.refresh_processes(ProcessesToUpdate::Some(&[current]), true);
        if let Some(parent) = sys.process(current).and_then(sysinfo::Process::parent)
            && let Some(started) = process_start_time(parent.as_u32())
            && process_start_time(current.as_u32()).is_some_and(|current| started <= current)
        {
            return format!("{parent}_{started}");
        }
    }
    std::process::id().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_resolution_precedence_and_ancestor_walk() {
        let cwd = Path::new(".");
        let inputs = [
            ("TINYCORGI_SESSION", "explicit-one"),
            ("TINYCORGI_SESSION_ID", "legacy one"),
            ("CODEX_THREAD_ID", "runtime-id"),
        ];
        let ancestor = || Some(generated("codex-pid-41-753".into()));
        let terminal = || "75".into();
        let with = |pairs: &[(&str, &str)]| {
            resolve(
                cwd,
                |key| {
                    pairs
                        .iter()
                        .find(|(name, _)| *name == key)
                        .map(|(_, value)| (*value).into())
                },
                ancestor,
                terminal,
            )
        };
        assert_eq!(with(&inputs).as_str(), "explicit-one");
        assert_eq!(with(&inputs[1..]).as_str(), "legacyone");
        assert!(with(&inputs[2..]).as_str().starts_with("codex-session-"));
        assert_eq!(with(&[]).as_str(), "codex-pid-41-753");
        let fallback = resolve(cwd, |_| None, || None, terminal);
        assert_eq!(
            fallback.as_str(),
            format!("cli_{}_75", worktree_identity(cwd))
        );

        let walk = |agent_pid, younger| {
            ancestor_session(Pid::from_u32(100), |pid| {
                let id = pid.as_u32();
                Some(ProcessIdentity {
                    parent: Some(Pid::from_u32(id - 1)),
                    agent: (id == agent_pid).then_some("codex"),
                    started: u64::from(id + if id == agent_pid { younger } else { 0 }),
                })
            })
        };
        assert_eq!(
            walk(92, 0).expect("last ancestor").as_str(),
            "codex-pid-92-92"
        );
        assert_eq!(walk(91, 0), None);
        assert_eq!(walk(99, 10), None);
    }

    #[test]
    fn terminal_fallback_groups_subdirectories_and_separates_worktrees() {
        let root = tempfile::tempdir().expect("tempdir");
        let first = root.path().join("first");
        let second = root.path().join("second");
        let nested = first.join("tests");
        std::fs::create_dir_all(&nested).expect("first tree");
        std::fs::create_dir(&second).expect("second tree");
        for tree in [&first, &second] {
            std::fs::write(tree.join(".git"), "gitdir: /unused\n").expect("worktree marker");
        }
        let resolve_at = |cwd: &Path, terminal: &'static str| {
            resolve(cwd, |_| None, || None, || terminal.into())
        };
        let session = resolve_at(&first, "10");
        assert_eq!(session, resolve_at(&nested, "10"));
        assert_ne!(session, resolve_at(&second, "10"));
        assert_ne!(session, resolve_at(&first, "11"));
    }
}

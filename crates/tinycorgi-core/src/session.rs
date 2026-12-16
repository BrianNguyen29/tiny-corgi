//! Derives a scheduling session from explicit settings, process ancestry, or the terminal.

use std::path::Path;

use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};
use tinycorgi_protocol::SessionId;

use crate::fingerprint::stable_hash;
use crate::locks::worktree_identity;
use crate::platform::process_start_time;

const MAX_ANCESTORS: usize = 8;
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
        let started = process_start_time(pid.as_u32())?;
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing().with_exe(UpdateKind::Always),
        );
        let process = sys.process(pid)?;
        let executable = process.exe().and_then(executable_stem);
        let mut agent = executable.and_then(known_agent);
        if agent.is_none()
            && executable.is_some_and(|name| {
                name.eq_ignore_ascii_case("node") || name.eq_ignore_ascii_case("bun")
            })
        {
            sys.refresh_processes_specifics(
                ProcessesToUpdate::Some(&[pid]),
                true,
                ProcessRefreshKind::nothing().with_cmd(UpdateKind::Always),
            );
            let args = sys.process(pid)?.cmd();
            agent = cursor_node_launcher(args).or_else(|| runtime_launcher(args));
        }
        let process = sys.process(pid)?;
        if process_start_time(pid.as_u32()) != Some(started) {
            return None;
        }
        Some(ProcessIdentity {
            parent: process.parent(),
            agent,
            started,
        })
    })
}

fn executable_stem(path: &Path) -> Option<&str> {
    path.file_stem()?.to_str()
}

fn known_agent(name: &str) -> Option<&'static str> {
    crate::agents::AGENTS
        .iter()
        .filter(|agent| agent.detects_session())
        .flat_map(|agent| agent.binaries)
        .copied()
        .find(|agent| name.eq_ignore_ascii_case(agent))
}

fn runtime_launcher(args: &[std::ffi::OsString]) -> Option<&'static str> {
    let script = args
        .iter()
        .skip(1)
        .take(12)
        .find(|arg| !arg.to_string_lossy().starts_with('-'))?;
    let path = Path::new(script);
    if !path.is_absolute() {
        return None;
    }
    for suffix in [
        "@earendil-works/pi-coding-agent/dist/bundle/cli.js",
        "@mariozechner/pi-coding-agent/dist/cli.js",
    ] {
        if path.ends_with(suffix) {
            return Some("pi");
        }
    }
    if path.ends_with("@google/gemini-cli/dist/index.js") {
        return Some("gemini");
    }
    None
}

fn cursor_node_launcher(args: &[std::ffi::OsString]) -> Option<&'static str> {
    let launcher = Path::new(args.first()?);
    match executable_stem(launcher)? {
        name if name.eq_ignore_ascii_case("cursor-agent") => Some("cursor-agent"),
        "agent" if launcher.is_absolute() => {
            // The official package can expose the same launcher under the generic name `agent`.
            let directory = std::fs::canonicalize(launcher).ok()?;
            let directory = directory.parent()?;
            let entrypoint = directory.join("index.js");
            let script = args
                .iter()
                .skip(1)
                .find(|arg| !arg.to_string_lossy().starts_with('-'))?;
            (std::fs::canonicalize(script).ok()? == entrypoint
                && directory.join("node").is_file()
                && directory.join("cursorsandbox").is_file())
            .then_some("cursor-agent")
        }
        _ => None,
    }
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
    fn standalone_and_runtime_agents_exclude_shared_hosts() {
        for name in ["pi", "copilot", "gemini", "cursor-agent"] {
            assert_eq!(known_agent(name), Some(name));
        }
        for name in ["node", "bun", "code", "herdr", "agent"] {
            assert_eq!(known_agent(name), None);
        }
        let root = std::env::current_dir().expect("test cwd");
        let args = [
            "bun".into(),
            "--no-install".into(),
            root.join("@earendil-works/pi-coding-agent/dist/bundle/cli.js")
                .into_os_string(),
        ];
        assert_eq!(runtime_launcher(&args), Some("pi"));
        assert_eq!(runtime_launcher(&["node".into(), "cli.js".into()]), None);
    }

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
    fn grok_executable_identifies_an_agent_ancestor() {
        let current = Pid::from_u32(101);
        let grok = Pid::from_u32(100);
        for executable in ["grok", "Grok.exe"] {
            let session = ancestor_session(current, |pid| {
                if pid == current {
                    return Some(ProcessIdentity {
                        parent: Some(grok),
                        agent: None,
                        started: 12,
                    });
                }
                (pid == grok).then(|| ProcessIdentity {
                    parent: None,
                    agent: executable_stem(Path::new(executable)).and_then(known_agent),
                    started: 11,
                })
            });
            assert_eq!(session.expect("Grok ancestor").as_str(), "grok-pid-100-11");
        }
    }

    #[test]
    fn cursor_node_launcher_accepts_cursor_alias_and_requires_provenance_for_agent() {
        use std::ffi::OsString;

        assert_eq!(
            cursor_node_launcher(&[OsString::from("/bin/cursor-agent")]),
            Some("cursor-agent")
        );
        assert_eq!(cursor_node_launcher(&[OsString::from("agent")]), None);
        let package = tempfile::tempdir().expect("package directory");
        for file in ["agent", "index.js", "node", "cursorsandbox"] {
            std::fs::write(package.path().join(file), "").expect("package fixture");
        }
        let args = [
            package.path().join("agent"),
            package.path().join("index.js"),
        ]
        .map(std::path::PathBuf::into_os_string);
        assert_eq!(cursor_node_launcher(&args), Some("cursor-agent"));
        std::fs::remove_file(package.path().join("cursorsandbox")).expect("remove package marker");
        assert_eq!(cursor_node_launcher(&args), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cursor_session_resolves_through_a_renamed_runtime_process() {
        use std::os::unix::process::CommandExt;
        use std::process::Command;

        const CHILD_PID: &str = "TINYCORGI_TEST_CURSOR_PARENT_PID";
        if let Ok(pid) = std::env::var(CHILD_PID) {
            let session = agent_ancestor().expect("find the renamed runtime ancestor");
            assert!(
                session
                    .as_str()
                    .starts_with(&format!("cursor-agent-pid-{pid}-"))
            );
            return;
        }
        let temp = tempfile::tempdir().expect("runtime fixture directory");
        let runtime = temp.path().join("node");
        std::fs::copy("/bin/sh", &runtime).expect("copy shell to stand in for Node");
        let output = Command::new(runtime)
            .arg0("cursor-agent")
            .args(["-c", "TINYCORGI_TEST_CURSOR_PARENT_PID=$$ \"$1\" --exact session::tests::cursor_session_resolves_through_a_renamed_runtime_process; exit $?", "cursor-agent"])
            .arg(std::env::current_exe().expect("test executable"))
            .output()
            .expect("start renamed runtime");
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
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

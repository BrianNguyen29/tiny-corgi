//! Guard hooks: fast ordinary-path passthrough and structured decisions for shim bypasses.
//!
//! Both guard commands stay cheap on the ordinary path: they read one JSON document from stdin,
//! look for an absolute runner invocation, and print nothing at all when the command would go
//! through the PATH shim anyway. A decision is produced only for a configured runner reached by
//! absolute path, which is the one ingress shape a shim cannot intercept. The hooks never rewrite
//! the command they were given (`updatedInput`), so the agent's shell is not silently changed.

use std::io::{IsTerminal, Read};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use tinycorgi_core::ipc::send_and_recv;
use tinycorgi_core::platform::current_backend;
use tinycorgi_protocol::{ClientMsg, DaemonMsg, HostConfig, LeaseId};

#[cfg(any(unix, windows))]
use crate::cmd::shim::{first_runner_on_path, managed_origin, owned_shim};
use crate::config::{load_host_config, resolve_socket_path};
use crate::executor::connect_or_autostart;

/// Upper bound on hook input; a JSON tool payload far larger than this is not a shell command.
const MAX_INPUT_BYTES: u64 = 1 << 20;
/// Bound on daemon warm-up so a guard never delays an agent shell command noticeably.
const WAKE_TIMEOUT: Duration = Duration::from_secs(2);
/// Bound on the daemon liveness round trip after a successful connect.
const WAKE_QUERY_TIMEOUT: Duration = Duration::from_millis(500);

/// Runner names that `tinycorgi shim install` can link, used as a zero-I/O pre-filter.
///
/// A command that never mentions any of these cannot be a shim bypass, so the ordinary guard path
/// never reads the host configuration file.
const RUNNER_CANDIDATES: &[&str] = &[
    "cargo",
    "cargo-nextest",
    "go",
    "jest",
    "pytest",
    "vitest",
    "npm",
    "pnpm",
    "yarn",
    "bun",
    "uv",
    "make",
    "python",
    "python3",
];

/// Runner names the current host configuration actually shims.
pub(super) struct ShimSet {
    names: Vec<String>,
}

impl ShimSet {
    /// Reads the configured direct, entrypoint, and optional Python shim names.
    pub(super) fn from_config(config: &HostConfig) -> Self {
        let mut names: Vec<String> = config
            .shims
            .direct
            .iter()
            .chain(&config.shims.entrypoints)
            .cloned()
            .collect();
        if config.shims.python {
            names.push("python".to_string());
            names.push("python3".to_string());
        }
        Self { names }
    }

    fn shims(&self, name: &str) -> bool {
        self.names.iter().any(|candidate| candidate == name)
    }
}

/// The shell command carried by a Claude Code, Codex, or Cursor hook payload.
pub(super) struct GuardInput {
    tool_name: String,
    command: String,
}

impl GuardInput {
    /// Extracts the tool name and shell command from a hook payload.
    pub(super) fn parse(raw: &Value) -> Option<Self> {
        let tool_name = raw
            .get("tool_name")
            .and_then(Value::as_str)
            .unwrap_or("Bash");
        let command = raw
            .get("tool_input")
            .and_then(|input| input.get("command"))
            .and_then(Value::as_str)
            .or_else(|| raw.get("command").and_then(Value::as_str))?;
        Some(Self {
            tool_name: tool_name.to_string(),
            command: command.to_string(),
        })
    }

    fn is_shell_tool(&self) -> bool {
        matches!(self.tool_name.as_str(), "Bash" | "PowerShell")
    }
}

/// Reads the hook payload from stdin, treating a terminal (manual invocation) as no input.
pub(super) fn read_input() -> Option<Value> {
    let stdin = std::io::stdin();
    if stdin.is_terminal() {
        return None;
    }
    let mut raw = String::new();
    stdin
        .lock()
        .take(MAX_INPUT_BYTES)
        .read_to_string(&mut raw)
        .ok()?;
    if raw.trim().is_empty() {
        return None;
    }
    serde_json::from_str(&raw).ok()
}

/// Returns the absolute-path runner invocation that bypasses the configured shims.
pub(super) fn shim_bypass(command: &str, shims: &ShimSet) -> Option<String> {
    command_tokens(command)
        .filter(|token| is_absolute_invocation(token))
        .find(|token| shims.shims(exe_stem(token)))
        .map(str::to_string)
}

/// Returns `true` when the command mentions a runner that the host configuration shims.
fn mentions_shimmed_runner(command: &str, shims: &ShimSet) -> bool {
    command_tokens(command)
        .map(exe_stem)
        .any(|stem| RUNNER_CANDIDATES.contains(&stem) && shims.shims(stem))
}

/// Returns `true` when the command names a runner that could be shimmed at all.
fn mentions_runner_candidate(command: &str) -> bool {
    command_tokens(command)
        .map(exe_stem)
        .any(|stem| RUNNER_CANDIDATES.contains(&stem))
}

fn command_tokens(command: &str) -> impl Iterator<Item = &str> {
    command
        .split(|c: char| {
            c.is_whitespace()
                || matches!(
                    c,
                    ';' | '&' | '|' | '(' | ')' | '<' | '>' | '`' | '\'' | '"'
                )
        })
        .filter(|token| !token.is_empty())
}

/// Recognizes a path-pinned invocation: POSIX absolute, `~`/`$HOME` relative, drive-qualified, or UNC.
fn is_absolute_invocation(token: &str) -> bool {
    let mut chars = token.chars();
    match chars.next() {
        Some('/' | '~' | '\\') => true,
        Some('$') => token.starts_with("$HOME/") || token.starts_with("$HOME\\"),
        Some(letter) if letter.is_ascii_alphabetic() => {
            let rest: String = chars.collect();
            rest.starts_with(":\\") || rest.starts_with(":/")
        }
        _ => false,
    }
}

/// Executable stem of a token: final path component without a Windows launcher extension.
fn exe_stem(token: &str) -> &str {
    let name = token
        .rsplit(['/', '\\'])
        .next()
        .filter(|name| !name.is_empty())
        .unwrap_or(token);
    for suffix in [".exe", ".cmd", ".bat"] {
        if let Some(stem) = name.strip_suffix(suffix) {
            return stem;
        }
    }
    name
}

/// Guidance shown when a command skips the shim.
pub(super) fn bypass_reason(path: &str, runner: &str) -> String {
    format!(
        "`{path}` bypasses the tinycorgi PATH shim, so this workload would run outside the host \
         memory budget. Rerun it as `{runner} ...` with ~/.tinycorgi/shims on PATH, or as \
         `tinycorgi run -- {runner} ...`. If the shell sandbox blocks daemon IPC, use the \
         `tinycorgi_run` MCP tool if configured."
    )
}

/// A shimmed runner whose bare name the host shell resolves outside the tinycorgi shims.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct UnmanagedRunner {
    /// Runner name, spelled as the command's leading word.
    runner: String,
    /// First executable the host shell selects for `runner` on `PATH`.
    path: PathBuf,
}

/// First command word, when it is a bare shimmed runner name rather than a path or assignment.
///
/// Only the leading word is inspected: a `cd`, `env`, `sudo`, or `NAME=value` prefix makes the
/// effective executable a shell-semantics question, so the guard stays silent there instead of
/// guessing which program the host would start.
fn leading_shimmed_runner<'a>(command: &'a str, shims: &ShimSet) -> Option<&'a str> {
    let word = command.split_whitespace().next()?;
    // Shell quoting, expansion, and compounds can change which arguments reach a runner.
    if command.contains([';', '&', '|', '(', ')', '<', '>', '`', '\'', '"', '\n', '$'])
        || word.contains(['/', '\\', '=', '~'])
    {
        return None;
    }
    let name = exe_stem(word);
    (RUNNER_CANDIDATES.contains(&name) && shims.shims(name)).then_some(word)
}

/// Resolves the leading runner to the executable a host shell picks in `directories`, and reports
/// it only when that executable is not a shim owned by the installed tinycorgi binary.
#[cfg(any(unix, windows))]
fn unmanaged_runner(
    command: &str,
    shims: &ShimSet,
    directories: &[PathBuf],
    owned: impl Fn(&Path) -> bool,
) -> Option<UnmanagedRunner> {
    let word = leading_shimmed_runner(command, shims)?;
    let name = exe_stem(word);
    let args = command
        .split_whitespace()
        .skip(1)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    managed_origin(name, &args)?;
    let path = first_runner_on_path(word, directories)?;
    if owned(&path) {
        return None;
    }
    Some(UnmanagedRunner {
        runner: word.to_string(),
        path,
    })
}

/// Whether an inherited lease id marks the shell command as already managed by an outer run.
fn inherited_managed_lease(raw: Option<&str>) -> bool {
    raw.and_then(|id| LeaseId::try_new(id).ok()).is_some()
}

/// Whether the current hook inherits a syntactically valid outer lease, as shims do.
fn host_inherited_managed_lease() -> bool {
    inherited_managed_lease(std::env::var("TINYCORGI_LEASE").ok().as_deref())
}

/// Check the inherited PATH when its entries resolve independently of the tool's cwd.
#[cfg(any(unix, windows))]
fn host_unmanaged_runner(command: &str, shims: &ShimSet) -> Option<UnmanagedRunner> {
    let path = std::env::var_os("PATH")?;
    let directories = std::env::split_paths(&path).collect::<Vec<_>>();
    if directories.iter().any(|path| !path.is_absolute()) {
        return None;
    }
    unmanaged_runner(command, shims, &directories, owned_shim)
}

#[cfg(not(any(unix, windows)))]
fn host_unmanaged_runner(_command: &str, _shims: &ShimSet) -> Option<UnmanagedRunner> {
    None
}

/// Guidance shown when `PATH` resolves a shimmed runner outside the installed shims.
fn unmanaged_reason(notice: &UnmanagedRunner) -> String {
    let runner = &notice.runner;
    let path = notice.path.display();
    format!(
        "`{runner}` resolves to `{path}` on this host's PATH, which is not the tinycorgi shim, so \
         this workload would run outside the host memory budget. Put ~/.tinycorgi/shims ahead of \
         that directory on PATH, or run `tinycorgi run -- {runner} ...`. If the shell sandbox \
         blocks daemon IPC, use the `tinycorgi_run` MCP tool if configured."
    )
}

/// Claude Code `PreToolUse` decision. `ask` reminds the user without a silent rewrite, and Claude
/// Code denies it in headless runs where nobody can answer, surfacing the reason to the agent.
pub(super) fn claude_decision(path: &str) -> Value {
    json!({
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "ask",
            "permissionDecisionReason": bypass_reason(path, exe_stem(path)),
        }
    })
}

/// Codex `PreToolUse` output. Codex does not support `permissionDecision: "ask"` and reports that
/// as a failed hook, so the reminder arrives as non-blocking context.
pub(super) fn codex_decision(path: &str) -> Value {
    json!({
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "additionalContext": bypass_reason(path, exe_stem(path)),
        }
    })
}

/// Codex `PreToolUse` context for a bare runner that `PATH` resolves outside the shims.
///
/// Codex installs no session environment file, so a host whose `PATH` does not put the shims first
/// reaches the real runner while every absolute-path guard stays silent.
pub(super) fn codex_unmanaged_decision(notice: &UnmanagedRunner) -> Value {
    json!({
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "additionalContext": unmanaged_reason(notice),
        }
    })
}

/// Cursor `beforeShellExecution` output. Cursor blocks permission hooks on any invalid response, so
/// every path returns this shape; `deny` is reserved for a shim bypass under critical pressure.
pub(super) fn cursor_decision(bypass: Option<&str>, critical: bool) -> Value {
    match bypass {
        Some(path) if critical => json!({
            "continue": true,
            "permission": "deny",
            "agent_message": bypass_reason(path, exe_stem(path)),
            "user_message": "tinycorgi blocked a shim-bypassing command while the host is under \
                            critical memory pressure.",
        }),
        _ => json!({ "continue": true, "permission": "allow" }),
    }
}

/// Cursor `beforeShellExecution` output for a bare runner that `PATH` resolves outside the shims.
///
/// The permission stays `allow`: an unmanaged bare invocation is reported to user and agent, but
/// only an absolute bypass under critical pressure changes what Cursor runs.
pub(super) fn cursor_unmanaged_decision(notice: &UnmanagedRunner) -> Value {
    let reason = unmanaged_reason(notice);
    json!({
        "continue": true,
        "permission": "allow",
        "user_message": reason,
        "agent_message": reason,
    })
}

/// Runs `tinycorgi hook claude-pre-tool-use`.
pub(super) fn claude_pre_tool_use() -> i32 {
    let Some(input) = read_input().and_then(|raw| GuardInput::parse(&raw)) else {
        return 0;
    };
    if !input.is_shell_tool() || !mentions_runner_candidate(&input.command) {
        return 0;
    }
    let Ok(config) = load_host_config(None) else {
        return 0;
    };
    if let Some(path) = shim_bypass(&input.command, &ShimSet::from_config(&config)) {
        println!("{}", claude_decision(&path));
    }
    0
}

/// Runs `tinycorgi hook codex-pre-tool-use`.
pub(super) fn codex_pre_tool_use() -> i32 {
    let Some(input) = read_input().and_then(|raw| GuardInput::parse(&raw)) else {
        return 0;
    };
    if !input.is_shell_tool()
        || !mentions_runner_candidate(&input.command)
        || host_inherited_managed_lease()
    {
        return 0;
    }
    let Ok(config) = load_host_config(None) else {
        return 0;
    };
    let shims = ShimSet::from_config(&config);
    if let Some(path) = shim_bypass(&input.command, &shims) {
        println!("{}", codex_decision(&path));
    } else if let Some(notice) = host_unmanaged_runner(&input.command, &shims) {
        println!("{}", codex_unmanaged_decision(&notice));
    }
    0
}

/// Runs `tinycorgi hook cursor-before-shell`: warm the daemon for managed commands, then decide.
pub(super) async fn cursor_before_shell() -> anyhow::Result<i32> {
    let Some(input) = read_input().and_then(|raw| GuardInput::parse(&raw)) else {
        println!("{}", cursor_decision(None, false));
        return Ok(0);
    };
    if host_inherited_managed_lease() {
        println!("{}", cursor_decision(None, false));
        return Ok(0);
    }
    let Ok(config) = load_host_config(None) else {
        println!("{}", cursor_decision(None, false));
        return Ok(0);
    };
    let shims = ShimSet::from_config(&config);
    if mentions_shimmed_runner(&input.command, &shims) {
        wake_daemon().await;
    }
    if let Some(bypass) = shim_bypass(&input.command, &shims) {
        let critical = current_backend()
            .sample_host_pressure()
            .await
            .is_ok_and(|sample| {
                sample.is_critical(&config.pressure, config.host.memory_reserve_mb)
            });
        println!("{}", cursor_decision(Some(&bypass), critical));
        return Ok(0);
    }
    if let Some(notice) = host_unmanaged_runner(&input.command, &shims) {
        println!("{}", cursor_unmanaged_decision(&notice));
        return Ok(0);
    }
    println!("{}", cursor_decision(None, false));
    Ok(0)
}

/// Connects to the local daemon, starting it when allowed, and confirms it answers.
async fn wake_daemon() -> bool {
    let socket = resolve_socket_path(None);
    let allow_autostart = std::env::var_os("TINYCORGI_DISABLE_AUTOSTART").is_none_or(|v| v != "1");
    let Ok(Ok(mut stream)) = tokio::time::timeout(
        WAKE_TIMEOUT,
        connect_or_autostart(&socket, allow_autostart, None),
    )
    .await
    else {
        return false;
    };
    matches!(
        tokio::time::timeout(
            WAKE_QUERY_TIMEOUT,
            send_and_recv(
                &mut stream,
                &ClientMsg::QueryStatus {
                    session_filter: None,
                }
            )
        )
        .await,
        Ok(Ok(DaemonMsg::StatusSnapshot(_)))
    )
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::TempDir;

    use super::*;

    fn default_shims() -> ShimSet {
        ShimSet::from_config(&HostConfig::default())
    }

    /// File name a host shell executes for `runner` inside a `PATH` entry.
    fn executable_name(runner: &str) -> String {
        if cfg!(windows) {
            format!("{runner}.exe")
        } else {
            runner.to_string()
        }
    }

    /// Creates an empty `PATH` entry, as a directory that cannot resolve `runner`.
    fn empty_entry(root: &Path, label: &str) -> PathBuf {
        let directory = root.join(label);
        fs::create_dir_all(&directory).expect("create PATH entry");
        directory
    }

    /// Creates a `PATH` entry holding an executable stand-in named `runner`.
    fn entry_with(root: &Path, label: &str, runner: &str) -> PathBuf {
        let directory = empty_entry(root, label);
        let path = directory.join(executable_name(runner));
        fs::write(&path, b"#!/bin/sh\n").expect("write runner stand-in");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755))
                .expect("mark runner executable");
        }
        directory
    }

    fn notice_for(directories: &[PathBuf], command: &str, owned: &Path) -> Option<UnmanagedRunner> {
        unmanaged_runner(command, &default_shims(), directories, |path| path == owned)
    }

    #[test]
    fn path_resolution_skips_entries_without_the_runner() {
        let sandbox = TempDir::new().expect("sandbox");
        let empty = empty_entry(sandbox.path(), "empty-bin");
        let cargo_dir = entry_with(sandbox.path(), "cargo-bin", "cargo");
        let notice = notice_for(
            &[empty, cargo_dir.clone()],
            "cargo test",
            Path::new("/nonexistent/shim"),
        )
        .expect("resolved runner");
        assert_eq!(notice.runner, "cargo");
        assert_eq!(notice.path, cargo_dir.join(executable_name("cargo")));
    }

    #[test]
    fn a_host_without_an_installed_shim_reports_the_real_runner() {
        let sandbox = TempDir::new().expect("sandbox");
        let cargo_dir = entry_with(sandbox.path(), "cargo-bin", "cargo");
        let notice = notice_for(
            std::slice::from_ref(&cargo_dir),
            "cargo test",
            Path::new("/nonexistent/shim"),
        )
        .expect("resolved runner");
        assert_eq!(notice.path, cargo_dir.join(executable_name("cargo")));
    }

    #[test]
    fn a_real_runner_ahead_of_the_installed_shim_is_shadowing() {
        let sandbox = TempDir::new().expect("sandbox");
        let real = entry_with(sandbox.path(), "usr-bin", "cargo");
        let shim = entry_with(sandbox.path(), "tinycorgi-shims", "cargo");
        let shim_path = shim.join(executable_name("cargo"));
        let notice = notice_for(&[real.clone(), shim], "cargo test", &shim_path)
            .expect("the real runner shadows the shim");
        assert_eq!(notice.path, real.join(executable_name("cargo")));
    }

    #[test]
    fn an_owned_shim_ahead_of_the_real_runner_keeps_the_command_managed() {
        let sandbox = TempDir::new().expect("sandbox");
        let shim = entry_with(sandbox.path(), "tinycorgi-shims", "cargo");
        let real = entry_with(sandbox.path(), "usr-bin", "cargo");
        let shim_path = shim.join(executable_name("cargo"));
        assert_eq!(notice_for(&[shim, real], "cargo test", &shim_path), None);
    }

    #[test]
    fn only_an_unambiguous_leading_runner_word_is_resolved() {
        let shims = default_shims();
        for command in ["cargo test", "cargo.exe build", "npm ci", "pytest -q"] {
            assert!(
                leading_shimmed_runner(command, &shims).is_some(),
                "expected a leading runner for {command}"
            );
        }
        for command in [
            "cd repo && cargo test",
            "env cargo test",
            "FOO=1 cargo test",
            "sudo cargo build",
            "git log --grep=cargo",
            "echo cargo test",
            "./node_modules/.bin/vitest run",
            "$HOME/.cargo/bin/cargo test",
            "/usr/bin/cargo test",
            "tinycorgi run -- cargo test",
        ] {
            assert_eq!(
                leading_shimmed_runner(command, &shims),
                None,
                "unexpected leading runner for {command}"
            );
        }
    }

    #[test]
    fn an_inherited_valid_lease_marks_the_shell_command_as_managed() {
        assert!(inherited_managed_lease(Some("tc_01J8Z9K4M2")));
        assert!(!inherited_managed_lease(Some("not a lease")));
        assert!(!inherited_managed_lease(Some("")));
        assert!(!inherited_managed_lease(None));
    }

    #[test]
    fn codex_unmanaged_decision_reports_the_resolved_executable() {
        let notice = UnmanagedRunner {
            runner: "cargo".to_string(),
            path: PathBuf::from("/usr/bin/cargo"),
        };
        let decision = codex_unmanaged_decision(&notice);
        let output = decision
            .get("hookSpecificOutput")
            .expect("hookSpecificOutput object");
        assert_eq!(output.get("hookEventName"), Some(&json!("PreToolUse")));
        let context = output
            .get("additionalContext")
            .and_then(Value::as_str)
            .expect("additionalContext string");
        assert!(context.contains("`cargo` resolves to `/usr/bin/cargo`"));
        assert!(context.contains("tinycorgi run -- cargo"));
        assert!(output.get("permissionDecision").is_none());
        assert!(output.get("updatedInput").is_none());
    }

    #[test]
    fn cursor_unmanaged_decision_allows_with_a_warning() {
        let notice = UnmanagedRunner {
            runner: "pytest".to_string(),
            path: PathBuf::from("/usr/bin/pytest"),
        };
        let decision = cursor_unmanaged_decision(&notice);
        assert_eq!(decision.get("continue"), Some(&json!(true)));
        assert_eq!(decision.get("permission"), Some(&json!("allow")));
        let user_message = decision
            .get("user_message")
            .and_then(Value::as_str)
            .expect("user_message string");
        assert!(user_message.contains("`pytest` resolves to `/usr/bin/pytest`"));
        assert!(user_message.contains("tinycorgi run -- pytest"));
        assert_eq!(decision.get("agent_message"), decision.get("user_message"));
        assert!(decision.get("updatedInput").is_none());
    }

    #[test]
    fn ordinary_commands_are_not_shim_bypasses() {
        let shims = default_shims();
        for command in [
            "cargo test --workspace",
            "npm test",
            "pytest -q",
            "go test ./...",
            "git status",
            "ls -la",
            "./node_modules/.bin/vitest run",
            "tinycorgi run -- cargo test",
        ] {
            assert_eq!(
                shim_bypass(command, &shims),
                None,
                "unexpected bypass for {command}"
            );
        }
    }

    #[test]
    fn absolute_shimmed_runner_paths_are_detected() {
        let shims = default_shims();
        for (command, expected) in [
            ("/usr/bin/cargo test", "/usr/bin/cargo"),
            (
                "/home/dev/.cargo/bin/cargo build",
                "/home/dev/.cargo/bin/cargo",
            ),
            ("~/.cargo/bin/cargo test", "~/.cargo/bin/cargo"),
            ("$HOME/.cargo/bin/cargo test", "$HOME/.cargo/bin/cargo"),
            (
                "cd repo && /usr/local/bin/pytest -x",
                "/usr/local/bin/pytest",
            ),
            ("C:\\tools\\go\\go.exe test ./...", "C:\\tools\\go\\go.exe"),
            ("\\\\server\\bin\\npm.cmd ci", "\\\\server\\bin\\npm.cmd"),
        ] {
            assert_eq!(
                shim_bypass(command, &shims).as_deref(),
                Some(expected),
                "missing bypass for {command}"
            );
        }
    }

    #[test]
    fn unconfigured_and_unshimmed_absolute_paths_are_ignored() {
        let mut config = HostConfig::default();
        config.shims.direct.retain(|name| name != "cargo");
        let shims = ShimSet::from_config(&config);
        assert_eq!(shim_bypass("/usr/bin/cargo test", &shims), None);
        assert_eq!(
            shim_bypass("/usr/bin/curl https://example.com", &shims),
            None
        );
    }

    #[test]
    fn python_is_only_guarded_when_its_shim_is_enabled() {
        let mut config = HostConfig::default();
        assert_eq!(
            shim_bypass("/usr/bin/python3 -m pytest", &ShimSet::from_config(&config)),
            None
        );
        config.shims.python = true;
        assert_eq!(
            shim_bypass("/usr/bin/python3 -m pytest", &ShimSet::from_config(&config)).as_deref(),
            Some("/usr/bin/python3")
        );
    }

    #[test]
    fn claude_decision_asks_and_never_rewrites_the_command() {
        let decision = claude_decision("/usr/bin/cargo");
        let output = decision
            .get("hookSpecificOutput")
            .expect("hookSpecificOutput object");
        assert_eq!(output.get("hookEventName"), Some(&json!("PreToolUse")));
        assert_eq!(output.get("permissionDecision"), Some(&json!("ask")));
        let reason = output
            .get("permissionDecisionReason")
            .and_then(Value::as_str)
            .expect("permissionDecisionReason string");
        assert!(reason.contains("/usr/bin/cargo"));
        assert!(reason.contains("tinycorgi run -- cargo"));
        assert!(output.get("updatedInput").is_none());
    }

    #[test]
    fn codex_decision_uses_supported_non_blocking_context() {
        let decision = codex_decision("/usr/bin/pytest");
        let output = decision
            .get("hookSpecificOutput")
            .expect("hookSpecificOutput object");
        assert!(output.get("additionalContext").is_some());
        assert!(output.get("permissionDecision").is_none());
        assert!(output.get("updatedInput").is_none());
    }

    #[test]
    fn cursor_decision_allows_unless_pressure_is_critical() {
        assert_eq!(
            cursor_decision(None, false),
            json!({ "continue": true, "permission": "allow" })
        );
        assert_eq!(
            cursor_decision(Some("/usr/bin/cargo"), false),
            json!({ "continue": true, "permission": "allow" })
        );
        let denied = cursor_decision(Some("/usr/bin/cargo"), true);
        assert_eq!(denied.get("permission"), Some(&json!("deny")));
        assert_eq!(denied.get("continue"), Some(&json!(true)));
        let message = denied
            .get("agent_message")
            .and_then(Value::as_str)
            .expect("agent_message string");
        assert!(message.contains("tinycorgi run -- cargo"));
        assert!(denied.get("updatedInput").is_none());
    }

    #[test]
    fn guard_input_accepts_claude_codex_and_cursor_payloads() {
        let claude = json!({
            "hook_event_name": "PreToolUse",
            "tool_name": "Bash",
            "tool_input": { "command": "cargo test" }
        });
        let codex = json!({
            "tool_name": "Bash",
            "tool_input": { "command": "pytest -q" }
        });
        let cursor = json!({ "command": "npm test", "cwd": "/repo" });
        for (payload, expected) in [
            (claude, "cargo test"),
            (codex, "pytest -q"),
            (cursor, "npm test"),
        ] {
            let input = GuardInput::parse(&payload).expect("parsed guard input");
            assert_eq!(input.command, expected);
            assert!(input.is_shell_tool());
        }
        assert!(GuardInput::parse(&json!({ "command": "" })).is_some());
        assert!(GuardInput::parse(&json!({ "tool_input": {} })).is_none());
    }

    #[test]
    fn cursor_deny_branch_reuses_the_scheduler_criticality_predicate() {
        // Documented here so the deny branch is tied to the shared scheduler predicate rather than
        // a hook-local threshold.
        let config = HostConfig::default();
        let critical = tinycorgi_core::scheduler::HostPressureSample {
            mem_total_mb: 8_192,
            mem_available_mb: 64,
            logical_cores: 4,
            psi_memory_some_avg10: None,
            psi_memory_full_avg10: None,
            windows_commit_pct: None,
            mac_pressure_level: Some(4),
        };
        assert!(critical.is_critical(&config.pressure, config.host.memory_reserve_mb));
    }
}

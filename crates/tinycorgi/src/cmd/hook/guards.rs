//! Guard hooks: fast ordinary-path passthrough and structured decisions for shim bypasses.
//!
//! Both guard commands stay cheap on the ordinary path: they read one JSON document from stdin,
//! look for an absolute runner invocation, and print nothing at all when the command would go
//! through the PATH shim anyway. A decision is produced only for a configured runner reached by
//! absolute path, which is the one ingress shape a shim cannot intercept. The hooks never rewrite
//! the command they were given (`updatedInput`), so the agent's shell is not silently changed.

use std::io::{IsTerminal, Read};
use std::time::Duration;

use serde_json::{Value, json};
use tinycorgi_core::ipc::send_and_recv;
use tinycorgi_core::platform::current_backend;
use tinycorgi_protocol::{ClientMsg, DaemonMsg, HostConfig};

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
         `tinycorgi run -- {runner} ...`."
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
    if !input.is_shell_tool() || !mentions_runner_candidate(&input.command) {
        return 0;
    }
    let Ok(config) = load_host_config(None) else {
        return 0;
    };
    if let Some(path) = shim_bypass(&input.command, &ShimSet::from_config(&config)) {
        println!("{}", codex_decision(&path));
    }
    0
}

/// Runs `tinycorgi hook cursor-before-shell`: warm the daemon for managed commands, then decide.
pub(super) async fn cursor_before_shell() -> anyhow::Result<i32> {
    let Some(input) = read_input().and_then(|raw| GuardInput::parse(&raw)) else {
        println!("{}", cursor_decision(None, false));
        return Ok(0);
    };
    let Ok(config) = load_host_config(None) else {
        println!("{}", cursor_decision(None, false));
        return Ok(0);
    };
    let shims = ShimSet::from_config(&config);
    if mentions_shimmed_runner(&input.command, &shims) {
        wake_daemon().await;
    }
    let Some(bypass) = shim_bypass(&input.command, &shims) else {
        println!("{}", cursor_decision(None, false));
        return Ok(0);
    };
    let critical = current_backend()
        .sample_host_pressure()
        .await
        .is_ok_and(|sample| sample.is_critical(&config.pressure, config.host.memory_reserve_mb));
    println!("{}", cursor_decision(Some(&bypass), critical));
    Ok(0)
}

/// Connects to the local daemon, starting it when allowed, and confirms it answers.
async fn wake_daemon() -> bool {
    let socket = resolve_socket_path(None);
    let allow_autostart = std::env::var_os("TINYCORGI_DISABLE_AUTOSTART").is_none_or(|v| v != "1");
    let Ok(Some(mut stream)) = tokio::time::timeout(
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
    use super::*;

    fn default_shims() -> ShimSet {
        ShimSet::from_config(&HostConfig::default())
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

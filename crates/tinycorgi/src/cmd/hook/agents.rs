//! Per-agent configuration locations and the lifecycle hook handlers `tinycorgi` installs.
//!
//! Formats follow each host's primary documentation: Claude Code settings hooks
//! (`~/.claude/settings.json`), Cursor `hooks.json` (`~/.cursor/hooks.json`, `version: 1`,
//! `beforeShellExecution`), and Codex lifecycle hooks (`$CODEX_HOME/hooks.json`, default
//! `~/.codex/hooks.json`). Every handler invokes this same `tinycorgi` binary, so the install never
//! depends on a shell script outside the product.

use std::path::{Path, PathBuf};

use clap::ValueEnum;
use serde_json::{Value, json};

/// Command string registered for Claude Code's `SessionStart` hook.
pub(super) const CLAUDE_SESSION_START: &str = "tinycorgi hook claude-session-start";
/// Command string registered for Claude Code's `PreToolUse` hook.
pub(super) const CLAUDE_PRE_TOOL_USE: &str = "tinycorgi hook claude-pre-tool-use";
/// Command string registered for Cursor's `beforeShellExecution` hook.
pub(super) const CURSOR_BEFORE_SHELL: &str = "tinycorgi hook cursor-before-shell";
/// Command string registered for Codex's `PreToolUse` hook.
pub(super) const CODEX_PRE_TOOL_USE: &str = "tinycorgi hook codex-pre-tool-use";

/// `--agent` selector, including the `all` shorthand.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum AgentArg {
    /// Claude Code user settings.
    Claude,
    /// Cursor user hooks.
    Cursor,
    /// `OpenAI` Codex user hooks plus MCP registration.
    Codex,
    /// Every supported agent, in declaration order.
    All,
}

impl AgentArg {
    /// Expands the selector into concrete agents.
    pub(super) const fn agents(self) -> &'static [Agent] {
        match self {
            Self::Claude => &[Agent::Claude],
            Self::Cursor => &[Agent::Cursor],
            Self::Codex => &[Agent::Codex],
            Self::All => &Agent::ALL,
        }
    }
}

/// One coding agent whose configuration `tinycorgi` can edit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Agent {
    /// Claude Code.
    Claude,
    /// Cursor.
    Cursor,
    /// `OpenAI` Codex.
    Codex,
}

impl Agent {
    /// All supported agents, used by `--agent all`.
    pub(super) const ALL: [Self; 3] = [Self::Claude, Self::Cursor, Self::Codex];

    /// Stable lowercase name used in reports.
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Cursor => "cursor",
            Self::Codex => "codex",
        }
    }
}

/// Wire layout of an agent's hook file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HookLayout {
    /// `{event: [{matcher, hooks: [handler]}]}` — Claude Code and Codex.
    MatcherGroups,
    /// `{event: [handler]}` — Cursor registers handlers directly, with an optional `matcher`.
    FlatHandlers,
}

/// Hook file layout used by `agent`.
pub(super) const fn hook_layout(agent: Agent) -> HookLayout {
    match agent {
        Agent::Claude | Agent::Codex => HookLayout::MatcherGroups,
        Agent::Cursor => HookLayout::FlatHandlers,
    }
}

/// One event/matcher/handler triple to merge into an agent hook file.
pub(super) struct HookSpec {
    /// Hook event name as the host spells it.
    pub(super) event: &'static str,
    /// Matcher group name; `None` attaches no matcher (matches everything).
    pub(super) matcher: Option<&'static str>,
    /// Handler command line.
    pub(super) command: &'static str,
    /// Handler timeout in seconds.
    pub(super) timeout_sec: u64,
}

/// Hooks installed for `agent`, in registration order.
pub(super) const fn hook_specs(agent: Agent) -> &'static [HookSpec] {
    match agent {
        Agent::Claude => &CLAUDE_SPECS,
        Agent::Cursor => &CURSOR_SPECS,
        Agent::Codex => &CODEX_SPECS,
    }
}

static CLAUDE_SPECS: [HookSpec; 2] = [
    HookSpec {
        event: "SessionStart",
        matcher: Some("startup|resume|clear|compact"),
        command: CLAUDE_SESSION_START,
        timeout_sec: 10,
    },
    HookSpec {
        event: "PreToolUse",
        // Claude Code routes shell commands through `Bash`, or `PowerShell` on Windows hosts
        // without Git Bash, so both tool names must match.
        matcher: Some("Bash|PowerShell"),
        command: CLAUDE_PRE_TOOL_USE,
        timeout_sec: 10,
    },
];

static CURSOR_SPECS: [HookSpec; 1] = [HookSpec {
    event: "beforeShellExecution",
    // Cursor matches the command string here, so a matcher would hide unrelated commands from
    // the daemon warm-up path.
    matcher: None,
    command: CURSOR_BEFORE_SHELL,
    timeout_sec: 10,
}];

static CODEX_SPECS: [HookSpec; 1] = [HookSpec {
    // Codex exposes no session environment file, so only the shell guard is registered.
    event: "PreToolUse",
    matcher: Some("Bash"),
    command: CODEX_PRE_TOOL_USE,
    timeout_sec: 10,
}];

/// Hook file path for `agent` under `root` (`$HOME` unless `--root` overrides it).
pub(super) fn hooks_path(agent: Agent, root: &Path) -> PathBuf {
    match agent {
        Agent::Claude => root.join(".claude").join("settings.json"),
        Agent::Cursor => root.join(".cursor").join("hooks.json"),
        Agent::Codex => root.join(".codex").join("hooks.json"),
    }
}

/// Codex `config.toml`, where the MCP server registration lives.
pub(super) fn codex_config_path(root: &Path) -> PathBuf {
    root.join(".codex").join("config.toml")
}

/// Document skeleton used when the hook file does not exist yet.
pub(super) fn empty_document(agent: Agent) -> Value {
    match agent {
        // Cursor validates `version` and blocks permission hooks when it is missing.
        Agent::Cursor => json!({ "version": 1 }),
        Agent::Claude | Agent::Codex => json!({}),
    }
}

/// Renders a handler object exactly as the host expects it.
pub(super) fn handler_value(spec: &HookSpec, layout: HookLayout) -> Value {
    match layout {
        // Claude Code and Codex require the handler type; Cursor defaults to a command hook.
        HookLayout::MatcherGroups => json!({
            "type": "command",
            "command": spec.command,
            "timeout": spec.timeout_sec,
        }),
        HookLayout::FlatHandlers => json!({
            "command": spec.command,
            "timeout": spec.timeout_sec,
        }),
    }
}

/// Managed Codex MCP registration appended to `config.toml`.
pub(super) const CODEX_MCP_BLOCK: &str = "\
# tinycorgi: managed MCP registration (remove with `tinycorgi hook uninstall --agent codex`)
[mcp_servers.tinycorgi]
command = \"tinycorgi\"
args = [\"mcp\"]
";

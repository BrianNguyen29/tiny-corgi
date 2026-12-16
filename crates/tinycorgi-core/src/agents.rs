//! Local launcher identities and supported setup paths. Detection is a hint, never authority.

/// Integration mechanism exposed by the CLI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Setup {
    /// Existing lifecycle hook installer.
    Hooks,
    /// Local MCP server in a JSON configuration file.
    Mcp(&'static str),
    /// Shell wrapper or PATH shims.
    Shell,
}

/// Stable agent name and executable aliases.
#[derive(Debug)]
pub struct Agent {
    /// CLI identifier.
    pub id: &'static str,
    /// Names to look up without executing programs.
    pub binaries: &'static [&'static str],
    /// How this host can be configured.
    pub setup: Setup,
}

const fn agent(id: &'static str, binaries: &'static [&'static str], setup: Setup) -> Agent {
    Agent {
        id,
        binaries,
        setup,
    }
}

/// Supported host profiles. An editor or multiplexer can host multiple independent sessions.
pub const AGENTS: &[Agent] = &[
    agent("claude", &["claude"], Setup::Hooks),
    agent("codex", &["codex"], Setup::Hooks),
    agent("cursor", &["cursor", "cursor-agent"], Setup::Hooks),
    agent("pi", &["pi"], Setup::Mcp(".pi/agent/mcp.json")),
    agent("grok", &["grok"], Setup::Shell),
    agent(
        "opencode",
        &["opencode"],
        Setup::Mcp(".config/opencode/opencode.json"),
    ),
    agent("gemini", &["gemini"], Setup::Mcp(".gemini/settings.json")),
    agent(
        "copilot",
        &["copilot"],
        Setup::Mcp(".copilot/mcp-config.json"),
    ),
    agent("vscode", &["code"], Setup::Mcp(".vscode/mcp.json")),
    agent("aider", &["aider"], Setup::Shell),
    agent("windsurf", &["windsurf"], Setup::Shell),
    agent("cline", &["cline"], Setup::Shell),
    agent("herdr", &["herdr"], Setup::Shell),
    agent("custom", &[], Setup::Shell),
];

impl Agent {
    /// Whether an executable is specific enough to group its descendants.
    #[must_use]
    pub fn detects_session(&self) -> bool {
        !matches!(self.id, "vscode" | "herdr" | "custom")
    }
}

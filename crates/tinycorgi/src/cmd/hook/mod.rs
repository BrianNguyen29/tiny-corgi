//! `tinycorgi hook ...`: opt-in lifecycle guardrails for coding agents.
//!
//! `install`/`uninstall` edit only the keys `tinycorgi` owns in each host's user configuration and
//! keep a `.bak` of the original bytes, so both directions are idempotent and reversible. The
//! dispatch subcommands (`claude-session-start`, `*-pre-tool-use`, `cursor-before-shell`) are what
//! those hook files invoke; each one reads a host event payload on stdin and stays fail-open.

mod agents;
mod guards;
mod json_edit;
mod session_start;

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use clap::{Args, Subcommand};

use self::agents::{Agent, AgentArg, CODEX_MCP_BLOCK};
use self::json_edit::FileOutcome;

/// Arguments for `tinycorgi hook`.
#[derive(Debug, Args)]
pub struct HookArgs {
    #[command(subcommand)]
    command: HookCommand,
}

#[derive(Debug, Subcommand)]
enum HookCommand {
    /// Install idempotent lifecycle hooks for a coding agent (user scope).
    Install {
        /// Agent to configure; `all` covers Claude Code, Cursor, and Codex.
        #[arg(long, value_enum)]
        agent: AgentArg,
        /// Configuration root to update (defaults to `$HOME`).
        #[arg(long)]
        root: Option<PathBuf>,
    },
    /// Remove the hooks and Codex MCP registration that `install` added.
    Uninstall {
        /// Agent to clean; `all` covers Claude Code, Cursor, and Codex.
        #[arg(long, value_enum)]
        agent: AgentArg,
        /// Configuration root to update (defaults to `$HOME`).
        #[arg(long)]
        root: Option<PathBuf>,
    },
    /// Claude Code `SessionStart` hook: writes `$CLAUDE_ENV_FILE` (reads the event on stdin).
    ClaudeSessionStart,
    /// Claude Code `PreToolUse` guard for shell tools (reads the event on stdin).
    ClaudePreToolUse,
    /// `OpenAI` Codex `PreToolUse` guard for shell tools (reads the event on stdin).
    CodexPreToolUse,
    /// Cursor `beforeShellExecution` guard (reads the event on stdin).
    CursorBeforeShell,
}

/// Dispatches one `tinycorgi hook` subcommand.
pub async fn execute(args: &HookArgs) -> anyhow::Result<i32> {
    match &args.command {
        HookCommand::Install { agent, root } => {
            install(*agent, &config_root(*agent, root.as_deref())?)
        }
        HookCommand::Uninstall { agent, root } => {
            uninstall(*agent, &config_root(*agent, root.as_deref())?)
        }
        HookCommand::ClaudeSessionStart => Ok(session_start::claude_session_start()),
        HookCommand::ClaudePreToolUse => Ok(guards::claude_pre_tool_use()),
        HookCommand::CodexPreToolUse => Ok(guards::codex_pre_tool_use()),
        HookCommand::CursorBeforeShell => guards::cursor_before_shell().await,
    }
}

pub(super) fn configure(name: &str, root: Option<&Path>, remove: bool) -> anyhow::Result<i32> {
    let agent = match name {
        "claude" => AgentArg::Claude,
        "codex" => AgentArg::Codex,
        "cursor" => AgentArg::Cursor,
        _ => bail!("unsupported hook target {name}"),
    };
    let root = config_root(agent, root)?;
    if remove {
        uninstall(agent, &root)
    } else {
        install(agent, &root)
    }
}

fn config_root(agent: AgentArg, explicit: Option<&Path>) -> anyhow::Result<PathBuf> {
    if let Some(root) = explicit {
        return Ok(root.to_path_buf());
    }
    let home = std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|value| !value.is_empty()));
    match home {
        Some(home) => Ok(PathBuf::from(home)),
        None => bail!(
            "no home directory found for `--agent {}`; pass --root <dir>",
            agent_name(agent)
        ),
    }
}

fn agent_name(agent: AgentArg) -> &'static str {
    match agent {
        AgentArg::Claude => "claude",
        AgentArg::Cursor => "cursor",
        AgentArg::Codex => "codex",
        AgentArg::All => "all",
    }
}

fn install(agent: AgentArg, root: &Path) -> anyhow::Result<i32> {
    for target in agent.agents() {
        let path = agents::hooks_path(*target, root);
        let outcome = json_edit::install(
            &path,
            agents::hook_specs(*target),
            agents::hook_layout(*target),
            agents::empty_document(*target),
        )
        .with_context(|| format!("install {} hooks", target.label()))?;
        report(*target, &path, outcome);
        if *target == Agent::Codex {
            let config = agents::codex_config_path(root);
            let outcome = install_codex_mcp(&config)?;
            report(*target, &config, outcome);
        }
    }
    println!(
        "[tinycorgi] PATH shims are separate: run `tinycorgi shim install` so the hook decisions \
         have a shim to point at"
    );
    Ok(0)
}

fn uninstall(agent: AgentArg, root: &Path) -> anyhow::Result<i32> {
    for target in agent.agents() {
        let path = agents::hooks_path(*target, root);
        let outcome = json_edit::uninstall(
            &path,
            agents::hook_specs(*target),
            agents::hook_layout(*target),
        )
        .with_context(|| format!("uninstall {} hooks", target.label()))?;
        report(*target, &path, outcome);
        if *target == Agent::Codex {
            let config = agents::codex_config_path(root);
            let outcome = uninstall_codex_mcp(&config)?;
            report(*target, &config, outcome);
        }
    }
    Ok(0)
}

fn report(agent: Agent, path: &Path, outcome: FileOutcome) {
    println!("{}\t{}\t{}", agent.label(), path.display(), outcome.label());
}

/// Registers `tinycorgi mcp` in Codex `config.toml` without touching any other table or comment.
fn install_codex_mcp(path: &Path) -> anyhow::Result<FileOutcome> {
    let existing = match fs::read_to_string(path) {
        Ok(text) => Some(text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
    };
    if let Some(text) = &existing {
        let document: toml::Table = toml::from_str(text)
            .with_context(|| format!("{} is not valid TOML", path.display()))?;
        if document
            .get("mcp_servers")
            .and_then(|servers| servers.get("tinycorgi"))
            .is_some()
        {
            return Ok(FileOutcome::Unchanged);
        }
        if document
            .get("mcp_servers")
            .is_some_and(|servers| !servers.is_table())
        {
            bail!("{} declares mcp_servers as a non-table", path.display());
        }
    }
    let mut rendered = existing.clone().unwrap_or_default();
    if !rendered.is_empty() {
        if !rendered.ends_with('\n') {
            rendered.push('\n');
        }
        if !rendered.ends_with("\n\n") {
            rendered.push('\n');
        }
    }
    rendered.push_str(CODEX_MCP_BLOCK);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    if let Some(text) = &existing {
        let backup = json_edit::backup_path(path);
        if !backup.exists() {
            fs::write(&backup, text).with_context(|| format!("write {}", backup.display()))?;
        }
    }
    fs::write(path, rendered).with_context(|| format!("write {}", path.display()))?;
    Ok(if existing.is_some() {
        FileOutcome::Updated
    } else {
        FileOutcome::Created
    })
}

/// Removes the managed Codex MCP block and restores the pre-install bytes when they still match.
fn uninstall_codex_mcp(path: &Path) -> anyhow::Result<FileOutcome> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(FileOutcome::Missing);
        }
        Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
    };
    let Some(stripped) = strip_codex_mcp_block(&text) else {
        return Ok(FileOutcome::Unchanged);
    };
    let backup = json_edit::backup_path(path);
    if let Ok(saved) = fs::read_to_string(&backup)
        && saved == stripped
    {
        fs::write(path, saved).with_context(|| format!("restore {}", path.display()))?;
        remove_if_present(&backup)?;
        return Ok(FileOutcome::Restored);
    }
    fs::write(path, stripped).with_context(|| format!("write {}", path.display()))?;
    Ok(FileOutcome::Removed)
}

/// Removes the block only when uninstalling it leaves the rest of the TOML unchanged.
fn strip_codex_mcp_block(text: &str) -> Option<String> {
    let (before, after) = text.split_once(CODEX_MCP_BLOCK)?;
    if !before.is_empty() && !before.ends_with('\n') {
        return None;
    }
    let before = before
        .strip_suffix("\n\n")
        .map_or_else(|| before.to_owned(), |clean| format!("{clean}\n"));
    let stripped = format!("{before}{after}");
    let mut expected: toml::Table = toml::from_str(text).ok()?;
    let servers = expected.get_mut("mcp_servers")?.as_table_mut()?;
    let entry = servers.get("tinycorgi")?.as_table()?;
    let managed: toml::Table = toml::from_str(CODEX_MCP_BLOCK).ok()?;
    if managed.get("mcp_servers")?.get("tinycorgi")?.as_table()? != entry {
        return None;
    }
    servers.remove("tinycorgi");
    if servers.is_empty() {
        expected.remove("mcp_servers");
    }
    let mut actual: toml::Table = toml::from_str(&stripped).ok()?;
    if actual
        .get("mcp_servers")
        .and_then(toml::Value::as_table)
        .is_some_and(toml::Table::is_empty)
    {
        actual.remove("mcp_servers");
    }
    (expected == actual).then_some(stripped)
}

fn remove_if_present(path: &Path) -> anyhow::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove {}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stripping_the_managed_block_restores_the_original_text() {
        let original = "model = \"gpt-5\"\n\n[profiles.fast]\nmodel = \"gpt-5-mini\"\n";
        let installed = format!("{original}\n{CODEX_MCP_BLOCK}");
        assert_eq!(strip_codex_mcp_block(&installed).as_deref(), Some(original));
    }

    #[test]
    fn stripping_leaves_a_file_without_the_marker_alone() {
        assert_eq!(strip_codex_mcp_block("model = \"o3\"\n"), None);
    }

    #[test]
    fn preserves_hand_edited_codex_registration_and_following_comments() {
        let edited = format!("{CODEX_MCP_BLOCK}startup_timeout_sec = 8\n");
        assert_eq!(strip_codex_mcp_block(&edited), None);
        let following = "# User profile\n[profiles.fast]\nmodel = \"o4\"\n";
        let installed = format!("{CODEX_MCP_BLOCK}{following}");
        assert_eq!(
            strip_codex_mcp_block(&installed).as_deref(),
            Some(following)
        );
    }

    #[test]
    fn managed_block_keeps_following_tables() {
        let original = "model = \"o3\"\n";
        let installed = format!("{original}\n{CODEX_MCP_BLOCK}\n[profiles.fast]\nmodel = \"o4\"\n");
        assert_eq!(
            strip_codex_mcp_block(&installed).as_deref(),
            Some("model = \"o3\"\n\n[profiles.fast]\nmodel = \"o4\"\n")
        );
    }
}

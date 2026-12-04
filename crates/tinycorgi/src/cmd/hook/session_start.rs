//! Claude Code `SessionStart` hook: one canonical session id plus session-scoped PATH shims.
//!
//! Claude Code exposes `$CLAUDE_ENV_FILE` while a `SessionStart` hook runs and sources that file
//! before every Bash command of the session. Writing the shim directory and the canonical
//! `TINYCORGI_SESSION` there reaches non-interactive shells that never read `~/.bashrc`, without
//! touching any shell profile or rewriting a command. The hook is fail-open: a missing environment
//! file, unreadable input, or write error leaves the session untouched and reports on stderr only.

use std::path::{Path, PathBuf};

use anyhow::Context;
use serde_json::Value;

use super::agents::CLAUDE_SESSION_START;
use super::guards::read_input;
use crate::cmd::doctor::default_shim_dir;

/// Environment variable Claude Code points at its per-session environment file.
const CLAUDE_ENV_FILE: &str = "CLAUDE_ENV_FILE";
/// First line of the block this hook maintains inside `$CLAUDE_ENV_FILE`.
const BLOCK_MARKER: &str = "# tinycorgi: session PATH shims and session identity";
/// Protocol limit for `SessionId`, which the value must satisfy before the daemon sees it.
const MAX_SESSION_ID_BYTES: usize = 128;

/// Runs `tinycorgi hook claude-session-start`.
pub(super) fn claude_session_start() -> i32 {
    let Some(path) = env_file() else {
        eprintln!(
            "[tinycorgi] {CLAUDE_ENV_FILE} is not set; skipping session hooks (installed as \
             `{CLAUDE_SESSION_START}`)"
        );
        return 0;
    };
    let session = session_id(read_input().as_ref());
    let Some(shim_dir) = default_shim_dir() else {
        eprintln!("[tinycorgi] cannot resolve the shim directory; skipping session hooks");
        return 0;
    };
    if let Err(error) = update_env_file(&path, &shim_dir, &session) {
        eprintln!("[tinycorgi] claude-session-start: {error:#}");
    }
    0
}

fn env_file() -> Option<PathBuf> {
    std::env::var_os(CLAUDE_ENV_FILE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Canonical session id for this Claude Code session.
pub(super) fn session_id(input: Option<&Value>) -> String {
    let raw = input
        .and_then(|value| value.get("session_id"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty());
    match raw {
        Some(value) => sanitize_session_id(value),
        None => sanitize_session_id(&format!(
            "{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs())
        )),
    }
}

/// Builds `claude-<id>` from Claude Code's session id, keeping it inside `SessionId` rules.
fn sanitize_session_id(raw: &str) -> String {
    let prefix = "claude-";
    let mut id = String::with_capacity(prefix.len() + raw.len());
    id.push_str(prefix);
    for character in raw.chars() {
        let mapped = if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
            character
        } else {
            '-'
        };
        id.push(mapped);
    }
    if id.len() > MAX_SESSION_ID_BYTES {
        id.truncate(MAX_SESSION_ID_BYTES);
    }
    id
}

/// Renders the shim directory as a shell value fragment: `$HOME`-relative when possible, escaped
/// absolute otherwise. The caller drops it inside a double-quoted assignment.
fn path_fragment(shim_dir: &Path) -> String {
    if let Some(home) = home_dir()
        && let Ok(relative) = shim_dir.strip_prefix(&home)
    {
        let relative = relative
            .components()
            .map(|component| component.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/");
        if relative.is_empty() {
            return "$HOME".to_string();
        }
        return format!("$HOME/{}", escape_double_quoted(&relative));
    }
    escape_double_quoted(&shim_dir.to_string_lossy())
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|value| !value.is_empty()))
        .map(PathBuf::from)
}

/// Escapes the characters that are special inside a double-quoted shell string.
fn escape_double_quoted(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        if matches!(character, '"' | '$' | '`' | '\\') {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    escaped
}

/// Rewrites `$CLAUDE_ENV_FILE` with exactly one tinycorgi block, preserving every other line.
fn update_env_file(path: &Path, shim_dir: &Path, session: &str) -> anyhow::Result<()> {
    let existing = match std::fs::read(path) {
        Ok(bytes) => Some(
            String::from_utf8(bytes)
                .with_context(|| format!("{} is not valid UTF-8", path.display()))?,
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
    };
    let mut kept: Vec<&str> = Vec::new();
    let mut lines = existing.as_deref().unwrap_or_default().lines().peekable();
    while let Some(line) = lines.next() {
        if line == BLOCK_MARKER {
            // Our marker owns only the exports directly below it, whatever shim directory the
            // previous run used; every other line in this file belongs to another hook.
            while lines.peek().is_some_and(|next| is_our_export(next)) {
                let _ = lines.next();
            }
            continue;
        }
        if !is_our_export(line) {
            kept.push(line);
        }
    }
    while kept.last().is_some_and(|line| line.trim().is_empty()) {
        kept.pop();
    }
    kept.push(BLOCK_MARKER);
    let fragment = path_fragment(shim_dir);
    let path_line = format!("export PATH=\"{fragment}:$PATH\"");
    kept.push(&path_line);
    let session_line = format!("export TINYCORGI_SESSION=\"{session}\"");
    kept.push(&session_line);
    let mut rendered = kept.join("\n");
    rendered.push('\n');
    if existing.as_deref() == Some(rendered.as_str()) {
        return Ok(());
    }
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    std::fs::write(path, rendered).with_context(|| format!("write {}", path.display()))
}

/// Exports this hook writes: the session-scoped PATH prepend and the canonical session id.
fn is_our_export(line: &str) -> bool {
    line.starts_with("export TINYCORGI_SESSION=\"")
        || (line.starts_with("export PATH=\"") && line.ends_with(":$PATH\""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn session_id_is_prefixed_and_sanitized() {
        let input = json!({ "session_id": "0f9a 8e/../x", "hook_event_name": "SessionStart" });
        assert_eq!(session_id(Some(&input)), "claude-0f9a-8e-..-x");
    }

    #[test]
    fn session_id_without_payload_stays_valid() {
        let id = session_id(None);
        assert!(id.starts_with("claude-"));
        assert!(!id.contains(char::is_whitespace));
        assert!(id.len() <= MAX_SESSION_ID_BYTES);
        tinycorgi_protocol::SessionId::try_new(id).expect("valid SessionId");
    }

    #[test]
    fn long_session_ids_are_truncated_to_the_protocol_limit() {
        let raw = "a".repeat(400);
        let id = sanitize_session_id(&raw);
        assert_eq!(id.len(), MAX_SESSION_ID_BYTES);
        tinycorgi_protocol::SessionId::try_new(id).expect("valid SessionId");
    }

    #[test]
    fn shim_directory_under_home_is_home_relative() {
        let home = home_dir().expect("home directory");
        let fragment = path_fragment(&home.join(".tinycorgi").join("shims"));
        assert_eq!(fragment, "$HOME/.tinycorgi/shims");
    }

    #[test]
    fn absolute_shim_directory_is_quoted_for_the_shell() {
        let fragment = path_fragment(Path::new("/opt/tiny corgi/shims"));
        assert_eq!(fragment, "/opt/tiny corgi/shims");
        let line = format!("export PATH=\"{fragment}:$PATH\"");
        assert_eq!(line, "export PATH=\"/opt/tiny corgi/shims:$PATH\"");
    }

    #[test]
    fn rewriting_preserves_other_lines_and_stays_idempotent() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let env_file = dir.path().join("claude-env.sh");
        std::fs::write(&env_file, "export NODE_ENV=production\n").expect("seed env file");
        let shim = dir.path().join("shims");
        update_env_file(&env_file, &shim, "claude-session-1").expect("first write");
        let first = std::fs::read_to_string(&env_file).expect("read back");
        assert!(first.starts_with("export NODE_ENV=production\n"));
        assert!(first.contains("export PATH=\""));
        assert!(first.contains(":$PATH\""));
        assert!(first.contains("export TINYCORGI_SESSION=\"claude-session-1\""));
        update_env_file(&env_file, &shim, "claude-session-1").expect("second write");
        assert_eq!(
            std::fs::read_to_string(&env_file).expect("read back"),
            first
        );
        update_env_file(&env_file, &shim, "claude-session-2").expect("session change");
        let updated = std::fs::read_to_string(&env_file).expect("read back");
        assert!(updated.contains("export TINYCORGI_SESSION=\"claude-session-2\""));
        assert_eq!(updated.matches("export TINYCORGI_SESSION=").count(), 1);
        assert_eq!(updated.matches(":$PATH\"").count(), 1);
    }
}

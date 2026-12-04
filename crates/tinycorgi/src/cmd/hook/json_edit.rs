//! Idempotent JSON hook-file merging with `.bak` backups and exact restoration.
//!
//! Install merges only the handlers `tinycorgi` registers and leaves every other key, event,
//! matcher group, and handler of the user's file untouched. A second install is byte-identical, so
//! the file is not rewritten. Uninstall removes only our handlers, and when the result matches the
//! pre-install backup it restores those exact bytes, so formatting and key order come back too.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use serde_json::{Map, Value};

use super::agents::{HookLayout, HookSpec, handler_value};

/// What an install or uninstall did to one file, for CLI reporting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FileOutcome {
    /// The file did not exist and was created.
    Created,
    /// Existing content was extended.
    Updated,
    /// No change was needed.
    Unchanged,
    /// The file did not exist, so there was nothing to change.
    Missing,
    /// Our handlers were removed and the original bytes were restored from the backup.
    Restored,
    /// Our handlers were removed from a file that had no usable backup.
    Removed,
}

impl FileOutcome {
    /// Stable lowercase label used in CLI reports.
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Updated => "updated",
            Self::Unchanged => "unchanged",
            Self::Missing => "missing",
            Self::Restored => "restored",
            Self::Removed => "removed",
        }
    }
}

/// Backup path holding the pre-install bytes of `path`.
pub(super) fn backup_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".bak");
    path.with_file_name(name)
}

/// Adds every spec handler that is not already registered, creating files as needed.
pub(super) fn install(
    path: &Path,
    specs: &[HookSpec],
    layout: HookLayout,
    defaults: Value,
) -> anyhow::Result<FileOutcome> {
    let original = match fs::read(path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
    };
    let existed = original.is_some();
    let mut document = match &original {
        Some(bytes) => parse_document(path, bytes)?,
        None => defaults,
    };
    let mut changed = false;
    for spec in specs {
        changed = merge_hook(&mut document, spec, layout) || changed;
    }
    if !changed {
        return Ok(FileOutcome::Unchanged);
    }
    if let Some(bytes) = original {
        let backup = backup_path(path);
        if !backup.exists() {
            fs::write(&backup, &bytes).with_context(|| format!("write {}", backup.display()))?;
        }
    }
    write_document(path, &document)?;
    Ok(if existed {
        FileOutcome::Updated
    } else {
        FileOutcome::Created
    })
}

/// Removes every handler whose command appears in `specs`, restoring the backup when it matches.
pub(super) fn uninstall(
    path: &Path,
    specs: &[HookSpec],
    layout: HookLayout,
) -> anyhow::Result<FileOutcome> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(FileOutcome::Missing);
        }
        Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
    };
    let mut document = parse_document(path, &bytes)?;
    let commands: Vec<&str> = specs.iter().map(|spec| spec.command).collect();
    if !remove_hooks(&mut document, &commands, layout) {
        return Ok(FileOutcome::Unchanged);
    }
    let backup = backup_path(path);
    if let Ok(saved) = fs::read(&backup)
        && parse_document(&backup, &saved)? == document
    {
        fs::write(path, &saved).with_context(|| format!("restore {}", path.display()))?;
        remove_file_if_present(&backup)?;
        return Ok(FileOutcome::Restored);
    }
    if document.as_object().is_some_and(Map::is_empty) {
        remove_file_if_present(path)?;
        return Ok(FileOutcome::Removed);
    }
    write_document(path, &document)?;
    Ok(FileOutcome::Removed)
}

fn remove_file_if_present(path: &Path) -> anyhow::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove {}", path.display())),
    }
}

fn parse_document(path: &Path, bytes: &[u8]) -> anyhow::Result<Value> {
    let text = std::str::from_utf8(bytes)
        .with_context(|| format!("{} is not valid UTF-8", path.display()))?;
    if text.trim().is_empty() {
        return Ok(Value::Object(Map::new()));
    }
    let value: Value = serde_json::from_str(text).with_context(|| {
        format!(
            "{} is not valid JSON; refusing to modify it",
            path.display()
        )
    })?;
    if !value.is_object() {
        bail!(
            "{} must contain a JSON object to hold hooks",
            path.display()
        );
    }
    Ok(value)
}

fn write_document(path: &Path, document: &Value) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let mut text = serde_json::to_string_pretty(document)
        .with_context(|| format!("serialize {}", path.display()))?;
    text.push('\n');
    fs::write(path, text).with_context(|| format!("write {}", path.display()))
}

/// Registers one handler. Returns `true` when the document changed.
fn merge_hook(document: &mut Value, spec: &HookSpec, layout: HookLayout) -> bool {
    let Some(root) = document.as_object_mut() else {
        return false;
    };
    let hooks = root
        .entry("hooks")
        .or_insert_with(|| Value::Object(Map::new()));
    let Some(hooks) = hooks.as_object_mut() else {
        return false;
    };
    let groups = hooks
        .entry(spec.event)
        .or_insert_with(|| Value::Array(Vec::new()));
    let Some(groups) = groups.as_array_mut() else {
        return false;
    };
    if groups
        .iter()
        .any(|entry| entry_has_command(entry, spec.command))
    {
        return false;
    }
    match layout {
        HookLayout::FlatHandlers => groups.push(handler_value(spec, layout)),
        HookLayout::MatcherGroups => {
            let matcher = spec.matcher;
            let existing_group = groups.iter_mut().find(|group| {
                let Some(object) = group.as_object() else {
                    return false;
                };
                let group_matcher = object.get("matcher").and_then(Value::as_str);
                group_matcher == matcher && object.get("hooks").is_some_and(Value::is_array)
            });
            if let Some(group) = existing_group {
                let Some(handlers) = group.get_mut("hooks").and_then(Value::as_array_mut) else {
                    return false;
                };
                handlers.push(handler_value(spec, layout));
            } else {
                let mut group = Map::new();
                if let Some(matcher) = matcher {
                    group.insert("matcher".to_string(), Value::String(matcher.to_string()));
                }
                group.insert(
                    "hooks".to_string(),
                    Value::Array(vec![handler_value(spec, layout)]),
                );
                groups.push(Value::Object(group));
            }
        }
    }
    true
}

/// Removes every handler whose command is listed. Returns `true` when the document changed.
fn remove_hooks(document: &mut Value, commands: &[&str], layout: HookLayout) -> bool {
    let Some(hooks) = document.get_mut("hooks").and_then(Value::as_object_mut) else {
        return false;
    };
    let mut changed = false;
    let mut empty_events = Vec::new();
    for (event, entries) in hooks.iter_mut() {
        let Some(entries) = entries.as_array_mut() else {
            continue;
        };
        match layout {
            HookLayout::FlatHandlers => {
                let before = entries.len();
                entries.retain(|entry| !is_owned(entry, commands));
                changed |= entries.len() != before;
            }
            HookLayout::MatcherGroups => {
                let mut kept = Vec::with_capacity(entries.len());
                for mut group in entries.drain(..) {
                    let Some(handlers) = group.get_mut("hooks").and_then(Value::as_array_mut)
                    else {
                        kept.push(group);
                        continue;
                    };
                    let before = handlers.len();
                    handlers.retain(|handler| !is_owned(handler, commands));
                    if handlers.len() != before {
                        changed = true;
                        if handlers.is_empty() {
                            // The group existed only for our handler.
                            continue;
                        }
                    }
                    kept.push(group);
                }
                *entries = kept;
            }
        }
        if entries.is_empty() {
            empty_events.push(event.clone());
        }
    }
    for event in empty_events {
        hooks.remove(&event);
    }
    if hooks.is_empty()
        && let Some(root) = document.as_object_mut()
    {
        root.remove("hooks");
    }
    changed
}

/// Whether this entry is a handler `tinycorgi` installed, identified by its exact command.
fn is_owned(entry: &Value, commands: &[&str]) -> bool {
    entry
        .get("command")
        .and_then(Value::as_str)
        .is_some_and(|command| commands.contains(&command))
}

/// Whether an event entry already registers `command`, in either hook-file layout: a flat handler
/// (Cursor) or a matcher group holding a `hooks` array (Claude Code and Codex).
fn entry_has_command(entry: &Value, command: &str) -> bool {
    if entry.get("command").and_then(Value::as_str) == Some(command) {
        return true;
    }
    entry
        .get("hooks")
        .and_then(Value::as_array)
        .is_some_and(|handlers| {
            handlers
                .iter()
                .any(|handler| handler.get("command").and_then(Value::as_str) == Some(command))
        })
}

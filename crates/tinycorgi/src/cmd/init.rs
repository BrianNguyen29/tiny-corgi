//! `tinycorgi init --vscode`: workspace tasks that route heavy commands through `tinycorgi run`.
//!
//! The generated `.vscode/tasks.json` only adds task entries. Existing tasks keep their
//! `problemMatcher`, `args`, `env`, `cwd`, `options`, and grouping untouched, so the Problems panel
//! still maps compiler and test output per workspace. Every generated command invokes the same
//! production binary (`tinycorgi run -- <command>`), and a second run changes nothing.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use clap::Args;
use serde_json::{Map, Value, json};

/// VS Code task schema version written when the file is created.
const TASKS_VERSION: &str = "2.0.0";
/// Workspace-relative directory holding VS Code settings.
const VSCODE_DIR: &str = ".vscode";
/// Workspace-relative task file.
const TASKS_FILE: &str = "tasks.json";

/// One generated task: its label, runner command, and Problems-panel matcher.
struct TaskTemplate {
    label: &'static str,
    command: &'static str,
    problem_matcher: &'static str,
    group: &'static str,
}

const CARGO: TaskTemplate = TaskTemplate {
    label: "tinycorgi: cargo test",
    command: "tinycorgi run -- cargo test",
    problem_matcher: "$rustc",
    group: "test",
};

const NPM: TaskTemplate = TaskTemplate {
    label: "tinycorgi: npm test",
    command: "tinycorgi run -- npm test",
    problem_matcher: "$tsc",
    group: "test",
};

const PYTEST: TaskTemplate = TaskTemplate {
    label: "tinycorgi: pytest",
    command: "tinycorgi run -- pytest",
    problem_matcher: "$pytest",
    group: "test",
};

const GO: TaskTemplate = TaskTemplate {
    label: "tinycorgi: go test",
    command: "tinycorgi run -- go test ./...",
    problem_matcher: "$go",
    group: "test",
};

/// Arguments for `tinycorgi init`.
#[derive(Debug, Args)]
pub struct InitArgs {
    /// Generate `.vscode/tasks.json` entries that run through `tinycorgi run`.
    #[arg(long)]
    vscode: bool,
    /// Workspace root to inspect (defaults to the current directory).
    #[arg(long)]
    root: Option<PathBuf>,
}

/// Writes the VS Code task file for the detected runners.
pub fn execute(args: &InitArgs) -> anyhow::Result<i32> {
    if !args.vscode {
        bail!("`tinycorgi init` currently only supports `--vscode`");
    }
    let root = match &args.root {
        Some(root) => root.clone(),
        None => std::env::current_dir().context("resolve current directory")?,
    };
    let templates = detect_tasks(&root);
    if templates.is_empty() {
        bail!(
            "no Cargo.toml, package.json, pytest, or go.mod found in {}; nothing to wrap",
            root.display()
        );
    }
    let path = root.join(VSCODE_DIR).join(TASKS_FILE);
    let mut document = read_tasks(&path)?;
    let added = merge_tasks(&mut document, &templates)?;
    if added == 0 {
        println!("{}\tunchanged", path.display());
        return Ok(0);
    }
    write_tasks(&path, &document)?;
    println!("{}\tupdated (+{added})", path.display());
    Ok(0)
}

/// Selects task templates for the runners this workspace actually uses.
fn detect_tasks(root: &Path) -> Vec<&'static TaskTemplate> {
    let mut templates = Vec::new();
    if root.join("Cargo.toml").is_file() {
        templates.push(&CARGO);
    }
    if root.join("package.json").is_file() {
        templates.push(&NPM);
    }
    if [
        "pyproject.toml",
        "setup.cfg",
        "setup.py",
        "pytest.ini",
        "tox.ini",
    ]
    .iter()
    .any(|marker| root.join(marker).is_file())
    {
        templates.push(&PYTEST);
    }
    if root.join("go.mod").is_file() {
        templates.push(&GO);
    }
    templates
}

fn read_tasks(path: &Path) -> anyhow::Result<Value> {
    match fs::read_to_string(path) {
        Ok(text) if text.trim().is_empty() => Ok(json!({
            "version": TASKS_VERSION,
            "tasks": [],
        })),
        Ok(text) => {
            // VS Code's own templates may carry JSONC comments. Rewriting such a file would drop
            // them, so refuse and let the user move the comment out first.
            let document: Value = serde_json::from_str(&text).with_context(|| {
                format!(
                    "{} is not plain JSON (comments are not supported); refusing to modify it",
                    path.display()
                )
            })?;
            if !document.is_object() {
                bail!("{} must contain a JSON object", path.display());
            }
            Ok(document)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(json!({
            "version": TASKS_VERSION,
            "tasks": [],
        })),
        Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
    }
}

/// Appends only labels the workspace does not define yet; returns how many tasks were added.
fn merge_tasks(document: &mut Value, templates: &[&TaskTemplate]) -> anyhow::Result<usize> {
    let Some(root) = document.as_object_mut() else {
        bail!("tasks.json must contain a JSON object");
    };
    if !root.contains_key("version") {
        root.insert(
            "version".to_string(),
            Value::String(TASKS_VERSION.to_string()),
        );
    }
    let tasks = root
        .entry("tasks")
        .or_insert_with(|| Value::Array(Vec::new()));
    let Some(tasks) = tasks.as_array_mut() else {
        bail!("tasks.json `tasks` must be an array");
    };
    let mut added = 0;
    for template in templates {
        let exists = tasks
            .iter()
            .any(|task| task.get("label").and_then(Value::as_str) == Some(template.label));
        if exists {
            continue;
        }
        tasks.push(task_value(template));
        added += 1;
    }
    Ok(added)
}

fn task_value(template: &TaskTemplate) -> Value {
    let mut task = Map::new();
    task.insert("label".to_string(), json!(template.label));
    task.insert("type".to_string(), json!("shell"));
    task.insert("command".to_string(), json!(template.command));
    task.insert(
        "group".to_string(),
        json!({ "kind": template.group, "isDefault": false }),
    );
    task.insert(
        "problemMatcher".to_string(),
        json!([template.problem_matcher]),
    );
    task.insert(
        "detail".to_string(),
        json!("Wrapped in tinycorgi run by `tinycorgi init --vscode`"),
    );
    Value::Object(task)
}

fn write_tasks(path: &Path, document: &Value) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let mut text = serde_json::to_string_pretty(document)
        .with_context(|| format!("serialize {}", path.display()))?;
    text.push('\n');
    fs::write(path, text).with_context(|| format!("write {}", path.display()))
}

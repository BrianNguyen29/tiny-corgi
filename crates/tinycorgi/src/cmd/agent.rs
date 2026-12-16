//! Inspect launcher availability and configure integrations on explicit request.
use super::{doctor, hook, shim, status};
use anyhow::{Context, ensure};
use clap::{Args, Subcommand};
use serde_json::{Value, json};
use std::io::Write;
use std::path::{Path, PathBuf};
use tinycorgi_core::agents::{AGENTS, Agent, Setup};
use tinycorgi_core::session::resolve_session;
use tinycorgi_protocol::SessionId;

#[derive(Debug, Args)]
pub struct AgentArgs {
    #[command(subcommand)]
    command: Action,
    /// Print machine-readable inspection results.
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Debug, Subcommand)]
enum Action {
    /// List integration profiles.
    List,
    /// Find launchers on PATH without running them.
    Detect,
    /// Inspect launcher, shims, daemon and session.
    Doctor(Inspect),
    /// Require an active managed lease in this session.
    Verify(Inspect),
    /// Install hooks or a local MCP entry.
    Setup(Edit),
    /// Remove matching integration entries.
    Remove(Edit),
}
#[derive(Debug, Args)]
struct Inspect {
    agent: String,
    #[arg(long)]
    session: Option<SessionId>,
    #[arg(long)]
    socket: Option<PathBuf>,
}
#[derive(Debug, Args)]
struct Edit {
    agent: String,
    /// Home directory override. Required workspace directory for VS Code.
    #[arg(long)]
    root: Option<PathBuf>,
    /// Show the target without writing files.
    #[arg(long)]
    dry_run: bool,
}
fn profile(name: &str) -> anyhow::Result<&'static Agent> {
    AGENTS
        .iter()
        .find(|agent| agent.id == name)
        .context("unknown profile, see `tinycorgi agent list`")
}
fn method(agent: &Agent) -> &'static str {
    match agent.setup {
        Setup::Hooks => "hooks",
        Setup::Mcp(_) => "mcp",
        Setup::Shell => "shell",
    }
}
fn launcher(agent: &Agent, paths: &[PathBuf]) -> Option<PathBuf> {
    agent
        .binaries
        .iter()
        .find_map(|name| shim::first_runner_on_path(name, paths))
}
pub async fn execute(args: AgentArgs) -> anyhow::Result<i32> {
    let paths = doctor::path_directories();
    match &args.command {
        Action::List | Action::Detect => {
            let detect = matches!(args.command, Action::Detect);
            let mut rows = Vec::new();
            for agent in AGENTS {
                let path = detect.then(|| launcher(agent, &paths)).flatten();
                let mut row = json!({"agent":agent.id,"method":method(agent),"binaries":agent.binaries,"session_detection":agent.detects_session()});
                if detect {
                    row["executable"] = json!(path);
                }
                if !args.json {
                    let detail = if detect {
                        path.map_or_else(|| "—".into(), |p| p.display().to_string())
                    } else {
                        agent.binaries.join(", ")
                    };
                    println!("{:<12} {:<8} {detail}", agent.id, method(agent));
                }
                rows.push(row);
            }
            if args.json {
                println!("{}", json!(rows));
            }
            Ok(0)
        }
        Action::Setup(edit) | Action::Remove(edit) => {
            ensure!(
                !args.json,
                "--json applies to list, detect, doctor and verify"
            );
            configure(edit, matches!(&args.command, Action::Remove(_)))
        }
        Action::Doctor(check) | Action::Verify(check) => {
            let agent = profile(&check.agent)?;
            let executable = launcher(agent, &paths);
            let session = if let Some(id) = &check.session {
                id.clone()
            } else {
                let cwd = std::env::current_dir()?;
                tokio::task::spawn_blocking(move || resolve_session(&cwd)).await?
            };
            let shims: Vec<_> = shim::shim_names()
                .filter(|name| {
                    shim::first_runner_on_path(name, &paths).is_some_and(|p| shim::owned_shim(&p))
                })
                .collect();
            let result = status::snapshot(check.socket.as_deref(), Some(session.to_string())).await;
            let leases: Vec<_> = result
                .iter()
                .flat_map(|s| &s.running)
                .filter(|job| job.session_id == session && job.cleanup.is_none())
                .map(|job| job.lease_id.as_str())
                .collect();
            let error = result.as_ref().err().map(ToString::to_string);
            let observed = !leases.is_empty();
            if args.json {
                println!(
                    "{}",
                    json!({"agent":agent.id,"method":method(agent),"executable":executable,"shims":shims,"session":session,"daemon_error":error,"leases":leases,"session_verified":observed})
                );
            } else {
                println!(
                    "{} · {} · {}",
                    agent.id,
                    method(agent),
                    executable.map_or_else(
                        || "launcher absent from PATH".into(),
                        |p| p.display().to_string()
                    )
                );
                println!(
                    "Shims  {}\nSession  {session}",
                    if shims.is_empty() {
                        "—".to_owned()
                    } else {
                        shims.join(", ")
                    }
                );
                if let Some(error) = error {
                    println!("Daemon unavailable · {error}");
                } else if observed {
                    println!("Active leases  {}", leases.join(", "));
                } else {
                    println!(
                        "Daemon connected · run a managed command in this session and retry while active"
                    );
                }
            }
            Ok(
                if result.is_err() || (matches!(&args.command, Action::Verify(_)) && !observed) {
                    3
                } else {
                    0
                },
            )
        }
    }
}
fn configure(edit: &Edit, remove: bool) -> anyhow::Result<i32> {
    let agent = profile(&edit.agent)?;
    let action = if remove { "remove" } else { "setup" };
    match agent.setup {
        Setup::Hooks if !edit.dry_run => {
            return hook::configure(agent.id, edit.root.as_deref(), remove);
        }
        Setup::Hooks => println!(
            "{action} {} hooks under {}",
            agent.id,
            edit.root
                .as_deref()
                .map_or_else(|| "user home".to_string(), |p| p.display().to_string())
        ),
        Setup::Shell if agent.id == "grok" => println!(
            "Manual MCP setup: grok mcp add --scope user tinycorgi -- /absolute/path/to/tinycorgi mcp\nRemove via the Grok MCP manager."
        ),
        Setup::Shell => println!(
            "Use `tinycorgi run -- <command>` or `tinycorgi shim install`. Set TINYCORGI_SESSION per pane. No profile files managed."
        ),
        Setup::Mcp(relative) => {
            ensure!(
                agent.id != "vscode" || edit.root.is_some(),
                "supply --root <workspace> for VS Code"
            );
            let path = edit
                .root
                .clone()
                .or_else(std::env::home_dir)
                .context("supply --root <home>")?
                .join(relative);
            let changed = edit_mcp(&path, agent.id, remove, edit.dry_run)
                .with_context(|| format!("inspect {}", path.display()))?;
            let outcome = if !changed {
                "unchanged"
            } else if edit.dry_run {
                "preview"
            } else {
                "updated"
            };
            println!("{action} · {outcome} · {}", path.display());
        }
    }
    Ok(0)
}
fn edit_mcp(path: &Path, id: &str, remove: bool, preview: bool) -> anyhow::Result<bool> {
    let (key, entry) = match id {
        "opencode" => ("mcp", json!({"type":"local","command":["tinycorgi","mcp"]})),
        "vscode" => (
            "servers",
            json!({"type":"stdio","command":"tinycorgi","args":["mcp"]}),
        ),
        "copilot" => (
            "mcpServers",
            json!({"type":"local","command":"tinycorgi","args":["mcp"],"tools":["*"]}),
        ),
        _ => ("mcpServers", json!({"command":"tinycorgi","args":["mcp"]})),
    };
    ensure!(!path.is_symlink(), "refusing to replace symlink");
    let original = match std::fs::read(path) {
        Ok(bytes) => Some(bytes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let mut document: Value = match &original {
        Some(bytes) => serde_json::from_slice(bytes)?,
        None => json!({}),
    };
    let servers = document
        .as_object_mut()
        .context("expected JSON object")?
        .entry(key)
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .context("expected server map")?;
    if let Some(existing) = servers.get("tinycorgi") {
        ensure!(
            existing == &entry,
            "existing tinycorgi entry differs, edit manually"
        );
        if !remove {
            return Ok(false);
        }
        servers.remove("tinycorgi");
    } else if remove {
        return Ok(false);
    } else {
        servers.insert("tinycorgi".into(), entry);
    }
    if !preview {
        let parent = path.parent().context("missing parent")?;
        std::fs::create_dir_all(parent)?;
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        serde_json::to_writer_pretty(&mut file, &document)?;
        writeln!(file)?;
        file.as_file().sync_all()?;
        if let Some(bytes) = original {
            ensure!(
                std::fs::read(path)? == bytes,
                "configuration changed, retry"
            );
            file.persist(path)?;
        } else {
            file.persist_noclobber(path)?;
        }
    }
    Ok(true)
}

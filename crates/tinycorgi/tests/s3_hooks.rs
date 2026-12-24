//! E2E tests for `S3.3`: agent lifecycle hooks and VS Code task initialization.
//!
//! Every test drives the real `tinycorgi` binary against a fixture configuration root, so no test
//! reads or writes the developer's real `~/.claude`, `~/.cursor`, or `~/.codex` state. Install and
//! uninstall are asserted on exact bytes: a second install must not rewrite a file, and uninstall
//! must return the user's original bytes and unrelated keys.

use std::ffi::OsStr;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Instant;

use serde_json::{Value, json};
use tempfile::TempDir;

fn tinycorgi_bin() -> &'static str {
    env!("CARGO_BIN_EXE_tinycorgi")
}

/// Invokes the binary with an optional stdin payload and extra environment overrides.
fn invoke<I, S>(args: I, stdin: Option<&str>, env: &[(&str, &OsStr)]) -> Output
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut command = Command::new(tinycorgi_bin());
    command
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // Hermetic host policy: no real user config, no daemon autostart during a hook.
        .env_remove("XDG_CONFIG_HOME")
        .env("TINYCORGI_DISABLE_AUTOSTART", "1");
    for (key, value) in env {
        command.env(key, value);
    }
    let mut child = command.spawn().expect("spawn tinycorgi");
    if let Some(payload) = stdin {
        child
            .stdin
            .as_mut()
            .expect("piped stdin")
            .write_all(payload.as_bytes())
            .expect("write hook payload");
    }
    drop(child.stdin.take());
    child.wait_with_output().expect("wait for tinycorgi")
}

fn stdout_json(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "stdout is not JSON ({error}): {:?}; stderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
}

fn write(path: &Path, body: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create fixture directory");
    }
    fs::write(path, body).expect("write fixture file");
}

/// Collects handler commands from both supported layouts: Claude/Codex matcher groups with a
/// nested `hooks` array, and Cursor's flat handler array.
fn hook_commands(document: &Value) -> Vec<String> {
    fn collect(entry: &Value, commands: &mut Vec<String>) {
        match entry.get("hooks").and_then(Value::as_array) {
            Some(handlers) => {
                for handler in handlers {
                    collect(handler, commands);
                }
            }
            None => {
                if let Some(command) = entry.get("command").and_then(Value::as_str) {
                    commands.push(command.to_string());
                }
            }
        }
    }

    let mut commands = Vec::new();
    let Some(hooks) = document.get("hooks").and_then(Value::as_object) else {
        return commands;
    };
    for entries in hooks.values() {
        for entry in entries.as_array().into_iter().flatten() {
            collect(entry, &mut commands);
        }
    }
    commands
}

const CLAUDE_SETTINGS: &str = r#"{
  "permissions": {
    "allow": ["Bash(git status)"]
  },
  "hooks": {
    "PreToolUse": [
      {
        "matcher": "Edit",
        "hooks": [{ "type": "command", "command": "echo user-hook" }]
      }
    ]
  }
}
"#;

const CURSOR_HOOKS: &str = r#"{
  "version": 1,
  "hooks": {
    "beforeShellExecution": [{ "command": "./scripts/user.sh" }]
  }
}
"#;

const CODEX_CONFIG: &str = "model = \"gpt-5\"\n\n[profiles.fast]\nmodel = \"gpt-5-mini\"\n";

#[test]
fn hook_install_is_idempotent_and_uninstall_restores_cleanly() {
    let sandbox = TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let claude = root.join(".claude/settings.json");
    let cursor = root.join(".cursor/hooks.json");
    let codex_hooks = root.join(".codex/hooks.json");
    let codex_config = root.join(".codex/config.toml");
    write(&claude, CLAUDE_SETTINGS);
    write(&cursor, CURSOR_HOOKS);
    write(&codex_config, CODEX_CONFIG);

    let root_arg = root.display().to_string();
    let install_args = ["hook", "install", "--agent", "all", "--root", &root_arg];
    let first = invoke(install_args, None, &[]);
    assert!(
        first.status.success(),
        "install failed: {}",
        String::from_utf8_lossy(&first.stderr)
    );
    let claude_installed = read(&claude);
    let cursor_installed = read(&cursor);
    let codex_hooks_installed = read(&codex_hooks);
    let codex_config_installed = read(&codex_config);

    let claude_json: Value = serde_json::from_str(&claude_installed).expect("claude settings JSON");
    assert_eq!(
        claude_json["permissions"]["allow"][0],
        json!("Bash(git status)"),
        "unrelated settings must survive install"
    );
    let commands = hook_commands(&claude_json);
    assert!(commands.contains(&"tinycorgi hook claude-session-start".to_string()));
    assert!(commands.contains(&"tinycorgi hook claude-pre-tool-use".to_string()));
    assert!(commands.contains(&"echo user-hook".to_string()));
    let cursor_json: Value = serde_json::from_str(&cursor_installed).expect("cursor hooks JSON");
    assert_eq!(cursor_json["version"], json!(1));
    assert!(
        hook_commands(&cursor_json).contains(&"tinycorgi hook cursor-before-shell".to_string())
    );
    assert!(
        hook_commands(&cursor_json).contains(&"./scripts/user.sh".to_string()),
        "user cursor hook must survive install"
    );
    let codex_hooks_json: Value =
        serde_json::from_str(&codex_hooks_installed).expect("codex hooks JSON");
    assert!(
        hook_commands(&codex_hooks_json).contains(&"tinycorgi hook codex-pre-tool-use".to_string())
    );
    assert!(codex_config_installed.starts_with(CODEX_CONFIG));
    assert!(codex_config_installed.contains("[mcp_servers.tinycorgi]"));
    assert!(codex_config_installed.contains("args = [\"mcp\"]"));

    for (path, original) in [
        (claude.clone(), CLAUDE_SETTINGS),
        (cursor.clone(), CURSOR_HOOKS),
        (codex_config.clone(), CODEX_CONFIG),
    ] {
        let backup = PathBuf::from(format!("{}.bak", path.display()));
        assert_eq!(
            read(&backup),
            original,
            "backup must hold the original bytes"
        );
    }
    assert!(
        !PathBuf::from(format!("{}.bak", codex_hooks.display())).exists(),
        "a file created by install has nothing to back up"
    );

    let second = invoke(install_args, None, &[]);
    assert!(second.status.success());
    for line in String::from_utf8_lossy(&second.stdout).lines() {
        assert!(
            line.ends_with("unchanged") || line.starts_with("[tinycorgi]"),
            "second install must not change files: {line}"
        );
    }
    assert_eq!(read(&claude), claude_installed);
    assert_eq!(read(&cursor), cursor_installed);
    assert_eq!(read(&codex_hooks), codex_hooks_installed);
    assert_eq!(read(&codex_config), codex_config_installed);

    let uninstall_args = ["hook", "uninstall", "--agent", "all", "--root", &root_arg];
    let removed = invoke(uninstall_args, None, &[]);
    assert!(
        removed.status.success(),
        "uninstall failed: {}",
        String::from_utf8_lossy(&removed.stderr)
    );
    assert_eq!(read(&claude), CLAUDE_SETTINGS, "claude settings restored");
    assert_eq!(read(&cursor), CURSOR_HOOKS, "cursor hooks restored");
    assert_eq!(read(&codex_config), CODEX_CONFIG, "codex config restored");
    assert!(
        !codex_hooks.exists(),
        "codex hooks file created by us is removed"
    );

    let again = invoke(uninstall_args, None, &[]);
    assert!(again.status.success(), "uninstall must be idempotent");
    assert_eq!(read(&claude), CLAUDE_SETTINGS);
}

#[test]
fn claude_session_start_writes_claude_env_file_correctly() {
    let sandbox = TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let env_file = root.join("claude-env.sh");
    write(&env_file, "export NODE_ENV=production\n");
    let payload = json!({
        "session_id": "0f9a8e7d",
        "transcript_path": "/tmp/transcript.jsonl",
        "cwd": "/workspace",
        "hook_event_name": "SessionStart",
        "source": "startup"
    })
    .to_string();

    let output = invoke(
        ["hook", "claude-session-start"],
        Some(&payload),
        &[
            ("CLAUDE_ENV_FILE", env_file.as_os_str()),
            ("HOME", root.as_os_str()),
        ],
    );
    assert!(
        output.status.success(),
        "session-start failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stdout.is_empty(),
        "session-start must not add model context: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let rendered = read(&env_file);
    assert!(rendered.starts_with("export NODE_ENV=production\n"));
    assert!(
        rendered.contains("export PATH=\"$HOME/.tinycorgi/shims:$PATH\""),
        "shim directory must be prepended, not replace PATH: {rendered}"
    );
    let session_line = rendered
        .lines()
        .find(|line| line.starts_with("export TINYCORGI_SESSION="))
        .expect("canonical session export");
    assert_eq!(session_line, "export TINYCORGI_SESSION=\"claude-0f9a8e7d\"");
    let session_id = session_line
        .split_once('=')
        .map(|(_, value)| value.trim_matches('"'))
        .expect("session id value");
    tinycorgi_protocol::SessionId::try_new(session_id).expect("canonical session id is valid");

    let repeat = invoke(
        ["hook", "claude-session-start"],
        Some(&payload),
        &[
            ("CLAUDE_ENV_FILE", env_file.as_os_str()),
            ("HOME", root.as_os_str()),
        ],
    );
    assert!(repeat.status.success());
    assert_eq!(
        read(&env_file),
        rendered,
        "repeated hook must not duplicate"
    );
    assert_eq!(rendered.matches("TINYCORGI_SESSION=").count(), 1);
    assert_eq!(rendered.matches(":$PATH\"").count(), 1);

    let no_env_file = invoke(
        ["hook", "claude-session-start"],
        Some(&payload),
        &[("HOME", root.as_os_str())],
    );
    assert!(no_env_file.status.success());
    assert_eq!(no_env_file.stdout.len(), 0);
    assert!(
        String::from_utf8_lossy(&no_env_file.stderr).contains("CLAUDE_ENV_FILE"),
        "a missing env file is reported on stderr, never on stdout"
    );
}

#[cfg(unix)]
#[test]
fn shell_hooks_report_a_shadowed_runner_but_allow_managed_and_lightweight_calls() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let sandbox = TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let real_dir = root.join("real");
    let real = real_dir.join("cargo");
    write(&real, "#!/bin/sh\nexit 0\n");
    fs::set_permissions(&real, fs::Permissions::from_mode(0o755)).expect("mark runner executable");
    let shims = root.join("custom-shims");
    fs::create_dir(&shims).expect("create custom shim directory");
    symlink(tinycorgi_bin(), shims.join("cargo")).expect("link the actual tinycorgi executable");
    let absent_runner = root.join("unrelated");
    fs::create_dir(&absent_runner).expect("create unrelated PATH entry");
    let shadowed = std::env::join_paths([&real_dir, &shims]).expect("valid PATH");
    let managed = std::env::join_paths([&absent_runner, &shims, &real_dir]).expect("valid PATH");
    let socket = root.join("unavailable.sock");
    let owner_pid = std::process::id().to_string();
    let owner_start = tinycorgi_core::platform::process_start_time(std::process::id())
        .expect("test start time")
        .to_string();

    for (path, lease, command, warns) in [
        (&shadowed, "", "cargo test", true),
        (&managed, "", "cargo test", false),
        (&shadowed, "outer-job", "cargo test", false),
        (&shadowed, "", "cargo --version", false),
        (&shadowed, "", "echo cargo test", false),
    ] {
        let mut env = vec![
            ("HOME", root.as_os_str()),
            ("PATH", path.as_os_str()),
            ("TINYCORGI_LEASE", OsStr::new(lease)),
            ("TINYCORGI_SOCKET", socket.as_os_str()),
        ];
        if !lease.is_empty() {
            env.push(("TINYCORGI_LEASE_OWNER_PID", OsStr::new(&owner_pid)));
            env.push(("TINYCORGI_LEASE_OWNER_START", OsStr::new(&owner_start)));
        }
        let codex_payload =
            json!({"tool_name":"Bash", "tool_input":{"command":command}}).to_string();
        let codex = invoke(["hook", "codex-pre-tool-use"], Some(&codex_payload), &env);
        assert!(codex.status.success());
        if warns {
            let decision = stdout_json(&codex);
            assert!(
                decision["hookSpecificOutput"]["additionalContext"]
                    .as_str()
                    .is_some_and(|context| context.contains(&*real.to_string_lossy()))
            );
        } else {
            assert_eq!(codex.stdout.len(), 0, "Codex context for {command}");
        }

        let cursor_payload = json!({"command":command,"cwd":root}).to_string();
        let cursor = invoke(["hook", "cursor-before-shell"], Some(&cursor_payload), &env);
        assert!(cursor.status.success());
        let decision = stdout_json(&cursor);
        assert_eq!(
            decision["permission"], "allow",
            "Cursor decision for {command}"
        );
        assert_eq!(
            decision["agent_message"].is_string(),
            warns,
            "Cursor context for {command}"
        );
    }
}

#[test]
fn cursor_before_shell_json_output_conforms_to_contract() {
    let sandbox = TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let socket = root.join("missing.sock");
    let env = [
        ("HOME", root.as_os_str()),
        ("TINYCORGI_SOCKET", socket.as_os_str()),
    ];

    let cases: Vec<(&str, Option<String>)> = vec![
        (
            "ordinary command",
            Some(json!({ "command": "cargo test", "cwd": "/workspace" }).to_string()),
        ),
        ("no payload", None),
        ("malformed payload", Some("{not json".to_string())),
        (
            "shim bypass",
            Some(json!({ "command": "/usr/bin/cargo test", "cwd": "/workspace" }).to_string()),
        ),
    ];
    for (label, payload) in cases {
        let output = invoke(["hook", "cursor-before-shell"], payload.as_deref(), &env);
        assert!(
            output.status.success(),
            "{label}: cursor hook must always exit 0, stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let decision = stdout_json(&output);
        assert_eq!(decision["continue"], json!(true), "{label}");
        let permission = decision["permission"]
            .as_str()
            .unwrap_or_else(|| panic!("{label}: permission field missing in {decision}"));
        assert!(
            matches!(permission, "allow" | "deny" | "ask"),
            "{label}: unexpected permission {permission}"
        );
        if permission == "deny" {
            assert!(
                decision["agent_message"]
                    .as_str()
                    .is_some_and(|message| !message.is_empty()),
                "{label}: a deny must carry an agent_message"
            );
        }
        assert!(
            decision.get("updatedInput").is_none(),
            "{label}: cursor hooks must never rewrite the command"
        );
        assert!(
            !socket.exists(),
            "{label}: an ordinary guard path must not create IPC state"
        );
    }
}

#[test]
fn claude_pre_tool_use_keeps_ordinary_commands_on_a_silent_fast_path() {
    let sandbox = TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let socket = root.join("missing.sock");
    let env = [
        ("HOME", root.as_os_str()),
        ("TINYCORGI_SOCKET", socket.as_os_str()),
    ];
    let payload = json!({
        "hook_event_name": "PreToolUse",
        "tool_name": "Bash",
        "tool_input": { "command": "cargo test --workspace" }
    })
    .to_string();
    let started = Instant::now();
    let output = invoke(["hook", "claude-pre-tool-use"], Some(&payload), &env);
    let elapsed = started.elapsed();
    assert!(output.status.success());
    assert!(
        output.stdout.is_empty(),
        "the shim handles ordinary commands: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert_eq!(output.stderr.len(), 0);
    assert!(!socket.exists(), "no daemon traffic on the guard fast path");
    // Process start-up dominates this measurement; the budget guards against accidentally adding
    // config reads, probes, or IPC to the ordinary path rather than measuring steady-state latency.
    assert!(
        elapsed < std::time::Duration::from_millis(750),
        "ordinary guard path took {elapsed:?}"
    );

    let bypass = json!({
        "hook_event_name": "PreToolUse",
        "tool_name": "Bash",
        "tool_input": { "command": "/usr/bin/cargo test" }
    })
    .to_string();
    let output = invoke(["hook", "claude-pre-tool-use"], Some(&bypass), &env);
    assert!(output.status.success());
    let decision = stdout_json(&output);
    let specific = &decision["hookSpecificOutput"];
    assert_eq!(specific["hookEventName"], json!("PreToolUse"));
    assert_eq!(specific["permissionDecision"], json!("ask"));
    let reason = specific["permissionDecisionReason"]
        .as_str()
        .expect("permissionDecisionReason");
    assert!(reason.contains("/usr/bin/cargo"));
    assert!(reason.contains("tinycorgi run -- cargo"));
    assert!(specific.get("updatedInput").is_none());
}

const VSCODE_TASKS: &str = r#"{
  "version": "2.0.0",
  "tasks": [
    {
      "label": "user build",
      "type": "shell",
      "command": "make",
      "args": ["-j2"],
      "options": {
        "cwd": "${workspaceFolder}/sub",
        "env": { "RUST_LOG": "debug" }
      },
      "problemMatcher": ["$rustc", "$tsc"],
      "group": { "kind": "build", "isDefault": true }
    }
  ]
}
"#;

#[test]
fn vscode_tasks_init_preserves_problem_matcher_and_user_task_settings() {
    let sandbox = TempDir::new().expect("sandbox");
    let root = sandbox.path();
    write(&root.join("Cargo.toml"), "[package]\nname = \"fixture\"\n");
    write(&root.join("go.mod"), "module fixture\n");
    let tasks_path = root.join(".vscode/tasks.json");
    write(&tasks_path, VSCODE_TASKS);
    let user_task: Value =
        serde_json::from_str::<Value>(VSCODE_TASKS).expect("fixture JSON")["tasks"][0].clone();

    let root_arg = root.display().to_string();
    let args = ["init", "--vscode", "--root", &root_arg];
    let output = invoke(args, None, &[]);
    assert!(
        output.status.success(),
        "init --vscode failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let installed = read(&tasks_path);
    let document: Value = serde_json::from_str(&installed).expect("tasks JSON");
    assert_eq!(document["version"], json!("2.0.0"));
    let tasks = document["tasks"].as_array().expect("tasks array");
    assert_eq!(tasks.len(), 3, "one user task plus Cargo and Go tasks");
    assert_eq!(tasks[0], user_task, "user task settings must be untouched");
    let cargo_task = &tasks[1];
    assert_eq!(cargo_task["label"], json!("tinycorgi: cargo test"));
    assert_eq!(cargo_task["command"], json!("tinycorgi run -- cargo test"));
    assert_eq!(cargo_task["type"], json!("shell"));
    assert_eq!(cargo_task["problemMatcher"], json!(["$rustc"]));
    let go_task = &tasks[2];
    assert_eq!(go_task["command"], json!("tinycorgi run -- go test ./..."));
    assert_eq!(go_task["problemMatcher"], json!(["$go"]));

    let repeat = invoke(args, None, &[]);
    assert!(repeat.status.success());
    assert_eq!(read(&tasks_path), installed, "second init must not rewrite");
}

#[test]
fn vscode_tasks_init_refuses_to_drop_user_comments() {
    let sandbox = TempDir::new().expect("sandbox");
    let root = sandbox.path();
    write(&root.join("Cargo.toml"), "[package]\nname = \"fixture\"\n");
    let tasks_path = root.join(".vscode/tasks.json");
    let commented = "{\n  // keep my comment\n  \"version\": \"2.0.0\",\n  \"tasks\": []\n}\n";
    write(&tasks_path, commented);

    let output = invoke(
        [
            "init",
            "--vscode",
            "--root",
            root.to_str().expect("utf-8 fixture path"),
        ],
        None,
        &[],
    );
    assert!(
        !output.status.success(),
        "JSONC input must not be rewritten"
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("comments are not supported"),
        "the refusal must explain itself: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(read(&tasks_path), commented);
}

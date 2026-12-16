//! End-to-end CLI checks against isolated configuration roots.
use serde_json::{Value, json};
use std::process::Command;
use tinycorgi_core::agents::{AGENTS, Setup};

fn cli() -> Command {
    Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
}

#[test]
fn profile_round_trip_is_scoped_and_conflicts_are_preserved() {
    let temp = tempfile::tempdir().expect("config root");
    let root = temp.path();
    for agent in AGENTS {
        let Setup::Mcp(relative) = agent.setup else {
            continue;
        };
        let path = root.join(relative);
        let run = |verb: &str, preview: bool| {
            let mut cmd = cli();
            cmd.args(["agent", verb, agent.id, "--root"]).arg(root);
            if preview {
                cmd.arg("--dry-run");
            }
            cmd.output().expect("profile edit").status.success()
        };
        assert!(run("setup", true));
        assert!(!path.exists());
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        let key = match agent.id {
            "opencode" => "mcp",
            "vscode" => "servers",
            _ => "mcpServers",
        };
        let base = json!({"theme":"dark",key:{"other":{"command":"existing"}}});
        std::fs::write(&path, base.to_string()).expect("fixture");
        assert!(run("setup", false));
        let installed = std::fs::read(&path).expect("installed");
        let mut document: Value = serde_json::from_slice(&installed).expect("JSON");
        assert!(
            document[key]["tinycorgi"]["command"]
                .to_string()
                .contains("tinycorgi")
        );
        assert!(run("setup", false));
        assert_eq!(std::fs::read(&path).expect("repeat"), installed);
        assert!(run("remove", false));
        assert!(run("remove", false));
        assert_eq!(
            serde_json::from_slice::<Value>(&std::fs::read(&path).expect("removed")).expect("JSON"),
            base
        );
        document[key]["tinycorgi"]["command"] = json!("custom");
        std::fs::write(&path, document.to_string()).expect("conflict");
        assert!(!run("remove", false));
        assert!(!run("setup", false));
        assert_eq!(
            std::fs::read_to_string(&path).expect("conflict intact"),
            document.to_string()
        );
    }
}
#[test]
fn offline_verify_and_demo_are_distinct() {
    let tmp = tempfile::tempdir().expect("test socket");
    let result = cli()
        .args([
            "agent",
            "verify",
            "pi",
            "--json",
            "--session",
            "missing",
            "--socket",
        ])
        .arg(tmp.path().join("absent.sock"))
        .output()
        .expect("verify");
    assert_eq!(result.status.code(), Some(3));
    let report: Value = serde_json::from_slice(&result.stdout).expect("JSON");
    assert_eq!(report["session_verified"], false);
    let demo = cli().args(["top", "--demo"]).output().expect("demo");
    assert!(demo.status.success());
    let text = String::from_utf8(demo.stdout).expect("frame");
    for item in ["DEMO", "Headroom", "pi/api", "Queue", "Locks"] {
        assert!(text.contains(item), "{text}");
    }
    assert!(
        !cli()
            .args(["top", "--demo", "--control"])
            .output()
            .expect("conflict")
            .status
            .success()
    );
}

#[cfg(unix)]
#[test]
fn detecting_a_launcher_never_executes_it() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().expect("isolated PATH");
    let launcher = tmp.path().join("pi");
    std::fs::write(&launcher, "#!/bin/sh\n: > executed\n").expect("fake launcher");
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o700)).expect("mode");
    let output = cli()
        .current_dir(tmp.path())
        .env("PATH", tmp.path())
        .args(["agent", "detect", "--json"])
        .output()
        .expect("detect");
    assert!(output.status.success());
    let profiles: Vec<Value> = serde_json::from_slice(&output.stdout).expect("profiles");
    let pi = profiles
        .iter()
        .find(|row| row["agent"] == "pi")
        .expect("Pi");
    assert_eq!(pi["executable"], json!(launcher));
    assert!(!tmp.path().join("executed").exists());
}

#[test]
fn setup_fails_cleanly_when_parent_is_a_file() {
    let temp = tempfile::tempdir().expect("home");
    let file = temp.path().join(".pi");
    std::fs::write(&file, b"keep").expect("file");
    let output = cli()
        .args(["agent", "setup", "pi", "--root"])
        .arg(temp.path())
        .output()
        .expect("setup");
    assert!(!output.status.success());
    assert_eq!(std::fs::read(file).expect("intact"), b"keep");
}

//! Phase 3 `S3.2` integration tests: native MCP stdio server and detached execution.
//!
//! Every scenario drives the real `tinycorgi mcp` process through newline-delimited JSON-RPC over
//! its own stdin/stdout against a real daemon and real detached runners, so the bounded-wait
//! contract, session ownership, and log/diagnosis continuation are observed end to end. Each child
//! (daemon, MCP server, workload) is killed on drop and every wait has a deadline, so an
//! unadmittable fixture fails the test instead of hanging the suite.

#![cfg(any(target_os = "linux", windows))]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::OnceLock;
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;
use tinycorgi_core::ipc::{connect_local_verified, read_frame, write_frame};
use tinycorgi_protocol::{ClientMsg, DaemonMsg, HostStatusSnapshot};

fn tinycorgi_bin() -> &'static str {
    env!("CARGO_BIN_EXE_tinycorgi")
}

/// Host policy that admits small fixtures on a busy or memory-constrained test machine.
const HOST_POLICY: &str = "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\ndefault_max_workers = 2\n[pressure]\nlinux_psi_memory_some_high = 100.0\nlinux_psi_memory_full_high = 100.0\n";

/// Hard ceiling for one MCP round trip; the server itself clamps tool waits to 50 s.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(55);
/// Budget for a detached job to reach a terminal snapshot through repeated bounded waits.
const JOB_BUDGET: Duration = Duration::from_secs(55);

fn shell_command(script: &str) -> Vec<String> {
    if cfg!(windows) {
        vec![
            "powershell.exe".to_owned(),
            "-NoProfile".to_owned(),
            "-NonInteractive".to_owned(),
            "-Command".to_owned(),
            script.replace("sleep ", "Start-Sleep -Seconds "),
        ]
    } else {
        vec!["/bin/sh".to_owned(), "-c".to_owned(), script.to_owned()]
    }
}

fn status_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("status runtime")
    })
}

fn query_status(socket: &Path) -> Option<HostStatusSnapshot> {
    status_runtime().block_on(async {
        let mut stream = connect_local_verified(socket).await.ok()?;
        write_frame(
            &mut stream,
            &ClientMsg::QueryStatus {
                session_filter: None,
            },
        )
        .await
        .ok()?;
        match read_frame::<_, DaemonMsg>(&mut stream).await.ok()? {
            DaemonMsg::StatusSnapshot(snapshot) => Some(snapshot),
            _ => None,
        }
    })
}

/// A child process that is killed when the guard is dropped.
struct GuardedChild {
    child: Option<Child>,
}

impl GuardedChild {
    fn new(mut child: Child) -> Self {
        drop(child.stdin.take());
        Self { child: Some(child) }
    }
}

impl Drop for GuardedChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// One isolated S3.2 fixture: temp root, host policy, daemon, and job registry.
struct Fixture {
    root: TempDir,
    socket: PathBuf,
    config: PathBuf,
    db: PathBuf,
    jobs: PathBuf,
    _daemon: GuardedChild,
}

impl Fixture {
    fn start() -> Self {
        let root = TempDir::new().expect("tempdir");
        let socket = root.path().join("sock");
        let config = root.path().join("config.toml");
        let db = root.path().join("history.db");
        let jobs = root.path().join("jobs");
        fs::create_dir_all(&jobs).expect("create job registry");
        fs::write(&config, HOST_POLICY).expect("write host policy");
        let daemon = GuardedChild::new(
            Command::new(tinycorgi_bin())
                .args(["daemon", "--socket"])
                .arg(&socket)
                .arg("--config")
                .arg(&config)
                .env("TINYCORGI_DB", &db)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn tinycorgi daemon"),
        );
        let fixture = Self {
            root,
            socket,
            config,
            db,
            jobs,
            _daemon: daemon,
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if query_status(&fixture.socket).is_some() {
                return fixture;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        panic!(
            "test daemon did not start listening on {}",
            fixture.socket.display()
        );
    }

    fn mcp(&self, session: &str) -> McpClient {
        McpClient::start(self, session)
    }

    fn job_dir(&self, job_id: &str) -> PathBuf {
        self.jobs.join(job_id)
    }

    fn state(&self, job_id: &str) -> Value {
        let raw = fs::read_to_string(self.job_dir(job_id).join("state.json"))
            .unwrap_or_else(|error| panic!("read state.json for {job_id}: {error}"));
        serde_json::from_str(&raw).expect("state.json is JSON")
    }

    fn log(&self, job_id: &str) -> String {
        fs::read_to_string(self.job_dir(job_id).join("output.log"))
            .unwrap_or_else(|error| panic!("read output.log for {job_id}: {error}"))
    }
}

/// A live `tinycorgi mcp` server driven over its real stdio transport.
struct McpClient {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    responses: Receiver<Value>,
    next_id: u64,
    stderr: PathBuf,
}

impl McpClient {
    fn start(fixture: &Fixture, session: &str) -> Self {
        let stderr = fixture.root.path().join(format!("mcp-{session}.stderr"));
        let mut child = Command::new(tinycorgi_bin())
            .arg("mcp")
            .arg("--socket")
            .arg(&fixture.socket)
            .arg("--config")
            .arg(&fixture.config)
            .arg("--jobs-dir")
            .arg(&fixture.jobs)
            .env("TINYCORGI_SESSION", session)
            .env("TINYCORGI_DB", &fixture.db)
            .env_remove("TINYCORGI_LEASE")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(
                fs::File::create(&stderr).expect("create mcp stderr log"),
            ))
            .spawn()
            .expect("spawn tinycorgi mcp");
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("mcp stdout");
        let (sender, responses) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { return };
                if let Ok(value) = serde_json::from_str::<Value>(&line)
                    && sender.send(value).is_err()
                {
                    return;
                }
            }
        });
        Self {
            child: Some(child),
            stdin,
            responses,
            next_id: 1,
            stderr,
        }
    }

    fn stderr(&self) -> String {
        fs::read_to_string(&self.stderr).unwrap_or_default()
    }

    fn send(&mut self, payload: &Value) {
        let stdin = self.stdin.as_mut().expect("open mcp stdin");
        writeln!(stdin, "{payload}").expect("write mcp request");
        stdin.flush().expect("flush mcp request");
    }

    fn notify(&mut self, method: &str) {
        self.send(&json!({"jsonrpc": "2.0", "method": method}));
    }

    fn request(&mut self, method: &str, params: &Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.send(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }));
        self.await_id(id)
    }

    fn await_id(&mut self, id: u64) -> Value {
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "MCP response id {id} missing after {REQUEST_TIMEOUT:?}; stderr: {}",
                self.stderr()
            );
            let value = self
                .responses
                .recv_timeout(remaining)
                .unwrap_or_else(|error| {
                    panic!(
                        "MCP server stopped answering id {id}: {error}; stderr: {}",
                        self.stderr()
                    )
                });
            if value.get("id").and_then(Value::as_u64) == Some(id) {
                return value;
            }
        }
    }

    fn call_tool(&mut self, name: &str, arguments: &Value) -> Value {
        self.request("tools/call", &json!({"name": name, "arguments": arguments}))
    }

    /// Calls a tool that must succeed and returns its JSON payload.
    fn tool(&mut self, name: &str, arguments: &Value) -> Value {
        let response = self.call_tool(name, arguments);
        let result = &response["result"];
        assert_eq!(
            result["isError"],
            false,
            "tool {name} failed: {response}; stderr: {}",
            self.stderr()
        );
        let text = result["content"][0]["text"]
            .as_str()
            .expect("tool content is text");
        serde_json::from_str(text).expect("tool payload is JSON")
    }

    /// Calls a tool that must fail and returns its human-readable error text.
    fn tool_error(&mut self, name: &str, arguments: &Value) -> String {
        let response = self.call_tool(name, arguments);
        let result = &response["result"];
        assert_eq!(
            result["isError"], true,
            "tool {name} unexpectedly succeeded: {response}"
        );
        result["content"][0]["text"]
            .as_str()
            .expect("error content is text")
            .to_owned()
    }

    /// Repeats bounded waits until the job publishes a terminal snapshot.
    fn wait_until_terminal(&mut self, job_id: &str) -> Value {
        let deadline = Instant::now() + JOB_BUDGET;
        loop {
            let state = self.tool("tinycorgi_wait", &json!({"job_id": job_id, "wait_sec": 5}));
            let status = state["status"].as_str().expect("status string").to_owned();
            if status == "COMPLETED" || status == "FAILED" {
                return state;
            }
            assert!(
                Instant::now() < deadline,
                "job {job_id} stayed {status} past {JOB_BUDGET:?}"
            );
        }
    }
}

impl Drop for McpClient {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn initialize(mcp: &mut McpClient) {
    let reply = mcp.request(
        "initialize",
        &json!({
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "tinycorgi-s3-mcp-test", "version": "0"},
        }),
    );
    assert_eq!(reply["result"]["serverInfo"]["name"], "tinycorgi");
    mcp.notify("notifications/initialized");
}

#[test]
fn mcp_stdio_protocol_smoke_all_6_tools() {
    let fixture = Fixture::start();
    let mut mcp = fixture.mcp("smoke-session");
    initialize(&mut mcp);

    let listed = mcp.request("tools/list", &json!({}));
    let names: Vec<String> = listed["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .map(|tool| tool["name"].as_str().expect("tool name").to_owned())
        .collect();
    assert_eq!(
        names,
        [
            "tinycorgi_run",
            "tinycorgi_wait",
            "tinycorgi_status",
            "tinycorgi_logs",
            "tinycorgi_explain",
            "tinycorgi_cancel"
        ]
    );

    let status = mcp.tool("tinycorgi_status", &json!({}));
    assert!(
        status["mem_total_mb"].as_u64().unwrap_or(0) > 0,
        "status must report host memory: {status}"
    );
    assert!(status["running"].is_array() && status["queued"].is_array());

    let run = mcp.tool(
        "tinycorgi_run",
        &json!({"command": shell_command("echo smoke-marker"), "wait_sec": 45, "locks": []}),
    );
    assert_eq!(run["status"], "COMPLETED", "quick job: {run}");
    assert_eq!(run["exit_code"], 0);
    let job_id = run["job_id"].as_str().expect("job id").to_owned();
    let lease_id = run["lease_id"].as_str().expect("lease id").to_owned();
    assert!(
        run["tail_output"]
            .as_str()
            .expect("tail")
            .contains("smoke-marker"),
        "tail must include workload output: {run}"
    );

    let logs = mcp.tool(
        "tinycorgi_logs",
        &json!({"job_id": job_id.clone(), "tail_lines": 50}),
    );
    assert!(
        logs["tail"]
            .as_str()
            .expect("tail")
            .contains("smoke-marker"),
        "logs tool: {logs}"
    );

    let explain = mcp.tool("tinycorgi_explain", &json!({"job_id": job_id.clone()}));
    assert_eq!(explain["job_id"], lease_id);
    assert_eq!(explain["classification"], "Passed", "explain: {explain}");

    let long = mcp.tool(
        "tinycorgi_run",
        &json!({"command": shell_command("sleep 30"), "wait_sec": 1}),
    );
    let long_job = long["job_id"].as_str().expect("job id").to_owned();
    assert!(
        matches!(
            long["status"].as_str().expect("status"),
            "QUEUED" | "RUNNING"
        ),
        "a bounded wait must not block on a long job: {long}"
    );

    let cancelled = mcp.tool("tinycorgi_cancel", &json!({"job_id": long_job.clone()}));
    assert_eq!(cancelled["cancelled"], true, "cancel: {cancelled}");
    let settled = mcp.wait_until_terminal(&long_job);
    assert_eq!(settled["status"], "FAILED", "cancelled job: {settled}");
}

#[test]
fn mcp_run_bounded_wait_transitions_to_detached_and_wait_completes() {
    let fixture = Fixture::start();
    let mut mcp = fixture.mcp("bounded-session");
    initialize(&mut mcp);

    let first = mcp.tool(
        "tinycorgi_run",
        &json!({
            "command": shell_command("echo phase-one; sleep 6; echo phase-two"),
            "wait_sec": 1,
        }),
    );
    let job_id = first["job_id"].as_str().expect("job id").to_owned();
    assert!(
        matches!(
            first["status"].as_str().expect("status"),
            "QUEUED" | "RUNNING"
        ),
        "the first bounded wait must hand back a detached job: {first}"
    );
    assert!(first["next"]["tool"] == "tinycorgi_wait", "next: {first}");
    assert!(
        fixture.job_dir(&job_id).join("output.log").exists(),
        "detached execution writes a job log"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(fixture.job_dir(&job_id).join("output.log"))
            .expect("log metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "job log is private to the user");
    }

    // Every follow-up call is a fresh bounded wait that must remain usable while the job runs.
    let second = mcp.tool(
        "tinycorgi_wait",
        &json!({"job_id": job_id.clone(), "wait_sec": 1}),
    );
    assert_eq!(second["job_id"], job_id);
    let done = mcp.wait_until_terminal(&job_id);
    assert_eq!(done["status"], "COMPLETED", "finished job: {done}");
    assert_eq!(done["exit_code"], 0);
    assert!(
        done["tail_output"]
            .as_str()
            .expect("tail")
            .contains("phase-two"),
        "continuation returns output written after the first wait: {done}"
    );
    assert!(
        fixture.log(&job_id).contains("phase-one") && fixture.log(&job_id).contains("phase-two"),
        "bounded log keeps the whole short run"
    );

    // A queued job stays resumable too: the lock holder keeps it waiting, then it completes.
    let holder = mcp.tool(
        "tinycorgi_run",
        &json!({
            "command": shell_command("sleep 4"),
            "locks": ["host:port:5432"],
            "wait_sec": 30,
        }),
    );
    assert_eq!(holder["status"], "COMPLETED", "lock holder: {holder}");

    let holder = mcp.tool(
        "tinycorgi_run",
        &json!({
            "command": shell_command("sleep 4"),
            "locks": ["host:port:5433"],
            "wait_sec": 1,
        }),
    );
    let holder_job = holder["job_id"].as_str().expect("holder job id").to_owned();
    assert!(
        matches!(
            holder["status"].as_str().expect("holder status"),
            "QUEUED" | "RUNNING"
        ),
        "lock holder must still run: {holder}"
    );
    let queued = mcp.tool(
        "tinycorgi_run",
        &json!({
            "command": shell_command("echo lock-acquired"),
            "locks": ["host:port:5433"],
            "wait_sec": 1,
        }),
    );
    let queued_job = queued["job_id"].as_str().expect("queued job id").to_owned();
    assert_eq!(
        queued["status"], "QUEUED",
        "a conflicting job must report QUEUED inside the bounded wait: {queued}"
    );
    let queued_done = mcp.wait_until_terminal(&queued_job);
    assert_eq!(
        queued_done["status"], "COMPLETED",
        "queued job: {queued_done}"
    );
    let _ = mcp.wait_until_terminal(&holder_job);
}

#[test]
fn mcp_cancel_enforces_session_ownership() {
    let fixture = Fixture::start();
    let mut owner = fixture.mcp("session-owner");
    let mut outsider = fixture.mcp("session-outsider");
    initialize(&mut owner);
    initialize(&mut outsider);

    let run = owner.tool(
        "tinycorgi_run",
        &json!({"command": shell_command("sleep 30"), "locks": ["host:cancel"], "wait_sec": 1}),
    );
    let job_id = run["job_id"].as_str().expect("job id").to_owned();
    assert!(
        matches!(
            run["status"].as_str().expect("status"),
            "QUEUED" | "RUNNING"
        ),
        "the long job must be detached: {run}"
    );

    // Windows reconciles existing leases before admitting new work.
    let deadline = Instant::now() + Duration::from_secs(15);
    while fixture.state(&job_id)["status"] == "QUEUED" && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(fixture.state(&job_id)["status"], "RUNNING");

    let queued = owner.tool(
        "tinycorgi_run",
        &json!({"command": shell_command("echo unexpected"), "locks": ["host:cancel"], "wait_sec": 1}),
    );
    assert_eq!(queued["status"], "QUEUED", "contender: {queued}");
    let queued_id = queued["job_id"].as_str().expect("queued job id");
    let cancelled = owner.tool("tinycorgi_cancel", &json!({"job_id": queued_id}));
    assert_eq!(cancelled["cancelled"], true, "queued cancel: {cancelled}");
    assert_eq!(cancelled["status"], "FAILED");
    assert!(cancelled["lease_id"].is_null());
    assert_eq!(fixture.state(&job_id)["status"], "RUNNING");

    let rejection = outsider.tool_error("tinycorgi_cancel", &json!({"job_id": job_id.clone()}));
    assert!(
        rejection.contains("owning session"),
        "cross-session cancel must explain ownership: {rejection}"
    );
    assert_eq!(
        fixture.state(&job_id)["session_id"],
        "session-owner",
        "the job keeps its owning session"
    );

    let after = outsider.tool(
        "tinycorgi_wait",
        &json!({"job_id": job_id.clone(), "wait_sec": 1}),
    );
    assert!(
        matches!(
            after["status"].as_str().expect("status"),
            "QUEUED" | "RUNNING"
        ),
        "a rejected cancellation must leave the job untouched: {after}"
    );

    let cancelled = owner.tool("tinycorgi_cancel", &json!({"job_id": job_id.clone()}));
    assert_eq!(cancelled["cancelled"], true, "owner cancel: {cancelled}");
    let settled = owner.wait_until_terminal(&job_id);
    assert_eq!(settled["status"], "FAILED", "cancelled job: {settled}");
    assert_ne!(settled["exit_code"], 0);
}

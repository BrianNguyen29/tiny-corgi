//! Native MCP server (`tinycorgi mcp`): JSON-RPC 2.0 over stdio with six named tools.
//!
//! The server never executes a workload in the daemon (`INV-01`). `tinycorgi_run` submits a
//! detached job whose runner spawns the contained child client-side, waits at most the bounded
//! `wait_sec` window (default 45 s, hard ceiling 50 s), and returns either the finished result or
//! a job identifier the agent resumes with `tinycorgi_wait`. Cancellation stays inside the
//! owning session: a job is only cancelled by the session that submitted it, and the daemon
//! re-checks ownership before it terminates anything.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, bail};
use clap::Args;
use serde_json::{Value, json};
use tinycorgi_core::store::HistoryStore;
use tinycorgi_protocol::{LeaseId, SessionId};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

use crate::cmd::exec_detached::{DetachedOrigin, DetachedRequest, submit_detached};
use crate::jobs::{JobState, JobStore, bounded_tail_lines, bounded_wait_sec, current_session};

const JSONRPC_VERSION: &str = "2.0";
const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const LATEST_PROTOCOL_VERSION: &str = "2025-06-18";
const SUPPORTED_PROTOCOL_VERSIONS: [&str; 3] = ["2025-06-18", "2025-03-26", "2024-11-05"];
/// Tail length returned by `tinycorgi_run`/`tinycorgi_wait` continuations.
const REPORT_TAIL_LINES: u32 = 40;
/// Hard cap on one JSON-RPC request line so a broken client cannot grow server memory.
const MAX_REQUEST_BYTES: usize = 1024 * 1024;
/// Grace window that lets a cancelled runner publish its terminal snapshot.
const CANCEL_SETTLE_TIMEOUT: Duration = Duration::from_secs(2);
/// Diagnosis persistence can trail the terminal snapshot by one daemon write.
const DIAGNOSIS_ATTEMPTS: usize = 20;
const DIAGNOSIS_RETRY_INTERVAL: Duration = Duration::from_millis(50);

/// CLI flags for `tinycorgi mcp`.
#[derive(Debug, Args)]
pub struct McpArgs {
    /// Override the daemon's local IPC endpoint.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Override the host policy config forwarded to detached runners.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Override the detached job registry root (`$TINYCORGI_JOBS_DIR`).
    #[arg(long)]
    jobs_dir: Option<PathBuf>,
}

/// Serves MCP requests on stdin/stdout until the client closes the stream.
pub async fn execute(args: McpArgs) -> anyhow::Result<i32> {
    let cwd = std::env::current_dir().context("resolve the MCP server working directory")?;
    let server = Server {
        store: JobStore::resolve(args.jobs_dir.as_deref()),
        socket: args.socket,
        config: args.config,
        session: current_session(&cwd),
        cwd,
    };
    serve(tokio::io::stdin(), tokio::io::stdout(), &server).await?;
    Ok(0)
}

async fn serve<R, W>(input: R, output: W, server: &Server) -> anyhow::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut reader = BufReader::new(input);
    let mut output = output;
    loop {
        let reply = match read_request(&mut reader)
            .await
            .context("read an MCP request")?
        {
            Incoming::End => return Ok(()),
            Incoming::Oversized => error_response(
                &Value::Null,
                INVALID_REQUEST,
                &format!("request exceeds {MAX_REQUEST_BYTES} bytes"),
            ),
            Incoming::Line(line) if line.trim().is_empty() => continue,
            Incoming::Line(line) => match server.handle_line(&line).await {
                Some(reply) => reply,
                None => continue,
            },
        };
        output
            .write_all(reply.as_bytes())
            .await
            .context("write an MCP response")?;
        output
            .write_all(b"\n")
            .await
            .context("terminate an MCP response")?;
        output.flush().await.context("flush an MCP response")?;
    }
}

/// One framed request line from the stdio transport.
enum Incoming {
    /// A complete request line without its terminator.
    Line(String),
    /// A line longer than [`MAX_REQUEST_BYTES`]; already discarded up to its newline.
    Oversized,
    /// The client closed the stream.
    End,
}

/// Reads one newline-terminated request without buffering an unbounded amount of client input.
async fn read_request<R>(reader: &mut R) -> std::io::Result<Incoming>
where
    R: AsyncBufRead + Unpin,
{
    let mut line = Vec::new();
    let mut oversized = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if oversized {
                return Ok(Incoming::Oversized);
            }
            return Ok(if line.is_empty() {
                Incoming::End
            } else {
                Incoming::Line(String::from_utf8_lossy(&line).into_owned())
            });
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.map_or(available.len(), |index| index + 1);
        if !oversized {
            if line.len() + take > MAX_REQUEST_BYTES {
                oversized = true;
                line = Vec::new();
            } else {
                line.extend_from_slice(&available[..take]);
            }
        }
        reader.consume(take);
        if newline.is_some() {
            if oversized {
                return Ok(Incoming::Oversized);
            }
            line.pop();
            return Ok(Incoming::Line(String::from_utf8_lossy(&line).into_owned()));
        }
    }
}

/// One MCP session: the job registry, the daemon endpoint, and the owning session identity.
struct Server {
    store: JobStore,
    socket: Option<PathBuf>,
    config: Option<PathBuf>,
    session: SessionId,
    cwd: PathBuf,
}

/// JSON-RPC failure that becomes an `error` response instead of a tool result.
struct RpcError {
    code: i64,
    message: String,
}

impl RpcError {
    fn invalid_params(message: impl Into<String>) -> Self {
        Self {
            code: INVALID_PARAMS,
            message: message.into(),
        }
    }
}

impl Server {
    /// Handles one protocol line; notifications (no `id`) never produce a response.
    async fn handle_line(&self, line: &str) -> Option<String> {
        let request: Value = match serde_json::from_str(line) {
            Ok(request) => request,
            Err(error) => {
                return Some(error_response(
                    &Value::Null,
                    PARSE_ERROR,
                    &format!("invalid JSON payload: {error}"),
                ));
            }
        };
        let id = request.get("id").cloned();
        let Some(method) = request.get("method").and_then(Value::as_str) else {
            return id.map(|id| {
                error_response(&id, INVALID_REQUEST, "request is missing a method name")
            });
        };
        if id.is_none() && !is_notification(method) {
            // A notification cannot observe a result, so executing one here would spawn a job the
            // caller can neither wait for nor cancel. Only real notifications are side-effect free.
            tracing::debug!(method, "ignoring MCP request without an id");
            return None;
        }
        let params = request.get("params").cloned().unwrap_or(Value::Null);
        let outcome = self.dispatch(method, params).await;
        let id = id?;
        Some(match outcome {
            Ok(result) => {
                json!({"jsonrpc": JSONRPC_VERSION, "id": id, "result": result}).to_string()
            }
            Err(error) => error_response(&id, error.code, &error.message),
        })
    }

    async fn dispatch(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        match method {
            "initialize" => Ok(initialize_result(&params)),
            "notifications/initialized" | "initialized" => Ok(Value::Null),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({"tools": tool_definitions()})),
            "tools/call" => self.call_tool(params).await,
            other => Err(RpcError {
                code: METHOD_NOT_FOUND,
                message: format!("unsupported MCP method {other}"),
            }),
        }
    }

    async fn call_tool(&self, params: Value) -> Result<Value, RpcError> {
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| RpcError::invalid_params("tools/call requires a tool name"))?;
        if !TOOL_NAMES.contains(&name) {
            return Err(RpcError::invalid_params(format!("unknown MCP tool {name}")));
        }
        let arguments = params
            .get("arguments")
            .cloned()
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        Ok(match self.run_tool(name, &arguments).await {
            Ok(result) => json!({
                "content": [{"type": "text", "text": result.to_string()}],
                "isError": false,
            }),
            Err(error) => json!({
                "content": [{"type": "text", "text": format!("{error:#}")}],
                "isError": true,
            }),
        })
    }

    async fn run_tool(&self, name: &str, arguments: &Value) -> anyhow::Result<Value> {
        match name {
            "tinycorgi_run" => self.tool_run(arguments).await,
            "tinycorgi_wait" => self.tool_wait(arguments).await,
            "tinycorgi_status" => self.tool_status(arguments).await,
            "tinycorgi_logs" => self.tool_logs(arguments),
            "tinycorgi_explain" => self.tool_explain(arguments),
            "tinycorgi_cancel" => self.tool_cancel(arguments).await,
            other => bail!("unknown MCP tool {other}"),
        }
    }

    /// Submits a detached job, then waits at most the bounded window for its outcome.
    async fn tool_run(&self, arguments: &Value) -> anyhow::Result<Value> {
        let command = string_array(arguments, "command")?;
        let cwd = self.resolve_cwd(arguments.get("cwd"))?;
        let wait_sec = bounded_wait_sec(optional_u32(arguments, "wait_sec")?);
        let state = submit_detached(&DetachedRequest {
            command,
            cwd,
            priority: None,
            locks: optional_string_array(arguments, "locks")?,
            max_workers: optional_u32(arguments, "max_workers")?,
            socket: self.socket.clone(),
            config: self.config.clone(),
            no_autostart: false,
            jobs_dir: Some(self.store.root().to_path_buf()),
            origin: DetachedOrigin::McpServer,
            session: Some(self.session.clone()),
        })?;
        let state = self
            .store
            .wait(&state.job_id, Duration::from_secs(u64::from(wait_sec)))
            .await?;
        self.job_report(&state).await
    }

    /// Continues a bounded wait on an existing job, whether it is queued or running.
    async fn tool_wait(&self, arguments: &Value) -> anyhow::Result<Value> {
        let job_id = required_string(arguments, "job_id")?;
        let wait_sec = bounded_wait_sec(optional_u32(arguments, "wait_sec")?);
        let state = self
            .store
            .wait(&job_id, Duration::from_secs(u64::from(wait_sec)))
            .await?;
        self.job_report(&state).await
    }

    /// Reports headroom, running leases, queued requests, and held locks.
    async fn tool_status(&self, arguments: &Value) -> anyhow::Result<Value> {
        let session_only = arguments
            .get("session_only")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let filter = session_only.then(|| self.session.as_str().to_owned());
        let snapshot = super::status::snapshot(self.socket.as_deref(), filter).await?;
        Ok(serde_json::to_value(snapshot)?)
    }

    /// Returns the newest lines of one job's bounded log.
    fn tool_logs(&self, arguments: &Value) -> anyhow::Result<Value> {
        let job_id = required_string(arguments, "job_id")?;
        let lines = bounded_tail_lines(optional_u32(arguments, "tail_lines")?);
        let state = self.store.load(&job_id)?;
        Ok(json!({
            "job_id": state.job_id,
            "status": state.status.as_str(),
            "lease_id": state.lease_id,
            "log_path": self.store.log_path(&job_id),
            "tail": self.store.tail_log(&job_id, lines)?,
        }))
    }

    /// Returns the stored `Diagnosis` payload for a finished job.
    fn tool_explain(&self, arguments: &Value) -> anyhow::Result<Value> {
        let job_id = required_string(arguments, "job_id")?;
        let lease_id = self.resolve_lease(&job_id)?;
        let path = HistoryStore::default_db_path();
        let store = HistoryStore::open_read_only(&path)
            .with_context(|| format!("open diagnosis history {}", path.display()))?;
        let diagnosis = store
            .get_diagnosis(lease_id.as_str())?
            .with_context(|| format!("no diagnosis recorded for {lease_id}"))?;
        Ok(serde_json::to_value(diagnosis)?)
    }

    /// Cancels a queued or running job owned by this session.
    async fn tool_cancel(&self, arguments: &Value) -> anyhow::Result<Value> {
        let job_id = required_string(arguments, "job_id")?;
        let state = self.store.load(&job_id)?;
        if state.session_id != self.session.as_str() {
            bail!(
                "job {job_id} belongs to session {}; only the owning session can cancel it",
                state.session_id
            );
        }
        if state.status.is_terminal() {
            bail!(
                "job {job_id} already finished with status {}",
                state.status.as_str()
            );
        }
        self.store.request_cancel(&state)?;
        let settled = self.store.wait(&job_id, CANCEL_SETTLE_TIMEOUT).await?;
        let mut report = self.job_report(&settled).await?;
        if let Some(object) = report.as_object_mut() {
            object.insert("cancel_requested".to_owned(), json!(true));
            object.insert(
                "cancelled".to_owned(),
                json!(settled.status.is_terminal() && settled.exit_code != Some(0)),
            );
        }
        Ok(report)
    }

    /// Resolves a job identifier to the daemon lease that owns its diagnosis.
    fn resolve_lease(&self, job_id: &str) -> anyhow::Result<LeaseId> {
        if let Ok(state) = self.store.load(job_id)
            && let Some(lease_id) = state.lease_id
        {
            return LeaseId::try_new(lease_id)
                .with_context(|| format!("job {job_id} recorded an invalid lease identifier"));
        }
        if let Ok(lease_id) = LeaseId::try_new(job_id.to_owned()) {
            return Ok(lease_id);
        }
        bail!("no detached job {job_id} and no lease by that identifier")
    }

    /// Builds the resumable report shared by `tinycorgi_run` and `tinycorgi_wait`.
    async fn job_report(&self, state: &JobState) -> anyhow::Result<Value> {
        let tail = self
            .store
            .tail_log(&state.job_id, REPORT_TAIL_LINES as usize)?;
        let mut report = json!({
            "job_id": state.job_id,
            "status": state.status.as_str(),
            "lease_id": state.lease_id,
            "command": state.command,
            "cwd": state.cwd,
            "elapsed_sec": state.elapsed_sec(),
            "exit_code": state.exit_code,
            "log_path": self.store.log_path(&state.job_id),
            "tail_output": tail,
        });
        let Some(object) = report.as_object_mut() else {
            bail!("job report is always a JSON object");
        };
        if state.status.is_terminal() {
            if let Some(diagnosis) = self.diagnosis(state).await {
                object.insert("diagnosis".to_owned(), diagnosis);
            }
        } else {
            object.insert(
                "next".to_owned(),
                json!({
                    "tool": "tinycorgi_wait",
                    "arguments": {"job_id": state.job_id, "wait_sec": bounded_wait_sec(None)},
                }),
            );
        }
        Ok(report)
    }

    /// Reads the stored diagnosis, tolerating a brief persistence lag after a terminal snapshot.
    async fn diagnosis(&self, state: &JobState) -> Option<Value> {
        let lease_id = state.lease_id.clone()?;
        let path = HistoryStore::default_db_path();
        for _ in 0..DIAGNOSIS_ATTEMPTS {
            if let Ok(store) = HistoryStore::open_read_only(&path)
                && let Ok(Some(diagnosis)) = store.get_diagnosis(&lease_id)
            {
                return serde_json::to_value(diagnosis).ok();
            }
            tokio::time::sleep(DIAGNOSIS_RETRY_INTERVAL).await;
        }
        None
    }

    fn resolve_cwd(&self, requested: Option<&Value>) -> anyhow::Result<PathBuf> {
        let Some(raw) = requested else {
            return Ok(self.cwd.clone());
        };
        let path = raw
            .as_str()
            .context("cwd must be a string path")?
            .to_owned();
        let path = PathBuf::from(path);
        if !path.is_dir() {
            bail!("cwd {} is not a directory", path.display());
        }
        Ok(path)
    }
}

fn initialize_result(params: &Value) -> Value {
    let requested = params.get("protocolVersion").and_then(Value::as_str);
    let protocol_version = requested
        .filter(|version| SUPPORTED_PROTOCOL_VERSIONS.contains(version))
        .unwrap_or(LATEST_PROTOCOL_VERSION);
    json!({
        "protocolVersion": protocol_version,
        "capabilities": {"tools": {"listChanged": false}},
        "serverInfo": {"name": "tinycorgi", "version": env!("CARGO_PKG_VERSION")},
        "instructions": "Run build and test commands through tinycorgi_run; continue long jobs with tinycorgi_wait.",
    })
}

fn is_notification(method: &str) -> bool {
    method.starts_with("notifications/") || method == "initialized"
}

fn error_response(id: &Value, code: i64, message: &str) -> String {
    json!({
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "error": {"code": code, "message": message},
    })
    .to_string()
}

/// Names of the six MCP tools, in the order they are advertised.
const TOOL_NAMES: [&str; 6] = [
    "tinycorgi_run",
    "tinycorgi_wait",
    "tinycorgi_status",
    "tinycorgi_logs",
    "tinycorgi_explain",
    "tinycorgi_cancel",
];

fn tool_definitions() -> Value {
    json!([
        {
            "name": "tinycorgi_run",
            "description": "Run a build or test command under tinycorgi resource-aware scheduling. Waits at most wait_sec (default 45, max 50); if the command is still queued or running, returns its job_id for tinycorgi_wait.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "command": {"type": "array", "items": {"type": "string"}, "minItems": 1},
                    "cwd": {"type": "string", "description": "Working directory; defaults to the MCP server directory."},
                    "wait_sec": {"type": "integer", "minimum": 0, "maximum": 50, "description": "Bounded wait in seconds (default 45)."},
                    "locks": {"type": "array", "items": {"type": "string"}, "description": "Exclusive lock keys such as host:port:5432."},
                    "max_workers": {"type": "integer", "minimum": 1, "description": "Upper bound on worker count."},
                },
                "required": ["command"],
            },
        },
        {
            "name": "tinycorgi_wait",
            "description": "Continue waiting for a job returned by tinycorgi_run. Each call returns the newest status plus the latest log tail, so a 20 minute suite can be followed across many bounded waits.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": {"type": "string"},
                    "wait_sec": {"type": "integer", "minimum": 0, "maximum": 50, "description": "Bounded wait in seconds (default 45)."},
                },
                "required": ["job_id"],
            },
        },
        {
            "name": "tinycorgi_status",
            "description": "Report host headroom, memory pressure, running leases, queued requests, and held locks.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_only": {"type": "boolean", "description": "Restrict the report to this agent session."},
                },
            },
        },
        {
            "name": "tinycorgi_logs",
            "description": "Read the newest lines of a job's bounded output log.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": {"type": "string"},
                    "tail_lines": {"type": "integer", "minimum": 1, "maximum": 2000, "description": "Lines to return (default 100)."},
                },
                "required": ["job_id"],
            },
        },
        {
            "name": "tinycorgi_explain",
            "description": "Return the stored Diagnosis payload for a finished job, including OOM evidence, the historical p90 ratio, and the recommended action.",
            "inputSchema": {
                "type": "object",
                "properties": {"job_id": {"type": "string"}},
                "required": ["job_id"],
            },
        },
        {
            "name": "tinycorgi_cancel",
            "description": "Cancel a queued or running job owned by this agent session and reclaim its containment.",
            "inputSchema": {
                "type": "object",
                "properties": {"job_id": {"type": "string"}},
                "required": ["job_id"],
            },
        },
    ])
}

fn required_string(arguments: &Value, key: &str) -> anyhow::Result<String> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .with_context(|| format!("{key} must be a string"))
}

fn string_array(arguments: &Value, key: &str) -> anyhow::Result<Vec<String>> {
    let array = arguments
        .get(key)
        .and_then(Value::as_array)
        .with_context(|| format!("{key} must be an array of strings"))?;
    array
        .iter()
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .with_context(|| format!("{key} must contain only strings"))
        })
        .collect()
}

fn optional_string_array(arguments: &Value, key: &str) -> anyhow::Result<Vec<String>> {
    if arguments.get(key).is_none_or(Value::is_null) {
        return Ok(Vec::new());
    }
    string_array(arguments, key)
}

fn optional_u32(arguments: &Value, key: &str) -> anyhow::Result<Option<u32>> {
    match arguments.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => {
            let raw = value
                .as_u64()
                .with_context(|| format!("{key} must be a non-negative integer"))?;
            Ok(Some(
                u32::try_from(raw).with_context(|| format!("{key} must fit in 32 bits"))?,
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server() -> Server {
        let cwd = std::env::current_dir().expect("cwd");
        Server {
            store: JobStore::resolve(Some(&std::env::temp_dir().join("tinycorgi-mcp-tests"))),
            socket: None,
            config: None,
            session: SessionId::try_new("mcp-test-session").expect("session"),
            cwd,
        }
    }

    #[tokio::test]
    async fn initialize_negotiates_a_supported_protocol_version() {
        let server = server();
        let reply = server
            .handle_line(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}"#)
            .await
            .expect("initialize replies");
        let value: Value = serde_json::from_str(&reply).expect("json reply");
        assert_eq!(value["result"]["protocolVersion"], "2024-11-05");
        assert_eq!(
            value["result"]["capabilities"]["tools"]["listChanged"],
            false
        );
        assert_eq!(value["id"], 1);

        let unknown = server
            .handle_line(r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"1999-01-01"}}"#)
            .await
            .expect("initialize replies");
        let value: Value = serde_json::from_str(&unknown).expect("json reply");
        assert_eq!(value["result"]["protocolVersion"], LATEST_PROTOCOL_VERSION);
    }

    #[tokio::test]
    async fn tools_list_advertises_exactly_the_six_named_tools() {
        let server = server();
        let reply = server
            .handle_line(r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#)
            .await
            .expect("tools/list replies");
        let value: Value = serde_json::from_str(&reply).expect("json reply");
        let names: Vec<&str> = value["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        assert_eq!(names, TOOL_NAMES);
    }

    #[tokio::test]
    async fn notifications_never_produce_a_response() {
        let server = server();
        assert!(
            server
                .handle_line(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn malformed_and_unknown_requests_return_json_rpc_errors() {
        let server = server();
        let parse: Value =
            serde_json::from_str(&server.handle_line("{not json").await.expect("parse error"))
                .expect("json reply");
        assert_eq!(parse["error"]["code"], PARSE_ERROR);

        let unknown: Value = serde_json::from_str(
            &server
                .handle_line(r#"{"jsonrpc":"2.0","id":4,"method":"resources/list"}"#)
                .await
                .expect("unknown method"),
        )
        .expect("json reply");
        assert_eq!(unknown["error"]["code"], METHOD_NOT_FOUND);

        let tool: Value = serde_json::from_str(
            &server
                .handle_line(r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"tinycorgi_deploy","arguments":{}}}"#)
                .await
                .expect("unknown tool"),
        )
        .expect("json reply");
        assert_eq!(tool["error"]["code"], INVALID_PARAMS);
    }

    #[tokio::test]
    async fn tool_argument_errors_are_reported_as_tool_errors() {
        let server = server();
        let reply: Value = serde_json::from_str(
            &server
                .handle_line(r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"tinycorgi_run","arguments":{"command":[]}}}"#)
                .await
                .expect("tool error reply"),
        )
        .expect("json reply");
        assert_eq!(reply["result"]["isError"], true);
        assert!(
            reply["result"]["content"][0]["text"]
                .as_str()
                .expect("text content")
                .contains("non-empty command")
        );
    }

    #[test]
    fn bounded_wait_is_clamped_for_every_mcp_entry_point() {
        assert_eq!(bounded_wait_sec(None), 45);
        assert_eq!(bounded_wait_sec(Some(500)), 50);
        assert_eq!(bounded_tail_lines(None), 100);
        assert_eq!(bounded_tail_lines(Some(0)), 1);
        assert_eq!(bounded_tail_lines(Some(u32::MAX)), 2000);
    }
}

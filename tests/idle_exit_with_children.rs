//! A daemon that has spawned a child process must still idle-exit.
//!
//! The signal self-pipe used to be created without `FD_CLOEXEC`, so every
//! process a tool spawned inherited its write end. When the idle timeout fired,
//! the daemon unlinked its socket and then joined the signal watcher, which was
//! waiting for an EOF that could never come while the child held a copy of
//! the descriptor. The result was a headless process, socket gone, still
//! holding the claim lock on the socket path - and every later shim refused.
//!
//! The daemon runs in a copy of this test binary rather than in a thread:
//! "the process exits" is the assertion, and signal handlers are process-wide.

#![cfg(unix)]

use serde_json::Value;
use sml_mcps::transport::{Transport, UnixTransport};
use sml_mcps::types::JsonRpcMessage;
use sml_mcps::{CallToolResult, Result, ServerConfig, Tool, ToolEnv, UnixServer};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use std::{fs, thread};

/// Set in the copy of this binary that plays the daemon; holds its socket path.
const DAEMON_SOCKET: &str = "SML_MCPS_IDLE_CHILD_SOCKET";

/// Where the daemon's tool records the PID of the child it spawned, so the
/// test can reap it rather than leave a `sleep` behind.
fn child_pid_path(socket: &Path) -> PathBuf {
    socket.with_extension("child")
}

/// Spawns a long-lived child and returns without waiting for it - what an
/// agent supervisor or any tool that shells out does.
struct SpawnChildTool;

impl Tool<()> for SpawnChildTool {
    fn name(&self) -> &str {
        "spawn_child"
    }
    fn description(&self) -> &str {
        "Start `sleep 30` and leave it running"
    }
    fn schema(&self) -> Value {
        serde_json::json!({ "type": "object", "properties": {} })
    }
    fn execute(&self, _a: Value, _ctx: &mut (), _e: &ToolEnv) -> Result<CallToolResult> {
        // Null stdio: the child must hold nothing of ours but what it inherits
        // by accident, which is the descriptor under test.
        let child = Command::new("sleep")
            .arg("30")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;

        let socket = std::env::var_os(DAEMON_SOCKET).expect("daemon socket");
        fs::write(child_pid_path(Path::new(&socket)), child.id().to_string())?;
        Ok(CallToolResult::text(child.id().to_string()))
    }
}

/// The daemon side. Ignored so it never runs as a test of its own: the test
/// below starts it with `--ignored --exact` in a fresh process.
#[test]
#[ignore = "run as the daemon by test_a_daemon_that_spawned_a_child_still_idles_out"]
fn idle_exit_child_daemon() {
    let Some(socket) = std::env::var_os(DAEMON_SOCKET) else {
        return;
    };

    UnixServer::<()>::new(ServerConfig {
        name: "idle-child".into(),
        version: "1.0.0".into(),
        ..Default::default()
    })
    .idle_timeout(Duration::from_millis(300))
    .with_tools(|server| server.add_tool(SpawnChildTool))
    .serve(PathBuf::from(socket), |_| ())
    .expect("the daemon should serve and then idle out cleanly");
}

/// Start the daemon process on `socket`.
fn start_daemon(socket: &Path) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["idle_exit_child_daemon", "--exact", "--ignored"])
        .env(DAEMON_SOCKET, socket)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("failed to start the daemon process")
}

fn connect_retry(path: &Path, timeout: Duration) -> UnixTransport {
    let deadline = Instant::now() + timeout;
    loop {
        match UnixTransport::connect(path) {
            Ok(t) => return t,
            Err(e) if Instant::now() >= deadline => panic!("daemon never listened: {e}"),
            Err(_) => thread::sleep(Duration::from_millis(25)),
        }
    }
}

fn request(t: &mut UnixTransport, id: i64, method: &str, params: Value) -> Value {
    t.write(&JsonRpcMessage::request(id, method, Some(params)))
        .unwrap();
    match t.read().unwrap() {
        JsonRpcMessage::Response(r) => r.result.expect("expected a result"),
        other => panic!("expected a response, got {other:?}"),
    }
}

/// Wait for `child` to exit, or give up and say so.
fn exits_within(child: &mut Child, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            return true;
        }
        thread::sleep(Duration::from_millis(25));
    }
    false
}

/// Kills both processes and removes the files, however the test ends.
struct Cleanup {
    daemon: Child,
    socket: PathBuf,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = self.daemon.kill();
        let _ = self.daemon.wait();
        let pid_file = child_pid_path(&self.socket);
        if let Some(pid) = fs::read_to_string(&pid_file)
            .ok()
            .and_then(|s| s.trim().parse::<i32>().ok())
        {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = fs::remove_file(&pid_file);
        // The socket and its claim lock live in a temp directory that goes
        // with the test.
    }
}

#[test]
fn test_a_daemon_that_spawned_a_child_still_idles_out() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("idle.sock");
    let mut run = Cleanup {
        daemon: start_daemon(&socket),
        socket: socket.clone(),
    };

    let mut client = connect_retry(&socket, Duration::from_secs(10));
    request(
        &mut client,
        1,
        "initialize",
        serde_json::json!({
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": { "name": "idle-child-test", "version": "1.0" }
        }),
    );
    let spawned = request(
        &mut client,
        2,
        "tools/call",
        serde_json::json!({ "name": "spawn_child", "arguments": {} }),
    );
    let child_pid: i32 = spawned["content"][0]["text"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .expect("the tool reports its child's PID");
    assert!(
        unsafe { libc::kill(child_pid, 0) } == 0,
        "the child has to outlive the call for this to test anything"
    );

    // The only client leaves; 300 ms later the daemon is idle and should go.
    drop(client);

    assert!(
        exits_within(&mut run.daemon, Duration::from_secs(5)),
        "the daemon hung on its way out while its child (pid {child_pid}) was alive \
         (socket already unlinked: {})",
        fs::symlink_metadata(&socket).is_err()
    );
    assert!(
        fs::symlink_metadata(&socket).is_err(),
        "the socket should be gone"
    );
    let status = run.daemon.wait().unwrap();
    assert!(status.success(), "the daemon should exit cleanly: {status}");
    assert!(
        unsafe { libc::kill(child_pid, 0) } == 0,
        "and the child it left running is none of its business"
    );
}

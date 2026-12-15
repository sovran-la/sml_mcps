//! What the upgrade end-to-end tests share: the `graceful_upgrade` example,
//! built once; a shim spoken to over its stdio; and the daemon's files.
//!
//! Every wait here is bounded by [`PATIENCE`] and every read comes off a
//! channel, so a regression fails a test instead of hanging the suite.

#![allow(dead_code)] // each test binary uses its own subset

use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::{Duration, Instant};
use std::{fs, thread};

/// How long any single step gets before the test calls it a failure.
pub const PATIENCE: Duration = Duration::from_secs(20);

/// The `graceful_upgrade` example, built once for the whole test binary.
///
/// Built once rather than per test: cargo replaces the binary by unlinking and
/// re-linking it, so a test that checked `exists()` just before another build's
/// unlink would go on to spawn a path that had ceased to exist.
pub static EXAMPLE: std::sync::LazyLock<PathBuf> = std::sync::LazyLock::new(|| {
    let status = Command::new(env!("CARGO"))
        .args(["build", "--example", "graceful_upgrade"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("failed to run cargo build");
    assert!(
        status.success(),
        "cargo build --example graceful_upgrade failed"
    );
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/debug/examples/graceful_upgrade");
    assert!(path.exists(), "example binary not found at {path:?}");
    path
});

/// A private directory holding one test's socket, claim files, counter and
/// binaries. Dropping it kills every daemon it saw and removes the directory.
pub struct Scene {
    pub dir: PathBuf,
    pids: Vec<i32>,
}

impl Scene {
    pub fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::SeqCst);
        // Short, because a socket path has to fit in `sun_path`.
        let dir = std::env::temp_dir().join(format!("sml_gu_{}_{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self {
            dir,
            pids: Vec::new(),
        }
    }

    pub fn socket(&self) -> PathBuf {
        self.dir.join("server.sock")
    }

    pub fn sibling(&self, extension: &str) -> PathBuf {
        self.socket().with_extension(extension)
    }

    /// The pid the pid file names, waiting for one to be written.
    pub fn daemon_pid(&mut self) -> i32 {
        let pid = wait_until("a pid file", || {
            fs::read_to_string(self.sibling("pid"))
                .ok()?
                .trim()
                .parse()
                .ok()
        });
        self.pids.push(pid);
        pid
    }

    /// A copy of the example under `name`: its own file, so its own identity.
    pub fn copy_binary(&self, name: &str) -> PathBuf {
        let path = self.dir.join(name);
        let staged = self.dir.join(format!(".{name}.new"));
        fs::copy(&*EXAMPLE, &staged).unwrap();
        // A rename, the way an installer swaps a binary: a new inode at the
        // old path, while a running process keeps the old one.
        fs::rename(&staged, &path).unwrap();
        path
    }

    /// Start `--daemon` from `binary` and wait for the launcher to return.
    pub fn launch_daemon(&self, binary: &Path) {
        let mut child = Command::new(binary)
            .args(["--daemon", "--socket", self.socket().to_str().unwrap()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let status = wait_until("the launcher to return", || child.try_wait().unwrap());
        assert!(status.success(), "the launcher exited with {status}");
    }

    /// Whether someone holds the claim on the socket path.
    pub fn claim_is_held(&self) -> bool {
        let file = fs::File::open(self.sibling("lock")).unwrap();
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        rc != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EWOULDBLOCK)
    }
}

impl Drop for Scene {
    fn drop(&mut self) {
        if let Some(pid) = fs::read_to_string(self.sibling("pid"))
            .ok()
            .and_then(|s| s.trim().parse().ok())
        {
            self.pids.push(pid);
        }
        for pid in &self.pids {
            unsafe { libc::kill(*pid, libc::SIGKILL) };
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

pub fn alive(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

pub fn signal(pid: i32, sig: libc::c_int) {
    assert_eq!(unsafe { libc::kill(pid, sig) }, 0, "could not signal {pid}");
}

/// Poll `f` until it gives `Some`, or fail the test after [`PATIENCE`].
pub fn wait_until<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + PATIENCE;
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(Instant::now() < deadline, "gave up waiting for {what}");
        thread::sleep(Duration::from_millis(20));
    }
}

pub fn wait_for_exit(pid: i32) {
    wait_until(&format!("pid {pid} to exit"), || {
        (!alive(pid)).then_some(())
    });
}

/// A shim process, as an MCP client launches one: no mode flag.
pub struct Shim {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: Receiver<String>,
    /// Messages read while looking for something else.
    backlog: Vec<Value>,
}

impl Shim {
    pub fn start(binary: &Path, scene: &Scene) -> Self {
        let mut child = Command::new(binary)
            .args(["--socket", scene.socket().to_str().unwrap()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("failed to spawn shim");
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { return };
                if tx.send(line).is_err() {
                    return;
                }
            }
        });
        Self {
            stdin: child.stdin.take(),
            child,
            lines,
            backlog: Vec::new(),
        }
    }

    /// Start a shim and complete the handshake, declaring elicitation.
    pub fn connected(binary: &Path, scene: &Scene) -> Self {
        let mut shim = Self::start(binary, scene);
        shim.send(json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": { "elicitation": {} },
                "clientInfo": { "name": "e2e", "version": "1" }
            }
        }));
        shim.response(1);
        shim.send(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }));
        shim
    }

    pub fn send(&mut self, message: Value) {
        let stdin = self.stdin.as_mut().expect("shim stdin");
        writeln!(stdin, "{message}").unwrap();
        stdin.flush().unwrap();
    }

    /// Start a tool call without waiting for its answer.
    pub fn call(&mut self, id: i64, tool: &str, arguments: Value) {
        self.send(json!({
            "jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": { "name": tool, "arguments": arguments }
        }));
    }

    /// Call a tool and hand back its text.
    pub fn text(&mut self, id: i64, tool: &str) -> String {
        self.call(id, tool, json!({}));
        tool_text(&self.response(id))
    }

    /// The first message `matches` accepts, earlier ones kept for later.
    pub fn find(&mut self, what: &str, matches: impl Fn(&Value) -> bool) -> Value {
        if let Some(i) = self.backlog.iter().position(&matches) {
            return self.backlog.remove(i);
        }
        let deadline = Instant::now() + PATIENCE;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = match self.lines.recv_timeout(left) {
                Ok(line) => line,
                Err(RecvTimeoutError::Timeout) => panic!("no {what}; saw {:?}", self.backlog),
                Err(RecvTimeoutError::Disconnected) => {
                    panic!("the shim hung up before {what}; saw {:?}", self.backlog)
                }
            };
            let message: Value = serde_json::from_str(&line).expect("a non-JSON line");
            if matches(&message) {
                return message;
            }
            self.backlog.push(message);
        }
    }

    /// The response to request `id`, success or error.
    pub fn response(&mut self, id: i64) -> Value {
        self.find(&format!("response {id}"), |m| {
            m["id"] == json!(id) && m.get("method").is_none()
        })
    }

    pub fn notification(&mut self, method: &str) -> Value {
        self.find(method, |m| m["method"] == method && m.get("id").is_none())
    }

    /// The `wait_for` tool's log line: proof the call is running in the daemon.
    pub fn entered(&mut self) {
        self.find("the wait_for log line", |m| {
            m["method"] == "notifications/message"
                && m["params"]["data"].to_string().contains("waiting for")
        });
    }

    /// Close stdin, and wait for the shim to exit.
    pub fn hang_up(mut self) -> std::process::ExitStatus {
        drop(self.stdin.take());
        wait_until("the shim to exit", || self.child.try_wait().unwrap())
    }
}

impl Drop for Shim {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The text of a successful tool call's response.
pub fn tool_text(response: &Value) -> String {
    assert!(
        response.get("error").is_none(),
        "the call failed: {response}"
    );
    response["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("no text in {response}"))
        .to_string()
}

/// The pid at the end of a tool's text: `... (pid 123)`.
pub fn pid_in(text: &str) -> i32 {
    let tail = text.rsplit("(pid ").next().unwrap();
    tail.trim_end_matches(')')
        .parse()
        .unwrap_or_else(|_| panic!("no pid in {text:?}"))
}

//! A shim process spoken to over its stdio, as an MCP client would.

use super::{PATIENCE, Scene, spawn, wait_until};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::thread;
use std::time::Instant;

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
        let mut child = spawn(
            Command::new(binary)
                .args(["--socket", scene.socket().to_str().unwrap()])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null()),
        )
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

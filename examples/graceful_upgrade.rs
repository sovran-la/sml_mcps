//! Upgrading a daemon without dropping its sessions.
//!
//! The same daemon/shim pattern as `examples/serve_daemon.rs`, with the three
//! things an upgrade needs:
//!
//! - **A drain hook.** The counter lives in the daemon's memory and is saved
//!   to `counter` beside the socket by [`DaemonOptions::on_drain`], which runs
//!   before the socket path is released - so the next daemon loads the value
//!   the last one left.
//! - **A graceful stop.** `kill <pid>` (SIGTERM), `stop_daemon`, the CLI's
//!   `stop`, or a shim that finds the daemon's binary replaced all mean the
//!   same thing: stop accepting, release the socket, finish what is in
//!   flight, exit.
//! - **Sessions that carry on.** The shim reconnects to the successor and the
//!   client keeps going, told only that its tool list may have changed.
//!
//! Try it:
//! ```text
//! cargo build --example graceful_upgrade
//! B=target/debug/examples/graceful_upgrade
//! mkdir -p /tmp/gu
//!
//! # A session, held open (the shim starts the daemon):
//! (printf '%s\n' \
//!   '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"sh","version":"1"}}}' \
//!   '{"jsonrpc":"2.0","method":"notifications/initialized"}' \
//!   '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"increment"}}'; \
//!   sleep 5; \
//!   printf '%s\n' '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"increment"}}'; \
//!   sleep 1) | $B --socket /tmp/gu/server.sock
//!
//! # Meanwhile, in another terminal, within those five seconds:
//! kill $(cat /tmp/gu/server.pid)
//! ```
//!
//! The second call is answered by a new daemon, with the counter at 2.
//!
//! With `GRACEFUL_UPGRADE_TCP=127.0.0.1:7744` in the daemon's environment it
//! also listens on that TCP port, and gives the port back when it drains, so
//! its successor can listen there while it finishes its last calls.

#[cfg(unix)]
fn main() -> sml_mcps::Result<()> {
    use serde_json::Value;
    use sml_mcps::{
        CallToolResult, DaemonOptions, ElicitSchema, LogLevel, McpError, Result, Server,
        ServerConfig, TcpSocketListener, Tool, ToolEnv, user_socket_path,
    };
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Arc, OnceLock};
    use std::time::{Duration, Instant};

    /// The daemon's state: loaded once, in the daemon, and saved on drain.
    struct State {
        file: PathBuf,
        counter: AtomicI64,
    }

    impl State {
        fn load(file: PathBuf) -> Self {
            let counter = std::fs::read_to_string(&file)
                .ok()
                .and_then(|text| text.trim().parse().ok())
                .unwrap_or(0);
            Self {
                file,
                counter: AtomicI64::new(counter),
            }
        }

        fn save(&self) {
            let value = self.counter.load(Ordering::SeqCst);
            if let Err(e) = std::fs::write(&self.file, format!("{value}\n")) {
                eprintln!("could not save the counter: {e}");
            }
        }
    }

    struct Ctx {
        state: Arc<State>,
    }

    /// Bump the counter, and say which daemon did it.
    struct Increment;
    impl Tool<Ctx> for Increment {
        fn name(&self) -> &str {
            "increment"
        }
        fn description(&self) -> &str {
            "Increment the daemon's counter"
        }
        fn schema(&self) -> Value {
            serde_json::json!({ "type": "object", "properties": {} })
        }
        fn execute(&self, _a: Value, ctx: &mut Ctx, _e: &ToolEnv) -> Result<CallToolResult> {
            let value = ctx.state.counter.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(CallToolResult::text(format!(
                "counter = {value} (pid {})",
                std::process::id()
            )))
        }
    }

    /// Which daemon is answering.
    struct Whoami;
    impl Tool<Ctx> for Whoami {
        fn name(&self) -> &str {
            "whoami"
        }
        fn description(&self) -> &str {
            "Report the daemon's process id"
        }
        fn schema(&self) -> Value {
            serde_json::json!({ "type": "object", "properties": {} })
        }
        fn execute(&self, _a: Value, _c: &mut Ctx, _e: &ToolEnv) -> Result<CallToolResult> {
            Ok(CallToolResult::text(format!(
                "daemon (pid {})",
                std::process::id()
            )))
        }
    }

    /// A long call: waits for a file to appear, logging when it starts. A
    /// stand-in for any tool that is mid-flight when the daemon is told to
    /// stop - the drain lets it finish.
    struct WaitFor;
    impl Tool<Ctx> for WaitFor {
        fn name(&self) -> &str {
            "wait_for"
        }
        fn description(&self) -> &str {
            "Wait (up to a minute) for a file to exist"
        }
        fn schema(&self) -> Value {
            serde_json::json!({
                "type": "object",
                "properties": { "path": { "type": "string" } },
                "required": ["path"]
            })
        }
        fn execute(&self, args: Value, _c: &mut Ctx, env: &ToolEnv) -> Result<CallToolResult> {
            let path = args["path"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("path".into()))?;
            env.log(LogLevel::Info, format!("waiting for {path}"))?;

            let deadline = Instant::now() + Duration::from_secs(60);
            while !Path::new(path).exists() {
                if Instant::now() > deadline {
                    return Ok(CallToolResult::error("gave up waiting"));
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Ok(CallToolResult::text(format!(
                "{path} appeared (pid {})",
                std::process::id()
            )))
        }
    }

    /// Ask the client a question - an elicitation in flight across a drain.
    struct Ask;
    impl Tool<Ctx> for Ask {
        fn name(&self) -> &str {
            "ask"
        }
        fn description(&self) -> &str {
            "Ask the user for a word"
        }
        fn schema(&self) -> Value {
            serde_json::json!({ "type": "object", "properties": {} })
        }
        fn execute(&self, _a: Value, _c: &mut Ctx, env: &ToolEnv) -> Result<CallToolResult> {
            let answer = env.elicit_form(
                "A word, please",
                ElicitSchema::new()
                    .string("word", |f| f.title("Any word"))
                    .required("word")
                    .build(),
            )?;
            let word = answer
                .content
                .as_ref()
                .and_then(|c| c.get("word"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Ok(CallToolResult::text(format!(
                "{:?} {word} (pid {})",
                answer.action,
                std::process::id()
            )))
        }
    }

    let args: Vec<String> = std::env::args().collect();
    let socket_path = args
        .iter()
        .position(|a| a == "--socket")
        .and_then(|i| args.get(i + 1))
        .map(PathBuf::from)
        .unwrap_or_else(|| user_socket_path("sml_mcps-graceful-upgrade-example", "server.sock"));

    let mut server: Server<Ctx> = Server::new(ServerConfig {
        name: "graceful-upgrade-example".to_string(),
        version: "1.0.0".to_string(),
        ..Default::default()
    });
    server.add_tool(Increment)?;
    server.add_tool(Whoami)?;
    server.add_tool(WaitFor)?;
    server.add_tool(Ask)?;

    // Loaded on first use, which is in the daemon: never in a shim, and
    // never before the fork.
    let state_file = socket_path.with_file_name("counter");
    let state: Arc<OnceLock<Arc<State>>> = Arc::new(OnceLock::new());
    let get = {
        let state = state.clone();
        move || {
            state
                .get_or_init(|| Arc::new(State::load(state_file.clone())))
                .clone()
        }
    };
    let on_drain = {
        let get = get.clone();
        move || get().save()
    };

    let mut options = DaemonOptions::new(&socket_path)
        .idle_timeout(Duration::from_secs(300))
        .on_drain(on_drain);
    // Bound in the daemon only: a shim must never take the port.
    if let Ok(addr) = std::env::var("GRACEFUL_UPGRADE_TCP") {
        options = options.listener_with(move || TcpSocketListener::bind(addr.as_str()));
    }

    server.serve_daemon_with(options, move |_conn_id| Ctx { state: get() })
}

#[cfg(not(unix))]
fn main() {
    eprintln!("The graceful_upgrade example requires a Unix platform.");
}

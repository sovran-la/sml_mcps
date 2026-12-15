//! A whole [`UnixServer`] draining, with its drain hook held on a channel so
//! each test can look at the daemon between "asked to stop" and "released".

use super::*;
use crate::server::{Server, Tool, ToolEnv};
use crate::transport::control::{StopOutcome, stop_daemon};
use crate::transport::{Transport, UnixTransport};
use crate::types::{CallToolResult, JsonRpcMessage};
use serde_json::{Value, json};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Instant;

/// How long "still open" is watched for before it counts as true.
pub(super) const WATCH: Duration = Duration::from_millis(750);

/// A latch the test opens: whoever waits on it blocks until then, and says
/// so as it starts waiting.
pub(super) struct Gate {
    entered: Mutex<Sender<()>>,
    open: Mutex<Receiver<()>>,
}

/// The test's end of a [`Gate`].
pub(super) struct Handle {
    entered: Receiver<()>,
    pub(super) open: Sender<()>,
}

pub(super) fn gate() -> (Arc<Gate>, Handle) {
    let (entered_tx, entered) = channel();
    let (open, open_rx) = channel();
    let gate = Gate {
        entered: Mutex::new(entered_tx),
        open: Mutex::new(open_rx),
    };
    (Arc::new(gate), Handle { entered, open })
}

impl Gate {
    pub(super) fn pass(&self) {
        let _ = self.entered.lock().unwrap().send(());
        let _ = self.open.lock().unwrap().recv();
    }
}

impl Handle {
    pub(super) fn wait_entered(&self) {
        self.entered
            .recv_timeout(Duration::from_secs(20))
            .expect("nothing reached the gate");
    }
}

/// A tool call that stays in flight until its gate is opened.
struct Hold(Arc<Gate>);

impl Tool<()> for Hold {
    fn name(&self) -> &str {
        "hold"
    }
    fn description(&self) -> &str {
        "Wait for the test"
    }
    fn schema(&self) -> Value {
        json!({ "type": "object", "properties": {} })
    }
    fn execute(&self, _a: Value, _c: &mut (), _e: &ToolEnv) -> Result<CallToolResult> {
        self.0.pass();
        Ok(CallToolResult::text("held"))
    }
}

/// A daemon on `socket` whose drain hook waits on `hook` and whose `hold`
/// tool waits on `call`, served on a thread and up before this returns.
fn serve(socket: &Path, hook: Arc<Gate>, call: Arc<Gate>) -> thread::JoinHandle<Result<()>> {
    let path = socket.to_path_buf();
    let handle = thread::spawn(move || {
        UnixServer::new(ServerConfig::default())
            .with_tools(move |s: &mut Server<()>| {
                s.add_tool(Hold(call.clone()))?;
                Ok(())
            })
            .on_drain(move || hook.pass())
            .serve(&path, |_| ())
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    while UnixStream::connect(socket).is_err() {
        assert!(Instant::now() < deadline, "the daemon never came up");
        thread::sleep(Duration::from_millis(10));
    }
    handle
}

/// A client that has completed its handshake.
fn session(socket: &Path) -> UnixTransport {
    let mut client = UnixTransport::connect(socket).unwrap();
    client
        .write(&JsonRpcMessage::request(
            1i64,
            "initialize",
            Some(json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": { "name": "test", "version": "1" }
            })),
        ))
        .unwrap();
    assert!(matches!(client.read(), Ok(JsonRpcMessage::Response(_))));
    client
        .write(&JsonRpcMessage::notification(
            "notifications/initialized",
            None,
        ))
        .unwrap();
    client
}

/// `stop_daemon` on a thread: it returns only once the path is released,
/// which is after the hook.
fn stop(socket: &Path) -> thread::JoinHandle<Result<StopOutcome>> {
    let path = socket.to_path_buf();
    thread::spawn(move || stop_daemon(&path))
}

#[test]
fn an_idle_session_is_not_closed_until_the_drain_hook_has_finished() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");
    let (hook, hook_handle) = gate();
    let (call, _call_handle) = gate();
    let daemon = serve(&socket, hook, call);

    let mut idle = session(&socket);
    let stopping = stop(&socket);
    hook_handle.wait_entered();

    // The hook is running: the daemon has not released its path, so a
    // session sent away now would find nobody to reconnect to.
    idle.set_read_timeout(Some(WATCH)).unwrap();
    assert!(
        matches!(idle.read(), Err(McpError::Timeout(_))),
        "an idle session stays open while the hook runs"
    );
    assert!(!stopping.is_finished(), "and stop has not returned either");

    hook_handle.open.send(()).unwrap();
    assert!(matches!(
        stopping.join().unwrap(),
        Ok(StopOutcome::Stopped { .. })
    ));
    idle.set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    assert!(
        matches!(idle.read(), Err(McpError::TransportClosed)),
        "released: the idle session is closed at once"
    );
    daemon.join().unwrap().unwrap();
}

#[test]
fn nothing_reaches_a_draining_daemon_by_another_link_to_its_socket() {
    // A client that resolved the socket path a moment before the unlink - or,
    // as here, holds a second link to the same socket - must not be left
    // waiting in a backlog the daemon will never serve while it finishes its
    // calls. It is turned away, at once.
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");
    let alias = dir.path().join("alias.sock");
    let (hook, hook_handle) = gate();
    let (call, call_handle) = gate();
    let daemon = serve(&socket, hook, call);
    std::fs::hard_link(&socket, &alias).unwrap();

    // A call in flight, so the daemon has a reason to stay.
    let mut busy = session(&socket);
    busy.write(&JsonRpcMessage::request(
        2i64,
        "tools/call",
        Some(json!({ "name": "hold", "arguments": {} })),
    ))
    .unwrap();
    call_handle.wait_entered();

    let stopping = stop(&socket);
    hook_handle.wait_entered();
    assert!(!socket.exists(), "premise: the socket file is gone");

    if let Ok(mut late) = UnixStream::connect(&alias) {
        use std::io::{ErrorKind, Read};
        // macOS will not set a timeout on a socket whose peer has gone,
        // which is itself the answer.
        if late.set_read_timeout(Some(WATCH)).is_ok() {
            match late.read(&mut [0u8; 1]) {
                Ok(0) => {}
                Err(e) if !matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                other => panic!("left waiting in a backlog nobody will serve: {other:?}"),
            }
        }
    }

    hook_handle.open.send(()).unwrap();
    assert!(matches!(
        stopping.join().unwrap(),
        Ok(StopOutcome::Stopped { .. })
    ));
    call_handle.open.send(()).unwrap();
    busy.set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    assert!(
        matches!(busy.read(), Ok(JsonRpcMessage::Response(_))),
        "the call in flight is still answered"
    );
    daemon.join().unwrap().unwrap();
}

//! Asking a running daemon to drain, over its own socket.
//!
//! [`stop_daemon`] connects to the socket, sends one request -
//! [`DRAIN_METHOD`] - and waits for the answer, which the daemon sends only
//! once it has stopped accepting, unlinked its socket and PID file, and
//! released its claim: the moment a successor could bind. The daemon then
//! carries on serving the connections it already has until each is idle (see
//! [`crate::transport::drain`]), and exits when the last one closes.
//!
//! Why a request on the socket rather than a signal to the PID in the PID
//! file: a PID file is a claim about a process, not proof of one. The daemon
//! that wrote it may be long gone and the number reused by something else of
//! this user's. The claim on the path is an `flock`, and the kernel will not
//! say who holds one. A connection to the socket, on the other hand, can only
//! reach the process listening on that path - which is, by definition, the
//! daemon - and the socket is checked to belong to this user before anything
//! is sent. So this never signals anything, and cannot reach the wrong process.
//!
//! The request is honoured only on connections that arrived over the daemon's
//! Unix socket, never over its extra listeners: a TCP client may be allowed to
//! call tools without being allowed to stop the daemon. And only as the first
//! message on its connection, which is how [`stop_daemon`] sends it: one
//! arriving later is answered as the unknown method it is. An MCP client
//! behind a shim is in the same position as that TCP client, but its first
//! message is the first on the shim's connection, so this check alone does
//! not keep it out: the session proxy behind `serve_daemon`
//! ([`crate::Bridge::run_reconnecting`]) answers the method itself and never
//! forwards it. [`crate::Bridge::run`] stays a transparent proxy and forwards
//! it like anything else.
//!
//! A request may also name the daemon it means, by process id. One that
//! names another is refused, and nothing is drained. That is how a shim
//! replacing an out-of-date daemon stops only the daemon it judged: the
//! verdict was reached on one daemon's identity record, and by the time the
//! request lands another shim may already have replaced that daemon with a
//! current one. `stop` names nobody, and drains whatever answers.

use crate::socket::owned_by_current_user;
use crate::transport::daemon_state::{Listeners, Shared, request_shutdown, wait_released};
use crate::transport::{Transport, UnixTransport};
use crate::types::{JsonRpcError, JsonRpcMessage, JsonRpcRequest, McpError, RequestId, Result};
use std::path::Path;
use std::time::Duration;

/// The JSON-RPC method a daemon answers by draining. Not an MCP method, and
/// not one a server can register: [`DrainTransport`](crate::transport::drain::DrainTransport)
/// answers it before the server sees it.
pub(crate) const DRAIN_METHOD: &str = "sml_mcps/drain";

/// The id [`stop_daemon`] sends its request with.
const DRAIN_ID: &str = "sml_mcps-drain";

/// The `data.reason` of the error a daemon answers a drain request naming
/// another process with.
pub(crate) const NOT_THIS_DAEMON: &str = "not_this_daemon";

/// The process a drain request names, if it names one.
///
/// `Err` for a `pid` that is present but not a process id: a request that
/// meant one daemon and cannot say which must not drain any.
pub(crate) fn named_pid(request: &JsonRpcRequest) -> std::result::Result<Option<u32>, ()> {
    match request.params.as_ref().and_then(|p| p.get("pid")) {
        None => Ok(None),
        Some(pid) => pid
            .as_u64()
            .and_then(|p| u32::try_from(p).ok())
            .map(Some)
            .ok_or(()),
    }
}

/// The answer to a drain request that names another process.
pub(crate) fn not_this_daemon(id: RequestId) -> JsonRpcMessage {
    JsonRpcMessage::error(
        id,
        JsonRpcError::invalid_params("the drain request names another daemon").with_data(
            serde_json::json!({
                "reason": NOT_THIS_DAEMON,
                "pid": std::process::id(),
            }),
        ),
    )
}

/// How long [`stop_daemon`] waits for the daemon to give up its socket path.
///
/// The daemon answers once it has stopped accepting and run its drain hook,
/// which should be quick; this bounds the wait for one that is wedged, so an
/// `install` cannot hang on it.
pub const STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// What the daemon side needs to start a drain and say when it is done.
pub(crate) struct DaemonCtl {
    shared: Shared,
    listeners: Listeners,
}

impl DaemonCtl {
    pub(crate) fn new(shared: Shared, listeners: Listeners) -> Self {
        Self { shared, listeners }
    }

    /// Stop accepting, everywhere. The same call a SIGTERM makes.
    pub(crate) fn request_drain(&self) {
        request_shutdown(&self.shared, &self.listeners);
    }

    /// Block until the socket path is free for a successor.
    pub(crate) fn wait_released(&self) {
        wait_released(&self.shared);
    }
}

/// What [`stop_daemon`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StopOutcome {
    /// Nothing answered on the socket. There is nothing to stop.
    NotRunning,
    /// The daemon has released the socket path and is draining: it serves
    /// the sessions it has until each is idle, then exits. `pid` is the
    /// daemon's own, as it reported it.
    Stopped {
        /// The daemon's process id.
        pid: u32,
    },
    /// The daemon closed the connection without answering, and its socket no
    /// longer answers either: it was already on its way out.
    AlreadyStopping,
    /// The daemon answered, but does not know the request - it was built
    /// with a version of this crate from before draining existed (0.7.6). It
    /// was left running: it exits by itself when idle.
    Unsupported,
}

/// Ask the daemon on `socket_path` to drain, and return once it has released
/// the socket path - not once it has exited, which waits on its clients.
///
/// Waits at most [`STOP_TIMEOUT`]. Nothing is ever signalled: the request goes
/// over the socket itself, which only the daemon listening on that path can
/// receive, so a stale PID file cannot point it at an unrelated process.
///
/// ```no_run
/// use sml_mcps::transport::{StopOutcome, stop_daemon};
///
/// match stop_daemon(sml_mcps::user_socket_path("my-mcp", "server.sock"))? {
///     StopOutcome::NotRunning => println!("not running"),
///     StopOutcome::Stopped { pid } => println!("daemon {pid} is draining"),
///     other => println!("{other:?}"),
/// }
/// # Ok::<(), sml_mcps::McpError>(())
/// ```
pub fn stop_daemon(socket_path: impl AsRef<Path>) -> Result<StopOutcome> {
    stop_daemon_within(socket_path.as_ref(), STOP_TIMEOUT)
}

/// [`stop_daemon`] with the wait supplied, for tests.
pub(crate) fn stop_daemon_within(socket_path: &Path, timeout: Duration) -> Result<StopOutcome> {
    match ask_to_drain(socket_path, timeout, None)? {
        Some(outcome) => Ok(outcome),
        // Only a request that names a daemon can be told it named another;
        // a daemon that says so anyway has refused, as an old one does.
        None => Ok(StopOutcome::Unsupported),
    }
}

/// Ask the daemon on `socket_path` to drain only if it is process `pid`.
///
/// `None` when the daemon answering is another one: it was left alone, and
/// whoever asked should use it. Otherwise as [`stop_daemon`].
pub(crate) fn stop_daemon_if(
    socket_path: &Path,
    pid: u32,
    timeout: Duration,
) -> Result<Option<StopOutcome>> {
    ask_to_drain(socket_path, timeout, Some(pid))
}

/// Send the drain request, naming `pid` if given. `None` when the daemon
/// answered that it is not `pid`.
fn ask_to_drain(
    socket_path: &Path,
    timeout: Duration,
    pid: Option<u32>,
) -> Result<Option<StopOutcome>> {
    if owned_by_current_user(socket_path) == Some(false) {
        return Err(McpError::Internal(format!(
            "socket {} belongs to another user - refusing to connect",
            socket_path.display()
        )));
    }

    let Ok(mut daemon) = UnixTransport::connect(socket_path) else {
        return Ok(Some(StopOutcome::NotRunning));
    };

    // Before the write: macOS will not set a timeout on a socket whose peer
    // has already closed, and an old daemon may answer and close at once. If
    // it cannot be set, the peer is gone and the read below will not block.
    let _ = daemon.set_read_timeout(Some(timeout));
    let params = pid.map(|pid| serde_json::json!({ "pid": pid }));
    let request = JsonRpcMessage::request(DRAIN_ID, DRAIN_METHOD, params);
    if daemon.write(&request).is_err() {
        return closed_without_answer(socket_path).map(Some);
    }

    loop {
        match daemon.read() {
            Ok(JsonRpcMessage::Response(response))
                if response.id == RequestId::String(DRAIN_ID.into()) =>
            {
                if let Some(error) = &response.error {
                    let elsewhere = error
                        .data
                        .as_ref()
                        .and_then(|d| d.get("reason"))
                        .is_some_and(|r| r == NOT_THIS_DAEMON);
                    if elsewhere && pid.is_some() {
                        return Ok(None);
                    }
                    return Ok(Some(StopOutcome::Unsupported));
                }
                let stopped = response
                    .result
                    .as_ref()
                    .and_then(|r| r.get("pid"))
                    .and_then(|p| p.as_u64())
                    .and_then(|p| u32::try_from(p).ok())
                    .unwrap_or(0);
                return Ok(Some(StopOutcome::Stopped { pid: stopped }));
            }
            // Nothing else is ours to read; a daemon has no reason to send it.
            Ok(_) => continue,
            Err(McpError::TransportClosed) => return closed_without_answer(socket_path).map(Some),
            Err(McpError::Timeout(_)) => {
                return Err(McpError::Timeout(format!(
                    "the daemon on {} did not release its socket within {:?}",
                    socket_path.display(),
                    timeout
                )));
            }
            Err(e) => return Err(e),
        }
    }
}

/// The daemon hung up without answering. If its socket no longer answers it
/// was already leaving. If it still does, that was a refusal - a daemon at
/// its connection ceiling closes new connections unread - and nothing has
/// been stopped.
fn closed_without_answer(socket_path: &Path) -> Result<StopOutcome> {
    match UnixTransport::connect(socket_path) {
        Ok(_) => Err(McpError::Internal(format!(
            "the daemon on {} closed the connection without answering (is it at its \
             connection limit?)",
            socket_path.display()
        ))),
        Err(_) => Ok(StopOutcome::AlreadyStopping),
    }
}

#[cfg(test)]
#[path = "control_tests.rs"]
mod tests;

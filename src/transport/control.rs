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
//! call tools without being allowed to stop the daemon.

use crate::socket::owned_by_current_user;
use crate::transport::daemon_state::{Listeners, Shared, request_shutdown, wait_released};
use crate::transport::{Transport, UnixTransport};
use crate::types::{JsonRpcMessage, McpError, RequestId, Result};
use std::path::Path;
use std::time::Duration;

/// The JSON-RPC method a daemon answers by draining. Not an MCP method, and
/// not one a server can register: [`DrainTransport`](crate::transport::drain::DrainTransport)
/// answers it before the server sees it.
pub(crate) const DRAIN_METHOD: &str = "sml_mcps/drain";

/// The id [`stop_daemon`] sends its request with.
const DRAIN_ID: &str = "sml_mcps-drain";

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
/// Waits at most [`STOP_TIMEOUT`]. Nothing is ever signalled: see the
/// [module documentation](self).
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

/// [`stop_daemon`] with the wait supplied, for the shim and for tests.
pub(crate) fn stop_daemon_within(socket_path: &Path, timeout: Duration) -> Result<StopOutcome> {
    if owned_by_current_user(socket_path) == Some(false) {
        return Err(McpError::Internal(format!(
            "socket {} belongs to another user - refusing to connect",
            socket_path.display()
        )));
    }

    let Ok(mut daemon) = UnixTransport::connect(socket_path) else {
        return Ok(StopOutcome::NotRunning);
    };

    // Before the write: macOS will not set a timeout on a socket whose peer
    // has already closed, and an old daemon may answer and close at once. If
    // it cannot be set, the peer is gone and the read below will not block.
    let _ = daemon.set_read_timeout(Some(timeout));
    let request = JsonRpcMessage::request(DRAIN_ID, DRAIN_METHOD, None);
    if daemon.write(&request).is_err() {
        return closed_without_answer(socket_path);
    }

    loop {
        match daemon.read() {
            Ok(JsonRpcMessage::Response(response))
                if response.id == RequestId::String(DRAIN_ID.into()) =>
            {
                if response.error.is_some() {
                    return Ok(StopOutcome::Unsupported);
                }
                let pid = response
                    .result
                    .as_ref()
                    .and_then(|r| r.get("pid"))
                    .and_then(|p| p.as_u64())
                    .and_then(|p| u32::try_from(p).ok())
                    .unwrap_or(0);
                return Ok(StopOutcome::Stopped { pid });
            }
            // Nothing else is ours to read; a daemon has no reason to send it.
            Ok(_) => continue,
            Err(McpError::TransportClosed) => return closed_without_answer(socket_path),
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

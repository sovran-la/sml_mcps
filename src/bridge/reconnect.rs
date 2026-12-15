//! A shim whose sessions outlive the daemon they started on.

use super::Bridge;
use super::session::{Dial, Policy, run_session};
use super::transform::ShimTransform;
use crate::transport::{Transport, UnixTransport};
use crate::types::{JsonRpcMessage, Result};
use std::path::PathBuf;
use std::sync::Arc;

/// How a shim reaches its daemon, and starts one when there is none.
///
/// The arguments [`Bridge::auto_start`] takes, kept so the shim can dial
/// again in the middle of a session.
///
/// ```ignore
/// let daemon = DaemonLauncher::new(socket_path, exe, &["--daemon"]);
/// Bridge::run_reconnecting(StdioTransport::new(), daemon)
/// ```
#[derive(Debug, Clone)]
pub struct DaemonLauncher {
    socket_path: PathBuf,
    daemon_bin: String,
    daemon_args: Vec<String>,
}

impl DaemonLauncher {
    /// The daemon on `socket_path`, started as `daemon_bin daemon_args...`.
    pub fn new(
        socket_path: impl Into<PathBuf>,
        daemon_bin: impl Into<String>,
        daemon_args: &[&str],
    ) -> Self {
        Self {
            socket_path: socket_path.into(),
            daemon_bin: daemon_bin.into(),
            daemon_args: daemon_args.iter().map(|a| a.to_string()).collect(),
        }
    }

    /// Connect, as [`Bridge::auto_start`] does - replacing an out-of-date
    /// daemon on the way.
    pub fn connect(&self) -> Result<UnixTransport> {
        Bridge::auto_start(&self.socket_path, &self.daemon_bin, &self.args())
    }

    fn args(&self) -> Vec<&str> {
        self.daemon_args.iter().map(String::as_str).collect()
    }

    /// Dial again mid-session: connect or start, but never replace.
    fn redial(self) -> Dial {
        Box::new(move || {
            super::reconnect(&self.socket_path, &self.daemon_bin, &self.args())
                .map(|t| Box::new(t) as Box<dyn Transport>)
        })
    }
}

impl Bridge {
    /// [`run`](Self::run) to the daemon `daemon` describes, carrying the
    /// session across the daemon going away.
    ///
    /// Connects with [`DaemonLauncher::connect`]. When the daemon closes the
    /// connection - a daemon that is draining closes each session at its next
    /// idle point, so that its successor can take over - the shim connects
    /// again (starting the daemon if need be), replays the client's
    /// `initialize` and `notifications/initialized`, discards the replayed
    /// handshake's answer, and sends the client
    /// `notifications/tools/list_changed` (and the `resources` and `prompts`
    /// variants when the server has those). The client carries on without
    /// reconnecting.
    ///
    /// What does not survive the switch, and what the client is told:
    ///
    /// - a request of the client's that the old daemon had not answered gets a
    ///   JSON-RPC error with its id (`-32603`, `data.reason =
    ///   "connection_lost"`): it may or may not have run;
    /// - a request of the old daemon's the client had not answered
    ///   (elicitation, sampling) is cancelled with `notifications/cancelled`,
    ///   and a late answer to it is dropped;
    /// - messages the client sends while the shim reconnects wait, and go to
    ///   the new daemon after the replayed handshake, in order.
    ///
    /// A client's `sml_mcps/drain` request is answered `-32601` (method not
    /// found) and never forwarded: a daemon honours that request as a
    /// connection's first message, and the shim's first message is its
    /// client's, so forwarding it would let one client drain the daemon
    /// under every other session.
    ///
    /// A daemon that keeps going away is not chased. The shim makes at most
    /// three reconnect attempts a minute, and failed ones count: a dial that
    /// fails, or a successor that refuses the replayed `initialize`, is tried
    /// again while the minute has room, and a session that needs more ends
    /// with an error. When the *client* hangs up, the session ends as
    /// [`run`](Self::run)'s does, and nothing reconnects.
    ///
    /// A reconnect takes whatever daemon is there: unlike the first
    /// connection, it never replaces an out-of-date one, so two builds sharing
    /// a socket cannot bounce each other's sessions back and forth.
    pub fn run_reconnecting<A: Transport + 'static>(
        client: A,
        daemon: DaemonLauncher,
    ) -> Result<()> {
        run_launched(client, daemon, None)
    }

    /// [`run_reconnecting`](Self::run_reconnecting), with `transform` applied
    /// to every message read from `client` before it is forwarded, on every
    /// connection. See [`run_with_transform`](Self::run_with_transform).
    pub fn run_reconnecting_with_transform<A, F>(
        client: A,
        daemon: DaemonLauncher,
        transform: F,
    ) -> Result<()>
    where
        A: Transport + 'static,
        F: Fn(&mut JsonRpcMessage) -> Result<()> + Send + Sync + 'static,
    {
        run_launched(client, daemon, Some(Arc::new(transform)))
    }
}

/// Connect through `daemon` and run a reconnecting session over it.
pub(crate) fn run_launched<A: Transport + 'static>(
    client: A,
    daemon: DaemonLauncher,
    transform: Option<ShimTransform>,
) -> Result<()> {
    let first = Box::new(daemon.connect()?);
    run_session(client, first, daemon.redial(), transform, Policy::default())
}

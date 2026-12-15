//! [`DaemonOptions`]: everything a
//! [`serve_daemon`](crate::Server::serve_daemon) daemon can be told, and the
//! one place it is handed to the daemon.

use crate::bridge::transform::ShimTransform;
use crate::transport::daemon_state::{BusyCheck, DrainHook};
use crate::transport::{Listener, UnixServer};
use crate::types::{JsonRpcMessage, Result};
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// A bind put off until this process knows it is the one that will serve.
///
/// In a `Mutex` only so that holding one does not cost [`DaemonOptions`] its
/// `Sync`: the closure is `Send` and called once, by value, and nothing ever
/// locks it.
type DeferredBind = Mutex<Box<dyn FnOnce() -> Result<Arc<dyn Listener>> + Send>>;

/// One of the daemon's extra listeners, in the order it was added.
enum ListenerEntry {
    /// Bound by the caller, before the mode was known.
    Bound(Arc<dyn Listener>),
    /// To be bound by [`DaemonOptions::configure`], in the serving process.
    Deferred(DeferredBind),
}

/// Everything a [`serve_daemon`](crate::Server::serve_daemon) daemon can be
/// told.
///
/// [`Server::serve_daemon`](crate::Server::serve_daemon) takes the three
/// arguments a daemon always needs. This is the same thing with the rest of
/// them, for a daemon that listens in more than one place or has an opinion
/// about when it is allowed to exit:
///
/// ```ignore
/// server.serve_daemon_with(
///     DaemonOptions::new(user_socket_path("my-daemon", "server.sock"))
///         .idle_timeout(Duration::from_secs(300))
///         .listener_with(|| TcpSocketListener::bind("100.72.37.20:7743"))
///         .busy_check({
///             let jobs = jobs.clone();
///             move || jobs.any_running()
///         }),
///     move |conn_id| AppContext::new(conn_id, state.clone()),
/// )
/// ```
///
/// Every field but the socket path is optional, and the defaults are what a
/// daemon built without this gets - with one difference worth knowing:
/// [`idle_timeout`](Self::idle_timeout) here defaults to *never* idling out,
/// which is what a resident service wants, while
/// [`serve_daemon`](crate::Server::serve_daemon) requires one.
///
/// # Remote mode
///
/// A [`TcpSocketListener`](crate::TcpSocketListener) given to
/// [`listener_with`](Self::listener_with) is what a shim on *another* machine
/// dials with `--connect <host:port>`. Nothing here configures that shim: it
/// never spawns a daemon, never touches the socket path, never reads a PID
/// file, and never consults local configuration. The daemon on the far end
/// owns all of that. See [`Server::serve_daemon_with`](crate::Server::serve_daemon_with).
///
/// **TCP is in the clear.** A daemon listening on TCP is reachable by anything
/// that can route to it, and every message crosses unencrypted. Bind it to an
/// interface only the people you trust can reach - a Tailscale address, say -
/// never a public one. See [`TcpTransport`](crate::TcpTransport).
pub struct DaemonOptions {
    pub(super) socket_path: PathBuf,
    idle_timeout: Option<Duration>,
    max_connections: Option<usize>,
    listeners: Vec<ListenerEntry>,
    busy_check: Option<BusyCheck>,
    on_drain: Option<DrainHook>,
    pub(super) shim_transform: Option<ShimTransform>,
}

impl DaemonOptions {
    /// A daemon on `socket_path`, with everything else left at its default.
    ///
    /// The path decides where the daemon binds in every mode, and where the
    /// shim looks for it - the same argument
    /// [`serve_daemon`](crate::Server::serve_daemon) takes.
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            idle_timeout: None,
            max_connections: None,
            listeners: Vec::new(),
            busy_check: None,
            on_drain: None,
            shim_transform: None,
        }
    }

    /// Exit after this long with no connections. Default: never.
    ///
    /// See [`UnixServer::idle_timeout`].
    pub fn idle_timeout(mut self, duration: Duration) -> Self {
        self.idle_timeout = Some(duration);
        self
    }

    /// How many connections may be live at once, across every listener.
    ///
    /// Default: [`DEFAULT_MAX_CONNECTIONS`](crate::transport::DEFAULT_MAX_CONNECTIONS).
    /// See [`UnixServer::max_connections`].
    pub fn max_connections(mut self, connections: usize) -> Self {
        self.max_connections = Some(connections);
        self
    }

    /// Accept connections from here as well as from the Unix socket.
    ///
    /// May be called more than once. See [`UnixServer::listener`] and
    /// [`Listener`].
    ///
    /// **This listener is already bound, in every mode.** Options are built
    /// before [`Server::serve_daemon_with`](crate::Server::serve_daemon_with)
    /// reads `argv`, so a listener made to pass in here was bound by the shim
    /// and the `--connect` shim too - processes that never serve on it. For a port a running daemon holds,
    /// that bind is `EADDRINUSE`, and the shim fails before it reaches the
    /// daemon it was launched to talk to. A TCP port wants
    /// [`listener_with`](Self::listener_with); this is for a listener that
    /// costs nothing to make and drop, or a daemon that is never fronted by
    /// a shim.
    pub fn listener(mut self, listener: impl Listener) -> Self {
        self.listeners
            .push(ListenerEntry::Bound(Arc::new(listener)));
        self
    }

    /// Accept connections from a listener `bind` makes, called only in the
    /// process that is going to serve.
    ///
    /// ```ignore
    /// DaemonOptions::new(socket)
    ///     .listener_with(|| TcpSocketListener::bind("100.72.37.20:7211"))
    /// ```
    ///
    /// [`listener`](Self::listener) takes a listener that was bound before
    /// the mode was known, which for a shim means binding the port its own
    /// daemon is holding. `bind` is not called until the mode is decided,
    /// and then only for `--daemon` and `--foreground`: the shim and the
    /// `--connect` shim drop it unopened.
    ///
    /// For `--daemon` it runs **before** the fork, so a port that is in use
    /// is reported to whoever ran the command - not to a detached process
    /// whose stderr is `/dev/null` - and the daemon never starts: no socket,
    /// no PID file. An error from `bind` is what
    /// [`serve_daemon_with`](crate::Server::serve_daemon_with) returns, as
    /// it was returned.
    ///
    /// May be called more than once, and mixed with
    /// [`listener`](Self::listener): the listeners are bound and served in
    /// the order they were added, whichever way each was given. They are
    /// bound before the daemon takes its Unix socket, so a `bind` that fails
    /// leaves nothing of the daemon's behind.
    pub fn listener_with<F, L>(mut self, bind: F) -> Self
    where
        F: FnOnce() -> Result<L> + Send + 'static,
        L: Listener,
    {
        let bind = move || bind().map(|listener| Arc::new(listener) as Arc<dyn Listener>);
        self.listeners
            .push(ListenerEntry::Deferred(Mutex::new(Box::new(bind))));
        self
    }

    /// Let the application veto idle exit while it still has work in hand.
    ///
    /// See [`UnixServer::busy_check`], which this is passed straight through
    /// to - including that a signal is not vetoable, and that without an
    /// [`idle_timeout`](Self::idle_timeout) there is nothing to veto.
    pub fn busy_check<F>(mut self, is_busy: F) -> Self
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        self.busy_check = Some(Arc::new(is_busy));
        self
    }

    /// Run `hook` when the daemon starts to drain, before a successor can
    /// start - the place to flush state the next daemon will read.
    ///
    /// See [`UnixServer::on_drain`], which this is passed straight through to,
    /// for when it runs and what it overlaps with.
    pub fn on_drain<F>(mut self, hook: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_drain = Some(Arc::new(hook));
        self
    }

    /// Rewrite each message the MCP client sends before the shim forwards it
    /// to the daemon. Default: forward every message as it was read.
    ///
    /// For what a daemon cannot otherwise know about the client on the other
    /// end of a connection - which agent it is, what directory it runs in -
    /// and only the shim, the client's own child process, can read:
    ///
    /// ```ignore
    /// let caller = std::env::var("MY_AGENT_ID").ok();
    ///
    /// DaemonOptions::new(socket).shim_transform(move |message| {
    ///     stamp_caller(message, caller.as_deref());
    ///     Ok(())
    /// })
    /// ```
    ///
    /// Runs in the local shim only - the process
    /// [`Server::serve_daemon_with`](crate::Server::serve_daemon_with)
    /// dispatches into with no mode flag - and never in the daemon, so the
    /// daemon's own clients on its other listeners are not rewritten. Not in
    /// the `--connect` shim either: what this process knows about itself is
    /// a fact about this machine, and means nothing to a daemon on another one.
    ///
    /// It sees every client message in order - requests, notifications, and
    /// the client's answers to the server's own requests - and none of the
    /// daemon's. A transform that returns an error, or panics, keeps its
    /// message from being forwarded at all: a request is answered by the shim
    /// with a JSON-RPC error carrying the request's id, and anything else is
    /// dropped. See [`crate::bridge::transform`] for the whole contract, and
    /// [`Bridge::run_with_transform`](crate::Bridge::run_with_transform) for
    /// the same hook on a hand-wired shim.
    ///
    /// The shim reads this when it starts, so it is built in every mode -
    /// keep it cheap, and keep anything only the daemon should do out of it.
    pub fn shim_transform<F>(mut self, transform: F) -> Self
    where
        F: Fn(&mut JsonRpcMessage) -> Result<()> + Send + Sync + 'static,
    {
        self.shim_transform = Some(Arc::new(transform));
        self
    }

    /// Hand these settings to the server that will run them, binding every
    /// deferred listener on the way.
    ///
    /// Called only in a process that is going to serve, and before
    /// [`UnixServer::serve_daemon`] forks - which is what puts a failed bind
    /// on the caller's terminal. The first bind that fails is the error, and
    /// the listeners already bound are dropped with the half-built server.
    pub(super) fn configure<C: Send + Sync + 'static>(
        self,
        mut daemon: UnixServer<C>,
    ) -> Result<UnixServer<C>> {
        if let Some(timeout) = self.idle_timeout {
            daemon = daemon.idle_timeout(timeout);
        }
        if let Some(connections) = self.max_connections {
            daemon = daemon.max_connections(connections);
        }
        if let Some(is_busy) = self.busy_check {
            daemon = daemon.shared_busy_check(is_busy);
        }
        if let Some(hook) = self.on_drain {
            daemon = daemon.shared_on_drain(hook);
        }
        for listener in resolve(self.listeners)? {
            daemon = daemon.shared_listener(listener);
        }

        Ok(daemon)
    }
}

/// Every listener, bound, in the order it was added.
fn resolve(entries: Vec<ListenerEntry>) -> Result<Vec<Arc<dyn Listener>>> {
    entries
        .into_iter()
        .map(|entry| match entry {
            ListenerEntry::Bound(listener) => Ok(listener),
            ListenerEntry::Deferred(bind) => {
                // Never locked, so never poisoned; taken apart either way.
                let bind = bind.into_inner().unwrap_or_else(|e| e.into_inner());
                bind()
            }
        })
        .collect()
}

/// Names what was configured, without pretending it can show a closure.
///
/// A deferred listener has not been bound yet, so there is nothing to
/// describe but how many there are.
impl fmt::Debug for DaemonOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bound: Vec<String> = self
            .listeners
            .iter()
            .filter_map(|entry| match entry {
                ListenerEntry::Bound(listener) => Some(listener.describe()),
                ListenerEntry::Deferred(_) => None,
            })
            .collect();
        let deferred = self.listeners.len() - bound.len();

        f.debug_struct("DaemonOptions")
            .field("socket_path", &self.socket_path)
            .field("idle_timeout", &self.idle_timeout)
            .field("max_connections", &self.max_connections)
            .field("bound_listeners", &bound.len())
            .field("deferred_listeners", &deferred)
            .field("listeners", &bound)
            .field("busy_check", &self.busy_check.is_some())
            .field("on_drain", &self.on_drain.is_some())
            .field("shim_transform", &self.shim_transform.is_some())
            .finish()
    }
}

#[cfg(test)]
#[path = "options_tests.rs"]
mod tests;

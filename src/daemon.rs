//! One-call daemon/shim dispatch for a [`Server`].
//!
//! The daemon/shim pattern needs one binary to behave three ways - detached
//! daemon, foreground daemon, stdio shim - and wiring that up by hand means
//! reading `argv`, building a [`UnixServer`], re-registering every tool inside
//! its setup closure, and driving [`Bridge`] on the other branch. That is
//! `examples/unix_server.rs`, and it is the same forty lines in every server
//! that wants the pattern.
//!
//! [`Server::serve_daemon`] is those forty lines. Build the server as usual,
//! then hand it a socket path, an idle timeout, and a context factory.
//!
//! [`Server::serve_daemon_with`] is the same dispatch with everything else the
//! daemon can be told: more listeners, a connection ceiling, and a veto on
//! idle exit. See [`DaemonOptions`].
//!
//! A fourth mode, `--connect <host:port>`, makes the shim dial a daemon on
//! another machine over TCP instead of the Unix socket on this one. See
//! [`crate::remote`] for what that does and does not do.
//!
//! Unix-only: gated behind `#[cfg(unix)]`, like [`UnixServer`] and [`Bridge`].

use crate::bridge::Bridge;
use crate::bridge::transform::ShimTransform;
use crate::remote::{RemoteAddr, connect_from_args};
use crate::server::Server;
use crate::socket::ensure_private_parent_dir;
use crate::transport::{StdioTransport, Transport, UnixServer};
use crate::types::{McpError, Result};
use std::path::Path;
use std::time::Duration;

mod options;

pub use options::DaemonOptions;

/// Launch this binary as the detached daemon.
const DAEMON_FLAG: &str = "--daemon";

/// Launch this binary as a daemon that stays attached to the terminal.
const FOREGROUND_FLAG: &str = "--foreground";

/// Names the socket the daemon owns, so a binary that parses its own `argv`
/// reaches the same path the shim that spawned it is waiting on.
const SOCKET_FLAG: &str = "--socket";

/// Launch this binary as a shim to a daemon on another machine.
///
/// Defined in [`crate::remote`] rather than here because the CLI harness
/// writes and reads the same flag, and the harness is not Unix-only.
const CONNECT_FLAG: &str = crate::remote::CONNECT_FLAG;

/// Which of the four jobs this process was launched to do.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Mode {
    /// Detach from the terminal and serve.
    Daemon,
    /// Serve without detaching.
    Foreground,
    /// Proxy stdio to a daemon, starting one if none is up.
    Shim,
    /// Proxy stdio to a daemon on another machine, over TCP. Never starts
    /// one, and never looks at the socket path.
    Remote(RemoteAddr),
}

impl<C: Send + Sync + 'static> Server<C> {
    /// Serve as a Unix-socket daemon, or as the shim in front of one, according
    /// to how this process was launched.
    ///
    /// One binary, four modes, chosen by what it finds in `argv` (the program
    /// name is not examined):
    ///
    /// | argument | what this call does |
    /// |---|---|
    /// | `--daemon` | double-fork, detach, and serve on `socket_path` |
    /// | `--foreground` | serve on `socket_path` without detaching - for debugging |
    /// | `--connect <host:port>` | act as a *remote* shim: dial a daemon on another machine over TCP and proxy stdio to it |
    /// | *none of these* | act as a shim: connect to the daemon, starting one if none is up, then proxy stdio to it |
    ///
    /// `--connect` with `--daemon`, `--foreground` or `--socket` is an
    /// argument error, not a choice made on the caller's behalf. See
    /// [`serve_daemon_with`](Self::serve_daemon_with) for what remote mode
    /// does and does not do.
    ///
    /// The shim relaunches *this* executable as
    /// `<current_exe> --daemon --socket <socket_path>`, so an MCP client only
    /// ever has to know the one binary, and the daemon outlives the client that
    /// happened to start it. `socket_path`'s parent directories are created if
    /// they are missing, before any forking, so a directory that cannot be
    /// created is reported to whoever ran the command rather than lost in a
    /// process that has already detached.
    ///
    /// Every connection gets a fresh `Server` carrying the tools, resources,
    /// prompts and task runtime registered on this one, plus its own context
    /// from `context_factory` - state shared between connections is state the
    /// factory hands out (an `Arc`), which is the point of the daemon.
    ///
    /// # Example
    /// ```ignore
    /// fn main() -> sml_mcps::Result<()> {
    ///     let counter = Arc::new(AtomicI64::new(0));
    ///
    ///     let mut server: Server<AppContext> = Server::new(config());
    ///     server.add_tool(IncrementTool)?;
    ///
    ///     server.serve_daemon(
    ///         // `~/.local/state/myapp/server.sock`, or the system's runtime
    ///         // directory where there is one. Not `/tmp`: a socket there is
    ///         // a path any account on the machine can bind first.
    ///         user_socket_path("myapp", "server.sock"),
    ///         Duration::from_secs(300),
    ///         move |conn_id| AppContext {
    ///             conn_id: conn_id.to_string(),
    ///             counter: counter.clone(),
    ///         },
    ///     )
    /// }
    /// ```
    ///
    /// # Notes
    ///
    /// - `socket_path` decides the path in every mode. The `--socket` flag is
    ///   passed to the daemon so a binary that reads its own `argv` (and `ps`)
    ///   agrees about which socket it owns, but this call never reads it back -
    ///   parse it yourself if the path is a thing your users choose.
    /// - The daemon is launched with exactly `--daemon --socket <socket_path>`.
    ///   A shim's *other* arguments are not forwarded, so a server configured
    ///   through `argv` (`--model /big/model.gguf`) has to carry those to the
    ///   daemon itself - through the environment, a config file, or by driving
    ///   [`UnixServer`] and [`Bridge`](crate::Bridge) directly.
    /// - `idle_timeout` is how long the daemon stays up after its last client
    ///   disconnects. Reconnecting cancels the countdown.
    /// - In shim mode the server you built is dropped without serving, so keep
    ///   expensive setup - loading a model, opening a database - inside
    ///   `context_factory`, which only the daemon ever calls.
    pub fn serve_daemon<F>(
        self,
        socket_path: impl AsRef<Path>,
        idle_timeout: Duration,
        context_factory: F,
    ) -> Result<()>
    where
        F: Fn(&str) -> C + Send + Sync + 'static,
    {
        self.serve_daemon_with(
            DaemonOptions::new(socket_path.as_ref()).idle_timeout(idle_timeout),
            context_factory,
        )
    }

    /// [`serve_daemon`](Self::serve_daemon) with everything else the daemon
    /// can be told.
    ///
    /// The same three-mode `argv` dispatch, over a daemon that may listen in
    /// more than one place and may refuse to idle out. See [`DaemonOptions`];
    /// nothing about the shim, the socket, or the modes changes.
    ///
    /// ```ignore
    /// server.serve_daemon_with(
    ///     DaemonOptions::new(user_socket_path("my-daemon", "server.sock"))
    ///         .idle_timeout(Duration::from_secs(300))
    ///         .listener_with(|| TcpSocketListener::bind("127.0.0.1:7743"))
    ///         .busy_check(move || jobs.any_running()),
    ///     move |conn_id| AppContext::new(conn_id),
    /// )
    /// ```
    ///
    /// Extra listeners belong to the *daemon*, so a process dispatched into
    /// shim mode does not serve on them - it proxies stdio to whatever is
    /// already on the socket, which is the daemon that opened them. One given
    /// to [`DaemonOptions::listener_with`] is not even bound there; one given
    /// to [`DaemonOptions::listener`] was bound before this call could know,
    /// which for a port the running daemon holds is an error in the shim.
    ///
    /// # Remote mode
    ///
    /// Launched with `--connect <host:port>`, this process is a shim to a
    /// daemon on *another* machine - one running this same call with a
    /// [`TcpSocketListener`](crate::TcpSocketListener) among its listeners.
    /// It dials the address (a MagicDNS name works as well as an IP literal;
    /// the resolver decides), gives up after a bounded connect timeout, and
    /// proxies stdio over the connection exactly as the Unix shim does.
    ///
    /// What it does *not* do, and what makes it safe to install on a machine
    /// that has no daemon of its own:
    ///
    /// - it never spawns a daemon - there is nothing here to spawn;
    /// - it never touches `socket_path`, its directory, or a PID file;
    /// - it never reads local configuration - the remote daemon owns its own;
    /// - it never retries. A daemon it cannot reach is an error naming the
    ///   address and a non-zero exit, so the outage is seen rather than waited
    ///   out.
    ///
    /// **TCP is in the clear.** Bind the daemon's TCP listener to an interface
    /// only the people you trust can reach - a Tailscale address - never a
    /// public one. See [`TcpTransport`](crate::TcpTransport).
    pub fn serve_daemon_with<F>(self, options: DaemonOptions, context_factory: F) -> Result<()>
    where
        F: Fn(&str) -> C + Send + Sync + 'static,
    {
        self.serve_daemon_from(std::env::args(), options, context_factory)
    }

    /// [`serve_daemon_with`](Self::serve_daemon_with) with the command line
    /// supplied rather than read from the process.
    ///
    /// `argv` is process-global and tests run threaded inside one process, so
    /// taking it as an argument is the only way the dispatch itself is testable.
    fn serve_daemon_from<I, F>(
        self,
        args: I,
        options: DaemonOptions,
        context_factory: F,
    ) -> Result<()>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
        F: Fn(&str) -> C + Send + Sync + 'static,
    {
        // Decided before anything is touched: a remote shim has no business
        // with the socket path, not even creating its directory.
        let mode = launch_mode(args)?;
        if let Mode::Remote(addr) = &mode {
            return remote_shim(addr, StdioTransport::new());
        }

        // Before the fork, so a directory that cannot be created is reported
        // to whoever ran the command rather than to `/dev/null`. Private to
        // this user, because a socket is as private as the directory it is in.
        ensure_private_parent_dir(&options.socket_path)?;

        match mode {
            // Without a transform, the shim this always was.
            Mode::Shim => match options.shim_transform {
                None => shim(&options.socket_path, StdioTransport::new()),
                Some(transform) => {
                    transformed_shim(&options.socket_path, StdioTransport::new(), transform)
                }
            },
            mode => self.serve_socket(mode, options, context_factory),
        }
    }

    /// Hand this server's registrations to a [`UnixServer`] and run it.
    fn serve_socket<F>(self, mode: Mode, options: DaemonOptions, context_factory: F) -> Result<()>
    where
        F: Fn(&str) -> C + Send + Sync + 'static,
    {
        // `add_tool` consumed the tools, so they cannot be registered a second
        // time on the per-connection servers the daemon builds. The blueprint
        // hands each of them the same handles instead.
        let blueprint = self.into_blueprint();

        let daemon = UnixServer::new(blueprint.config().clone()).with_tools(
            move |server: &mut Server<C>| {
                blueprint.apply(server);
                Ok(())
            },
        );

        // Deferred listeners are bound here: the mode is decided, this
        // process is the one that serves, and `serve_daemon` has not forked
        // yet - so a port in use is the caller's error, not `/dev/null`'s.
        let socket_path = options.socket_path.clone();
        let daemon = options.configure(daemon)?;

        match mode {
            Mode::Daemon => daemon.serve_daemon(socket_path, context_factory),
            // Neither shim reaches here - they do not need a server at all.
            Mode::Foreground | Mode::Shim | Mode::Remote(_) => {
                daemon.serve(socket_path, context_factory)
            }
        }
    }
}

/// Which mode a command line asks for, or why it cannot be answered.
///
/// [`mode_from_args`] reads the three local flags; this reads `--connect` on
/// top of it. The two disagreeing is an error rather than a precedence rule:
/// `--connect` with `--daemon` is a command line that wants this process to
/// be both the client of a remote daemon and a daemon of its own, and
/// `--connect` with `--socket` names a socket it has promised not to touch.
///
/// The program name is skipped, as everywhere else.
fn launch_mode<I>(args: I) -> Result<Mode>
where
    I: IntoIterator,
    I::Item: AsRef<str>,
{
    let args: Vec<String> = args
        .into_iter()
        .map(|arg| arg.as_ref().to_string())
        .collect();

    let Some(addr) = connect_from_args(args.iter().skip(1)).map_err(McpError::InvalidParams)?
    else {
        return Ok(mode_from_args(&args));
    };

    let conflict = args.iter().skip(1).find_map(|arg| {
        [DAEMON_FLAG, FOREGROUND_FLAG, SOCKET_FLAG]
            .into_iter()
            .find(|flag| arg == flag || arg.starts_with(&format!("{flag}=")))
    });
    if let Some(flag) = conflict {
        return Err(McpError::InvalidParams(format!(
            "`{CONNECT_FLAG}` cannot be combined with `{flag}`: a remote shim neither runs a \
             daemon nor uses a local socket"
        )));
    }

    Ok(Mode::Remote(addr))
}

/// Which of the local modes a command line asks for, first mode flag winning.
///
/// The program name is skipped: `argv[0]` is whatever the caller was invoked
/// as, not something it was asked to do.
fn mode_from_args<I>(args: I) -> Mode
where
    I: IntoIterator,
    I::Item: AsRef<str>,
{
    for arg in args.into_iter().skip(1) {
        match arg.as_ref() {
            DAEMON_FLAG => return Mode::Daemon,
            FOREGROUND_FLAG => return Mode::Foreground,
            _ => {}
        }
    }
    Mode::Shim
}

/// Proxy `client` to the daemon at `addr`, over TCP.
///
/// The remote half of [`shim`]: same [`Bridge::run`] proxy loop, different
/// upstream. There is no auto-start here by design - the daemon is on another
/// machine - so a connection that fails is the error, named and final.
fn remote_shim<T: Transport + 'static>(addr: &RemoteAddr, client: T) -> Result<()> {
    let upstream = addr.connect()?;
    Bridge::run(client, upstream)
}

/// Proxy `client` to the daemon on `socket_path`, starting one if none is up.
///
/// Generic over the client transport only so tests can drive it without
/// standing on the process's own stdin; [`Server::serve_daemon`] always passes
/// [`StdioTransport`].
fn shim<T: Transport + 'static>(socket_path: &Path, client: T) -> Result<()> {
    Bridge::run(client, start_upstream(socket_path)?)
}

/// [`shim`], with `transform` applied to everything `client` sends.
fn transformed_shim<T: Transport + 'static>(
    socket_path: &Path,
    client: T,
    transform: ShimTransform,
) -> Result<()> {
    crate::bridge::run_transformed(client, start_upstream(socket_path)?, transform)
}

/// Connect to the daemon on `socket_path`, relaunching this executable as one
/// if none is up.
fn start_upstream(socket_path: &Path) -> Result<crate::transport::UnixTransport> {
    let exe = std::env::current_exe()
        .map_err(|e| McpError::Internal(format!("cannot find the running executable: {}", e)))?;

    // Lossy conversion would spawn the daemon on a path that is not the one
    // this shim then waits to connect to, and the wait would time out with
    // nothing to show for it.
    let exe = utf8(&exe, "the running executable")?;
    let socket = utf8(socket_path, "the socket path")?;

    Bridge::auto_start(socket_path, exe, &[DAEMON_FLAG, SOCKET_FLAG, socket])
}

/// A path as UTF-8, or an explanation of why it is not.
fn utf8<'a>(path: &'a Path, what: &str) -> Result<&'a str> {
    path.to_str().ok_or_else(|| {
        McpError::Internal(format!(
            "{} is not valid UTF-8, so it cannot be passed to the daemon: {}",
            what,
            path.display()
        ))
    })
}

#[cfg(test)]
mod tests;

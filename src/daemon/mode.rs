//! Which of its four jobs a [`serve_daemon`](crate::Server::serve_daemon)
//! binary was launched to do, decided from `argv` alone.

use crate::remote::{RemoteAddr, connect_from_args};
use crate::types::{McpError, Result};

/// Launch this binary as the detached daemon.
pub(super) const DAEMON_FLAG: &str = "--daemon";

/// Launch this binary as a daemon that stays attached to the terminal.
pub(super) const FOREGROUND_FLAG: &str = "--foreground";

/// Names the socket the daemon owns, so a binary that parses its own `argv`
/// reaches the same path the shim that spawned it is waiting on.
pub(super) const SOCKET_FLAG: &str = "--socket";

/// Launch this binary as a shim to a daemon on another machine.
///
/// Defined in [`crate::remote`] rather than here because the CLI harness
/// writes and reads the same flag, and the harness is not Unix-only.
pub(super) const CONNECT_FLAG: &str = crate::remote::CONNECT_FLAG;

/// Which of the four jobs this process was launched to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Mode {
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

/// Which of its four jobs [`Server::serve_daemon_with`](crate::Server::serve_daemon_with)
/// will do with this command line.
///
/// For applications that must decide something before building
/// [`DaemonOptions`](crate::DaemonOptions) - opening a database only the
/// daemon may hold, taking a lock, choosing what to log where. The dispatch
/// asks the same question through the same parser, so the answer here is
/// the one `serve_daemon_with` acts on:
///
/// ```no_run
/// use sml_mcps::{LaunchMode, launch_mode};
///
/// # fn main() -> sml_mcps::Result<()> {
/// match launch_mode()? {
///     LaunchMode::Daemon | LaunchMode::Foreground => { /* this process serves */ }
///     LaunchMode::Shim | LaunchMode::Remote(_) => { /* this process proxies stdio */ }
/// }
/// # Ok(())
/// # }
/// ```
///
/// A listener is better given to
/// [`DaemonOptions::listener_with`](crate::DaemonOptions::listener_with),
/// which is bound in the right process without asking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaunchMode {
    /// `--daemon`: detach from the terminal and serve.
    Daemon,
    /// `--foreground`: serve without detaching.
    Foreground,
    /// No mode flag: proxy stdio to the daemon on the local socket, starting
    /// one if none is up.
    Shim,
    /// `--connect <host:port>`: proxy stdio to a daemon on another machine.
    /// Carries the address as it was given - a host name is not resolved.
    Remote(String),
}

impl From<Mode> for LaunchMode {
    fn from(mode: Mode) -> Self {
        match mode {
            Mode::Daemon => Self::Daemon,
            Mode::Foreground => Self::Foreground,
            Mode::Shim => Self::Shim,
            Mode::Remote(addr) => Self::Remote(addr.to_string()),
        }
    }
}

/// [`launch_mode`] for a command line supplied rather than read from the
/// process.
///
/// `args` is the whole of `argv`, program name first; the program name is
/// never read as a flag. An error is the one
/// [`serve_daemon_with`](crate::Server::serve_daemon_with) would return for
/// the same line - a `--connect` without a usable `host:port`, or combined
/// with `--daemon`, `--foreground` or `--socket` - as
/// [`McpError::InvalidParams`].
pub fn launch_mode_from<I>(args: I) -> Result<LaunchMode>
where
    I: IntoIterator,
    I::Item: AsRef<str>,
{
    parse_mode(args).map(LaunchMode::from)
}

/// Which of its four jobs this process was launched to do, read from
/// [`std::env::args`]. See [`LaunchMode`].
///
/// For applications that must decide something before building
/// [`DaemonOptions`](crate::DaemonOptions).
pub fn launch_mode() -> Result<LaunchMode> {
    launch_mode_from(std::env::args())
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
pub(super) fn parse_mode<I>(args: I) -> Result<Mode>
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
pub(super) fn mode_from_args<I>(args: I) -> Mode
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

#[cfg(test)]
#[path = "mode_tests.rs"]
mod tests;

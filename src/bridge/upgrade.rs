//! Replacing a daemon whose binary has been superseded.
//!
//! An installer with a hook can stop the old daemon itself (the CLI's
//! `install` does). One without - `cargo install`, a rebuild, a package
//! manager that knows nothing about daemons - leaves it running, and every
//! new shim would connect to it. This is the backstop: before a shim proxies
//! a new session, it compares the daemon's recorded binary with its own (see
//! [`identity`](crate::transport::identity)) and, if the daemon is out of
//! date, asks it to drain as `stop` does and starts the new one.
//!
//! The drain request names the daemon the verdict was about, by the process
//! id in the same record. Two shims that start together after an upgrade
//! both judge the old daemon stale; the first replaces it, and the second's
//! request then reaches the new daemon - which, not being the one named,
//! refuses it, and the second shim uses it.
//!
//! Only a session's *first* connection does this. A shim reconnecting after
//! its daemon went away takes whatever daemon it finds: the reconnect exists
//! because someone else just decided which daemon should run, and second-
//! guessing that from every shim is how two builds end up replacing each
//! other in a loop.

use crate::transport::control::{STOP_TIMEOUT, StopOutcome, stop_daemon_if};
use crate::transport::identity::{Verdict, assess};
use std::path::Path;

/// A daemon that should give way, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Stale {
    /// The daemon's process id, from the record the verdict was reached on.
    pub(super) pid: u32,
    pub(super) why: &'static str,
}

/// The daemon on `socket_path`, if it should give way to `daemon_bin`.
pub(super) fn out_of_date(socket_path: &Path, daemon_bin: &str) -> Option<Stale> {
    let (verdict, pid) = assess(socket_path, daemon_bin)?;
    let why = match verdict {
        Verdict::Current => return None,
        Verdict::Replaced => "its executable has been replaced on disk",
        Verdict::Superseded => "a newer executable is being started",
    };
    Some(Stale { pid, why })
}

/// Ask the out-of-date daemon on `socket_path` to drain, if it is still the
/// one that was judged.
///
/// Nothing is returned because nothing the caller does depends on it: the
/// caller connects to whatever is listening on the path afterwards - a
/// daemon that could not be stopped (built before draining existed, or not
/// answering properly), or one another shim has already put in its place -
/// and starts the new one only on a path that nothing answers on.
pub(super) fn retire(socket_path: &Path, stale: &Stale) {
    let shown = socket_path.display();
    let why = stale.why;
    match stop_daemon_if(socket_path, stale.pid, STOP_TIMEOUT) {
        Ok(Some(StopOutcome::Stopped { pid })) => {
            eprintln!("sml_mcps: replaced the daemon (pid {pid}) on {shown}: {why}");
        }
        Ok(Some(StopOutcome::Unsupported)) => eprintln!(
            "sml_mcps: the daemon on {shown} is out of date ({why}) but too old to be asked \
             to stop; using it until it exits"
        ),
        // Already leaving, already gone, or already replaced by someone else.
        Ok(Some(_) | None) => {}
        Err(e) => eprintln!(
            "sml_mcps: the daemon on {shown} is out of date ({why}) but could not be \
             stopped: {e}"
        ),
    }
}

#[cfg(test)]
#[path = "upgrade_tests.rs"]
mod tests;

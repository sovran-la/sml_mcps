//! Replacing a daemon whose binary has been superseded.
//!
//! An installer with a hook can stop the old daemon itself (the CLI's
//! `install` does). One without - `cargo install`, a rebuild, a package
//! manager that knows nothing about daemons - leaves it running, and every
//! new shim would connect to it. This is the backstop: before a shim proxies
//! a new session, it compares the daemon's recorded binary with its own (see
//! [`identity`](crate::transport::identity)) and, if the daemon is out of
//! date, asks it to drain exactly as `stop` does and starts the new one.
//!
//! Only a session's *first* connection does this. A shim reconnecting after
//! its daemon went away takes whatever daemon it finds: the reconnect exists
//! because someone else just decided which daemon should run, and second-
//! guessing that from every shim is how two builds end up replacing each
//! other in a loop.

use crate::transport::control::{STOP_TIMEOUT, StopOutcome, stop_daemon_within};
use crate::transport::identity::{Verdict, verdict_for};
use std::path::Path;

/// Why the daemon on `socket_path` should give way to `daemon_bin`, or
/// `None` if it should not.
pub(super) fn out_of_date(socket_path: &Path, daemon_bin: &str) -> Option<&'static str> {
    match verdict_for(socket_path, daemon_bin) {
        Verdict::Current => None,
        Verdict::Replaced => Some("its executable has been replaced on disk"),
        Verdict::Superseded => Some("a newer executable is being started"),
    }
}

/// Ask the out-of-date daemon on `socket_path` to drain.
///
/// `true` once its socket path is free - drained here, already leaving, or
/// gone - so the caller should start the new one. `false` when it cannot be
/// asked (built before draining existed, or not answering properly), so the
/// caller should keep using it.
pub(super) fn retire(socket_path: &Path, why: &str) -> bool {
    match stop_daemon_within(socket_path, STOP_TIMEOUT) {
        Ok(StopOutcome::Stopped { pid }) => {
            eprintln!(
                "sml_mcps: replaced the daemon (pid {pid}) on {}: {why}",
                socket_path.display()
            );
            true
        }
        Ok(StopOutcome::AlreadyStopping | StopOutcome::NotRunning) => true,
        Ok(StopOutcome::Unsupported) => false,
        Err(e) => {
            eprintln!(
                "sml_mcps: the daemon on {} is out of date ({why}) but could not be \
                 stopped: {e}",
                socket_path.display()
            );
            false
        }
    }
}

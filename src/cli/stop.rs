//! `stop`: ask this server's daemon to drain, and `install`'s use of it.
//!
//! Both go through [`stop_daemon`](crate::transport::stop_daemon), which asks
//! over the daemon's own socket and never signals a process: see
//! [`crate::transport::control`] for why that cannot reach the wrong one.

use super::commands::{Outcome, Report};
use std::path::Path;

#[cfg(unix)]
use crate::transport::{StopOutcome, stop_daemon};

/// Run `stop` against the daemon on `socket`.
#[cfg(unix)]
pub(super) fn stop(socket: &Path) -> Report {
    describe(socket, stop_daemon(socket))
}

/// What `stop` says about `outcome`.
///
/// Success when there is nothing left running on the socket - stopped here,
/// already stopping, or never there. A daemon too old to be asked, or one
/// that could not be reached properly, is a failure: it is still running.
#[cfg(unix)]
fn describe(socket: &Path, outcome: crate::Result<StopOutcome>) -> Report {
    let shown = socket.display();
    match outcome {
        Ok(StopOutcome::NotRunning) => {
            Report::of(Outcome::Done, format!("No daemon is running on {shown}."))
        }
        Ok(StopOutcome::Stopped { pid }) => Report::of(
            Outcome::Done,
            format!(
                "Stopped the daemon (pid {pid}) on {shown}: it has released the socket and \
                 exits once its open sessions are idle."
            ),
        ),
        Ok(StopOutcome::AlreadyStopping) => Report::of(
            Outcome::Done,
            format!("The daemon on {shown} was already stopping."),
        ),
        Ok(StopOutcome::Unsupported) => Report::of(Outcome::Failed, unsupported(socket)),
        Err(e) => Report::of(
            Outcome::Failed,
            format!("Could not stop the daemon on {shown}: {e}"),
        ),
    }
}

/// `stop`, on a platform with no daemons to stop.
#[cfg(not(unix))]
pub(super) fn stop(socket: &Path) -> Report {
    Report::of(
        Outcome::Done,
        format!("No daemon is running on {}.", socket.display()),
    )
}

/// What `install` says about stopping the daemon before it writes configs,
/// if anything: (stdout, stderr).
///
/// Nothing at all when no daemon was running. A daemon that could not be
/// stopped is a warning, not a failed install - the configs are still worth
/// writing, and a shim replaces an out-of-date daemon by itself the next time
/// a session starts.
#[cfg(unix)]
pub(super) fn before_install(socket: &Path) -> (Option<String>, Option<String>) {
    let outcome = stop_daemon(socket);
    if matches!(outcome, Ok(StopOutcome::NotRunning)) {
        return (None, None);
    }
    let report = describe(socket, outcome);
    match report.outcome {
        Outcome::Done => (Some(report.text), None),
        _ => (
            None,
            Some(format!(
                "warning: {}continuing with the install.\n",
                report.text
            )),
        ),
    }
}

/// `install`'s stop, on a platform with no daemons to stop: nothing to say.
#[cfg(not(unix))]
pub(super) fn before_install(_socket: &Path) -> (Option<String>, Option<String>) {
    (None, None)
}

#[cfg(unix)]
fn unsupported(socket: &Path) -> String {
    format!(
        "The daemon on {} does not support a graceful stop (it was built before \
         sml_mcps 0.7.6) and was left running; it exits by itself when idle.",
        socket.display()
    )
}

#[cfg(all(test, unix))]
#[path = "stop_tests.rs"]
mod tests;

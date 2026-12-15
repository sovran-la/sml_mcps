//! How a daemon decides it is idle, and how it is told to stop.
//!
//! Three things that belong together and to no single listener:
//!
//! - [`ConnState`] - how many connections are live, how many have ever
//!   arrived, and whether the daemon is on its way out. One count for the
//!   whole daemon, because threads and descriptors are the process's.
//! - [`idle_watcher`] - the thread that decides the daemon has nothing left to
//!   do, and the application's chance to disagree.
//! - [`request_shutdown`] - the one way to stop a daemon, which is also the
//!   only thing that knows about every listener.
//!
//! [`UnixServer`](crate::UnixServer) owns the listeners and the accept loops;
//! this owns the arithmetic they share.

use crate::transport::Listener;
use crate::types::{McpError, Result};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// Asks the application whether it still has work in hand.
///
/// See [`UnixServer::busy_check`](crate::UnixServer::busy_check). Shared rather than owned because the idle
/// watcher runs on its own thread and the daemon holds one of these across
/// both.
pub(crate) type BusyCheck = Arc<dyn Fn() -> bool + Send + Sync>;

/// The application's last word before the daemon gives up its socket path.
///
/// See [`UnixServer::on_drain`](crate::UnixServer::on_drain).
pub(crate) type DrainHook = Arc<dyn Fn() + Send + Sync>;

/// Connection bookkeeping, shared by every accept loop and both watchers.
pub(crate) type Shared = Arc<(Mutex<ConnState>, Condvar)>;

/// Every listener the daemon is serving on, **the primary Unix socket first**.
///
/// That order is load-bearing in one place: the primary's accept loop runs on
/// the calling thread, so `serve` blocks exactly the way it always has, and
/// every other listener gets a thread of its own.
pub(crate) type Listeners = Vec<Arc<dyn Listener>>;

/// Shared connection bookkeeping, guarded by a `Mutex` and paired with a
/// `Condvar` so the idle watcher can sleep until something changes.
#[derive(Default)]
pub(crate) struct ConnState {
    /// Number of currently-live connections.
    pub(crate) active: usize,
    /// Bumped on every accept. Lets the idle watcher tell "still idle" from
    /// "a new client arrived and left during my timeout window".
    pub(crate) generation: u64,
    /// Set when the server should stop accepting and exit.
    ///
    /// Exit is a drain: connections already being served carry on until each
    /// is idle (see [`DrainTransport`](crate::transport::drain::DrainTransport)),
    /// and the daemon leaves when the last of them has gone.
    pub(crate) shutdown: bool,
    /// Set once the daemon has given up its socket path: the socket file and
    /// PID file are gone and the claim is released, so a successor may bind.
    pub(crate) released: bool,
}

/// What became of a connection that has just been accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admission {
    /// It has a slot, and `active` counts it.
    Admitted,
    /// The daemon already holds [`max_connections`](crate::UnixServer::max_connections) of them.
    Full,
    /// The daemon is on its way out and is not serving anything more.
    ShuttingDown,
}

impl ConnState {
    /// Take a slot for a newly accepted connection, or say why not.
    ///
    /// The ceiling is what stands between this daemon and a client that
    /// reconnects in a loop: every live connection is a thread and two
    /// descriptors, and a process that runs out of either is not the process
    /// that opened them. Without it the loop walked itself to `EMFILE`, where
    /// `accept` fails and the daemon used to exit.
    ///
    /// One count for the whole daemon, not one per listener: threads and
    /// descriptors are a process's, and a ceiling that a peer could multiply
    /// by opening a second kind of connection would not be one.
    pub(crate) fn admit(&mut self, max: usize) -> Admission {
        if self.shutdown {
            return Admission::ShuttingDown;
        }
        if self.active >= max {
            return Admission::Full;
        }

        self.active += 1;
        // Only for a connection that is being served. The generation is what
        // tells the idle watcher a client arrived, and a refused one did not:
        // counting it would let a reconnect loop hold an unused daemon open
        // forever.
        self.generation += 1;

        Admission::Admitted
    }

    /// Decide the daemon is idle and flag its shutdown, in one step, or say
    /// why not: someone is connected, someone arrived since `gen_at_idle`, or
    /// it is already on its way out.
    ///
    /// One step because the caller is holding the lock, and whatever it
    /// decides has to be what the next accept to get that lock sees. The idle
    /// watcher used to decide, let go of the lock, and take it again to raise
    /// the flag; an accept that landed in between was admitted, and the
    /// daemon exited under it.
    pub(crate) fn idle_out(&mut self, gen_at_idle: u64) -> bool {
        if self.shutdown || self.active != 0 || self.generation != gen_at_idle {
            return false;
        }

        self.shutdown = true;
        true
    }
}

/// Decrements the active-connection count when a connection thread exits,
/// even on panic (RAII). Without this an unwinding handler would leave the
/// daemon thinking a client is still connected and never idle-out.
pub(crate) struct ActiveGuard(pub(crate) Shared);

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        let (lock, cv) = &*self.0;
        if let Ok(mut state) = lock.lock() {
            state.active = state.active.saturating_sub(1);
            cv.notify_all();
        }
    }
}

/// Ask the daemon to stop, and unpark anything waiting for a client.
///
/// The signal watcher and the accept loops on their way out go through here,
/// and the idle watcher raises the same flag through [`ConnState::idle_out`]
/// and knocks through the same [`wake_listeners`], so "stop the daemon" is
/// one code path that knows about every listener rather than three that each
/// know about the socket path.
///
/// The flag goes up before the knocking, so a connection a `wake` produces is
/// refused by the accept loop rather than served.
///
/// Only the request that raises the flag knocks. By the time a later one
/// arrives - a second `stop`, a signal after a `stop` - the accept loops have
/// been woken already, and the daemon may have released its socket path to a
/// successor: a knock then would land on the successor's socket.
pub(crate) fn request_shutdown(shared: &Shared, listeners: &[Arc<dyn Listener>]) {
    if flag_shutdown(shared) {
        wake_listeners(listeners);
    }
}

/// Raise the shutdown flag, and say whether this call was the one that
/// raised it. A poisoned lock answers `true`: nobody can tell whether the flag
/// is up, and the caller had better knock, so nothing is left parked.
pub(crate) fn flag_shutdown(shared: &Shared) -> bool {
    let (lock, cv) = &**shared;
    let Ok(mut state) = lock.lock() else {
        return true;
    };
    let first = !state.shutdown;
    state.shutdown = true;
    cv.notify_all();
    first
}

/// Unpark every listener's `accept`, with the state lock released: a `wake`
/// is a connection the accept loop has to take that lock to refuse. One
/// listener that cannot be woken does not stop the others.
pub(crate) fn wake_listeners(listeners: &[Arc<dyn Listener>]) {
    for listener in listeners {
        let _ = listener.wake();
    }
}

/// Every listener, as one line for the daemon's startup message.
pub(crate) fn describe(listeners: &[Arc<dyn Listener>]) -> String {
    listeners
        .iter()
        .map(|listener| listener.describe())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Take a slot for an accepted connection, under the lock.
pub(crate) fn admit(shared: &Shared, max: usize) -> Result<Admission> {
    let (lock, cv) = &**shared;
    let mut state = lock
        .lock()
        .map_err(|_| McpError::Internal("conn state lock poisoned".into()))?;

    let admission = state.admit(max);
    if admission == Admission::Admitted {
        cv.notify_all();
    }

    Ok(admission)
}

/// Give a slot back, for the one exit that has no [`ActiveGuard`] to do it.
pub(crate) fn release(shared: &Shared) {
    let (lock, cv) = &**shared;
    if let Ok(mut state) = lock.lock() {
        state.active = state.active.saturating_sub(1);
        cv.notify_all();
    }
}

/// Whether a shutdown has been asked for.
///
/// A poisoned lock answers "yes": something panicked while holding the state,
/// and a loop that cannot read it any more is a loop with no way out.
pub(crate) fn shutdown_requested(shared: &Shared) -> bool {
    let (lock, _) = &**shared;
    lock.lock().map(|state| state.shutdown).unwrap_or(true)
}

/// Whether the socket path has been given up, so a successor may bind it.
///
/// A poisoned lock answers "yes", for the same reason
/// [`shutdown_requested`] does.
pub(crate) fn released(shared: &Shared) -> bool {
    let (lock, _) = &**shared;
    lock.lock().map(|state| state.released).unwrap_or(true)
}

/// Record that the socket path has been given up, and wake anyone waiting
/// for that - the connection that asked for the drain, which answers only
/// once a successor could bind.
pub(crate) fn mark_released(shared: &Shared) {
    let (lock, cv) = &**shared;
    if let Ok(mut state) = lock.lock() {
        state.released = true;
        cv.notify_all();
    }
}

/// Block until [`mark_released`] has been called.
///
/// A poisoned lock ends the wait: nothing will ever be able to set the flag.
pub(crate) fn wait_released(shared: &Shared) {
    let (lock, cv) = &**shared;
    let Ok(mut state) = lock.lock() else {
        return;
    };
    while !state.released {
        state = match cv.wait(state) {
            Ok(g) => g,
            Err(_) => return,
        };
    }
}

/// Block until every connection has finished.
///
/// No deadline, by design: a drain lets each connection finish what it is
/// doing, and [`ActiveGuard`] is what tells us it has. A daemon that must go
/// sooner is sent SIGTERM, which terminates it once a drain is under way (see
/// [`SignalGuard::draining`](crate::transport::signals::SignalGuard::draining)).
pub(crate) fn wait_for_connections(shared: &Shared) {
    let (lock, cv) = &**shared;
    let Ok(mut state) = lock.lock() else {
        return;
    };
    while state.active > 0 {
        state = match cv.wait(state) {
            Ok(g) => g,
            Err(_) => return,
        };
    }
}

/// Idle watcher thread. Sleeps until the daemon has been idle (zero
/// connections) for `timeout`, then requests shutdown and wakes the listeners.
/// A new connection arriving during the window cancels the countdown, and so
/// does a `busy` that answers `true`.
pub(crate) fn idle_watcher(
    shared: Shared,
    timeout: Duration,
    listeners: Listeners,
    busy: Option<BusyCheck>,
) {
    let (lock, cv) = &*shared;
    loop {
        let mut state = match lock.lock() {
            Ok(g) => g,
            Err(_) => return,
        };

        // Wait until idle (or shutdown).
        while state.active > 0 && !state.shutdown {
            state = match cv.wait(state) {
                Ok(g) => g,
                Err(_) => return,
            };
        }
        if state.shutdown {
            return;
        }

        // Idle now. Remember the generation, then wait out the timeout. If a
        // connection arrives it bumps `generation` and notifies, waking us early.
        let gen_at_idle = state.generation;
        let (mut state, res) = match cv.wait_timeout(state, timeout) {
            Ok(pair) => pair,
            Err(_) => return,
        };

        if state.shutdown {
            return;
        }
        if !(res.timed_out() && state.active == 0 && state.generation == gen_at_idle) {
            // Activity arrived; loop and re-evaluate from the top.
            continue;
        }

        // Nobody has connected for the whole window. The connection count is
        // the daemon's own measure of idleness; the application may have a
        // better one, and this is the only moment it is asked for it.
        if let Some(check) = busy.as_ref() {
            // Never under our lock: it is application code, it may take locks
            // of its own, and holding this one would stall every accept.
            drop(state);
            let busy_now = check();

            state = match lock.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            if state.shutdown {
                return;
            }
            // A veto costs another window, not the daemon.
            if busy_now {
                continue;
            }
        }

        // Decided and flagged under this one guard - see `idle_out`. A client
        // that arrived while the predicate was running, or during the window,
        // costs another window, not the daemon.
        if !state.idle_out(gen_at_idle) {
            continue;
        }
        cv.notify_all();
        drop(state);

        wake_listeners(&listeners);
        return;
    }
}

#[cfg(test)]
pub(crate) mod tests;

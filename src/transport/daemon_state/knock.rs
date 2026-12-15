//! Knocking on the listeners, and closing them, without the two meeting.
//!
//! A knock is how a daemon unparks its accept loops: a connection to each
//! listener's own address. Three threads may raise the shutdown and knock -
//! the idle watcher, a connection answering a `stop`, the signal watcher - and
//! a knock can be slow: a hand-written listener's `wake` may do a handshake.
//! Meanwhile the daemon closes its listeners and hands their addresses to a
//! successor. A knock that lands after that lands on the successor.
//!
//! So a knock and the close are ordered here, not by whoever happens to be
//! joined first: a knock under way finishes before any listener the
//! application gave the daemon is closed, and none starts once closing has
//! begun. The rule lives on the connection state every raiser already holds,
//! so no raiser can forget it.

use super::{ConnState, Shared};
use crate::transport::Listener;
use std::sync::{Arc, MutexGuard, PoisonError};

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
        wake_listeners(shared, listeners);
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
///
/// Nothing at all once [`close_listeners`] has begun: every accept loop has
/// been joined by then, so there is nothing left to unpark, and an address
/// may already be a successor's.
pub(crate) fn wake_listeners(shared: &Shared, listeners: &[Arc<dyn Listener>]) {
    let Some(_knock) = Knock::begin(shared) else {
        return;
    };
    for listener in listeners {
        let _ = listener.wake();
    }
}

/// Close every listener, giving its address back - never while a knock is
/// under way, and with none to come.
///
/// `listeners` is the daemon's, **its own Unix socket first**, and that one
/// closes before the wait. Nothing can take its path from us while we hold the
/// claim on it, so a knock on it cannot reach anybody else; and closing it is
/// what ends a knock stuck connecting to it - on a backlog that has filled up
/// since its accept loop stopped, a Unix `connect` waits for room that only
/// the close makes.
///
/// No lock is held while a listener closes, or while a knock runs.
pub(crate) fn close_listeners(shared: &Shared, listeners: &[Arc<dyn Listener>]) {
    let (own, others) = listeners
        .split_first()
        .map_or((None, listeners), |(own, others)| (Some(own), others));

    lock(shared).closing = true;
    if let Some(own) = own {
        own.close();
    }

    let (_, cv) = &**shared;
    let mut state = lock(shared);
    while state.knocking > 0 {
        state = cv.wait(state).unwrap_or_else(PoisonError::into_inner);
    }
    drop(state);

    for listener in others {
        listener.close();
    }
}

/// One knock in progress, counted in [`ConnState::knocking`] for as long as
/// it lives - including through a `wake` that panics.
struct Knock<'a>(&'a Shared);

impl<'a> Knock<'a> {
    /// Count a knock in, or `None` once closing has begun.
    fn begin(shared: &'a Shared) -> Option<Self> {
        let mut state = lock(shared);
        if state.closing {
            return None;
        }
        state.knocking += 1;
        Some(Self(shared))
    }
}

impl Drop for Knock<'_> {
    fn drop(&mut self) {
        let (_, cv) = &**self.0;
        let mut state = lock(self.0);
        state.knocking = state.knocking.saturating_sub(1);
        cv.notify_all();
    }
}

/// The connection state, poisoned or not.
///
/// Elsewhere a poisoned lock is read as "shutting down", because a loop that
/// cannot read the state has no other way out. Here both fields are counts and
/// flags that are never left half-changed, so the honest answer is the value
/// itself: a knock still has to happen, and a close still has to wait for it.
fn lock(shared: &Shared) -> MutexGuard<'_, ConnState> {
    shared.0.lock().unwrap_or_else(PoisonError::into_inner)
}

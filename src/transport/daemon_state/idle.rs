//! The idle watcher: the thread that decides the daemon has nothing left to
//! do, and gives the application its chance to disagree.

use super::{BusyCheck, Listeners, Shared, wake_listeners};
use std::time::Duration;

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

        wake_listeners(&shared, &listeners);
        return;
    }
}

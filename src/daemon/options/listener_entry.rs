//! The listeners a [`DaemonOptions`](super::DaemonOptions) holds: bound
//! already, or to be bound in the process that serves.

use crate::transport::Listener;
use crate::types::Result;
use std::sync::{Arc, Mutex};

/// A bind put off until this process knows it is the one that will serve.
///
/// In a `Mutex` only so that holding one does not cost [`DaemonOptions`](super::DaemonOptions) its
/// `Sync`: the closure is `Send` and called once, by value, and nothing ever
/// locks it.
pub(super) type DeferredBind = Mutex<Box<dyn FnOnce() -> Result<Arc<dyn Listener>> + Send>>;

/// One of the daemon's extra listeners, in the order it was added.
pub(super) enum ListenerEntry {
    /// Bound by the caller, before the mode was known.
    Bound(Arc<dyn Listener>),
    /// To be bound by
    /// [`DaemonOptions::configure`](super::DaemonOptions::configure), in the
    /// serving process.
    Deferred(DeferredBind),
}

/// Every listener, bound, in the order it was added.
pub(super) fn resolve(entries: Vec<ListenerEntry>) -> Result<Vec<Arc<dyn Listener>>> {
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

/// What each listener bound so far says it is; deferred ones have nothing
/// to describe yet.
pub(super) fn describe_bound(entries: &[ListenerEntry]) -> Vec<String> {
    entries
        .iter()
        .filter_map(|entry| match entry {
            ListenerEntry::Bound(listener) => Some(listener.describe()),
            ListenerEntry::Deferred(_) => None,
        })
        .collect()
}

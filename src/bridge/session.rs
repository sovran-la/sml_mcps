//! The proxy loop of a shim that survives its daemon going away.
//!
//! The same two pumps as [`Bridge::run`](super::Bridge::run), with one
//! difference: when the *daemon* closes the connection - as a draining daemon
//! does once the session is idle - this does not end the session. It tells
//! the client what was lost (see [`ledger`](super::ledger)), dials again,
//! replays the client's handshake, and carries on. When the *client* closes
//! its end, the session ends exactly as before: that is how a session is
//! supposed to finish.
//!
//! Reconnecting happens on the thread reading the daemon, with the upstream
//! slot locked, so a client message is written either to the old connection
//! before the loss is accounted for or to the new one after the replay -
//! never in between, and never before the handshake.
//!
//! A daemon that keeps going away is not chased forever: [`Policy`] caps how
//! many reconnect attempts a window may hold, failed ones included. A failed
//! attempt is tried again while there is room; a session that needs more than
//! the cap ends - with an error for every request still waiting, and for every
//! request the client sends afterwards.

pub(crate) use super::redial::{Dial, Policy};

use super::SharedWriter;
use super::ledger::{Route, SessionLedger};
use super::redial::Reconnector;
use super::transform::{self, ShimTransform, Verdict};
use crate::server::{error_id, is_malformed};
use crate::transport::Transport;
use crate::transport::control::DRAIN_METHOD;
use crate::types::{JsonRpcError, JsonRpcMessage, McpError, Result};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;

/// Where client messages go: the current daemon connection, or nowhere.
struct Upstream {
    writer: Box<dyn Transport>,
    /// The client has hung up. A daemon closing after this is the session
    /// ending, not a daemon to reconnect to.
    client_closed: bool,
    /// Reconnecting failed. Requests are answered with errors from here on.
    dead: bool,
}

type Slot = Arc<Mutex<Upstream>>;
pub(super) type Ledger = Arc<Mutex<SessionLedger>>;

pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic elsewhere must not take the session's bookkeeping with it.
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Proxy `client` to `first`, reconnecting through `dial` when the daemon
/// closes the connection. Returns when the session is over.
pub(crate) fn run_session<A: Transport + 'static>(
    mut client: A,
    first: Box<dyn Transport>,
    dial: Dial,
    transform: Option<ShimTransform>,
    policy: Policy,
) -> Result<()> {
    let to_client = SharedWriter::new(client.try_clone_writer().ok_or_else(|| {
        McpError::Internal("client transport cannot be split for proxying".into())
    })?);
    let writer = first.try_clone_writer().ok_or_else(|| {
        McpError::Internal("upstream transport cannot be split for proxying".into())
    })?;

    let slot: Slot = Arc::new(Mutex::new(Upstream {
        writer,
        client_closed: false,
        dead: false,
    }));
    let ledger: Ledger = Arc::default();

    // client -> daemon. Detached, as in `Bridge::run`.
    {
        let slot = slot.clone();
        let ledger = ledger.clone();
        let mut to_client = to_client.clone();
        thread::spawn(move || {
            forward_client(
                &mut client,
                &slot,
                &ledger,
                &mut to_client,
                transform.as_ref(),
            )
        });
    }

    let mut reconnector = Reconnector::new(dial, policy);
    let result = forward_daemon(first, &slot, &ledger, to_client.clone(), &mut reconnector);
    let _ = to_client.clone().close_write();
    result
}

/// Read the client until it hangs up, sending each message to whichever
/// daemon connection is current.
fn forward_client(
    client: &mut dyn Transport,
    slot: &Slot,
    ledger: &Ledger,
    to_client: &mut SharedWriter,
    transform: Option<&ShimTransform>,
) {
    loop {
        let mut message = match client.read() {
            Ok(message) => message,
            Err(e) if is_malformed(&e) => {
                let answer = JsonRpcMessage::error(error_id(&e), e.to_jsonrpc_error());
                if to_client.write(&answer).is_err() {
                    break;
                }
                continue;
            }
            Err(_) => break,
        };

        if let Some(transform) = transform {
            match transform::apply(transform, &mut message) {
                Verdict::Forward => {}
                Verdict::Answer(answer) => {
                    let _ = to_client.write(&answer);
                    continue;
                }
                Verdict::Drop => continue,
            }
        }

        // The daemon's drain request is for `stop` and for a shim replacing
        // an out-of-date daemon, never for a session's client: the daemon
        // honours it as a connection's first message, and the client's first
        // message is exactly what this would forward as ours.
        if let JsonRpcMessage::Request(request) = &message
            && request.method == DRAIN_METHOD
        {
            let _ = to_client.write(&JsonRpcMessage::error(
                request.id.clone(),
                JsonRpcError::method_not_found(request.method.clone()),
            ));
            continue;
        }

        let mut upstream = lock(slot);
        if upstream.dead {
            drop(upstream);
            if let JsonRpcMessage::Request(request) = &message {
                let _ = to_client.write(&JsonRpcMessage::error(
                    request.id.clone(),
                    JsonRpcError::internal_error(
                        "the session's connection to the server was lost and could not be \
                         re-established",
                    ),
                ));
            }
            continue;
        }
        // Bound first, so the ledger is not held across a write that may
        // block on the daemon - while the daemon may be blocked on the reader,
        // which needs the ledger.
        let route = lock(ledger).route_client(message);
        if let Route::Forward(message) = route {
            // A write that fails is a daemon that has gone; the reader is
            // about to find that out and answer for whatever was pending.
            let _ = upstream.writer.write(&message);
        }
    }

    let mut upstream = lock(slot);
    upstream.client_closed = true;
    let _ = upstream.writer.close_write();
}

/// Relay the daemon to the client, reconnecting when the daemon goes away
/// while the client is still there.
fn forward_daemon(
    mut reader: Box<dyn Transport>,
    slot: &Slot,
    ledger: &Ledger,
    mut to_client: SharedWriter,
    reconnector: &mut Reconnector,
) -> Result<()> {
    loop {
        match reader.read() {
            Ok(message) => {
                let route = lock(ledger).route_server(message);
                if let Route::Forward(message) = route
                    && to_client.write(&message).is_err()
                {
                    return Ok(());
                }
            }
            // Answered if the writer is free, and not waited for: the client
            // side may be holding it, blocked on a daemon that is blocked on
            // us.
            Err(e) if is_malformed(&e) => {
                let answer = JsonRpcMessage::error(error_id(&e), e.to_jsonrpc_error());
                if let Ok(mut upstream) = slot.try_lock() {
                    let _ = upstream.writer.write(&answer);
                }
            }
            Err(_) => {
                let mut upstream = lock(slot);
                if upstream.client_closed {
                    return Ok(());
                }

                let notices = lock(ledger).connection_lost();
                for notice in notices {
                    let _ = to_client.write(&notice);
                }

                match reconnector.reconnect(ledger, &mut to_client) {
                    Ok((next, writer)) => {
                        upstream.writer = writer;
                        drop(upstream);
                        reader = next;
                        let notes = lock(ledger).list_changed();
                        for note in notes {
                            let _ = to_client.write(&note);
                        }
                    }
                    Err(e) => {
                        upstream.dead = true;
                        eprintln!("sml_mcps: shim giving up on the daemon: {e}");
                        return Err(e);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;

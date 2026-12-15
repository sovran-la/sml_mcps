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
//! many reconnects a window may hold, and a session over the cap, or one whose
//! reconnect fails, ends - with an error for every request still waiting, and
//! for every request the client sends afterwards.

use super::SharedWriter;
use super::ledger::{Route, SessionLedger};
use super::transform::{self, ShimTransform, Verdict};
use crate::server::{error_id, is_malformed};
use crate::transport::Transport;
use crate::types::{JsonRpcError, JsonRpcMessage, McpError, Result};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

/// A new connection to the daemon, starting one if need be.
pub(crate) type Dial = Box<dyn FnMut() -> Result<Box<dyn Transport>> + Send>;

/// How hard to try to keep a session alive.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Policy {
    /// Reconnects allowed within `window`, counting attempts that failed.
    pub(crate) reconnects: usize,
    pub(crate) window: Duration,
    /// How long the successor may take to answer the replayed `initialize`.
    pub(crate) handshake: Duration,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            reconnects: 3,
            window: Duration::from_secs(60),
            handshake: Duration::from_secs(10),
        }
    }
}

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
type Ledger = Arc<Mutex<SessionLedger>>;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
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

    let mut reconnector = Reconnector {
        dial,
        policy,
        attempts: VecDeque::new(),
    };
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

/// Dials again, within the [`Policy`].
struct Reconnector {
    dial: Dial,
    policy: Policy,
    attempts: VecDeque<Instant>,
}

impl Reconnector {
    /// Dial until a connection completes the handshake replay or the policy
    /// says stop. Returns the new connection's reader and writer.
    fn reconnect(
        &mut self,
        ledger: &Ledger,
        to_client: &mut SharedWriter,
    ) -> Result<(Box<dyn Transport>, Box<dyn Transport>)> {
        loop {
            let now = Instant::now();
            self.attempts
                .retain(|at| now.duration_since(*at) < self.policy.window);
            if self.attempts.len() >= self.policy.reconnects {
                return Err(McpError::Internal(format!(
                    "the daemon went away {} times within {:?}",
                    self.attempts.len(),
                    self.policy.window
                )));
            }
            self.attempts.push_back(now);

            match self.attempt(ledger, to_client) {
                Ok(connection) => return Ok(connection),
                Err(e) => eprintln!("sml_mcps: reconnecting to the daemon failed: {e}"),
            }
        }
    }

    /// One dial, and the handshake replayed on it.
    fn attempt(
        &mut self,
        ledger: &Ledger,
        to_client: &mut SharedWriter,
    ) -> Result<(Box<dyn Transport>, Box<dyn Transport>)> {
        let mut connection = (self.dial)()?;
        let writer = connection.try_clone_writer().ok_or_else(|| {
            McpError::Internal("upstream transport cannot be split for proxying".into())
        })?;

        let replay = lock(ledger).next_connection();
        let Some(replay) = replay else {
            return Ok((connection, writer));
        };

        connection.write(&replay.initialize)?;
        connection.set_read_timeout(Some(self.policy.handshake))?;
        loop {
            match connection.read()? {
                JsonRpcMessage::Response(response) if response.id == replay.id => {
                    if let Some(error) = response.error {
                        return Err(McpError::Internal(format!(
                            "the daemon refused the replayed initialize: {}",
                            error.message
                        )));
                    }
                    break;
                }
                // Anything the daemon says first still belongs to the client.
                other => {
                    let route = lock(ledger).route_server(other);
                    if let Route::Forward(message) = route {
                        let _ = to_client.write(&message);
                    }
                }
            }
        }
        connection.set_read_timeout(None)?;

        if let Some(initialized) = &replay.initialized {
            connection.write(initialized)?;
        }
        Ok((connection, writer))
    }
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;

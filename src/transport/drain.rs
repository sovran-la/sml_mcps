//! Closing a connection at its next idle point, so a daemon can drain.
//!
//! A daemon that has been asked to stop lets every connection finish what it
//! is doing first, and keeps even an idle one open until it has released its
//! socket path - so a client the drain sends away always finds the path free
//! for a successor, never a daemon still running its drain hook. "What it is doing" is visible on the wire: a request the
//! client sent and the server has not answered yet - which covers a tool call
//! waiting on an elicitation, since that tool call is unanswered until the
//! elicitation is - plus any task in the connection's store that the client
//! is still owed something for: one still running, or one that has finished
//! and whose result the client has not fetched yet (until that result
//! expires; see [`TaskStore::owed`]). A
//! connection with none of those is idle, and the next time the server loop
//! asks it for a message once the daemon has released its path, it answers
//! with end-of-stream instead. The loop ends as it does for a client that hung up,
//! the connection closes, and the shim on the other end reconnects to the
//! daemon's successor.
//!
//! That needs the server loop's blocking `read` to notice a drain that began
//! while it was parked, so reads are taken in slices of [`POLL`] on transports
//! that support deadlines. One that does not (a hand-written [`Listener`]'s,
//! say) is still drained, but only at its next message or when its client
//! leaves - this layer has no way to interrupt it.
//!
//! The same wrapper answers the daemon's one control request,
//! [`DRAIN_METHOD`], on connections that arrived over the daemon's own Unix
//! socket. See [`crate::transport::control`].
//!
//! [`Listener`]: crate::Listener

use crate::tasks::TaskStore;
use crate::transport::Transport;
use crate::transport::control::{DRAIN_METHOD, DaemonCtl, named_pid, not_this_daemon};
use crate::transport::daemon_state::{Shared, released};
use crate::types::{JsonRpcMessage, JsonRpcRequest, McpError, RequestId, Result};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long one slice of a read may block before the drain flag is looked at
/// again. The latency of a drain on an idle connection, and the cost of an
/// idle one: a wakeup per slice.
pub(crate) const POLL: Duration = Duration::from_millis(250);

/// The last look for a message already on the wire before an idle connection
/// is closed.
const SWEEP: Duration = Duration::from_millis(5);

/// Requests a client has sent that the server has not yet answered.
///
/// Counted rather than set-valued, so a client that reuses an id (which it
/// must not, but might) cannot make the ledger forget the other one.
#[derive(Debug, Default)]
pub(crate) struct Ledger {
    in_flight: HashMap<RequestId, usize>,
}

impl Ledger {
    /// A message arrived from the client.
    pub(crate) fn inbound(&mut self, message: &JsonRpcMessage) {
        match message {
            JsonRpcMessage::Request(request) => {
                *self.in_flight.entry(request.id.clone()).or_default() += 1;
            }
            // A cancelled request need not be answered, and a server that
            // follows the spec will not answer it: waiting for that answer
            // would hold the drain open forever.
            JsonRpcMessage::Notification(note) if note.method == "notifications/cancelled" => {
                if let Some(id) = note
                    .params
                    .as_ref()
                    .and_then(|p| p.get("requestId"))
                    .and_then(|id| serde_json::from_value::<RequestId>(id.clone()).ok())
                {
                    self.in_flight.remove(&id);
                }
            }
            _ => {}
        }
    }

    /// A message went out to the client.
    pub(crate) fn outbound(&mut self, message: &JsonRpcMessage) {
        if let JsonRpcMessage::Response(response) = message
            && let Some(count) = self.in_flight.get_mut(&response.id)
        {
            *count -= 1;
            if *count == 0 {
                self.in_flight.remove(&response.id);
            }
        }
    }

    /// Nothing the client asked for is outstanding.
    pub(crate) fn is_idle(&self) -> bool {
        self.in_flight.is_empty()
    }
}

type SharedLedger = Arc<Mutex<Ledger>>;

fn with_ledger(ledger: &SharedLedger, f: impl FnOnce(&mut Ledger)) {
    if let Ok(mut ledger) = ledger.lock() {
        f(&mut ledger);
    }
}

/// A daemon connection that ends itself at its first idle point after the
/// daemon starts draining.
pub(crate) struct DrainTransport {
    inner: Box<dyn Transport>,
    ledger: SharedLedger,
    shared: Shared,
    /// The connection's task store, if tasks are enabled: a running task, or
    /// a finished one whose result has not been fetched, is work in hand even
    /// with no request outstanding - the store goes with the connection.
    tasks: Option<Arc<TaskStore>>,
    /// Present on connections that may ask the daemon to drain.
    control: Option<Arc<DaemonCtl>>,
    /// The deadline the server asked for, as opposed to our slices.
    caller_timeout: Option<Duration>,
    /// Whether `inner` honours deadlines at all.
    slices: bool,
}

impl DrainTransport {
    pub(crate) fn new(
        mut inner: Box<dyn Transport>,
        shared: Shared,
        tasks: Option<Arc<TaskStore>>,
        control: Option<Arc<DaemonCtl>>,
    ) -> Self {
        let slices = inner.set_read_timeout(None).unwrap_or(false);
        Self {
            inner,
            ledger: SharedLedger::default(),
            shared,
            tasks,
            control,
            caller_timeout: None,
            slices,
        }
    }

    /// Draining, the path already released, and nothing in hand: time to go.
    ///
    /// Released rather than merely asked to stop: until then the daemon may
    /// still be running its drain hook, with its PID file in place and its
    /// claim held, and a shim sent away now would find no socket and a
    /// daemon nobody can replace yet.
    fn should_close(&self) -> bool {
        let idle = self.ledger.lock().map(|l| l.is_idle()).unwrap_or(true);
        let busy = self
            .tasks
            .as_ref()
            .is_some_and(|tasks| tasks.owed().map(|n| n > 0).unwrap_or(false));
        idle && !busy && released(&self.shared)
    }

    /// One message from the client, waiting at most until `deadline`, in
    /// slices that let a drain be noticed.
    ///
    /// A connection due to close still reads once more, briefly: a message
    /// already on the wire when the drain began was sent to this daemon, and
    /// is answered by it rather than lost.
    fn read_sliced(&mut self, deadline: Option<Instant>) -> Result<JsonRpcMessage> {
        loop {
            let closing = self.should_close();

            let mut slice = if closing { SWEEP } else { POLL };
            if let Some(deadline) = deadline {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(McpError::Timeout("read deadline".into()));
                }
                slice = slice.min(left);
            }

            // macOS refuses to set a timeout on a socket whose peer has gone
            // (EINVAL). The read that follows finds out properly - and a peer
            // that has gone is not one this read can block on for long.
            if self.inner.set_read_timeout(Some(slice)).is_err() {
                return self.inner.read();
            }
            match self.inner.read() {
                Err(McpError::Timeout(_)) if closing => return Err(McpError::TransportClosed),
                Err(McpError::Timeout(_)) => continue,
                other => return other,
            }
        }
    }

    /// Answer a drain request: start the drain, wait until the socket path is
    /// free for a successor, then say so and end this connection.
    ///
    /// A request naming another process is refused, and drains nothing: it
    /// was meant for a daemon that has already been replaced by this one.
    fn answer_drain(
        &mut self,
        ctl: &DaemonCtl,
        request: &JsonRpcRequest,
    ) -> Result<JsonRpcMessage> {
        let id = request.id.clone();
        match named_pid(request) {
            Ok(None) => {}
            Ok(Some(pid)) if pid == std::process::id() => {}
            _ => {
                // Best-effort, as below.
                let _ = self.inner.write(&not_this_daemon(id));
                return Err(McpError::TransportClosed);
            }
        }

        ctl.request_drain();
        ctl.wait_released();
        let answer = JsonRpcMessage::response(
            id,
            serde_json::json!({ "pid": std::process::id(), "released": true }),
        );
        // Best-effort: the asker may already have given up.
        let _ = self.inner.write(&answer);
        Err(McpError::TransportClosed)
    }
}

impl Transport for DrainTransport {
    fn read(&mut self) -> Result<JsonRpcMessage> {
        let message = if self.slices {
            let deadline = self.caller_timeout.map(|t| Instant::now() + t);
            let read = self.read_sliced(deadline);
            // Put back what the caller asked for, so a deadline of ours never
            // outlives this call.
            let _ = self.inner.set_read_timeout(self.caller_timeout);
            read
        } else {
            self.inner.read()
        }?;

        if let (Some(ctl), JsonRpcMessage::Request(request)) = (self.control.clone(), &message)
            && request.method == DRAIN_METHOD
        {
            return self.answer_drain(&ctl, request);
        }

        with_ledger(&self.ledger, |l| l.inbound(&message));
        Ok(message)
    }

    fn write(&mut self, message: &JsonRpcMessage) -> Result<()> {
        self.inner.write(message)?;
        with_ledger(&self.ledger, |l| l.outbound(message));
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        self.inner.close()
    }

    fn close_write(&mut self) -> Result<()> {
        self.inner.close_write()
    }

    fn try_clone_writer(&self) -> Option<Box<dyn Transport>> {
        let inner = self.inner.try_clone_writer()?;
        Some(Box::new(LedgerWriter {
            inner,
            ledger: self.ledger.clone(),
        }))
    }

    fn set_read_timeout(&mut self, timeout: Option<Duration>) -> Result<bool> {
        if !self.slices {
            return self.inner.set_read_timeout(timeout);
        }
        self.caller_timeout = timeout;
        Ok(true)
    }

    fn set_max_message_bytes(&mut self, max: usize) {
        self.inner.set_max_message_bytes(max)
    }
}

/// The write half of a [`DrainTransport`]: every answer the server sends,
/// from whichever thread, is struck off the same ledger.
struct LedgerWriter {
    inner: Box<dyn Transport>,
    ledger: SharedLedger,
}

impl Transport for LedgerWriter {
    fn read(&mut self) -> Result<JsonRpcMessage> {
        self.inner.read()
    }

    fn write(&mut self, message: &JsonRpcMessage) -> Result<()> {
        self.inner.write(message)?;
        with_ledger(&self.ledger, |l| l.outbound(message));
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        self.inner.close()
    }

    fn close_write(&mut self) -> Result<()> {
        self.inner.close_write()
    }

    fn try_clone_writer(&self) -> Option<Box<dyn Transport>> {
        let inner = self.inner.try_clone_writer()?;
        Some(Box::new(LedgerWriter {
            inner,
            ledger: self.ledger.clone(),
        }))
    }
}

#[cfg(test)]
#[path = "drain_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "drain_request_tests.rs"]
mod request_tests;

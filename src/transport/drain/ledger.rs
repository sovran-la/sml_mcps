//! What a draining connection counts as in flight, and the write half that
//! keeps the count as answers go out.

use crate::transport::Transport;
use crate::types::{JsonRpcMessage, RequestId, Result};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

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

pub(super) type SharedLedger = Arc<Mutex<Ledger>>;

pub(super) fn with_ledger(ledger: &SharedLedger, f: impl FnOnce(&mut Ledger)) {
    if let Ok(mut ledger) = ledger.lock() {
        f(&mut ledger);
    }
}

/// The write half of a [`DrainTransport`]: every answer the server sends,
/// from whichever thread, is struck off the same ledger.
pub(super) struct LedgerWriter {
    pub(super) inner: Box<dyn Transport>,
    pub(super) ledger: SharedLedger,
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
#[path = "ledger_tests.rs"]
mod tests;

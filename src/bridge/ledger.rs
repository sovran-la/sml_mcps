//! What a reconnecting shim has to remember about a session.
//!
//! A daemon connection carries a session the client believes is one long
//! conversation. When the daemon goes away and the shim connects to its
//! successor, three things have to be squared with the client:
//!
//! - **Its requests in flight.** Whatever it asked the old daemon and has not
//!   had answered never will be. Each gets a JSON-RPC error with its own id,
//!   so nothing waits forever.
//! - **The server's requests in flight.** An elicitation or sampling request
//!   the old daemon sent and the client has not answered is cancelled
//!   (`notifications/cancelled`), and an answer that arrives anyway is
//!   dropped: the daemon that asked is gone, and the successor never did.
//!   From the second connection on, server request ids are rewritten on the
//!   way to the client (and back on the way in), because each daemon
//!   connection numbers its requests from the same start and a late answer
//!   must not be taken for an answer to the successor's request of the same
//!   id. The server's own cancellations of them are rewritten the same
//!   way, so the client can tell which question was withdrawn.
//! - **The handshake.** The client's `initialize` and
//!   `notifications/initialized` are kept and replayed to the successor, and
//!   the client is told its lists may have changed.

use crate::types::{JsonRpcError, JsonRpcMessage, RequestId};
use serde_json::Value;
use std::collections::HashMap;

/// The id the replayed `initialize` is sent with, for connection `epoch`.
/// Never one the client used, so its answer cannot be mistaken for one.
fn replay_id(epoch: u64) -> RequestId {
    RequestId::String(format!("sml-shim-reinit-{epoch}"))
}

/// The JSON-RPC code a request lost with its connection is answered with.
const LOST: i32 = -32603;

/// The client's half of the handshake, as it was forwarded.
#[derive(Debug, Clone)]
struct Handshake {
    request: JsonRpcMessage,
    id: RequestId,
    /// The server's capabilities, once `initialize` has succeeded.
    capabilities: Option<Value>,
    initialized: Option<JsonRpcMessage>,
}

/// What to do with a message.
#[derive(Debug, PartialEq)]
pub(super) enum Route {
    Forward(JsonRpcMessage),
    Drop,
}

/// A replayed handshake: what to send, and the id its answer will carry.
#[derive(Debug)]
pub(super) struct Replay {
    pub(super) initialize: JsonRpcMessage,
    pub(super) id: RequestId,
    pub(super) initialized: Option<JsonRpcMessage>,
}

#[derive(Debug, Default)]
pub(super) struct SessionLedger {
    /// Which daemon connection this is: 0 for the first.
    epoch: u64,
    /// Client requests sent on the current connection and not yet answered.
    pending: HashMap<RequestId, usize>,
    /// Server requests relayed to the client, by the id the client saw:
    /// the connection they came from, and the id the daemon gave them.
    asked: HashMap<RequestId, (u64, RequestId)>,
    handshake: Option<Handshake>,
}

impl SessionLedger {
    /// A message from the client, on its way to the daemon.
    pub(super) fn route_client(&mut self, message: JsonRpcMessage) -> Route {
        match message {
            JsonRpcMessage::Request(ref request) => {
                if request.method == "initialize" && self.handshake.is_none() {
                    self.handshake = Some(Handshake {
                        request: message.clone(),
                        id: request.id.clone(),
                        capabilities: None,
                        initialized: None,
                    });
                }
                *self.pending.entry(request.id.clone()).or_default() += 1;
                Route::Forward(message)
            }
            JsonRpcMessage::Notification(ref note) => {
                if note.method == "notifications/initialized"
                    && let Some(handshake) = self.handshake.as_mut()
                {
                    handshake.initialized = Some(message.clone());
                }
                if note.method == "notifications/cancelled"
                    && let Some(id) = cancelled_id(note.params.as_ref())
                {
                    self.pending.remove(&id);
                }
                Route::Forward(message)
            }
            JsonRpcMessage::Response(mut response) => match self.asked.remove(&response.id) {
                // An answer to this daemon's request: back to the id it used.
                Some((epoch, original)) if epoch == self.epoch => {
                    response.id = original;
                    Route::Forward(JsonRpcMessage::Response(response))
                }
                // An answer to a daemon that is gone.
                Some(_) => Route::Drop,
                None => Route::Forward(JsonRpcMessage::Response(response)),
            },
        }
    }

    /// A message from the daemon, on its way to the client.
    pub(super) fn route_server(&mut self, message: JsonRpcMessage) -> Route {
        match message {
            JsonRpcMessage::Response(ref response) => {
                if let Some(count) = self.pending.get_mut(&response.id) {
                    *count -= 1;
                    if *count == 0 {
                        self.pending.remove(&response.id);
                    }
                }
                if let Some(handshake) = self.handshake.as_mut()
                    && handshake.id == response.id
                    && handshake.capabilities.is_none()
                {
                    match response.result.as_ref() {
                        Some(result) => {
                            handshake.capabilities =
                                Some(result.get("capabilities").cloned().unwrap_or_default());
                        }
                        // A refused handshake is not one to replay.
                        None => self.handshake = None,
                    }
                }
                Route::Forward(message)
            }
            JsonRpcMessage::Request(mut request) => {
                let seen_as = if self.epoch == 0 {
                    request.id.clone()
                } else {
                    let original = serde_json::to_string(&request.id).unwrap_or_default();
                    RequestId::String(format!("sml-shim-{}-{original}", self.epoch))
                };
                let original = std::mem::replace(&mut request.id, seen_as.clone());
                self.asked.insert(seen_as, (self.epoch, original));
                Route::Forward(JsonRpcMessage::Request(request))
            }
            JsonRpcMessage::Notification(mut note) => {
                if note.method == "notifications/cancelled" {
                    self.withdrawn(note.params.as_mut());
                }
                Route::Forward(JsonRpcMessage::Notification(note))
            }
        }
    }

    /// The daemon gave up on one of its own requests: name it to the client
    /// by the id the client saw, and stop expecting an answer to it.
    ///
    /// Only this connection's requests: the old daemon's were cancelled when
    /// it went, and an id the successor reuses is not theirs. A cancellation
    /// naming nothing relayed goes as it came.
    fn withdrawn(&mut self, params: Option<&mut Value>) {
        let Some(params) = params else { return };
        let Some(id) = cancelled_id(Some(params)) else {
            return;
        };
        let asked = (self.epoch, id);
        let Some(seen_as) = self
            .asked
            .iter()
            .find_map(|(seen_as, entry)| (*entry == asked).then(|| seen_as.clone()))
        else {
            return;
        };
        self.asked.remove(&seen_as);
        params["requestId"] = serde_json::json!(seen_as);
    }

    /// The connection is gone: what the client must be told about it.
    ///
    /// An error for each of its requests still waiting, and a cancellation
    /// for each of the daemon's requests it has not answered.
    pub(super) fn connection_lost(&mut self) -> Vec<JsonRpcMessage> {
        let mut notices = Vec::new();
        for (id, count) in self.pending.drain() {
            let error = JsonRpcError::internal_error(
                "the connection to the server closed before it answered; the request \
                 may or may not have been carried out",
            )
            .with_data(serde_json::json!({ "reason": "connection_lost" }));
            let error = JsonRpcError {
                code: LOST,
                ..error
            };
            for _ in 0..count {
                notices.push(JsonRpcMessage::error(id.clone(), error.clone()));
            }
        }
        for (seen_as, (epoch, _)) in &self.asked {
            if *epoch == self.epoch {
                notices.push(JsonRpcMessage::notification(
                    "notifications/cancelled",
                    Some(serde_json::json!({
                        "requestId": seen_as,
                        "reason": "the server's connection closed",
                    })),
                ));
            }
        }
        notices
    }

    /// Move on to the next connection, and say what to replay on it.
    ///
    /// `None` when there is nothing to replay: the client never completed a
    /// handshake, so it has nothing to be reminded of.
    pub(super) fn next_connection(&mut self) -> Option<Replay> {
        self.epoch += 1;
        // An `initialize` the old daemon never answered was answered with an
        // error instead; the client may send another, and that is the one to
        // remember.
        if self
            .handshake
            .as_ref()
            .is_some_and(|h| h.capabilities.is_none())
        {
            self.handshake = None;
        }
        let handshake = self.handshake.as_ref()?;

        let JsonRpcMessage::Request(mut request) = handshake.request.clone() else {
            return None;
        };
        let id = replay_id(self.epoch);
        request.id = id.clone();
        Some(Replay {
            initialize: JsonRpcMessage::Request(request),
            id,
            initialized: handshake.initialized.clone(),
        })
    }

    /// What to tell the client once it is talking to a new daemon: its tool
    /// list may have changed, and so may its resources and prompts if the
    /// server has them at all.
    ///
    /// Sent whether or not the server declared `listChanged`: this crate's
    /// servers never do, the daemon may well be a different build, and a
    /// client that did not expect the notification ignores it.
    pub(super) fn list_changed(&self) -> Vec<JsonRpcMessage> {
        let Some(capabilities) = self
            .handshake
            .as_ref()
            .and_then(|h| h.capabilities.as_ref())
        else {
            return Vec::new();
        };

        let mut notes = vec!["notifications/tools/list_changed"];
        if capabilities.get("resources").is_some() {
            notes.push("notifications/resources/list_changed");
        }
        if capabilities.get("prompts").is_some() {
            notes.push("notifications/prompts/list_changed");
        }
        notes
            .into_iter()
            .map(|method| JsonRpcMessage::notification(method, None))
            .collect()
    }
}

/// The request id a `notifications/cancelled` names.
fn cancelled_id(params: Option<&Value>) -> Option<RequestId> {
    serde_json::from_value(params?.get("requestId")?.clone()).ok()
}

#[cfg(test)]
#[path = "ledger_tests.rs"]
mod tests;

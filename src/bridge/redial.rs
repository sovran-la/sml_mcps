//! Dialling the daemon again after it went away, within a [`Policy`], and
//! replaying the client's handshake on the new connection.
//!
//! Split from [`session`](super::session), which decides *when* to reconnect;
//! this is *how*.

use super::SharedWriter;
use super::ledger::Route;
use super::session::{Ledger, lock};
use crate::transport::Transport;
use crate::types::{JsonRpcMessage, McpError, Result};
use std::collections::VecDeque;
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

/// Dials again, within the [`Policy`].
pub(super) struct Reconnector {
    dial: Dial,
    policy: Policy,
    attempts: VecDeque<Instant>,
}

impl Reconnector {
    pub(super) fn new(dial: Dial, policy: Policy) -> Self {
        Self {
            dial,
            policy,
            attempts: VecDeque::new(),
        }
    }

    /// Dial until a connection completes the handshake replay or the policy
    /// says stop. Returns the new connection's reader and writer.
    ///
    /// An attempt that fails - the dial, or the replayed handshake - is
    /// tried again while the window has room, and counts against it like
    /// one that worked.
    pub(super) fn reconnect(
        &mut self,
        ledger: &Ledger,
        to_client: &mut SharedWriter,
    ) -> Result<(Box<dyn Transport>, Box<dyn Transport>)> {
        let mut failed = None;
        loop {
            let now = Instant::now();
            self.attempts
                .retain(|at| now.duration_since(*at) < self.policy.window);
            if self.attempts.len() >= self.policy.reconnects {
                return Err(self.out_of_attempts(failed));
            }
            self.attempts.push_back(now);

            match self.attempt(ledger, to_client) {
                Ok(connection) => return Ok(connection),
                Err(e) => {
                    eprintln!("sml_mcps: reconnecting to the daemon failed: {e}");
                    failed = Some(e);
                }
            }
        }
    }

    /// Why the window has no room left: an attempt in this call failed, or
    /// the window was already spent - by earlier attempts, which may have
    /// failed too - when the daemon went away again.
    fn out_of_attempts(&self, failed: Option<McpError>) -> McpError {
        let (attempts, window) = (self.attempts.len(), self.policy.window);
        McpError::Internal(match failed {
            Some(e) => format!(
                "could not reconnect to the daemon ({attempts} attempts within {window:?}); \
                 the last failed: {e}"
            ),
            None => format!(
                "the daemon kept going away ({attempts} reconnect attempts within \
                 {window:?} already)"
            ),
        })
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

//! Stdio Transport
//!
//! Communication over stdin/stdout for local MCP servers.

use crate::transport::Transport;
use crate::transport::line::{DeadlineRead, LineReader};
use crate::types::{JsonRpcMessage, Result};
use std::io::{self, Read, Write};
use std::time::{Duration, Instant};

/// Stdio transport - reads from stdin, writes to stdout
pub struct StdioTransport {
    reader: LineReader<Stdin>,
    stdout: io::Stdout,
    /// Applied to the next read; `None` blocks indefinitely.
    read_timeout: Option<Duration>,
}

impl StdioTransport {
    pub fn new() -> Self {
        Self {
            reader: LineReader::new(Stdin::new()),
            stdout: io::stdout(),
            read_timeout: None,
        }
    }
}

impl Default for StdioTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl Transport for StdioTransport {
    fn read(&mut self) -> Result<JsonRpcMessage> {
        self.reader.read_message(self.read_timeout)
    }

    fn write(&mut self, message: &JsonRpcMessage) -> Result<()> {
        let mut handle = self.stdout.lock();
        serde_json::to_writer(&mut handle, message)?;
        writeln!(handle)?;
        handle.flush()?;
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        // Nothing to close for stdio
        Ok(())
    }

    fn close_write(&mut self) -> Result<()> {
        // Can't half-close stdout without ending the process; no-op. The bridge
        // shutting down means main is about to return and the process exits.
        Ok(())
    }

    fn try_clone_writer(&self) -> Option<Box<dyn Transport>> {
        // stdin/stdout are process-global handles; a fresh StdioTransport
        // writes to the same stdout. The bridge only ever calls write() on it.
        Some(Box::new(StdioTransport::new()))
    }

    /// Supported on unix, where the deadline is enforced by `poll`ing stdin.
    ///
    /// Elsewhere there is no portable way to interrupt a blocking read of
    /// stdin, so this reports `false` and reads keep blocking.
    fn set_read_timeout(&mut self, timeout: Option<Duration>) -> Result<bool> {
        self.read_timeout = timeout;
        Ok(cfg!(unix))
    }

    fn set_max_message_bytes(&mut self, max: usize) {
        self.reader.set_limit(max);
    }
}

/// Reader over the process's standard input.
///
/// Deliberately *not* [`io::Stdin`]: that keeps its own buffer, and a message
/// sitting in it is invisible to `poll`, so a client that pipelines two
/// messages into one write would look idle and time out with its answer already
/// in hand. Reading the descriptor directly puts the only buffer in
/// [`LineReader`], where the deadline logic can see it.
///
/// The descriptor is borrowed, never owned: dropping this must not close the
/// process's stdin.
struct Stdin {
    /// Only consulted on unix, where `poll` can enforce it.
    #[cfg_attr(not(unix), allow(dead_code))]
    deadline: Option<Instant>,
    /// Used on targets with no `poll`, where reads block regardless.
    #[cfg(not(unix))]
    fallback: io::Stdin,
}

impl Stdin {
    fn new() -> Self {
        Self {
            deadline: None,
            #[cfg(not(unix))]
            fallback: io::stdin(),
        }
    }
}

#[cfg(unix)]
impl Read for Stdin {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        const STDIN: libc::c_int = 0;

        if let Some(deadline) = self.deadline {
            if !poll_readable(STDIN, deadline)? {
                // Same shape a socket read timeout takes, which is what
                // `LineReader` recognizes.
                return Err(io::Error::from(io::ErrorKind::WouldBlock));
            }
        }

        // SAFETY: `buf` is a valid writable slice of exactly `buf.len()` bytes,
        // and fd 0 is read-only here - nothing takes ownership of it.
        let n = unsafe { libc::read(STDIN, buf.as_mut_ptr().cast(), buf.len()) };
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(n as usize)
    }
}

#[cfg(not(unix))]
impl Read for Stdin {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // No portable deadline; the caller was told as much by
        // `set_read_timeout` returning false.
        self.fallback.read(buf)
    }
}

impl DeadlineRead for Stdin {
    fn set_deadline(&mut self, deadline: Option<Instant>) -> io::Result<()> {
        self.deadline = deadline;
        Ok(())
    }
}

/// Wait for `fd` to become readable, returning false if `deadline` passes
/// first.
///
/// `true` means readable *now*, because the caller's next step is a `read`
/// with no deadline of its own. So a signal interrupting the wait is waited
/// through, against whatever is left of the budget, rather than reported as
/// readable: that turned every interrupted poll into a read that blocked
/// until the peer spoke.
#[cfg(unix)]
fn poll_readable(fd: libc::c_int, deadline: Instant) -> io::Result<bool> {
    loop {
        match poll_once(fd, deadline.saturating_duration_since(Instant::now())) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            answer => return answer,
        }
    }
}

/// One `poll` of `fd` for up to `timeout`. An interrupted wait is an
/// [`io::ErrorKind::Interrupted`] error, for [`poll_readable`] to retry.
#[cfg(unix)]
fn poll_once(fd: libc::c_int, timeout: Duration) -> io::Result<bool> {
    let mut pending = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };

    // `poll` takes whole milliseconds. Rounding a sub-millisecond remainder
    // down to 0 would spin; rounding up costs at most a millisecond of extra
    // patience. A budget that is already gone is a zero-timeout poll, which
    // still reports a byte that is already there.
    let millis = timeout.as_millis().min(libc::c_int::MAX as u128) as libc::c_int;
    let millis = if millis == 0 && !timeout.is_zero() {
        1
    } else {
        millis
    };

    // SAFETY: one initialized pollfd, and a length matching it.
    match unsafe { libc::poll(&mut pending, 1, millis) } {
        // Timed out with nothing readable.
        0 => Ok(false),
        n if n > 0 => Ok(true),
        _ => Err(io::Error::last_os_error()),
    }
}

#[cfg(test)]
mod tests;

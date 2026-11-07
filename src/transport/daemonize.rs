//! Turning the calling process into a detached daemon.
//!
//! `fork` copies only the thread that calls it. Every other thread vanishes
//! from the child mid-whatever-it-was-doing, and any lock one of them held -
//! the allocator's, a logger's, stdout's - stays locked in the child forever.
//! The first time the daemon contends for one of those, it deadlocks. So the
//! one precondition of everything here is a single-threaded caller, and the
//! public entry points ([`UnixServer::serve_daemon`](crate::UnixServer::serve_daemon),
//! [`Server::serve_daemon`](crate::Server::serve_daemon) and
//! [`Server::serve_daemon_with`](crate::Server::serve_daemon_with)) say so in a
//! `# Forking` section of their docs.
//!
//! Where the platform can count a process's threads - Linux, through
//! `/proc/self/task` - a caller that broke the rule is refused before anything
//! forks. Elsewhere it is unchecked, and the documentation is all there is.

use crate::types::{McpError, Result};
use std::io::{self, Write};

/// Double-fork + setsid to detach from the controlling terminal.
///
/// 0. On Linux, refuse a process that has more than one thread (see the
///    module docs) - while there is still a terminal to say so to.
/// 1. `fork` - the original parent prints the child PID and `_exit`s. That
///    child is the intermediate one, which exits at step 3, so the printed PID
///    is **not the daemon's** and is gone by the time anyone reads it. The
///    daemon's PID is in the PID file next to the socket (`server.sock` ->
///    `server.pid`), written once it holds the socket.
/// 2. `setsid` - the child becomes a session leader (no controlling tty).
/// 3. `fork` again - the grandchild can never reacquire a terminal.
///
/// Only the final grandchild returns `Ok(())`; everyone else `_exit`s.
pub(crate) fn daemonize_fork() -> Result<()> {
    ensure_single_threaded()?;

    // SAFETY: fork/setsid/_exit are async-signal-safe. The precondition is a
    // single-threaded caller, so that the children inherit no lock some other
    // thread was holding: checked just above on Linux, and on every other
    // platform the caller's to keep - which the public entry points document.
    // Nothing between the forks allocates or takes a lock: the parent's
    // `stdout` write is in the parent, which `_exit`s straight after.
    unsafe {
        match libc::fork() {
            -1 => return Err(io::Error::last_os_error().into()),
            0 => {} // child continues
            child => {
                // Original parent: report the child PID and exit immediately
                // without running destructors / flushing inherited buffers.
                // The intermediate child's, not the daemon's - see above.
                let mut out = io::stdout();
                let _ = writeln!(out, "{}", child);
                let _ = out.flush();
                libc::_exit(0);
            }
        }

        if libc::setsid() == -1 {
            return Err(io::Error::last_os_error().into());
        }

        match libc::fork() {
            -1 => return Err(io::Error::last_os_error().into()),
            0 => {} // grandchild continues - this is the daemon
            _ => libc::_exit(0),
        }
    }

    Ok(())
}

/// Refuse to fork a process that has other threads, where that can be known.
#[cfg(target_os = "linux")]
fn ensure_single_threaded() -> Result<()> {
    match thread_count() {
        Ok(threads) => refuse_if_threaded(threads),
        // No procfs to ask (a stripped-down container): unchecked, exactly as
        // on a platform without one, rather than refusing every daemon.
        Err(_) => Ok(()),
    }
}

/// No way to count threads here: the precondition is documented, not checked.
#[cfg(not(target_os = "linux"))]
fn ensure_single_threaded() -> Result<()> {
    Ok(())
}

/// How many threads this process has: one entry per thread in
/// `/proc/self/task`.
#[cfg(target_os = "linux")]
fn thread_count() -> io::Result<usize> {
    std::fs::read_dir("/proc/self/task")?.try_fold(0, |n, entry| entry.map(|_| n + 1))
}

/// `Ok` for a process that is only its calling thread; otherwise an error
/// that says how many there are and what to do about it.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn refuse_if_threaded(threads: usize) -> Result<()> {
    if threads <= 1 {
        return Ok(());
    }

    Err(McpError::Internal(format!(
        "refusing to daemonize: this process has {threads} threads, and fork would \
         leave every lock they hold locked in the daemon forever. Call serve_daemon \
         before starting any thread, and do expensive setup in the context factory, \
         which only the daemon calls"
    )))
}

/// Point stdin/stdout/stderr at `/dev/null` so the detached daemon holds no
/// terminal file descriptors.
pub(crate) fn redirect_stdio_to_devnull() -> Result<()> {
    use std::fs::OpenOptions;
    use std::os::unix::io::AsRawFd;

    let devnull = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")?;
    let fd = devnull.as_raw_fd();

    // SAFETY: dup2 onto the three standard fds; `fd` is a valid open
    // descriptor for the duration of the calls.
    unsafe {
        if libc::dup2(fd, libc::STDIN_FILENO) == -1
            || libc::dup2(fd, libc::STDOUT_FILENO) == -1
            || libc::dup2(fd, libc::STDERR_FILENO) == -1
        {
            return Err(io::Error::last_os_error().into());
        }
    }
    // `devnull` drops here, closing the original fd; the three dup2'd copies
    // keep the underlying open file description alive.
    Ok(())
}

#[cfg(test)]
mod tests;

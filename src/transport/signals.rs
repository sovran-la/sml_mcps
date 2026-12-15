//! SIGTERM and SIGINT, turned into an ordinary function call.
//!
//! A signal handler may only use async-signal-safe operations, which rules out
//! locking a mutex, notifying a condvar, or connecting a socket - everything a
//! daemon actually wants to do when it is told to stop. The self-pipe trick is
//! the standard way out: the handler writes one byte to a pipe, and a thread
//! blocked on the other end does the real work with the whole language
//! available to it.
//!
//! What "the real work" is belongs to the caller, which is why this takes a
//! callback. The daemon's is "flag the shutdown and wake every listener", and
//! that list is not something signal handling should know about.

use crate::types::{McpError, Result};
use std::io;
use std::sync::atomic::{AtomicI32, Ordering};
use std::thread;

/// Write end of the self-pipe used by the signal handler. -1 when inactive.
static SIGNAL_WRITE_FD: AtomicI32 = AtomicI32::new(-1);

/// The byte the handler writes: a signal arrived, run the callback.
const SIGNALLED: u8 = b'x';

/// The byte [`SignalGuard::drop`] writes: stop watching, run nothing.
///
/// The watcher used to be stopped by closing the write end and waiting for
/// EOF. A pipe only reaches EOF when *every* copy of its write end is closed,
/// and every child the daemon had spawned held one - so a daemon that had
/// ever shelled out could not finish exiting. A byte arrives no matter who
/// else holds the pipe.
const QUIT: u8 = b'q';

/// The byte [`SignalGuard::draining`] writes: the daemon has started to drain
/// for some other reason, so the next signal is a second request to stop.
/// Stop watching and put the defaults back, as a signal would, but run
/// nothing - the drain is already under way.
const DRAINING: u8 = b'd';

/// What woke the watcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Woken {
    /// SIGTERM or SIGINT: run the callback.
    Signalled,
    /// A drain began some other way: the next signal terminates.
    Draining,
    /// Anything else - [`QUIT`], EOF, a failed read: stop watching.
    Quit,
}

/// Signal handler: writes a byte to the self-pipe so the signal watcher
/// thread can trigger a clean shutdown. Only uses async-signal-safe ops.
extern "C" fn shutdown_signal_handler(_sig: libc::c_int) {
    let fd = SIGNAL_WRITE_FD.load(Ordering::Relaxed);
    if fd >= 0 {
        send(fd, SIGNALLED);
    }
}

/// Write one byte to the pipe. Async-signal-safe.
///
/// The write end is non-blocking, so a pipe that is somehow full drops the
/// byte instead of hanging a signal handler - and a full pipe already has a
/// byte in it for the watcher to wake on.
fn send(fd: i32, byte: u8) {
    unsafe {
        libc::write(fd, &byte as *const u8 as *const libc::c_void, 1);
    }
}

/// Create a pipe for signal delivery. Returns (read_fd, write_fd).
///
/// Both ends are close-on-exec: these are ours, and a process the daemon
/// spawns has no business holding either. The write end is non-blocking, for
/// the handler's sake (see [`send`]).
fn create_signal_pipe() -> Result<(i32, i32)> {
    let mut fds = [0i32; 2];

    // Atomically where the platform allows it, so a thread of the
    // application's that spawns a process at the wrong moment cannot leak
    // these into it between `pipe` and `fcntl`.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let created = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let created = unsafe { libc::pipe(fds.as_mut_ptr()) };
    if created == -1 {
        return Err(io::Error::last_os_error().into());
    }

    let [read_fd, write_fd] = fds;
    // Close-on-exec again on Linux is a no-op, and one code path is easier to
    // trust than two.
    let configured = set_fd_flag(read_fd, libc::F_GETFD, libc::F_SETFD, libc::FD_CLOEXEC)
        .and_then(|()| set_fd_flag(write_fd, libc::F_GETFD, libc::F_SETFD, libc::FD_CLOEXEC))
        .and_then(|()| set_fd_flag(write_fd, libc::F_GETFL, libc::F_SETFL, libc::O_NONBLOCK));
    if let Err(e) = configured {
        unsafe {
            libc::close(read_fd);
            libc::close(write_fd);
        }
        return Err(e.into());
    }

    Ok((read_fd, write_fd))
}

/// Add `flag` to a descriptor's flags, read with `get` and written with `set`.
fn set_fd_flag(fd: i32, get: libc::c_int, set: libc::c_int, flag: libc::c_int) -> io::Result<()> {
    let current = unsafe { libc::fcntl(fd, get) };
    if current == -1 || unsafe { libc::fcntl(fd, set, current | flag) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Block until the pipe says something, and say what.
///
/// [`Woken::Quit`] for [`QUIT`], for EOF, for a byte nobody sends, and for a
/// read that failed outright: none of those is a request to shut down. An
/// interrupted read is retried - it is not an answer at all.
fn wait_for_signal(read_fd: i32) -> Woken {
    let mut byte = 0u8;
    loop {
        let n = unsafe { libc::read(read_fd, &mut byte as *mut u8 as *mut libc::c_void, 1) };
        if n == -1 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return match (n, byte) {
            (1, SIGNALLED) => Woken::Signalled,
            (1, DRAINING) => Woken::Draining,
            _ => Woken::Quit,
        };
    }
}

/// Install SIGTERM/SIGINT handlers and spawn a watcher thread that runs
/// `on_signal` when one arrives.
///
/// `on_signal` runs on the watcher thread, once, with no signal-safety
/// constraints on it - the handler itself has already done the only
/// async-signal-safe thing that happens here. Before it runs, SIGTERM and
/// SIGINT go back to `SIG_DFL`, so a second signal ends a process whose
/// shutdown is stuck. [`SignalGuard::draining`] does the same without a
/// signal, for a shutdown that began some other way.
///
/// On drop the returned guard tells the watcher to stop, joins it, puts the
/// previous handlers back, and closes the pipe.
pub(crate) fn install_signal_handlers<F>(on_signal: F) -> Result<SignalGuard>
where
    F: FnOnce() + Send + 'static,
{
    let (sig_read, sig_write) = create_signal_pipe()?;

    // Publish the write fd so the signal handler can reach it.
    SIGNAL_WRITE_FD.store(sig_write, Ordering::SeqCst);

    // Register handlers. Save previous handlers for restoration.
    let prev_term;
    let prev_int;
    unsafe {
        prev_term = libc::signal(
            libc::SIGTERM,
            shutdown_signal_handler as *const () as libc::sighandler_t,
        );
        prev_int = libc::signal(
            libc::SIGINT,
            shutdown_signal_handler as *const () as libc::sighandler_t,
        );
    }

    // The read end stays open until the guard closes it, after the join, so
    // that nothing written to the pipe in the meantime - by the guard, or by
    // a handler - is ever written into a pipe with no reader, which raises
    // SIGPIPE in a process that may not be ignoring it.
    let watcher = thread::Builder::new()
        .name("signal-watcher".into())
        .spawn(move || match wait_for_signal(sig_read) {
            Woken::Signalled => {
                // From here on nothing reads the pipe, so a second signal
                // would be swallowed - and a daemon stuck on its way out
                // (a listener whose `wake` never returns) could then only be
                // `kill -9`ed. Back to the default, which terminates, before
                // the callback that might be the thing that is stuck.
                restore_default_dispositions();
                on_signal();
            }
            // Already stopping, so the next signal is the second request to
            // stop, and terminates - whatever made the first one.
            Woken::Draining => restore_default_dispositions(),
            Woken::Quit => {}
        });

    let watcher = match watcher {
        Ok(watcher) => watcher,
        Err(e) => {
            // Nobody will ever read this pipe now, and the handler is holding
            // a descriptor pointing into it: without this, both ends leak for
            // the life of the process and every later signal writes into a
            // pipe with no reader. Undo the installation in reverse.
            restore_signal_handlers(prev_term, prev_int, sig_write);
            // SAFETY: the watcher never started, so nothing else is reading
            // the read end.
            unsafe {
                libc::close(sig_read);
            }

            return Err(McpError::Internal(format!(
                "failed to spawn signal watcher: {}",
                e
            )));
        }
    };

    Ok(SignalGuard {
        read_fd: sig_read,
        write_fd: sig_write,
        prev_term,
        prev_int,
        watcher: Some(watcher),
    })
}

/// `SIG_DFL` for both SIGTERM and SIGINT, so the next of either terminates.
///
/// Both, not just the one that arrived: the watcher is one-shot, so after it
/// has taken either one, neither is being listened for. A SIGINT after a
/// SIGTERM would otherwise land in a pipe nobody reads.
///
/// Called from the watcher thread, never the handler. [`SignalGuard::drop`]
/// joins the watcher before it restores the previous handlers, so this can
/// never run after - and undo - that restoration.
fn restore_default_dispositions() {
    unsafe {
        libc::signal(libc::SIGTERM, libc::SIG_DFL);
        libc::signal(libc::SIGINT, libc::SIG_DFL);
    }
}

/// Put the previous signal handlers back, unpublish the pipe, and close the
/// write end of it.
///
/// Shared by [`SignalGuard::drop`] and the spawn-failure path above, because an
/// installation that never got its watcher has to give back exactly what a
/// finished one does - and the version that ran when the watcher failed to
/// start gave back nothing at all.
///
/// The order is deliberate: the handlers go back first, so that clearing the
/// descriptor underneath the handler cannot race a signal arriving.
fn restore_signal_handlers(
    prev_term: libc::sighandler_t,
    prev_int: libc::sighandler_t,
    write_fd: i32,
) {
    unsafe {
        libc::signal(libc::SIGTERM, prev_term);
        libc::signal(libc::SIGINT, prev_int);
    }

    SIGNAL_WRITE_FD.store(-1, Ordering::SeqCst);
    unsafe {
        libc::close(write_fd);
    }
}

/// RAII guard that restores signal handlers and cleans up the pipe on drop.
pub(crate) struct SignalGuard {
    read_fd: i32,
    write_fd: i32,
    prev_term: libc::sighandler_t,
    prev_int: libc::sighandler_t,
    watcher: Option<thread::JoinHandle<()>>,
}

impl SignalGuard {
    /// The daemon has started to drain for a reason of its own - a `stop`
    /// request, idle exit - rather than a signal: from now on, SIGTERM and
    /// SIGINT terminate, as a second signal does after a first.
    ///
    /// Done by the watcher, never here: [`Drop`] joins the watcher before it
    /// restores the previous handlers, so the defaults this puts in place can
    /// never land after - and undo - that restoration. After a signal has
    /// already been handled, nothing reads the byte, and nothing needs to.
    pub(crate) fn draining(&self) {
        send(self.write_fd, DRAINING);
    }
}

impl Drop for SignalGuard {
    fn drop(&mut self) {
        // Tell the watcher to stop with a byte, not by closing the pipe: a
        // child the daemon spawned may hold a copy of the write end from
        // before it was close-on-exec, or from a platform that could not make
        // it so atomically, and EOF waits for every copy. A signal that
        // landed first is still ahead of this byte and still runs the
        // callback, which is what it would have done anyway.
        send(self.write_fd, QUIT);
        if let Some(w) = self.watcher.take() {
            let _ = w.join();
        }

        restore_signal_handlers(self.prev_term, self.prev_int, self.write_fd);
        // SAFETY: the watcher has been joined, so nothing is reading it.
        unsafe {
            libc::close(self.read_fd);
        }
    }
}

#[cfg(test)]
mod tests;

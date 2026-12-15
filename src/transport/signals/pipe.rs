//! The self-pipe: the bytes that cross it, and the two ends of it.
//!
//! The write end is used from a signal handler, so everything on that side
//! is async-signal-safe.

use crate::types::Result;
use std::io;

/// The byte the handler writes: a signal arrived, run the callback.
pub(super) const SIGNALLED: u8 = b'x';

/// The byte [`SignalGuard::drop`](super::SignalGuard) writes: stop watching, run nothing.
///
/// The watcher used to be stopped by closing the write end and waiting for
/// EOF. A pipe only reaches EOF when *every* copy of its write end is closed,
/// and every child the daemon had spawned held one - so a daemon that had
/// ever shelled out could not finish exiting. A byte arrives no matter who
/// else holds the pipe.
pub(super) const QUIT: u8 = b'q';

/// The byte [`SignalGuard::draining`](super::SignalGuard::draining) writes:
/// the daemon has started to drain for some other reason, so the next signal
/// is a second request to stop.
/// Stop watching and put the defaults back, as a signal would, but run
/// nothing - the drain is already under way.
pub(super) const DRAINING: u8 = b'd';

/// What woke the watcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Woken {
    /// SIGTERM or SIGINT: run the callback.
    Signalled,
    /// A drain began some other way: the next signal terminates.
    Draining,
    /// Anything else - [`QUIT`], EOF, a failed read: stop watching.
    Quit,
}

/// Write one byte to the pipe. Async-signal-safe.
///
/// The write end is non-blocking, so a pipe that is somehow full drops the
/// byte instead of hanging a signal handler - and a full pipe already has a
/// byte in it for the watcher to wake on.
pub(super) fn send(fd: i32, byte: u8) {
    unsafe {
        libc::write(fd, &byte as *const u8 as *const libc::c_void, 1);
    }
}

/// Create a pipe for signal delivery. Returns (read_fd, write_fd).
///
/// Both ends are close-on-exec: these are ours, and a process the daemon
/// spawns has no business holding either. The write end is non-blocking, for
/// the handler's sake (see [`send`]).
pub(super) fn create_signal_pipe() -> Result<(i32, i32)> {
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
pub(super) fn wait_for_signal(read_fd: i32) -> Woken {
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

use super::*;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

/// Set in the copy of this test binary that [`alone`] starts, so the test
/// it names knows it is the only one running there.
const ALONE: &str = "SML_MCPS_SIGNAL_TEST_ALONE";

/// Run `body` as the only test in a fresh copy of this test binary.
///
/// For the tests that assert on process-wide state. In the shared suite
/// every other thread is fair game to change it underneath them: the
/// daemon tests install handlers of their own and publish their own pipe,
/// and any test that opens a file can be handed a descriptor number one of
/// these has just closed, so "is it closed" stops meaning anything. A lock
/// would have to be taken by every test that opens a descriptor; a process
/// of their own needs nothing from anybody.
fn alone(test: &str, body: impl FnOnce()) {
    if std::env::var_os(ALONE).is_some() {
        return body();
    }

    let (_crate, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::{test}");
    let out = Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact", "--test-threads=1"])
        .env(ALONE, "1")
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    // A filter that matches nothing also exits zero, having tested nothing.
    assert!(
        out.status.success() && stdout.contains("test result: ok. 1 passed"),
        "`{name}` did not pass on its own:\n{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn test_restoring_the_handlers_closes_the_pipe_it_published() {
    alone(
        "test_restoring_the_handlers_closes_the_pipe_it_published",
        restoring_the_handlers_closes_the_pipe_it_published,
    );
}

fn restoring_the_handlers_closes_the_pipe_it_published() {
    // What the spawn-failure path leans on. Without it, a daemon whose
    // watcher thread never started leaked both ends of the pipe and left
    // the signal handler holding a descriptor nobody would ever read.
    let (read_fd, write_fd) = create_signal_pipe().unwrap();
    let published = SIGNAL_WRITE_FD.swap(write_fd, Ordering::SeqCst);

    // `SIG_DFL` both ways: this process installs no other handler, and
    // nothing here sends a signal.
    restore_signal_handlers(libc::SIG_DFL, libc::SIG_DFL, write_fd);

    assert_eq!(
        SIGNAL_WRITE_FD.load(Ordering::SeqCst),
        -1,
        "the handler must not be left pointing at a closed pipe"
    );
    assert!(is_closed(write_fd), "the write end must not be left open");
    assert!(
        !is_closed(read_fd),
        "the read end belongs to whoever is blocked on it, or to the \
         spawn-failure path"
    );

    // Which is what that path then does with it.
    unsafe { libc::close(read_fd) };
    assert!(is_closed(read_fd));

    SIGNAL_WRITE_FD.store(published, Ordering::SeqCst);
}

#[test]
fn test_a_signal_pipe_has_two_usable_ends() {
    let (read_fd, write_fd) = create_signal_pipe().unwrap();

    assert!(!is_closed(read_fd));
    assert!(!is_closed(write_fd));
    assert_ne!(read_fd, write_fd);

    unsafe {
        libc::close(read_fd);
        libc::close(write_fd);
    }
}

#[test]
fn test_both_ends_of_the_signal_pipe_are_close_on_exec() {
    // Without this every process the daemon spawns holds the write end,
    // and the watcher of a daemon that ever shelled out can never see EOF.
    let (read_fd, write_fd) = create_signal_pipe().unwrap();

    for (end, fd) in [("read", read_fd), ("write", write_fd)] {
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        assert_ne!(flags, -1);
        assert_ne!(
            flags & libc::FD_CLOEXEC,
            0,
            "the {end} end would be inherited by every child"
        );
    }

    unsafe {
        libc::close(read_fd);
        libc::close(write_fd);
    }
}

#[test]
fn test_only_the_write_end_of_the_signal_pipe_is_non_blocking() {
    // The write end is written from a signal handler, which must never
    // block; the read end is what the watcher sleeps on, which must.
    let (read_fd, write_fd) = create_signal_pipe().unwrap();

    let flags = |fd| unsafe { libc::fcntl(fd, libc::F_GETFL) };
    assert_ne!(flags(write_fd) & libc::O_NONBLOCK, 0);
    assert_eq!(flags(read_fd) & libc::O_NONBLOCK, 0);

    unsafe {
        libc::close(read_fd);
        libc::close(write_fd);
    }
}

#[test]
fn test_a_full_pipe_drops_the_byte_rather_than_blocking_the_writer() {
    let (read_fd, write_fd) = create_signal_pipe().unwrap();

    // Fill it. If the write end blocked, this test would hang here - which
    // is what a signal handler writing into a full pipe would do.
    let started = Instant::now();
    let chunk = [SIGNALLED; 4096];
    while unsafe { libc::write(write_fd, chunk.as_ptr() as *const libc::c_void, chunk.len()) } > 0 {
        assert!(started.elapsed() < Duration::from_secs(5), "never filled");
    }
    send(write_fd, QUIT);

    // And a full pipe still wakes the watcher, with a signal.
    assert!(wait_for_signal(read_fd));

    unsafe {
        libc::close(read_fd);
        libc::close(write_fd);
    }
}

#[test]
fn test_the_watcher_tells_a_signal_from_a_quit_and_from_eof() {
    let (read_fd, write_fd) = create_signal_pipe().unwrap();

    send(write_fd, SIGNALLED);
    assert!(wait_for_signal(read_fd), "a signal");
    send(write_fd, QUIT);
    assert!(!wait_for_signal(read_fd), "a quit is not a signal");
    send(write_fd, b'?');
    assert!(!wait_for_signal(read_fd), "nor is a byte nobody sends");

    unsafe { libc::close(write_fd) };
    assert!(!wait_for_signal(read_fd), "nor is EOF");

    unsafe { libc::close(read_fd) };
    // Not `read_fd` again: in a threaded suite its number may already
    // belong to another test's descriptor.
    assert!(!wait_for_signal(-1), "nor is a read that fails");
}

#[test]
fn test_dropping_the_guard_returns_while_a_copy_of_the_write_end_is_open() {
    // The idle-exit hang, in miniature. A spawned child holding a copy of
    // the write end is, as far as the pipe is concerned, exactly a `dup`:
    // the pipe cannot reach EOF while it is open. A guard that waited for
    // EOF to end its watcher would never return from this drop.
    let fired = Arc::new(AtomicBool::new(false));
    let flag = fired.clone();
    let guard = install_signal_handlers(move || flag.store(true, Ordering::SeqCst)).unwrap();
    let inherited = unsafe { libc::dup(guard.write_fd) };
    assert!(inherited >= 0);

    let dropping = thread::spawn(move || drop(guard));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !dropping.is_finished() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    let returned = dropping.is_finished();
    // Close the copy either way, so a failure does not hang the suite on
    // the join below.
    unsafe { libc::close(inherited) };

    assert!(
        returned,
        "the guard waited on a pipe a child was holding open"
    );
    dropping.join().unwrap();
    assert!(
        !fired.load(Ordering::SeqCst),
        "and stopping the watcher is not a signal"
    );
}

#[test]
fn test_an_interrupted_read_keeps_the_watcher_watching() {
    alone(
        "test_an_interrupted_read_keeps_the_watcher_watching",
        an_interrupted_read_keeps_the_watcher_watching,
    );
}

fn an_interrupted_read_keeps_the_watcher_watching() {
    // A signal delivered to the watcher thread under a handler installed
    // without SA_RESTART fails its `read` with EINTR. That is not a
    // shutdown request and not a reason to stop watching: a watcher that
    // took it as either would leave the daemon deaf to SIGTERM.
    extern "C" fn nothing(_: libc::c_int) {}
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = nothing as *const () as libc::sighandler_t;
        action.sa_flags = 0; // no SA_RESTART: the point of the test
        libc::sigemptyset(&mut action.sa_mask);
        assert_eq!(
            libc::sigaction(libc::SIGUSR1, &action, std::ptr::null_mut()),
            0
        );
    }

    let fired = Arc::new(AtomicBool::new(false));
    let flag = fired.clone();
    let guard = install_signal_handlers(move || flag.store(true, Ordering::SeqCst)).unwrap();
    let watcher = {
        use std::os::unix::thread::JoinHandleExt;
        guard.watcher.as_ref().unwrap().as_pthread_t()
    };

    // Interrupt it repeatedly over a window it is certainly blocked in for
    // most of; any one of these landing inside `read` is the case.
    for _ in 0..20 {
        thread::sleep(Duration::from_millis(10));
        assert_eq!(
            unsafe { libc::pthread_kill(watcher as _, libc::SIGUSR1) },
            0
        );
    }
    assert!(
        !guard.watcher.as_ref().unwrap().is_finished(),
        "an interrupted read ended the watcher"
    );

    send(guard.write_fd, SIGNALLED);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !fired.load(Ordering::SeqCst) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(
        fired.load(Ordering::SeqCst),
        "and it still hears the signal"
    );
    drop(guard);
}

/// Whether `fd` is closed, asked the only way a process can ask.
fn is_closed(fd: i32) -> bool {
    unsafe { libc::fcntl(fd, libc::F_GETFD) == -1 }
}

#[test]
fn test_a_byte_on_the_pipe_runs_the_callback() {
    // The watcher's whole job, exercised without raising a real signal:
    // this suite is threaded and process-wide signal state is not a thing
    // one test gets to borrow. What the handler does is write that byte,
    // and it is tested end to end against a live daemon in
    // `tests/daemon_lifecycle.rs`.
    let fired = Arc::new(AtomicBool::new(false));
    let flag = fired.clone();

    let guard = install_signal_handlers(move || flag.store(true, Ordering::SeqCst)).unwrap();

    let written =
        unsafe { libc::write(guard.write_fd, b"x" as *const u8 as *const libc::c_void, 1) };
    assert_eq!(written, 1);

    let deadline = Instant::now() + Duration::from_secs(5);
    while !fired.load(Ordering::SeqCst) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(fired.load(Ordering::SeqCst), "the watcher never ran it");

    drop(guard);
}

#[test]
fn test_dropping_the_guard_ends_the_watcher_without_running_the_callback() {
    alone(
        "test_dropping_the_guard_ends_the_watcher_without_running_the_callback",
        dropping_the_guard_ends_the_watcher_without_running_the_callback,
    );
}

fn dropping_the_guard_ends_the_watcher_without_running_the_callback() {
    // A daemon that exited for its own reasons must not have its shutdown
    // callback fired on the way out: `run` has already torn down by then,
    // and waking listeners that are gone is at best noise.
    let fired = Arc::new(AtomicBool::new(false));
    let flag = fired.clone();

    let guard = install_signal_handlers(move || flag.store(true, Ordering::SeqCst)).unwrap();
    // Joins the watcher, so there is no window left for it to run in.
    drop(guard);

    assert!(!fired.load(Ordering::SeqCst));
    assert_eq!(
        SIGNAL_WRITE_FD.load(Ordering::SeqCst),
        -1,
        "and the handler is left pointing at nothing"
    );
}

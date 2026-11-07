use super::*;
use crate::types::JsonRpcMessage;

#[test]
fn test_message_roundtrip() {
    // Test that we can serialize and deserialize messages
    let msg = JsonRpcMessage::request(1i64, "test/method", None);
    let json = serde_json::to_string(&msg).unwrap();
    let parsed: JsonRpcMessage = serde_json::from_str(&json).unwrap();
    assert_eq!(msg, parsed);
}

#[test]
fn test_stdio_transport_new() {
    let _transport = StdioTransport::new();
    // Just verify it creates without panic
}

#[test]
fn test_stdio_transport_default() {
    let _transport = StdioTransport::default();
    // Verify Default trait works
}

#[test]
fn test_stdio_transport_close() {
    let mut transport = StdioTransport::new();
    // Close should succeed (it's a no-op for stdio)
    assert!(transport.close().is_ok());
}

#[test]
fn test_read_timeout_is_supported_on_unix() {
    let mut transport = StdioTransport::new();
    assert_eq!(
        transport
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap(),
        cfg!(unix)
    );
    // Clearing it is always accepted.
    assert_eq!(transport.set_read_timeout(None).unwrap(), cfg!(unix));
}

#[cfg(unix)]
#[test]
fn test_poll_readable_times_out_on_an_idle_pipe() {
    // A pipe with nothing written to it is never readable, so poll must
    // report the timeout rather than block.
    let mut fds = [0 as libc::c_int; 2];
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    let (read_end, write_end) = (fds[0], fds[1]);

    let started = Instant::now();
    assert!(!poll_readable(read_end, in_ms(40)).unwrap());
    assert!(started.elapsed() >= Duration::from_millis(30));
    assert!(started.elapsed() < Duration::from_secs(2));

    // And it reports readable once a byte lands.
    assert_eq!(
        unsafe { libc::write(write_end, b"x".as_ptr().cast(), 1) },
        1
    );
    assert!(poll_readable(read_end, in_ms(500)).unwrap());

    unsafe {
        libc::close(read_end);
        libc::close(write_end);
    }
}

#[cfg(unix)]
#[test]
fn test_poll_readable_rounds_a_sub_millisecond_budget_up() {
    // Truncating 500µs to 0ms would turn a wait into a busy spin.
    let mut fds = [0 as libc::c_int; 2];
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);

    assert!(!poll_once(fds[0], Duration::from_micros(500)).unwrap());
    // A genuinely zero budget still returns immediately.
    assert!(!poll_once(fds[0], Duration::ZERO).unwrap());

    unsafe {
        libc::close(fds[0]);
        libc::close(fds[1]);
    }
}

/// A deadline `ms` milliseconds from now.
#[cfg(unix)]
fn in_ms(ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(ms)
}

/// A fresh pipe: (read end, write end).
#[cfg(unix)]
fn pipe() -> (libc::c_int, libc::c_int) {
    let mut fds = [0 as libc::c_int; 2];
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    (fds[0], fds[1])
}

#[cfg(unix)]
fn close(fds: (libc::c_int, libc::c_int)) {
    unsafe {
        libc::close(fds.0);
        libc::close(fds.1);
    }
}

#[cfg(unix)]
#[test]
fn test_a_deadline_already_passed_is_answered_at_once() {
    let (read_end, write_end) = pipe();
    let passed = Instant::now();

    let started = Instant::now();
    assert!(!poll_readable(read_end, passed).unwrap(), "nothing there");
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "and no wait"
    );

    // But a byte that is already waiting is still seen: the last poll is
    // a zero-timeout one, not no poll at all.
    assert_eq!(
        unsafe { libc::write(write_end, b"x".as_ptr().cast(), 1) },
        1
    );
    assert!(poll_readable(read_end, passed).unwrap());

    close((read_end, write_end));
}

/// Install a SIGUSR1 handler without `SA_RESTART`, so a signal fails a
/// blocking call with EINTR. Process-wide: only from inside [`alone`].
#[cfg(unix)]
fn interruptible_sigusr1() {
    extern "C" fn nothing(_: libc::c_int) {}
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = nothing as *const () as libc::sighandler_t;
        action.sa_flags = 0;
        libc::sigemptyset(&mut action.sa_mask);
        assert_eq!(
            libc::sigaction(libc::SIGUSR1, &action, std::ptr::null_mut()),
            0
        );
    }
}

/// Interrupt `thread` with SIGUSR1 every 10 ms or so for `window`, or until
/// it finishes. Returns how many signals were delivered.
#[cfg(unix)]
fn interrupt_for(thread: &std::thread::JoinHandle<impl Send>, window: Duration) -> usize {
    use std::os::unix::thread::JoinHandleExt;
    let until = Instant::now() + window;
    let mut sent = 0;
    while Instant::now() < until && !thread.is_finished() {
        std::thread::sleep(Duration::from_millis(10));
        // A thread that ends between the check and the kill is ESRCH, not a
        // failure of the test: it is the thread finishing, which the caller
        // asserts on.
        if unsafe { libc::pthread_kill(thread.as_pthread_t() as _, libc::SIGUSR1) } == 0 {
            sent += 1;
        }
    }
    sent
}

#[cfg(unix)]
#[test]
fn test_an_interrupted_poll_waits_out_its_deadline() {
    crate::transport::alone::alone(
        module_path!(),
        "test_an_interrupted_poll_waits_out_its_deadline",
        an_interrupted_poll_waits_out_its_deadline,
    );
}

#[cfg(unix)]
fn an_interrupted_poll_waits_out_its_deadline() {
    // The bug: EINTR was reported as "readable", and the caller's next step is
    // a `read` with no deadline - so a signal during a deadlined stdio read
    // blocked it until the peer spoke. Here nothing is ever written, so
    // anything but "timed out, on time" is that bug.
    interruptible_sigusr1();
    let fds = pipe();

    let started = Instant::now();
    let polling = std::thread::spawn(move || poll_readable(fds.0, in_ms(300)));
    // For most of the budget, so a wait that restarted the whole budget
    // after each interruption, rather than what was left of it, ends late.
    let sent = interrupt_for(&polling, Duration::from_millis(250));
    let answer = polling.join().unwrap();
    let waited = started.elapsed();
    assert!(sent >= 5, "only {sent} interruptions landed");

    assert!(
        !answer.unwrap(),
        "an interruption is not readiness, and not an error"
    );
    assert!(
        waited >= Duration::from_millis(280),
        "it gave up early, after {waited:?}"
    );
    // On time is ~300 ms; restarting the budget would be ~550 ms.
    assert!(
        waited < Duration::from_millis(450),
        "or late, after {waited:?}: the budget is what is left, not a fresh one"
    );

    close(fds);
}

#[cfg(unix)]
#[test]
fn test_an_interrupted_poll_still_sees_the_byte_that_follows() {
    crate::transport::alone::alone(
        module_path!(),
        "test_an_interrupted_poll_still_sees_the_byte_that_follows",
        an_interrupted_poll_still_sees_the_byte_that_follows,
    );
}

#[cfg(unix)]
fn an_interrupted_poll_still_sees_the_byte_that_follows() {
    interruptible_sigusr1();
    let fds = pipe();

    let polling = std::thread::spawn(move || poll_readable(fds.0, in_ms(5_000)));
    let sent = interrupt_for(&polling, Duration::from_millis(100));
    assert!(sent >= 5, "only {sent} interruptions landed");
    assert!(
        !polling.is_finished(),
        "still waiting after the interruptions"
    );
    assert_eq!(unsafe { libc::write(fds.1, b"x".as_ptr().cast(), 1) }, 1);

    assert!(polling.join().unwrap().unwrap(), "and wakes for the byte");

    close(fds);
}

// Note: read() against real stdin can't be exercised here - the test
// harness owns it. Framing and deadline behaviour are covered by
// `transport::line`, which is the code both transports share.

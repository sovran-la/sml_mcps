//! What SIGTERM and SIGINT do before, during and after a shutdown.
//!
//! Every test here changes process-wide signal state, so every one runs in a
//! process of its own.

use super::*;
use std::os::unix::process::ExitStatusExt;
use std::process::Command;

/// The handler currently installed for `sig`.
fn disposition(sig: libc::c_int) -> libc::sighandler_t {
    unsafe {
        let mut current: libc::sigaction = std::mem::zeroed();
        assert_eq!(libc::sigaction(sig, std::ptr::null(), &mut current), 0);
        current.sa_sigaction
    }
}

fn ours() -> libc::sighandler_t {
    shutdown_signal_handler as *const () as libc::sighandler_t
}

#[test]
fn test_a_delivered_signal_puts_both_defaults_back_until_the_guard_drops() {
    alone(
        module_path!(),
        "test_a_delivered_signal_puts_both_defaults_back_until_the_guard_drops",
        a_delivered_signal_puts_both_defaults_back_until_the_guard_drops,
    );
}

fn a_delivered_signal_puts_both_defaults_back_until_the_guard_drops() {
    // Ignored beforehand, so that "restored" is distinguishable from "left
    // at the default" when the guard drops.
    unsafe {
        libc::signal(libc::SIGTERM, libc::SIG_IGN);
        libc::signal(libc::SIGINT, libc::SIG_IGN);
    }

    let fired = Arc::new(AtomicBool::new(false));
    let flag = fired.clone();
    let guard = install_signal_handlers(move || flag.store(true, Ordering::SeqCst)).unwrap();
    assert_eq!(disposition(libc::SIGTERM), ours());
    assert_eq!(disposition(libc::SIGINT), ours());

    // A real one, through the real handler.
    assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0);
    assert!(wait_until(|| fired.load(Ordering::SeqCst)));

    assert_eq!(
        disposition(libc::SIGTERM),
        libc::SIG_DFL,
        "a second SIGTERM must terminate"
    );
    assert_eq!(
        disposition(libc::SIGINT),
        libc::SIG_DFL,
        "and so must a SIGINT: nothing is listening for either any more"
    );

    drop(guard);
    assert_eq!(disposition(libc::SIGTERM), libc::SIG_IGN, "what was there");
    assert_eq!(disposition(libc::SIGINT), libc::SIG_IGN);
}

#[test]
fn test_stopping_the_watcher_leaves_the_handlers_for_the_guard_to_restore() {
    alone(
        module_path!(),
        "test_stopping_the_watcher_leaves_the_handlers_for_the_guard_to_restore",
        stopping_the_watcher_leaves_the_handlers_for_the_guard_to_restore,
    );
}

fn stopping_the_watcher_leaves_the_handlers_for_the_guard_to_restore() {
    // No signal arrived: the defaults are not the watcher's to install, and
    // the guard puts back exactly what it found.
    unsafe {
        libc::signal(libc::SIGTERM, libc::SIG_IGN);
        libc::signal(libc::SIGINT, libc::SIG_IGN);
    }
    let guard = install_signal_handlers(|| {}).unwrap();
    drop(guard);

    assert_eq!(disposition(libc::SIGTERM), libc::SIG_IGN);
    assert_eq!(disposition(libc::SIGINT), libc::SIG_IGN);
}

/// Which signals the stuck-shutdown child raises, first and second.
const STUCK: &str = "SML_MCPS_SIGNAL_TEST_STUCK";

/// Run [`a_second_signal_ends_a_stuck_shutdown`] in a child and report how
/// it ended. Not [`alone`]: the expected outcome is a death, not a pass.
fn stuck_child_status(first: &str, second: &str) -> std::process::ExitStatus {
    let (_crate, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_a_second_signal_ends_a_stuck_shutdown");
    Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact", "--test-threads=1"])
        .env(STUCK, format!("{first},{second}"))
        .output()
        .unwrap()
        .status
}

fn named(signal: &str) -> libc::c_int {
    match signal {
        "TERM" => libc::SIGTERM,
        "INT" => libc::SIGINT,
        other => panic!("not a signal this test sends: {other}"),
    }
}

#[test]
fn test_a_second_signal_ends_a_stuck_shutdown() {
    if let Some(plan) = std::env::var_os(STUCK) {
        let plan = plan.into_string().unwrap();
        let (first, second) = plan.split_once(',').unwrap();
        return a_second_signal_ends_a_stuck_shutdown(named(first), named(second));
    }

    for (first, second) in [("INT", "INT"), ("TERM", "TERM"), ("TERM", "INT")] {
        let status = stuck_child_status(first, second);
        assert_eq!(
            status.signal(),
            Some(named(second)),
            "SIG{first} then SIG{second} should have killed a process stuck \
             shutting down; it ended with {status}"
        );
    }
}

/// The shutdown callback never returns - a listener whose `wake` hangs, say.
/// The first signal starts it; the second must end the process. If it does
/// not, this returns normally and the child "passes", which the parent
/// reads as the failure it is.
fn a_second_signal_ends_a_stuck_shutdown(first: libc::c_int, second: libc::c_int) {
    let started = Arc::new(AtomicBool::new(false));
    let flag = started.clone();
    let _guard = install_signal_handlers(move || {
        flag.store(true, Ordering::SeqCst);
        loop {
            thread::park();
        }
    })
    .unwrap();

    assert_eq!(unsafe { libc::raise(first) }, 0);
    assert!(wait_until(|| started.load(Ordering::SeqCst)));

    unsafe { libc::raise(second) };
    // Still here: the second signal was swallowed. Leave without dropping the
    // guard, whose join would wait on the stuck callback forever.
    thread::sleep(Duration::from_millis(200));
    std::process::exit(0);
}

#[test]
fn test_a_drain_begun_without_a_signal_makes_the_next_one_terminate() {
    alone(
        module_path!(),
        "test_a_drain_begun_without_a_signal_makes_the_next_one_terminate",
        a_drain_begun_without_a_signal_makes_the_next_one_terminate,
    );
}

fn a_drain_begun_without_a_signal_makes_the_next_one_terminate() {
    // A daemon told to stop by `stop`, or idling out, is already draining:
    // a SIGTERM then is the second request to stop, and terminates, just as
    // a second signal does after a first.
    unsafe {
        libc::signal(libc::SIGTERM, libc::SIG_IGN);
        libc::signal(libc::SIGINT, libc::SIG_IGN);
    }

    let fired = Arc::new(AtomicBool::new(false));
    let flag = fired.clone();
    let guard = install_signal_handlers(move || flag.store(true, Ordering::SeqCst)).unwrap();
    assert_eq!(disposition(libc::SIGTERM), ours());

    guard.draining();
    assert!(
        wait_until(|| disposition(libc::SIGTERM) == libc::SIG_DFL),
        "the next SIGTERM must terminate"
    );
    assert_eq!(disposition(libc::SIGINT), libc::SIG_DFL, "and SIGINT");
    assert!(
        !fired.load(Ordering::SeqCst),
        "the drain is already under way: the callback is not run"
    );

    drop(guard);
    assert_eq!(disposition(libc::SIGTERM), libc::SIG_IGN, "what was there");
    assert_eq!(disposition(libc::SIGINT), libc::SIG_IGN);
}

#[test]
fn test_a_drain_after_a_signal_changes_nothing() {
    alone(
        module_path!(),
        "test_a_drain_after_a_signal_changes_nothing",
        a_drain_after_a_signal_changes_nothing,
    );
}

fn a_drain_after_a_signal_changes_nothing() {
    // The signal began the drain; the daemon then reports the drain as it
    // does whatever began it. Nobody reads that, and nothing may hang on it.
    let fired = Arc::new(AtomicBool::new(false));
    let flag = fired.clone();
    let guard = install_signal_handlers(move || flag.store(true, Ordering::SeqCst)).unwrap();

    assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0);
    assert!(wait_until(|| fired.load(Ordering::SeqCst)));
    guard.draining();
    assert_eq!(disposition(libc::SIGTERM), libc::SIG_DFL);

    drop(guard);
}

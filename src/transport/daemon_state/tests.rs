use super::*;
use crate::transport::Transport;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

//
// The connection ceiling
//
#[test]
fn test_a_free_slot_is_taken_and_counted() {
    let mut state = ConnState::default();

    assert_eq!(state.admit(2), Admission::Admitted);

    assert_eq!(state.active, 1);
    assert_eq!(
        state.generation, 1,
        "a served connection is activity the idle watcher must see"
    );
}
#[test]
fn test_a_connection_over_the_ceiling_is_refused() {
    let mut state = ConnState::default();
    assert_eq!(state.admit(2), Admission::Admitted);
    assert_eq!(state.admit(2), Admission::Admitted);

    assert_eq!(state.admit(2), Admission::Full, "and no more than two");
    assert_eq!(state.active, 2, "a refusal costs no slot");
    assert_eq!(
        state.generation, 2,
        "nor does it count as a client arriving: a reconnect loop must not \
         hold an unused daemon open"
    );
}
#[test]
fn test_a_released_slot_can_be_taken_again() {
    let mut state = ConnState::default();
    state.admit(1);
    assert_eq!(state.admit(1), Admission::Full);

    // What `ActiveGuard::drop` does when a connection thread ends.
    state.active -= 1;

    assert_eq!(state.admit(1), Admission::Admitted);
}
#[test]
fn test_a_shutdown_outranks_a_free_slot() {
    // The idle watcher and the signal watcher both wake the accept loop by
    // connecting to it. That connection must end the loop, not be served -
    // however much room there is.
    let mut state = ConnState {
        shutdown: true,
        ..Default::default()
    };

    assert_eq!(state.admit(64), Admission::ShuttingDown);
    assert_eq!(state.active, 0);
}
#[test]
fn test_a_ceiling_of_zero_admits_nobody() {
    // Unreachable through the builder, which raises zero to one. Here so
    // that the arithmetic says what it means on its own.
    assert_eq!(ConnState::default().admit(0), Admission::Full);
}
#[test]
fn test_admit_notifies_the_idle_watcher_only_when_it_admits() {
    let shared: Arc<(Mutex<ConnState>, Condvar)> =
        Arc::new((Mutex::new(ConnState::default()), Condvar::new()));

    assert_eq!(admit(&shared, 1).unwrap(), Admission::Admitted);
    assert_eq!(admit(&shared, 1).unwrap(), Admission::Full);
    assert_eq!(shared.0.lock().unwrap().active, 1);

    release(&shared);
    assert_eq!(shared.0.lock().unwrap().active, 0);
    assert_eq!(
        admit(&shared, 1).unwrap(),
        Admission::Admitted,
        "the slot a failed spawn gave back is usable"
    );
}
#[test]
fn test_shutdown_requested_reads_the_shared_flag() {
    let shared: Arc<(Mutex<ConnState>, Condvar)> =
        Arc::new((Mutex::new(ConnState::default()), Condvar::new()));
    assert!(!shutdown_requested(&shared));

    shared.0.lock().unwrap().shutdown = true;
    assert!(
        shutdown_requested(&shared),
        "an accept loop retrying a failing listener has to notice this"
    );
}
//
// Shutting down: `shutdown` has how, `idle_watcher` has when.
//
mod idle_watcher;
mod knock;
mod shutdown;

/// A listener that never accepts anything and remembers being woken.
pub(crate) struct RecordingListener {
    pub(crate) woken: Arc<AtomicUsize>,
}

impl Listener for RecordingListener {
    fn accept(&self) -> io::Result<Box<dyn Transport>> {
        Err(io::Error::other("this listener never accepts"))
    }

    fn wake(&self) -> io::Result<()> {
        self.woken.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn describe(&self) -> String {
        "recording://test".to_string()
    }
}
/// Fresh connection bookkeeping, as `run` builds it.
fn conn_state() -> Shared {
    Arc::new((Mutex::new(ConnState::default()), Condvar::new()))
}
/// Block until `shutdown` is set, or give up and say so.
fn wait_for_shutdown(shared: &Shared, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if shared.0.lock().unwrap().shutdown {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    false
}
#[test]
fn test_describe_names_every_listener() {
    let woken = Arc::new(AtomicUsize::new(0));
    let listeners: Listeners = vec![
        Arc::new(RecordingListener {
            woken: woken.clone(),
        }),
        Arc::new(RecordingListener { woken }),
    ];

    assert_eq!(describe(&listeners), "recording://test, recording://test");
    assert_eq!(describe(&[]), "");
}

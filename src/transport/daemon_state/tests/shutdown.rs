//! Stopping the daemon: the flag, the knock on every listener, and the idle
//! decision that raises one without a gap an accept can fall into.

use super::*;

#[test]
fn test_request_shutdown_flags_the_daemon_and_knocks_on_every_listener() {
    let shared = conn_state();
    let woken = Arc::new(AtomicUsize::new(0));
    let listeners: Listeners = (0..3)
        .map(|_| {
            Arc::new(RecordingListener {
                woken: woken.clone(),
            }) as Arc<dyn Listener>
        })
        .collect();

    request_shutdown(&shared, &listeners);

    assert!(shared.0.lock().unwrap().shutdown);
    assert_eq!(
        woken.load(Ordering::SeqCst),
        3,
        "a listener left parked in `accept` is a daemon that cannot exit"
    );
}
#[test]
fn test_only_the_request_that_raises_the_flag_knocks() {
    // A later request - a second `stop`, or a signal after one - finds the
    // accept loops already woken and the socket path perhaps already a
    // successor's. Knocking again would land on the successor.
    let shared = conn_state();
    let woken = Arc::new(AtomicUsize::new(0));
    let listeners: Listeners = vec![Arc::new(RecordingListener {
        woken: woken.clone(),
    })];

    request_shutdown(&shared, &listeners);
    request_shutdown(&shared, &listeners);
    request_shutdown(&shared, &listeners);

    assert_eq!(woken.load(Ordering::SeqCst), 1);
    assert!(shared.0.lock().unwrap().shutdown);
}

#[test]
fn test_a_flag_someone_else_raised_is_not_knocked_on_again() {
    // The idle watcher raises the flag and knocks by itself.
    let shared = conn_state();
    shared.0.lock().unwrap().shutdown = true;
    let woken = Arc::new(AtomicUsize::new(0));
    let listeners: Listeners = vec![Arc::new(RecordingListener {
        woken: woken.clone(),
    })];

    request_shutdown(&shared, &listeners);

    assert_eq!(woken.load(Ordering::SeqCst), 0);
}

#[test]
fn test_raising_the_flag_says_whether_it_was_already_up() {
    let shared = conn_state();
    assert!(flag_shutdown(&shared), "this call raised it");
    assert!(!flag_shutdown(&shared), "this one found it up");
    assert!(shared.0.lock().unwrap().shutdown);
}

#[test]
fn test_a_listener_that_will_not_wake_does_not_stop_the_others() {
    /// The failure a real listener has when its socket is already gone.
    struct Deaf;
    impl Listener for Deaf {
        fn accept(&self) -> io::Result<Box<dyn Transport>> {
            Err(io::Error::other("no"))
        }
        fn wake(&self) -> io::Result<()> {
            Err(io::Error::other("cannot reach myself"))
        }
        fn describe(&self) -> String {
            "deaf://test".to_string()
        }
    }

    let shared = conn_state();
    let woken = Arc::new(AtomicUsize::new(0));
    let listeners: Listeners = vec![
        Arc::new(Deaf),
        Arc::new(RecordingListener {
            woken: woken.clone(),
        }),
    ];

    request_shutdown(&shared, &listeners);

    assert_eq!(
        woken.load(Ordering::SeqCst),
        1,
        "the second listener must still be knocked on"
    );
}
#[test]
fn test_an_accept_after_the_idle_decision_is_refused() {
    // The sequence the idle watcher used to get wrong: a client comes and
    // goes, the window passes, the watcher decides - and the next accept to
    // get the lock must find the daemon shutting down, not a free slot. It
    // used to find a free slot, because deciding and flagging were two
    // separate holds of the lock.
    let mut state = ConnState::default();
    assert_eq!(state.admit(8), Admission::Admitted);
    state.active -= 1; // the client leaves
    let gen_at_idle = state.generation;

    assert!(state.idle_out(gen_at_idle), "idle for the whole window");

    assert_eq!(state.admit(8), Admission::ShuttingDown);
    assert_eq!(state.active, 0, "nothing was admitted to exit under");
    assert_eq!(state.generation, gen_at_idle, "nor counted as arriving");
}

#[test]
fn test_the_idle_decision_is_not_made_over_a_client() {
    // Each of these is a reason the watcher must go round again rather than
    // exit, and none of them may leave the flag raised.
    let mut connected = ConnState::default();
    connected.admit(8);
    let gen_at_idle = connected.generation;
    assert!(!connected.idle_out(gen_at_idle), "a client is connected");
    assert!(!connected.shutdown);

    let mut arrived = ConnState::default();
    let gen_at_idle = arrived.generation;
    arrived.admit(8);
    arrived.active -= 1; // came and went during the window
    assert!(!arrived.idle_out(gen_at_idle), "a client arrived since");
    assert!(!arrived.shutdown);
    assert_eq!(arrived.admit(8), Admission::Admitted, "and is welcome back");
}

#[test]
fn test_the_idle_decision_is_not_made_twice() {
    // A signal got there first: the daemon is already going, and the watcher
    // must not report that it was the one that decided.
    let mut state = ConnState {
        shutdown: true,
        ..Default::default()
    };
    assert!(!state.idle_out(0));
    assert!(state.shutdown, "and it stays going");
}

#[test]
fn test_listeners_are_woken_after_the_lock_is_released_and_the_flag_is_up() {
    // A `wake` is a connection the accept loop has to take the lock to refuse,
    // so knocking under the lock would deadlock the Unix listener's own wake.
    struct Admitting {
        shared: Shared,
        saw: Mutex<Option<Admission>>,
    }
    impl Listener for Admitting {
        fn accept(&self) -> io::Result<Box<dyn Transport>> {
            Err(io::Error::other("never"))
        }
        fn wake(&self) -> io::Result<()> {
            // `try_lock`: a test that deadlocks tells you less than one that
            // fails.
            let admission = self
                .shared
                .0
                .try_lock()
                .map(|mut state| state.admit(8))
                .ok();
            *self.saw.lock().unwrap() = admission;
            Ok(())
        }
        fn describe(&self) -> String {
            "admitting://test".to_string()
        }
    }

    for via_request in [false, true] {
        let shared = conn_state();
        let listener = Arc::new(Admitting {
            shared: shared.clone(),
            saw: Mutex::new(None),
        });
        let listeners: Listeners = vec![listener.clone()];

        if via_request {
            request_shutdown(&shared, &listeners);
        } else {
            idle_watcher(shared.clone(), Duration::from_millis(20), listeners, None);
        }

        assert_eq!(
            *listener.saw.lock().unwrap(),
            Some(Admission::ShuttingDown),
            "woken with the lock free and the flag already up (via_request: {via_request})"
        );
    }
}

#[test]
fn test_a_shutdown_wakes_the_idle_watcher() {
    // `shut_down` notifies as well as flags: the idle watcher may be asleep in
    // `wait` with a client connected, and a signal must still end it.
    let shared = conn_state();
    assert_eq!(admit(&shared, 8).unwrap(), Admission::Admitted);
    let watching = {
        let shared = shared.clone();
        thread::spawn(move || idle_watcher(shared, Duration::from_secs(60), Vec::new(), None))
    };

    request_shutdown(&shared, &[]);

    let deadline = Instant::now() + Duration::from_secs(5);
    while !watching.is_finished() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(watching.is_finished(), "the watcher slept through it");
    watching.join().unwrap();
}

#[test]
fn test_a_poisoned_lock_still_wakes_every_listener() {
    // Nothing can be flagged, but an accept loop reads a poisoned lock as
    // "shutting down" - it only has to be unparked to notice.
    let shared = conn_state();
    {
        let shared = shared.clone();
        let _ = thread::spawn(move || {
            let _held = shared.0.lock().unwrap();
            panic!("poison the connection state");
        })
        .join();
    }
    assert!(shared.0.is_poisoned());

    let woken = Arc::new(AtomicUsize::new(0));
    let listeners: Listeners = vec![
        Arc::new(RecordingListener {
            woken: woken.clone(),
        }),
        Arc::new(RecordingListener {
            woken: woken.clone(),
        }),
    ];
    request_shutdown(&shared, &listeners);

    assert_eq!(woken.load(Ordering::SeqCst), 2);
    assert!(shutdown_requested(&shared));
}

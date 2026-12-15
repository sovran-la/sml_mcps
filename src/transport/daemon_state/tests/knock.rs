//! A knock and the close never meet: one under way finishes before the
//! listeners close, and none starts after.

use super::*;
use std::sync::mpsc::{Receiver, Sender, channel};

/// How long "has not happened" is watched for before it counts as true.
const WATCH: Duration = Duration::from_millis(300);

/// What a listener saw, in order, across every listener in a test.
type Log = Arc<Mutex<Vec<String>>>;

/// A listener that logs its knocks and its close, and whose `wake` can be
/// held until the test lets it go.
struct Logged {
    name: &'static str,
    log: Log,
    hold: Option<Hold>,
}

/// Told when a held `wake` has started, and waited on to finish it.
struct Hold {
    entered: Mutex<Sender<()>>,
    release: Mutex<Receiver<()>>,
}

impl Logged {
    fn new(name: &'static str, log: &Log) -> Arc<Self> {
        Arc::new(Self {
            name,
            log: log.clone(),
            hold: None,
        })
    }

    /// One whose `wake` reports in on the first channel and finishes when
    /// the second is sent to.
    fn held(name: &'static str, log: &Log) -> (Arc<Self>, Receiver<()>, Sender<()>) {
        let (entered_tx, entered) = channel();
        let (release, release_rx) = channel();
        let listener = Arc::new(Self {
            name,
            log: log.clone(),
            hold: Some(Hold {
                entered: Mutex::new(entered_tx),
                release: Mutex::new(release_rx),
            }),
        });
        (listener, entered, release)
    }

    fn record(&self, what: &str) {
        self.log
            .lock()
            .unwrap()
            .push(format!("{} {}", what, self.name));
    }
}

impl Listener for Logged {
    fn accept(&self) -> io::Result<Box<dyn Transport>> {
        Err(io::Error::other("never accepts"))
    }

    fn wake(&self) -> io::Result<()> {
        if let Some(Hold { entered, release }) = &self.hold {
            let _ = entered.lock().unwrap().send(());
            let _ = release.lock().unwrap().recv();
        }
        self.record("wake");
        Ok(())
    }

    fn describe(&self) -> String {
        format!("logged://{}", self.name)
    }

    fn close(&self) {
        self.record("close");
    }
}

fn log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
}

fn entries(log: &Log) -> Vec<String> {
    log.lock().unwrap().clone()
}

#[test]
fn closing_closes_every_listener_and_ends_the_knocking() {
    let shared = conn_state();
    let log = log();
    let listeners: Listeners = vec![Logged::new("own", &log), Logged::new("tcp", &log)];

    close_listeners(&shared, &listeners);
    assert_eq!(entries(&log), ["close own", "close tcp"]);

    // A stop or a signal that arrives now raises the flag - the daemon is
    // still going - but knocks on nothing: the addresses are given back.
    wake_listeners(&shared, &listeners);
    request_shutdown(&shared, &listeners);
    assert!(shutdown_requested(&shared));
    assert_eq!(entries(&log), ["close own", "close tcp"], "no knock after");
}

#[test]
fn a_knock_under_way_finishes_before_the_listeners_it_has_still_to_reach_close() {
    let shared = conn_state();
    let log = log();
    let (slow, entered, release) = Logged::held("slow", &log);
    let listeners: Listeners = vec![Logged::new("own", &log), slow, Logged::new("tcp", &log)];

    // A stop's thread raises the flag and falls behind in `slow`.
    let knocking = {
        let (shared, listeners) = (shared.clone(), listeners.clone());
        thread::spawn(move || request_shutdown(&shared, &listeners))
    };
    entered.recv_timeout(Duration::from_secs(5)).unwrap();

    let (done_tx, done) = channel();
    let closing = {
        let (shared, listeners) = (shared.clone(), listeners.clone());
        thread::spawn(move || {
            close_listeners(&shared, &listeners);
            done_tx.send(()).unwrap();
        })
    };
    assert!(
        done.recv_timeout(WATCH).is_err(),
        "closed with a knock still on its way to `tcp`"
    );
    assert_eq!(
        entries(&log),
        ["wake own", "close own"],
        "the daemon's own socket closes at once: nobody else can have its path yet"
    );

    release.send(()).unwrap();
    done.recv_timeout(Duration::from_secs(5)).unwrap();
    knocking.join().unwrap();
    closing.join().unwrap();
    assert_eq!(
        entries(&log),
        [
            "wake own",
            "close own",
            "wake slow",
            "wake tcp",
            "close slow",
            "close tcp"
        ]
    );
}

#[test]
fn a_knock_stuck_on_the_daemons_own_socket_is_ended_by_closing_it() {
    // A Unix `connect` to a listener whose backlog has filled waits for room,
    // and with the accept loop gone only the close makes any. Waiting for that
    // knock before closing the socket would wait forever.
    struct Backlogged {
        entered: Mutex<Sender<()>>,
        room: Mutex<Option<Sender<()>>>,
        waiting: Mutex<Receiver<()>>,
    }
    impl Listener for Backlogged {
        fn accept(&self) -> io::Result<Box<dyn Transport>> {
            Err(io::Error::other("never accepts"))
        }
        fn wake(&self) -> io::Result<()> {
            let _ = self.entered.lock().unwrap().send(());
            // Returns once `close` drops the sender, as the connect would fail.
            let _ = self.waiting.lock().unwrap().recv();
            Err(io::Error::from(io::ErrorKind::ConnectionRefused))
        }
        fn describe(&self) -> String {
            "backlogged://test".to_string()
        }
        fn close(&self) {
            self.room.lock().unwrap().take();
        }
    }

    let shared = conn_state();
    let log = log();
    let (entered_tx, entered) = channel();
    let (room, waiting) = channel();
    let own = Arc::new(Backlogged {
        entered: Mutex::new(entered_tx),
        room: Mutex::new(Some(room)),
        waiting: Mutex::new(waiting),
    });
    let listeners: Listeners = vec![own, Logged::new("tcp", &log)];

    let knocking = {
        let (shared, listeners) = (shared.clone(), listeners.clone());
        thread::spawn(move || request_shutdown(&shared, &listeners))
    };
    entered.recv_timeout(Duration::from_secs(5)).unwrap();

    let (done_tx, done) = channel();
    let closing = {
        let (shared, listeners) = (shared.clone(), listeners.clone());
        thread::spawn(move || {
            close_listeners(&shared, &listeners);
            done_tx.send(()).unwrap();
        })
    };
    done.recv_timeout(Duration::from_secs(5))
        .expect("closing waited on a knock only closing could end");
    knocking.join().unwrap();
    closing.join().unwrap();
    assert_eq!(entries(&log), ["wake tcp", "close tcp"]);
}

#[test]
fn a_knock_that_panics_is_still_counted_out() {
    struct Panicking;
    impl Listener for Panicking {
        fn accept(&self) -> io::Result<Box<dyn Transport>> {
            Err(io::Error::other("never accepts"))
        }
        fn wake(&self) -> io::Result<()> {
            panic!("a hand-written wake that panics");
        }
        fn describe(&self) -> String {
            "panicking://test".to_string()
        }
    }

    let shared = conn_state();
    let log = log();
    let listeners: Listeners = vec![Logged::new("own", &log), Arc::new(Panicking)];
    {
        let (shared, listeners) = (shared.clone(), listeners.clone());
        assert!(
            thread::spawn(move || wake_listeners(&shared, &listeners))
                .join()
                .is_err()
        );
    }
    assert_eq!(shared.0.lock().unwrap().knocking, 0);

    let (done_tx, done) = channel();
    thread::spawn(move || {
        close_listeners(&shared, &listeners);
        done_tx.send(()).unwrap();
    });
    done.recv_timeout(Duration::from_secs(5))
        .expect("closing waited on a knock that had already gone");
}

#[test]
fn a_poisoned_lock_neither_stops_a_knock_nor_lets_one_follow_the_close() {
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
    let log = log();
    let listeners: Listeners = vec![Logged::new("own", &log), Logged::new("tcp", &log)];

    // On a thread with a bound: a knock left counted in would hold the close
    // forever, and that should fail here rather than hang the suite.
    let (done_tx, done) = channel();
    {
        let (shared, listeners) = (shared.clone(), listeners.clone());
        thread::spawn(move || {
            wake_listeners(&shared, &listeners);
            close_listeners(&shared, &listeners);
            wake_listeners(&shared, &listeners);
            done_tx.send(()).unwrap();
        });
    }
    done.recv_timeout(Duration::from_secs(5))
        .expect("closing waited on a knock that had already finished");

    assert_eq!(
        entries(&log),
        ["wake own", "wake tcp", "close own", "close tcp"]
    );
}

#[test]
fn closing_no_listeners_still_ends_the_knocking() {
    let shared = conn_state();
    close_listeners(&shared, &[]);
    assert!(shared.0.lock().unwrap().closing);
}

//! The identity record against the daemon's start: a shim that connects at
//! all reads the record of the daemon it reached, however early it connects.

use super::*;
use crate::transport::control::{StopOutcome, stop_daemon};
use crate::transport::identity::{DaemonIdentity, FileIdentity, identity_path_for};
use std::cell::RefCell;
use std::sync::mpsc::{Receiver, Sender, channel};

thread_local! {
    /// What [`after_bind`] runs, set by the thread that is about to serve.
    static AFTER_BIND: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

/// Called by `UnixServer::run` straight after `bind`, before anything else
/// it does to start; runs whatever this thread asked for, once.
pub(super) fn after_bind() {
    if let Some(hold) = AFTER_BIND.with(|hook| hook.borrow_mut().take()) {
        hold();
    }
}

/// A daemon on `socket`, served on a thread that stops straight after its
/// `bind` until `go` is sent (or dropped). `bound` says it got there.
fn serve_held(socket: &Path) -> (Receiver<()>, Sender<()>, thread::JoinHandle<Result<()>>) {
    let (bound_tx, bound) = channel();
    let (go, go_rx) = channel::<()>();
    let path = socket.to_path_buf();
    let daemon = thread::spawn(move || {
        AFTER_BIND.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                bound_tx.send(()).unwrap();
                let _ = go_rx.recv();
            }));
        });
        UnixServer::<()>::new(ServerConfig::default()).serve(&path, |_| ())
    });
    (bound, go, daemon)
}

/// What a daemon that was killed with `-9` leaves behind: a record naming a
/// process that is gone, started from a binary that is gone too.
fn plant_crashed_record(socket: &Path) -> DaemonIdentity {
    let crashed = DaemonIdentity {
        pid: std::process::id().wrapping_add(1),
        version: "0.0.1".to_string(),
        sml_mcps: "0.7.5".to_string(),
        exe: PathBuf::from("/nonexistent/crashed-daemon"),
        file: Some(FileIdentity {
            dev: 1,
            ino: 2,
            size: 3,
            mtime_ns: 4,
        }),
    };
    crashed.write(&identity_path_for(socket)).unwrap();
    crashed
}

#[test]
fn a_connection_during_startup_reads_this_daemons_record() {
    // The daemon is held between `bind` and the rest of its start - PID
    // file, signal handlers, serving. A shim's connect is already accepted
    // into the backlog there, and what it judges must be this daemon, not
    // the crashed predecessor whose record was still on disk.
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");
    let crashed = plant_crashed_record(&socket);

    let (bound, go, daemon) = serve_held(&socket);
    bound.recv().unwrap();

    UnixStream::connect(&socket).expect("the socket is listening");
    let seen = DaemonIdentity::read(&identity_path_for(&socket)).expect("a record");
    assert_ne!(seen, crashed, "the crashed daemon's record was judged");
    assert_eq!(seen.pid, std::process::id());
    assert_eq!(
        crate::transport::identity::assess(&socket, "").map(|(_, pid)| pid),
        Some(std::process::id())
    );

    drop(go);
    assert!(matches!(
        stop_daemon(&socket).unwrap(),
        StopOutcome::Stopped { .. }
    ));
    daemon.join().unwrap().unwrap();
    assert!(!identity_path_for(&socket).exists());
}

#[test]
fn a_daemon_that_cannot_bind_leaves_no_record() {
    // A path too long for a socket address: the claim and the record are
    // fine, the `bind` is not. Whatever record was there - this daemon's,
    // or one a crashed predecessor left - is gone when it gives up.
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join(format!("{}.sock", "s".repeat(120)));
    plant_crashed_record(&socket);

    let error = UnixServer::<()>::new(ServerConfig::default())
        .serve(&socket, |_| ())
        .unwrap_err();

    assert!(error.to_string().contains("failed to bind"), "{error}");
    assert!(!identity_path_for(&socket).exists());
    assert!(
        crate::socket::SocketLock::acquire(&socket)
            .unwrap()
            .is_some(),
        "the claim goes with it"
    );
}

#[test]
fn a_daemon_refused_at_the_claim_leaves_the_holders_record() {
    // Two daemons racing to start is ordinary: one wins the claim and the
    // other gives up. The record is published only under the claim, so the
    // loser never touches it. Written before the claim, the loser would
    // overwrite the winner's record and then delete it on its way out,
    // leaving the live daemon unjudgeable until it restarts.
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");

    let (bound, go, daemon) = serve_held(&socket);
    bound.recv().unwrap();
    drop(go);
    let record = identity_path_for(&socket);
    let winner = DaemonIdentity::read(&record).expect("the winner's record");

    let error = UnixServer::<()>::new(ServerConfig::default())
        .serve(&socket, |_| ())
        .unwrap_err();
    assert!(error.to_string().contains("already in use"), "{error}");
    assert_eq!(
        DaemonIdentity::read(&record),
        Some(winner),
        "the loser left the winner's record alone"
    );

    assert!(matches!(
        stop_daemon(&socket).unwrap(),
        StopOutcome::Stopped { .. }
    ));
    daemon.join().unwrap().unwrap();
}

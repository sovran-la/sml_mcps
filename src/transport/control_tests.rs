use super::*;
use crate::server::ServerConfig;
use crate::socket::SocketLock;
use crate::transport::UnixServer;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::thread;
use std::time::Instant;

fn socket_in(dir: &tempfile::TempDir) -> PathBuf {
    dir.path().join("server.sock")
}

/// A real daemon on `socket`, served on a thread, up before this returns.
fn serve(socket: &Path) -> thread::JoinHandle<Result<()>> {
    let path = socket.to_path_buf();
    let handle =
        thread::spawn(move || UnixServer::<()>::new(ServerConfig::default()).serve(&path, |_| ()));
    let deadline = Instant::now() + Duration::from_secs(30);
    while UnixStream::connect(socket).is_err() {
        assert!(Instant::now() < deadline, "the daemon never came up");
        thread::sleep(Duration::from_millis(10));
    }
    handle
}

/// A listener that does whatever `answer` does with the one connection it
/// gets - standing in for daemons that are not this version's.
fn fake(
    socket: &Path,
    answer: impl FnOnce(UnixTransport) + Send + 'static,
) -> thread::JoinHandle<()> {
    let listener = UnixListener::bind(socket).unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        answer(UnixTransport::from_stream(stream));
    })
}

#[test]
fn nothing_on_the_socket_is_nothing_to_stop() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        stop_daemon(socket_in(&dir)).unwrap(),
        StopOutcome::NotRunning
    );
}

#[test]
fn a_pid_file_alone_is_never_acted_on() {
    // The negative control for "never the wrong process": a PID file naming a
    // live process of this user's, with no daemon behind the socket. Nothing
    // here may signal it.
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let mut bystander = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    std::fs::write(
        crate::transport::pid_path_for(&socket),
        format!("{}\n", bystander.id()),
    )
    .unwrap();

    assert_eq!(stop_daemon(&socket).unwrap(), StopOutcome::NotRunning);

    assert!(
        bystander.try_wait().unwrap().is_none(),
        "the process the PID file names must still be running"
    );
    bystander.kill().unwrap();
    bystander.wait().unwrap();
}

#[test]
fn a_running_daemon_is_stopped_and_its_path_released() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let daemon = serve(&socket);

    assert_eq!(
        stop_daemon(&socket).unwrap(),
        StopOutcome::Stopped {
            pid: std::process::id()
        }
    );

    // Released by the time the answer came: nothing at the path, and the
    // claim free for a successor.
    assert!(!socket.exists());
    assert!(!crate::transport::identity::identity_path_for(&socket).exists());
    assert!(SocketLock::acquire(&socket).unwrap().is_some());

    daemon.join().unwrap().unwrap();
}

#[test]
fn stopping_twice_finds_nothing_the_second_time() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let daemon = serve(&socket);

    assert!(matches!(
        stop_daemon(&socket).unwrap(),
        StopOutcome::Stopped { .. }
    ));
    assert_eq!(stop_daemon(&socket).unwrap(), StopOutcome::NotRunning);
    daemon.join().unwrap().unwrap();
}

#[test]
fn a_daemon_that_does_not_know_the_request_is_unsupported_and_left_alone() {
    // What a daemon built before 0.7.6 answers: the request is just an
    // unknown method (or one sent before `initialize`).
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let old = fake(&socket, |mut t| {
        let JsonRpcMessage::Request(r) = t.read().unwrap() else {
            panic!("expected a request");
        };
        assert_eq!(r.method, DRAIN_METHOD);
        t.write(&JsonRpcMessage::error(
            r.id,
            crate::types::JsonRpcError::method_not_found(DRAIN_METHOD),
        ))
        .unwrap();
    });

    assert_eq!(stop_daemon(&socket).unwrap(), StopOutcome::Unsupported);
    old.join().unwrap();
}

#[test]
fn a_daemon_that_hangs_up_and_is_gone_was_already_stopping() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let path = socket.clone();
    let leaving = fake(&socket, move |t| {
        std::fs::remove_file(&path).unwrap();
        drop(t);
    });

    assert_eq!(stop_daemon(&socket).unwrap(), StopOutcome::AlreadyStopping);
    leaving.join().unwrap();
}

#[test]
fn a_daemon_that_hangs_up_but_still_answers_refused_us() {
    // A daemon at its connection ceiling closes a new connection unread. It
    // has not been stopped, and saying so would be a lie.
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let listener = UnixListener::bind(&socket).unwrap();
    let refusing = thread::spawn(move || {
        let (first, _) = listener.accept().unwrap();
        drop(first);
        // The follow-up probe: still here.
        let _second = listener.accept().unwrap();
    });

    let error = stop_daemon(&socket).unwrap_err();
    assert!(error.to_string().contains("without answering"), "{error}");
    refusing.join().unwrap();
}

#[test]
fn a_daemon_that_never_answers_is_a_timeout_not_a_hang() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let (release, released) = std::sync::mpsc::channel::<()>();
    let wedged = fake(&socket, move |mut t| {
        let _ = t.read();
        let _ = released.recv();
    });

    let outcome = stop_daemon_within(&socket, Duration::from_millis(200));
    assert!(matches!(outcome, Err(McpError::Timeout(_))), "{outcome:?}");
    release.send(()).unwrap();
    wedged.join().unwrap();
}

#[test]
fn a_socket_belonging_to_someone_else_is_refused() {
    if unsafe { libc::getuid() } == 0 {
        return;
    }
    let error = stop_daemon("/").unwrap_err();
    assert!(error.to_string().contains("another user"), "{error}");
}

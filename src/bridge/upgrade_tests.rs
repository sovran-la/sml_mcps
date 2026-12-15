//! Replacing a stale daemon, against real sockets: which daemon is drained,
//! and which connection the shim ends up with.

use super::super::{auto_start_inner, clear_socket, reconnect};
use crate::server::ServerConfig;
use crate::transport::identity::{DaemonIdentity, FileIdentity, identity_path_for};
use crate::transport::{Transport, UnixServer, UnixTransport};
use crate::types::{JsonRpcError, JsonRpcMessage, Result};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

/// A binary the shim would start, which must never actually be started:
/// these tests are about the daemon that is already there.
const NEVER_STARTED: &str = "/nonexistent/sml_mcps-never-started";

struct Fixture {
    dir: tempfile::TempDir,
    socket: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("server.sock");
        Self { dir, socket }
    }

    /// A file standing in for an executable, with modification time `age`
    /// in the past.
    fn binary(&self, name: &str, age: Duration) -> PathBuf {
        let path = self.dir.path().join(name);
        std::fs::write(&path, name).unwrap();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(SystemTime::now() - age).unwrap();
        path
    }

    /// Overwrite the daemon's identity record: started from `exe`, as `pid`.
    fn record(&self, exe: &Path, pid: u32) {
        DaemonIdentity {
            pid,
            exe: exe.to_path_buf(),
            file: FileIdentity::of(exe),
            ..DaemonIdentity::current("1")
        }
        .write(&identity_path_for(&self.socket))
        .unwrap();
    }

    /// A record saying the daemon was started from a file since replaced on
    /// disk, naming `pid`.
    fn replaced_record(&self, pid: u32) {
        let exe = self.binary("replaced", Duration::from_secs(60));
        self.record(&exe, pid);
        std::fs::remove_file(&exe).unwrap();
        self.binary("replaced", Duration::ZERO);
    }
}

/// A real daemon on the fixture's socket, served on a thread.
///
/// Returns once the daemon is listening *and* has published its own identity
/// record. It writes that record after it starts listening, so a fixture
/// record written any earlier could be overwritten by the daemon's - naming
/// the test binary, whose age decides the verdict instead of the fixture's.
fn serve(socket: &Path) -> thread::JoinHandle<Result<()>> {
    let path = socket.to_path_buf();
    let daemon =
        thread::spawn(move || UnixServer::<()>::new(ServerConfig::default()).serve(&path, |_| ()));
    let record = identity_path_for(socket);
    let deadline = Instant::now() + Duration::from_secs(20);
    while UnixStream::connect(socket).is_err() || !record.exists() {
        assert!(Instant::now() < deadline, "the daemon never came up");
        thread::sleep(Duration::from_millis(10));
    }
    daemon
}

/// The connection answers a request, so it reached a daemon.
fn answers(mut connection: UnixTransport) {
    connection
        .write(&JsonRpcMessage::request(7i64, "ping", None))
        .unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    assert!(matches!(connection.read(), Ok(JsonRpcMessage::Response(_))));
}

fn first_connection(socket: &Path, bin: &str) -> Result<UnixTransport> {
    auto_start_inner(
        socket,
        bin,
        &[],
        Duration::from_millis(50),
        Duration::from_millis(200),
    )
}

/// The daemon is still serving: its socket is there, and it answers.
fn still_serving(socket: &Path, daemon: &thread::JoinHandle<Result<()>>) {
    assert!(socket.exists(), "the daemon's socket is still there");
    assert!(!daemon.is_finished(), "and the daemon is still running");
    answers(UnixTransport::connect(socket).unwrap());
}

/// Stop the in-process daemon at the end of a test.
fn finish(socket: &Path, daemon: thread::JoinHandle<Result<()>>) {
    crate::transport::stop_daemon(socket).unwrap();
    daemon.join().unwrap().unwrap();
}

#[test]
fn a_stale_verdict_about_another_daemon_drains_nothing() {
    // Two shims judged the old daemon stale at once; the other one has
    // already replaced it. The record this shim read names the old daemon,
    // and the daemon listening now is not that one: it is used, not drained.
    let fixture = Fixture::new();
    let daemon = serve(&fixture.socket);
    fixture.replaced_record(std::process::id().wrapping_add(1));

    let connection =
        first_connection(&fixture.socket, NEVER_STARTED).expect("the daemon that is there is used");
    answers(connection);
    still_serving(&fixture.socket, &daemon);
    finish(&fixture.socket, daemon);
}

#[test]
fn a_stale_verdict_about_this_daemon_drains_it() {
    // The positive control for the test above, and for the record fixture:
    // naming the right daemon replaces it. The replacement cannot start
    // here, which is how the drain shows.
    let fixture = Fixture::new();
    let daemon = serve(&fixture.socket);
    fixture.replaced_record(std::process::id());

    let outcome = first_connection(&fixture.socket, NEVER_STARTED);
    let Err(error) = outcome else {
        panic!("the stale daemon should have been drained and a new one started");
    };
    assert!(error.to_string().contains("failed to spawn"), "{error}");
    assert!(!fixture.socket.exists(), "the old daemon released its path");
    daemon.join().unwrap().unwrap();
}

#[test]
fn a_reconnect_uses_a_superseded_daemon_rather_than_replacing_it() {
    // A session's later connections never replace a daemon: after a
    // downgrade, every surviving session of the newer build would otherwise
    // drain the older daemon `install` just started, and back again.
    let fixture = Fixture::new();
    let daemon = serve(&fixture.socket);
    let older = fixture.binary("older", Duration::from_secs(7200));
    let newer = fixture.binary("newer", Duration::from_secs(60));
    fixture.record(&older, std::process::id());
    let newer = newer.to_str().unwrap();

    let connection = reconnect(&fixture.socket, newer, &[]).expect("a reconnect uses it");
    answers(connection);
    still_serving(&fixture.socket, &daemon);

    // Whereas a first connection does replace it: the record really does
    // say "superseded".
    let Err(error) = first_connection(&fixture.socket, newer) else {
        panic!("a first connection replaces a superseded daemon");
    };
    assert!(error.to_string().contains("failed to spawn"), "{error}");
    daemon.join().unwrap().unwrap();
}

#[test]
fn a_stale_daemon_too_old_to_stop_is_used() {
    // A daemon from before draining existed answers the request as an
    // unknown method. It stays, and the shim's session goes to it.
    let fixture = Fixture::new();
    fixture.replaced_record(4242);
    let listener = UnixListener::bind(&fixture.socket).unwrap();
    let old = thread::spawn(move || {
        // The shim's first look, which it drops.
        drop(listener.accept().unwrap());
        // The drain request, refused.
        let (stream, _) = listener.accept().unwrap();
        let mut asked = UnixTransport::from_stream(stream);
        let Ok(JsonRpcMessage::Request(request)) = asked.read() else {
            panic!("expected the drain request");
        };
        asked
            .write(&JsonRpcMessage::error(
                request.id,
                JsonRpcError::method_not_found(request.method),
            ))
            .unwrap();
        // The session.
        let (stream, _) = listener.accept().unwrap();
        let mut session = UnixTransport::from_stream(stream);
        let Ok(JsonRpcMessage::Request(request)) = session.read() else {
            panic!("expected the session's first request");
        };
        session
            .write(&JsonRpcMessage::response(request.id, serde_json::json!({})))
            .unwrap();
    });

    let connection =
        first_connection(&fixture.socket, NEVER_STARTED).expect("the old daemon is used");
    answers(connection);
    old.join().unwrap();
}

#[test]
fn clearing_a_dead_socket_clears_its_daemons_record() {
    // What a daemon killed with -9 leaves: its socket file, nothing listening
    // on it, and its record. The shim clears both under the claim.
    let fixture = Fixture::new();
    drop(UnixListener::bind(&fixture.socket).unwrap());
    fixture.replaced_record(4242);

    assert!(clear_socket(&fixture.socket, None).is_none());
    assert!(!fixture.socket.exists());
    assert!(!identity_path_for(&fixture.socket).exists());
}

#[test]
fn a_live_daemons_record_is_left_where_it_is() {
    // The negative control: a socket that answers is not cleared, and
    // neither is the record of the daemon answering on it.
    let fixture = Fixture::new();
    let listener = UnixListener::bind(&fixture.socket).unwrap();
    fixture.replaced_record(4242);

    assert!(clear_socket(&fixture.socket, None).is_some());
    assert!(identity_path_for(&fixture.socket).exists());
    drop(listener);
}

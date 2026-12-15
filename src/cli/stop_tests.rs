use super::*;
use crate::cli::{Cli, ServerEntry};
use crate::server::ServerConfig;
use crate::transport::UnixServer;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn socket_in(dir: &tempfile::TempDir) -> PathBuf {
    dir.path().join("server.sock")
}

/// A real daemon on `socket`, on a thread, accepting before this returns.
fn serve(socket: &Path) -> thread::JoinHandle<crate::Result<()>> {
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

/// A daemon from before draining existed: it answers the request with an
/// unknown-method error.
fn old_daemon(socket: &Path) -> thread::JoinHandle<()> {
    use crate::transport::{Transport, UnixTransport};
    use crate::types::{JsonRpcError, JsonRpcMessage};

    let listener = UnixListener::bind(socket).unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut t = UnixTransport::from_stream(stream);
        if let Ok(JsonRpcMessage::Request(r)) = t.read() {
            let _ = t.write(&JsonRpcMessage::error(
                r.id,
                JsonRpcError::method_not_found(r.method),
            ));
        }
    })
}

fn cli(socket: &Path) -> Cli {
    Cli::new(ServerEntry::new("stop-test", &["serve"]))
        .bin_name("stop-test")
        .daemon_socket(socket)
}

fn run(cli: Cli, argv: &[&str]) -> ExitCode {
    cli.run_from(std::iter::once("stop-test").chain(argv.iter().copied()))
}

//
// The report
//

#[test]
fn stopping_nothing_succeeds_and_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let report = stop(&socket_in(&dir));
    assert_eq!(report.outcome, Outcome::Done);
    assert!(
        report.text.starts_with("No daemon is running"),
        "{}",
        report.text
    );
}

#[test]
fn stopping_a_daemon_names_it_and_frees_the_socket() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let daemon = serve(&socket);

    let report = stop(&socket);
    assert_eq!(report.outcome, Outcome::Done, "{}", report.text);
    assert!(
        report.text.contains(&format!("pid {}", std::process::id())),
        "{}",
        report.text
    );
    assert!(!socket.exists(), "released by the time `stop` returns");
    daemon.join().unwrap().unwrap();
}

#[test]
fn a_daemon_too_old_to_ask_is_a_failure_that_says_why() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let old = old_daemon(&socket);

    let report = stop(&socket);
    assert_eq!(report.outcome, Outcome::Failed);
    assert!(
        report.text.contains("before sml_mcps 0.7.6"),
        "{}",
        report.text
    );
    old.join().unwrap();
}

//
// What install makes of it
//

#[test]
fn install_says_nothing_when_no_daemon_was_running() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(before_install(&socket_in(&dir)), (None, None));
}

#[test]
fn install_reports_a_daemon_it_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let daemon = serve(&socket);

    let (said, warned) = before_install(&socket);
    assert!(said.unwrap().starts_with("Stopped the daemon"));
    assert_eq!(warned, None);
    daemon.join().unwrap().unwrap();
}

#[test]
fn install_only_warns_about_a_daemon_it_could_not_stop() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let old = old_daemon(&socket);

    let (said, warned) = before_install(&socket);
    assert_eq!(said, None);
    let warned = warned.unwrap();
    assert!(warned.starts_with("warning: "), "{warned}");
    assert!(warned.contains("continuing with the install"), "{warned}");
    old.join().unwrap();
}

//
// The command line
//

#[test]
fn stop_is_offered_only_to_a_server_with_a_daemon() {
    let without = Cli::new(ServerEntry::new("stop-test", &["serve"]));
    assert!(!without.command_list().iter().any(|c| c.name == "stop"));
    assert_eq!(run(without, &["stop"]), ExitCode::from(2));

    let dir = tempfile::tempdir().unwrap();
    let with = cli(&socket_in(&dir));
    assert!(with.command_list().iter().any(|c| c.name == "stop"));
    assert!(with.help().contains("stop"));
}

#[test]
fn stop_runs_from_the_command_line_and_takes_no_arguments() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);

    assert_eq!(run(cli(&socket), &["stop"]), ExitCode::SUCCESS);
    assert_eq!(run(cli(&socket), &["stop", "--now"]), ExitCode::from(2));

    let daemon = serve(&socket);
    assert_eq!(run(cli(&socket), &["stop"]), ExitCode::SUCCESS);
    daemon.join().unwrap().unwrap();
}

#[test]
fn install_stops_the_daemon_before_its_hook_runs() {
    // Through the harness, not the application's hook: by the time the hook
    // runs, the old daemon has already given up its socket.
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let daemon = serve(&socket);

    let seen = Arc::new(Mutex::new(None));
    let record = seen.clone();
    let probe = socket.clone();
    let cli = cli(&socket).on_install(move |_| {
        *record.lock().unwrap() = Some(probe.exists());
        // Stop here: nothing in this test should write a real client config.
        Err("stop before writing configs".into())
    });

    assert_eq!(run(cli, &["install"]), ExitCode::FAILURE);
    assert_eq!(
        *seen.lock().unwrap(),
        Some(false),
        "the hook ran, and the daemon's socket was already gone"
    );
    daemon.join().unwrap().unwrap();
}

#[test]
fn a_refused_install_command_line_stops_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let socket = socket_in(&dir);
    let daemon = serve(&socket);

    assert_eq!(
        run(cli(&socket), &["install", "--bogus"]),
        ExitCode::from(2)
    );
    assert!(
        UnixStream::connect(&socket).is_ok(),
        "a typo must not stop the daemon"
    );

    assert!(matches!(
        crate::transport::stop_daemon(&socket).unwrap(),
        crate::transport::StopOutcome::Stopped { .. }
    ));
    daemon.join().unwrap().unwrap();
}

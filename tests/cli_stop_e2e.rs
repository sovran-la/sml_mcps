//! `stop`, and `install`'s use of it, through real processes: the `cli`
//! example, whose daemon socket is under `$HOME`, against a real daemon from
//! the `graceful_upgrade` example listening there.
//!
//! What is verified here:
//! - `stop` with nothing running succeeds and says so.
//! - `stop` never signals the process a pid file names: it asks over the
//!   socket, so a pid file naming an unrelated live process is left alone.
//! - `stop` drains a running daemon and returns once the socket is released.
//! - `install` stops the daemon before its hook and before any config.

#![cfg(all(unix, feature = "cli"))]

mod common;
mod upgrade_support;

use common::{ENTRY_NAME, EXAMPLE_BINARY, code, home_with_clients, json_at, stderr, stdout};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use upgrade_support::{EXAMPLE, alive, wait_for_exit, wait_until};

/// Where the `cli` example's daemon socket is, for a given `$HOME`.
fn socket_under(home: &Path) -> PathBuf {
    home.join(".local/state/cli-example/server.sock")
}

/// Run the `cli` example with `$HOME` pointed at `home`, and no runtime
/// directory to put the socket anywhere else.
fn run(home: &Path, args: &[&str]) -> Output {
    Command::new(&*EXAMPLE_BINARY)
        .args(args)
        .env("HOME", home)
        .env_remove("XDG_RUNTIME_DIR")
        .output()
        .expect("failed to run the example")
}

/// A `graceful_upgrade` daemon on `socket`, killed if the test leaves it.
struct Daemon(i32);

impl Daemon {
    fn start(socket: &Path) -> Self {
        let mut launcher = Command::new(&*EXAMPLE)
            .args(["--daemon", "--socket", socket.to_str().unwrap()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let status = wait_until("the launcher", || launcher.try_wait().unwrap());
        assert!(status.success());
        let pid_file = socket.with_extension("pid");
        Self(wait_until("a pid file", || {
            std::fs::read_to_string(&pid_file).ok()?.trim().parse().ok()
        }))
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        unsafe { libc::kill(self.0, libc::SIGKILL) };
    }
}

#[test]
fn help_lists_stop() {
    let home = tempfile::TempDir::new().unwrap();
    let output = run(home.path(), &["--help"]);
    assert_eq!(code(&output), 0);
    assert!(stdout(&output).contains("stop"), "{}", stdout(&output));
}

#[test]
fn stop_with_nothing_running_succeeds_and_says_so() {
    let home = tempfile::TempDir::new().unwrap();
    let output = run(home.path(), &["stop"]);
    assert_eq!(code(&output), 0);
    assert!(
        stdout(&output).contains("No daemon is running on"),
        "{}",
        stdout(&output)
    );
    assert_eq!(stderr(&output), "", "nothing to warn about");
}

#[test]
fn stop_never_signals_the_process_a_pid_file_names() {
    let home = tempfile::TempDir::new().unwrap();
    let socket = socket_under(home.path());
    std::fs::create_dir_all(socket.parent().unwrap()).unwrap();

    // A live process that has nothing to do with this server, named by the
    // pid file anyway - what a stale file and a reused pid look like.
    let mut bystander = Command::new("sleep").arg("60").spawn().unwrap();
    std::fs::write(
        socket.with_extension("pid"),
        format!("{}\n", bystander.id()),
    )
    .unwrap();

    let output = run(home.path(), &["stop"]);

    assert_eq!(code(&output), 0);
    assert!(
        stdout(&output).contains("No daemon is running"),
        "{}",
        stdout(&output)
    );
    assert!(
        bystander.try_wait().unwrap().is_none(),
        "the process the pid file named was signalled"
    );
    bystander.kill().unwrap();
    bystander.wait().unwrap();
}

#[test]
fn stop_drains_a_running_daemon() {
    let home = tempfile::TempDir::new().unwrap();
    let socket = socket_under(home.path());
    let daemon = Daemon::start(&socket);

    let output = run(home.path(), &["stop"]);

    assert_eq!(code(&output), 0, "{output:?}");
    assert!(
        stdout(&output).contains(&format!("Stopped the daemon (pid {})", daemon.0)),
        "{}",
        stdout(&output)
    );
    assert!(!socket.exists(), "stop returns once the socket is released");
    wait_for_exit(daemon.0);

    // And again: nothing left to stop.
    let again = run(home.path(), &["stop"]);
    assert_eq!(code(&again), 0);
    assert!(stdout(&again).contains("No daemon is running"));
}

#[test]
fn install_stops_the_daemon_before_anything_else() {
    let home = home_with_clients();
    let socket = socket_under(home.path());
    let daemon = Daemon::start(&socket);

    let output = run(home.path(), &["install"]);

    assert_eq!(code(&output), 0, "{output:?}");
    let text = stdout(&output);
    let stopped = text
        .find(&format!("Stopped the daemon (pid {})", daemon.0))
        .unwrap_or_else(|| panic!("install did not stop the daemon: {text}"));
    let hook = text.find("Prepared").expect("the install hook ran");
    assert!(
        stopped < hook,
        "the daemon is stopped before the hook: {text}"
    );
    let config = json_at(&home.path().join(".cursor/mcp.json"));
    assert!(
        config["mcpServers"][ENTRY_NAME].is_object(),
        "and configs written: {config}"
    );
    assert!(!socket.exists());
    wait_for_exit(daemon.0);
    assert!(!alive(daemon.0));
}

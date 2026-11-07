//! `DaemonOptions::listener_with` in processes of their own: the shim that
//! must not bind its daemon's port, and the `--daemon` whose bind error must
//! reach the terminal before it forks.
//!
//! Both are about which *process* binds, so neither can be shown in-process.
//! The `multi_listener` example binds `--tcp` with `listener_with`, and is
//! driven here as the shim an MCP client launches and as the detached daemon
//! that shim talks to.

#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// Unique temp socket path per call.
fn temp_socket() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::SeqCst);

    std::env::temp_dir().join(format!("sml_mcps_lw_{}_{}.sock", std::process::id(), n))
}

/// The `multi_listener` example, built once for the whole test binary.
static EXAMPLE_BINARY: std::sync::LazyLock<PathBuf> = std::sync::LazyLock::new(|| {
    let status = Command::new(env!("CARGO"))
        .args(["build", "--example", "multi_listener"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("failed to run cargo build");
    assert!(
        status.success(),
        "cargo build --example multi_listener failed"
    );

    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/debug/examples/multi_listener");
    assert!(path.exists(), "example binary not found at {path:?}");
    path
});

/// PID file path for a socket (the crate's own convention).
fn pid_path(socket: &Path) -> PathBuf {
    socket.with_extension("pid")
}

fn wait_for_file(path: &Path, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if path.exists() {
            return true;
        }
        thread::sleep(Duration::from_millis(25));
    }
    false
}

/// Kill the daemon and remove what it left behind, whatever the test did.
struct DaemonGuard {
    socket: PathBuf,
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let pid = std::fs::read_to_string(pid_path(&self.socket))
            .ok()
            .and_then(|s| s.trim().parse::<i32>().ok());
        if let Some(pid) = pid {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = std::fs::remove_file(&self.socket);
        let _ = std::fs::remove_file(pid_path(&self.socket));
    }
}

/// Run the example to completion, bounded, and hand back (status, stdout,
/// stderr). `stdin` is written and then closed.
fn run_example(args: &[String], stdin: &[u8]) -> (std::process::ExitStatus, String, String) {
    let mut child = Command::new(&*EXAMPLE_BINARY)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to spawn the example");

    let mut input = child.stdin.take().unwrap();
    input.write_all(stdin).unwrap();
    drop(input);

    // Drained on threads so a chatty child cannot block on a full pipe.
    let mut out = child.stdout.take().unwrap();
    let mut err = child.stderr.take().unwrap();
    let out = thread::spawn(move || {
        let mut s = String::new();
        let _ = out.read_to_string(&mut s);
        s
    });
    let err = thread::spawn(move || {
        let mut s = String::new();
        let _ = err.read_to_string(&mut s);
        s
    });

    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the example did not exit within 30s: {args:?}");
        }
        thread::sleep(Duration::from_millis(20));
    };

    (status, out.join().unwrap(), err.join().unwrap())
}

/// A loopback port, held until the caller lets go of the listener.
fn reserve_port() -> (SocketAddr, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    (listener.local_addr().unwrap(), listener)
}

fn args(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

#[test]
fn test_a_shim_given_the_daemon_s_port_still_reaches_the_daemon() {
    // The finding, end to end. A daemon is up and holding the TCP port; the
    // shim is the same binary with the same configuration, so it is told the
    // same port. With `listener` it would bind that port on its way past and
    // die of "address in use" before proxying anything. With `listener_with`
    // it never binds, and proxies to the daemon.
    let socket = temp_socket();
    let socket_arg = socket.to_str().unwrap().to_string();
    let (tcp, held) = reserve_port();
    drop(held);
    let tcp_arg = tcp.to_string();

    let _guard = DaemonGuard {
        socket: socket.clone(),
    };
    let (status, _, stderr) = run_example(
        &args(&[
            "--daemon",
            "--socket",
            &socket_arg,
            "--tcp",
            &tcp_arg,
            "--idle-ms",
            "30000",
        ]),
        b"",
    );
    assert!(
        status.success(),
        "the daemon launcher should exit 0: {stderr}"
    );
    assert!(
        wait_for_file(&socket, Duration::from_secs(10)),
        "the daemon never bound {}",
        socket.display()
    );
    // And it holds the port, which is the premise.
    assert!(
        TcpListener::bind(tcp).is_err(),
        "the daemon should hold {tcp}"
    );

    let request = concat!(
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"lw","version":"1"}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"increment","arguments":{}}}"#,
        "\n",
    );
    let (status, stdout, stderr) = run_example(
        &args(&["--socket", &socket_arg, "--tcp", &tcp_arg]),
        request.as_bytes(),
    );

    assert!(status.success(), "the shim failed: {stderr}");
    assert!(
        !stderr.contains("failed to bind"),
        "the shim must not bind: {stderr}"
    );
    assert!(
        stdout.contains("counter = 1"),
        "stdout: {stdout}\nstderr: {stderr}"
    );
}

#[test]
fn test_a_daemon_whose_port_is_taken_says_so_before_it_forks() {
    // `--daemon` forks, and the original process exits 0 the moment it has.
    // A bind after the fork would fail in a process whose stderr is
    // /dev/null, and the shell would be told the daemon started. Before the
    // fork, it is this command's error and this command's exit status.
    let socket = temp_socket();
    let socket_arg = socket.to_str().unwrap().to_string();
    let (tcp, held) = reserve_port();

    let _guard = DaemonGuard {
        socket: socket.clone(),
    };
    let (status, stdout, stderr) = run_example(
        &args(&[
            "--daemon",
            "--socket",
            &socket_arg,
            "--tcp",
            &tcp.to_string(),
        ]),
        b"",
    );
    drop(held);

    assert!(
        !status.success(),
        "a daemon that cannot bind must not report success (stdout: {stdout:?})"
    );
    assert!(
        stderr.contains("failed to bind a TCP listener"),
        "the bind error must reach the terminal: {stderr}"
    );
    assert!(
        stdout.trim().is_empty(),
        "no PID may be printed for a daemon that never forked: {stdout:?}"
    );

    // Give a (wrongly) forked daemon time to show itself before concluding
    // there is none.
    thread::sleep(Duration::from_millis(300));
    assert!(!socket.exists(), "no socket may be left behind");
    assert!(
        !pid_path(&socket).exists(),
        "no PID file may be left behind"
    );
}

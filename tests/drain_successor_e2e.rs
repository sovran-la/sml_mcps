//! A draining daemon and its successor, side by side, through real processes:
//! the `graceful_upgrade` example, started as a daemon.
//!
//! What is verified here:
//! - a daemon that also listens on a TCP port gives the port back when it
//!   releases its socket path, so a successor listening on the same port
//!   starts while the old daemon is still finishing a call.
//! - once `stop` has started a drain, one SIGTERM terminates the old daemon:
//!   it is the second request to stop. The call it cuts off gets an error,
//!   and the successor already serving is left alone.
//!
//! Ordering comes from the protocol, never from sleeps: a call is known to be
//! running when its log line arrives, and the path is known to be released
//! when `stop_daemon` returns.

#![cfg(unix)]

mod upgrade_support;

use serde_json::{Value, json};
use sml_mcps::{StopOutcome, stop_daemon};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use upgrade_support::*;

/// The environment variable the example reads its TCP address from.
const TCP: &str = "GRACEFUL_UPGRADE_TCP";

/// A loopback address with a port nobody is listening on right now.
fn free_port() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// One MCP session over TCP: initialize, then call `tool`, and hand back its
/// text.
fn call_over_tcp(addr: SocketAddr, tool: &str) -> String {
    let stream = TcpStream::connect(addr).expect("the daemon listens on TCP");
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
    let mut out = stream;
    let mut send = |message: Value| writeln!(out, "{message}").unwrap();
    let mut answer = |id: i64| loop {
        let line = lines.next().expect("the daemon hung up").unwrap();
        let message: Value = serde_json::from_str(&line).unwrap();
        if message["id"] == json!(id) {
            return message;
        }
    };

    send(json!({
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": { "name": "tcp", "version": "1" }
        }
    }));
    answer(1);
    send(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }));
    send(json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": { "name": tool, "arguments": {} }
    }));
    tool_text(&answer(2))
}

#[test]
fn a_successor_listens_on_the_same_tcp_port_while_the_old_daemon_finishes_a_call() {
    let mut scene = Scene::new();
    let addr = free_port();
    let port = addr.to_string();
    let env = [(TCP, port.as_str())];

    scene.launch_daemon_with(&EXAMPLE, &env);
    let old = scene.daemon_pid();
    assert_eq!(
        call_over_tcp(addr, "whoami"),
        format!("daemon (pid {old})"),
        "premise: the old daemon serves the port"
    );

    // A call in flight on the old daemon, over its Unix socket.
    let gate = scene.dir.join("gate");
    let mut shim = Shim::connected(&EXAMPLE, &scene);
    shim.call(2, "wait_for", json!({ "path": gate.to_str().unwrap() }));
    shim.entered();

    assert_eq!(
        stop_daemon(scene.socket()).unwrap(),
        StopOutcome::Stopped { pid: old as u32 }
    );

    // The successor binds the same port - its startup aborts if it cannot -
    // while the old daemon is still busy with the call.
    scene.launch_daemon_with(&EXAMPLE, &env);
    let new = scene.daemon_pid();
    assert_ne!(new, old);
    assert!(alive(old), "the old daemon is still finishing its call");
    assert_eq!(
        call_over_tcp(addr, "whoami"),
        format!("daemon (pid {new})"),
        "the port is the successor's now"
    );

    // And the old daemon's call still completes, on the old daemon.
    fs::write(&gate, "").unwrap();
    assert_eq!(
        tool_text(&shim.response(2)),
        format!("{} appeared (pid {old})", gate.display())
    );
    wait_for_exit(old);
    assert!(alive(new));
}

#[test]
fn after_stop_one_sigterm_terminates_and_leaves_the_successor_alone() {
    let mut scene = Scene::new();
    let mut shim = Shim::connected(&EXAMPLE, &scene);
    shim.text(2, "whoami");
    let old = scene.daemon_pid();

    let never = scene.dir.join("never");
    shim.call(3, "wait_for", json!({ "path": never.to_str().unwrap() }));
    shim.entered();
    assert_eq!(
        stop_daemon(scene.socket()).unwrap(),
        StopOutcome::Stopped { pid: old as u32 }
    );

    // A successor on the path, as an install would leave it.
    scene.launch_daemon(&EXAMPLE);
    let new = scene.daemon_pid();
    assert_ne!(new, old);

    // The call is wedged; the operator stops the old daemon by hand. Once.
    signal(old, libc::SIGTERM);
    wait_for_exit(old);

    let lost = shim.response(3);
    assert_eq!(lost["error"]["code"], -32603, "{lost}");
    assert_eq!(lost["error"]["data"]["reason"], "connection_lost", "{lost}");

    // The successor was not disturbed, and the session moves to it.
    assert!(alive(new));
    assert_eq!(scene.daemon_pid(), new);
    assert_eq!(pid_in(&shim.text(4, "whoami")), new);
}

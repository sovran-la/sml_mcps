//! A daemon told to stop, through real processes: the `graceful_upgrade`
//! example run as a shim, which starts its own daemon.
//!
//! What is verified here:
//! - SIGTERM drains: the socket and pid file go while the daemon is still
//!   alive, the call in flight is answered, the daemon exits, and the session
//!   moves to a new daemon that loaded the state the old one saved.
//! - a second SIGTERM terminates, and the call it cut off gets an error.
//! - an elicitation still pending when `stop_daemon` returns is answered.
//! - a successor binds while the old daemon still serves, and the old one's
//!   exit leaves the successor's socket, pid file, identity record and claim.
//! - a client hanging up ends the shim without starting anything.
//! - a client's own `sml_mcps/drain` is refused by the shim, and drains nothing.
//!
//! Ordering comes from the protocol, never from sleeps: a call is known to be
//! running when its log line arrives, and the daemon is known to have released
//! the path when the socket file is gone.

#![cfg(unix)]

mod upgrade_support;

use serde_json::json;
use sml_mcps::{StopOutcome, stop_daemon};
use std::fs;
use upgrade_support::*;

/// Start a `wait_for` call on `gate` and return once the daemon is running it.
fn hold_a_call(shim: &mut Shim, id: i64, gate: &std::path::Path) {
    shim.call(id, "wait_for", json!({ "path": gate.to_str().unwrap() }));
    shim.entered();
}

#[test]
fn sigterm_drains_then_the_session_moves_to_a_new_daemon() {
    let mut scene = Scene::new();
    let gate = scene.dir.join("gate");
    let mut shim = Shim::connected(&EXAMPLE, &scene);

    let first = shim.text(2, "increment");
    let old = scene.daemon_pid();
    assert_eq!(first, format!("counter = 1 (pid {old})"));

    hold_a_call(&mut shim, 3, &gate);
    signal(old, libc::SIGTERM);

    // Released, but still serving the call in flight.
    wait_until("the socket to go", || {
        (!scene.socket().exists()).then_some(())
    });
    assert!(!scene.sibling("pid").exists(), "the pid file goes with it");
    assert!(alive(old), "the daemon waits for its call");

    fs::write(&gate, "").unwrap();
    let answer = tool_text(&shim.response(3));
    assert_eq!(answer, format!("{} appeared (pid {old})", gate.display()));
    wait_for_exit(old);

    // The shim carried on without the client doing anything.
    shim.notification("notifications/tools/list_changed");
    let next = shim.text(4, "increment");
    let new = pid_in(&next);
    assert_ne!(new, old);
    assert_eq!(
        next,
        format!("counter = 2 (pid {new})"),
        "on_drain handed the count over"
    );
    assert_eq!(scene.daemon_pid(), new);
}

#[test]
fn a_second_sigterm_terminates_and_the_cut_off_call_gets_an_error() {
    let mut scene = Scene::new();
    let gate = scene.dir.join("never");
    let mut shim = Shim::connected(&EXAMPLE, &scene);
    shim.text(2, "whoami");
    let old = scene.daemon_pid();

    hold_a_call(&mut shim, 3, &gate);
    signal(old, libc::SIGTERM);
    wait_until("the drain to begin", || {
        (!scene.socket().exists()).then_some(())
    });
    signal(old, libc::SIGTERM);
    wait_for_exit(old);

    let lost = shim.response(3);
    assert_eq!(lost["error"]["code"], -32603, "{lost}");
    assert_eq!(lost["error"]["data"]["reason"], "connection_lost", "{lost}");

    // And the session still has a daemon.
    let now = pid_in(&shim.text(4, "whoami"));
    assert_ne!(now, old);
}

#[test]
fn an_elicitation_pending_across_stop_is_still_answered() {
    let mut scene = Scene::new();
    let mut shim = Shim::connected(&EXAMPLE, &scene);
    shim.text(2, "whoami");
    let old = scene.daemon_pid();

    shim.call(3, "ask", json!({}));
    let question = shim.find("the elicitation", |m| m["method"] == "elicitation/create");

    // `stop_daemon` returns once the path is released, question unanswered.
    assert_eq!(
        stop_daemon(scene.socket()).unwrap(),
        StopOutcome::Stopped { pid: old as u32 }
    );
    assert!(!scene.socket().exists());
    assert!(alive(old), "the daemon waits for the answer");

    shim.send(json!({
        "jsonrpc": "2.0", "id": question["id"],
        "result": { "action": "accept", "content": { "word": "hello" } }
    }));
    assert_eq!(
        tool_text(&shim.response(3)),
        format!("Accept hello (pid {old})")
    );
    wait_for_exit(old);

    assert_ne!(pid_in(&shim.text(4, "whoami")), old);
}

#[test]
fn the_old_daemon_leaves_its_successor_alone() {
    let mut scene = Scene::new();
    let gate = scene.dir.join("gate");
    let mut shim = Shim::connected(&EXAMPLE, &scene);
    shim.text(2, "whoami");
    let old = scene.daemon_pid();

    hold_a_call(&mut shim, 3, &gate);
    assert_eq!(
        stop_daemon(scene.socket()).unwrap(),
        StopOutcome::Stopped { pid: old as u32 }
    );

    // A successor takes the path while the old daemon still serves.
    scene.launch_daemon(&EXAMPLE);
    let new = scene.daemon_pid();
    assert_ne!(new, old);
    assert!(alive(old));
    let mut direct = Shim::connected(&EXAMPLE, &scene);
    assert_eq!(pid_in(&direct.text(2, "whoami")), new);

    // The old daemon finishes and exits...
    fs::write(&gate, "").unwrap();
    assert!(tool_text(&shim.response(3)).ends_with(&format!("(pid {old})")));
    wait_for_exit(old);

    // ...without touching anything that is now the successor's.
    assert!(scene.socket().exists(), "the socket");
    assert_eq!(
        fs::read_to_string(scene.sibling("pid")).unwrap().trim(),
        new.to_string()
    );
    let identity: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(scene.sibling("identity")).unwrap()).unwrap();
    assert_eq!(identity["pid"], new, "the identity record");
    assert!(scene.claim_is_held(), "the claim");
    assert_eq!(pid_in(&direct.text(3, "whoami")), new);

    // And the old daemon's session moved over too.
    shim.notification("notifications/tools/list_changed");
    assert_eq!(pid_in(&shim.text(4, "whoami")), new);
}

#[test]
fn a_client_hanging_up_ends_the_shim_without_reconnecting() {
    let mut scene = Scene::new();
    let mut shim = Shim::connected(&EXAMPLE, &scene);
    shim.text(2, "whoami");
    let daemon = scene.daemon_pid();

    let status = shim.hang_up();
    assert!(status.success(), "the shim exited with {status}");

    // Nothing reconnected: stopping finds no sessions to wait for, the daemon
    // exits, and nobody started another.
    assert_eq!(
        stop_daemon(scene.socket()).unwrap(),
        StopOutcome::Stopped { pid: daemon as u32 }
    );
    wait_for_exit(daemon);
    assert!(!scene.socket().exists());
    assert!(!scene.sibling("pid").exists());
}

#[test]
fn a_clients_drain_request_is_refused_by_the_shim_and_the_daemon_keeps_serving() {
    // The daemon honours a drain only as a connection's first message, and a
    // client's first message is the first on the shim's connection. So the
    // shim refuses the method itself rather than forwarding it.
    let mut scene = Scene::new();
    let mut shim = Shim::start(&EXAMPLE, &scene);
    let daemon = scene.daemon_pid();

    shim.send(json!({ "jsonrpc": "2.0", "id": 1, "method": "sml_mcps/drain" }));
    let refused = shim.response(1);
    assert_eq!(refused["error"]["code"], -32601, "{refused}");
    assert!(refused.get("result").is_none(), "{refused}");

    // Nothing drained: the same daemon still holds the path and serves.
    assert!(scene.socket().exists(), "the socket is still there");
    assert!(scene.claim_is_held(), "the claim is still held");
    shim.send(json!({
        "jsonrpc": "2.0", "id": 2, "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": { "name": "e2e", "version": "1" }
        }
    }));
    shim.response(2);
    shim.send(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }));
    assert_eq!(pid_in(&shim.text(3, "whoami")), daemon);
    assert!(alive(daemon));
}

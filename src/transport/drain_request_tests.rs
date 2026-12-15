//! The drain request, as a [`DrainTransport`] answers it.

use super::tests::{pair, shared};
use super::*;
use crate::transport::daemon_state::{mark_released, shutdown_requested};
use crate::types::RequestId;
use std::thread;

/// Long enough for any answer that is coming; a test that waits this long
/// fails rather than hanging the suite.
const DEADLINE: Duration = Duration::from_secs(10);

#[test]
fn a_drain_request_starts_the_drain_and_is_answered_once_released() {
    let shared = shared();
    let ctl = Arc::new(DaemonCtl::new(shared.clone(), Vec::new()));
    let (mut daemon, mut client) = pair(&shared, None, Some(ctl));

    client
        .write(&JsonRpcMessage::request("stop", DRAIN_METHOD, None))
        .unwrap();
    let serving = thread::spawn(move || daemon.read());

    // The drain has started...
    let deadline = Instant::now() + Duration::from_secs(10);
    while !shutdown_requested(&shared) {
        assert!(
            Instant::now() < deadline,
            "the request never reached the daemon"
        );
        thread::sleep(Duration::from_millis(5));
    }
    // ...but there is no answer until the path is released.
    client.set_read_timeout(Some(POLL)).unwrap();
    assert!(matches!(client.read(), Err(McpError::Timeout(_))));

    mark_released(&shared);
    client.set_read_timeout(Some(DEADLINE)).unwrap();
    let JsonRpcMessage::Response(answer) = client.read().unwrap() else {
        panic!("expected the drain to be answered");
    };
    assert_eq!(answer.id, RequestId::String("stop".into()));
    let result = answer.result.unwrap();
    assert_eq!(result["released"], true);
    assert_eq!(result["pid"], std::process::id());

    assert!(
        matches!(serving.join().unwrap(), Err(McpError::TransportClosed)),
        "and the connection that asked ends"
    );
}

#[test]
fn a_drain_request_on_a_connection_without_control_is_just_a_request() {
    // Extra listeners - a TCP port - may call tools; they may not stop the
    // daemon. The server answers it as the unknown method it is.
    let shared = shared();
    let (mut daemon, mut client) = pair(&shared, None, None);

    let ask = JsonRpcMessage::request("stop", DRAIN_METHOD, None);
    client.write(&ask).unwrap();
    assert_eq!(daemon.read().unwrap(), ask);
    assert!(!shutdown_requested(&shared));
}

/// Send a drain request with `params` over a connection with control, and
/// hand back the answer and whether the daemon started draining.
fn ask(params: serde_json::Value) -> (JsonRpcMessage, bool, Result<JsonRpcMessage>) {
    let shared = shared();
    let ctl = Arc::new(DaemonCtl::new(shared.clone(), Vec::new()));
    let (mut daemon, mut client) = pair(&shared, None, Some(ctl));

    client
        .write(&JsonRpcMessage::request("stop", DRAIN_METHOD, Some(params)))
        .unwrap();
    // Released up front, so a request that is honoured is answered at once.
    mark_released(&shared);
    let served = daemon.read();
    client.set_read_timeout(Some(DEADLINE)).unwrap();
    let answer = client.read().unwrap();
    (answer, shutdown_requested(&shared), served)
}

#[test]
fn a_drain_request_naming_another_process_drains_nothing() {
    // A shim that judged one daemon stale must not drain the daemon that
    // replaced it in the meantime.
    let other = std::process::id().wrapping_add(1);
    let (answer, draining, served) = ask(serde_json::json!({ "pid": other }));

    assert!(!draining, "the daemon must not start draining");
    let JsonRpcMessage::Response(answer) = answer else {
        panic!("expected an answer");
    };
    let error = answer.error.expect("a refusal");
    let data = error.data.unwrap();
    assert_eq!(data["reason"], crate::transport::control::NOT_THIS_DAEMON);
    assert_eq!(data["pid"], std::process::id());
    assert!(
        matches!(served, Err(McpError::TransportClosed)),
        "the asking connection is closed, not handed to the server"
    );
}

#[test]
fn a_drain_request_naming_this_process_drains_it() {
    let (answer, draining, _) = ask(serde_json::json!({ "pid": std::process::id() }));

    assert!(draining);
    let JsonRpcMessage::Response(answer) = answer else {
        panic!("expected an answer");
    };
    assert_eq!(answer.result.unwrap()["released"], true);
}

#[test]
fn a_drain_request_naming_no_process_drains_whoever_answers() {
    // What `stop` sends.
    let (_, draining, _) = ask(serde_json::json!({}));
    assert!(draining);
}

#[test]
fn a_drain_request_whose_pid_is_not_a_pid_drains_nothing() {
    // It meant some daemon, and cannot say which.
    for bad in [
        serde_json::json!({ "pid": "123" }),
        serde_json::json!({ "pid": -1 }),
        serde_json::json!({ "pid": u64::MAX }),
        serde_json::json!({ "pid": null }),
    ] {
        let (answer, draining, _) = ask(bad.clone());
        assert!(!draining, "{bad}");
        assert!(
            matches!(answer, JsonRpcMessage::Response(ref r) if r.error.is_some()),
            "{bad}"
        );
    }
}

#[test]
fn a_drain_request_after_another_message_is_just_a_request() {
    // `stop` sends it first on a connection of its own. One arriving later
    // came from a session - an MCP client behind a shim - and a session's
    // client does not get to stop the daemon under everyone else.
    let shared = shared();
    let ctl = Arc::new(DaemonCtl::new(shared.clone(), Vec::new()));
    let (mut daemon, mut client) = pair(&shared, None, Some(ctl));

    let init = JsonRpcMessage::request(1, "initialize", None);
    client.write(&init).unwrap();
    assert_eq!(daemon.read().unwrap(), init);

    let ask = JsonRpcMessage::request("stop", DRAIN_METHOD, None);
    client.write(&ask).unwrap();
    // Released up front, so a request that were honoured would be answered,
    // and the connection ended, at once rather than hang the test.
    mark_released(&shared);
    assert_eq!(
        daemon.read().unwrap(),
        ask,
        "handed to the server, which answers it as the unknown method it is"
    );
    assert!(!shutdown_requested(&shared), "and nothing drains");
}

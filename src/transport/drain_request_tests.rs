//! The drain request, as a [`DrainTransport`] answers it.

use super::tests::{pair, shared};
use super::*;
use crate::transport::daemon_state::{mark_released, shutdown_requested};
use std::thread;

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
    client.set_read_timeout(None).unwrap();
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

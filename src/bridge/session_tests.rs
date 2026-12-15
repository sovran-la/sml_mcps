//! The reconnecting proxy, driven through socket pairs.
//!
//! The test plays the MCP client on one pair and every daemon on the others.
//! Dialing is a channel the test feeds, so whether a reconnect happens, when,
//! and what it reaches is decided by the test - and a dial that is never made
//! is observable, rather than inferred from a sleep.

use super::*;
use crate::transport::UnixTransport;
use crate::types::RequestId;
use serde_json::{Value, json};
use std::os::unix::net::UnixStream;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Duration;

/// What the dialer hands back on each dial.
type Dialed = Result<Box<dyn Transport>>;

/// The longest the test waits for any one message, as the client or as a
/// daemon: a regression that loses a message fails the test, never hangs it.
const READ_DEADLINE: Duration = Duration::from_secs(5);

/// The test's end of a connection, reading with [`READ_DEADLINE`].
fn test_end(stream: UnixStream) -> UnixTransport {
    let mut end = UnixTransport::from_stream(stream);
    end.set_read_timeout(Some(READ_DEADLINE)).unwrap();
    end
}

struct Harness {
    client: UnixTransport,
    session: thread::JoinHandle<Result<()>>,
    /// Feed a connection (or a failure) to the next dial.
    dials: Sender<Dialed>,
    /// One message per dial the session makes, sent when it starts dialing.
    dialing: Receiver<()>,
}

/// A daemon connection: the session's end, and the test's.
fn daemon() -> (Box<dyn Transport>, UnixTransport) {
    let (session, test) = UnixStream::pair().unwrap();
    (
        Box::new(UnixTransport::from_stream(session)),
        test_end(test),
    )
}

fn start(policy: Policy, transform: Option<ShimTransform>) -> (Harness, UnixTransport) {
    let (session_end, client) = UnixStream::pair().unwrap();
    let (first, first_daemon) = daemon();
    let (dials, next) = mpsc::channel::<Dialed>();
    let (dialing_tx, dialing) = mpsc::channel();

    let dial: Dial = Box::new(move || {
        dialing_tx.send(()).unwrap();
        next.recv()
            .unwrap_or_else(|_| Err(McpError::Internal("no more daemons".into())))
    });
    let session = thread::spawn(move || {
        run_session(
            UnixTransport::from_stream(session_end),
            first,
            dial,
            transform,
            policy,
        )
    });

    (
        Harness {
            client: test_end(client),
            session,
            dials,
            dialing,
        },
        first_daemon,
    )
}

fn policy(reconnects: usize) -> Policy {
    Policy {
        reconnects,
        window: Duration::from_secs(60),
        handshake: Duration::from_secs(10),
    }
}

fn request(id: i64, method: &str) -> JsonRpcMessage {
    JsonRpcMessage::request(id, method, Some(json!({})))
}

fn initialize() -> JsonRpcMessage {
    JsonRpcMessage::request(
        1,
        "initialize",
        Some(json!({ "protocolVersion": "2025-06-18", "capabilities": {} })),
    )
}

fn expect_request(daemon: &mut UnixTransport) -> crate::types::JsonRpcRequest {
    match daemon.read().unwrap() {
        JsonRpcMessage::Request(r) => r,
        other => panic!("expected a request, got {other:?}"),
    }
}

fn expect_response(client: &mut UnixTransport) -> crate::types::JsonRpcResponse {
    match client.read().unwrap() {
        JsonRpcMessage::Response(r) => r,
        other => panic!("expected a response, got {other:?}"),
    }
}

fn expect_notification(t: &mut UnixTransport, method: &str) -> Option<Value> {
    match t.read().unwrap() {
        JsonRpcMessage::Notification(n) if n.method == method => n.params,
        other => panic!("expected {method}, got {other:?}"),
    }
}

/// Complete the handshake through the session against `daemon`.
fn handshake(client: &mut UnixTransport, daemon: &mut UnixTransport, capabilities: Value) {
    client.write(&initialize()).unwrap();
    let init = expect_request(daemon);
    assert_eq!(init.method, "initialize");
    daemon
        .write(&JsonRpcMessage::response(
            init.id,
            json!({ "capabilities": capabilities }),
        ))
        .unwrap();
    expect_response(client);
    client
        .write(&JsonRpcMessage::notification(
            "notifications/initialized",
            None,
        ))
        .unwrap();
    expect_notification(daemon, "notifications/initialized");
}

/// Play the successor's side of the replayed handshake.
fn accept_replay(daemon: &mut UnixTransport) {
    let init = expect_request(daemon);
    assert_eq!(init.method, "initialize");
    assert_ne!(
        init.id,
        RequestId::Number(1),
        "replayed under an id of its own"
    );
    daemon
        .write(&JsonRpcMessage::response(
            init.id,
            json!({ "capabilities": {} }),
        ))
        .unwrap();
    expect_notification(daemon, "notifications/initialized");
}

#[test]
fn a_request_in_flight_when_the_daemon_closes_gets_an_error_and_the_session_carries_on() {
    let (mut h, mut old) = start(policy(3), None);
    handshake(&mut h.client, &mut old, json!({ "tools": {} }));

    h.client.write(&request(5, "tools/call")).unwrap();
    assert_eq!(expect_request(&mut old).id, RequestId::Number(5));
    drop(old); // gone without answering

    let lost = expect_response(&mut h.client);
    assert_eq!(lost.id, RequestId::Number(5));
    assert_eq!(lost.error.unwrap().code, -32603);

    h.dialing.recv().unwrap();
    let (next, mut new) = daemon();
    h.dials.send(Ok(next)).unwrap();
    accept_replay(&mut new);

    // Only the announcement reaches the client - never the replay's answer.
    expect_notification(&mut h.client, "notifications/tools/list_changed");

    h.client.write(&request(6, "tools/call")).unwrap();
    let call = expect_request(&mut new);
    assert_eq!(call.id, RequestId::Number(6));
    new.write(&JsonRpcMessage::response(6, json!({ "ok": true })))
        .unwrap();
    assert_eq!(expect_response(&mut h.client).id, RequestId::Number(6));

    h.client.close_write().unwrap();
    assert!(
        matches!(new.read(), Err(McpError::TransportClosed)),
        "the client's hang-up reaches the daemon"
    );
    drop(new);
    h.session.join().unwrap().unwrap();
}

#[test]
fn a_client_that_hangs_up_ends_the_session_without_a_reconnect() {
    let (h, mut old) = start(policy(3), None);

    let mut client = h.client;
    client.close_write().unwrap();
    assert!(matches!(old.read(), Err(McpError::TransportClosed)));
    drop(old);

    h.session.join().unwrap().unwrap();
    assert!(
        h.dialing.try_recv().is_err(),
        "a session the client ended must not dial again"
    );
}

#[test]
fn messages_sent_while_reconnecting_follow_the_replay_in_order() {
    let (mut h, mut old) = start(policy(3), None);
    handshake(&mut h.client, &mut old, json!({}));
    drop(old);

    // The session is dialing - holding the upstream - when these are sent.
    h.dialing.recv().unwrap();
    h.client.write(&request(7, "tools/call")).unwrap();
    h.client.write(&request(8, "tools/list")).unwrap();

    let (next, mut new) = daemon();
    h.dials.send(Ok(next)).unwrap();
    accept_replay(&mut new);
    assert_eq!(expect_request(&mut new).id, RequestId::Number(7));
    assert_eq!(expect_request(&mut new).id, RequestId::Number(8));
}

#[test]
fn the_old_daemons_questions_are_cancelled_and_late_answers_never_reach_the_new_one() {
    let (mut h, mut old) = start(policy(3), None);

    old.write(&JsonRpcMessage::request(
        "sml-0",
        "elicitation/create",
        None,
    ))
    .unwrap();
    let asked = match h.client.read().unwrap() {
        JsonRpcMessage::Request(r) => r,
        other => panic!("expected the elicitation, got {other:?}"),
    };
    assert_eq!(asked.id, RequestId::String("sml-0".into()));
    drop(old);

    let cancelled = expect_notification(&mut h.client, "notifications/cancelled").unwrap();
    assert_eq!(cancelled["requestId"], "sml-0");

    h.dialing.recv().unwrap();
    let (next, mut new) = daemon();
    h.dials.send(Ok(next)).unwrap();

    // The successor asks its own question under the same id.
    new.write(&JsonRpcMessage::request(
        "sml-0",
        "elicitation/create",
        None,
    ))
    .unwrap();
    let JsonRpcMessage::Request(fresh) = h.client.read().unwrap() else {
        panic!("expected the successor's elicitation");
    };
    assert_ne!(fresh.id, asked.id);

    // The late answer to the old one, then the answer to the new one.
    h.client
        .write(&JsonRpcMessage::response(
            asked.id,
            json!({ "stale": true }),
        ))
        .unwrap();
    h.client
        .write(&JsonRpcMessage::response(
            fresh.id,
            json!({ "fresh": true }),
        ))
        .unwrap();

    let JsonRpcMessage::Response(got) = new.read().unwrap() else {
        panic!("expected an answer");
    };
    assert_eq!(got.id, RequestId::String("sml-0".into()));
    assert_eq!(
        got.result.unwrap()["fresh"],
        true,
        "the stale answer was dropped"
    );
}

#[path = "session_failure_tests.rs"]
mod failures;

#[path = "session_edge_tests.rs"]
mod edges;

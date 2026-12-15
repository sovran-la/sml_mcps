use super::*;
use serde_json::json;

fn initialize(id: i64) -> JsonRpcMessage {
    JsonRpcMessage::request(
        id,
        "initialize",
        Some(json!({ "protocolVersion": "2025-06-18", "capabilities": {} })),
    )
}

fn initialized() -> JsonRpcMessage {
    JsonRpcMessage::notification("notifications/initialized", None)
}

fn answered(id: i64, capabilities: Value) -> JsonRpcMessage {
    JsonRpcMessage::response(id, json!({ "capabilities": capabilities }))
}

/// A ledger whose client has completed a handshake on the first connection.
fn handshaken(capabilities: Value) -> SessionLedger {
    let mut ledger = SessionLedger::default();
    ledger.route_client(initialize(1));
    ledger.route_server(answered(1, capabilities));
    ledger.route_client(initialized());
    ledger
}

fn forwarded(route: Route) -> JsonRpcMessage {
    match route {
        Route::Forward(message) => message,
        Route::Drop => panic!("expected the message to be forwarded"),
    }
}

fn methods(messages: &[JsonRpcMessage]) -> Vec<String> {
    messages
        .iter()
        .map(|m| match m {
            JsonRpcMessage::Notification(n) => n.method.clone(),
            other => panic!("expected a notification, got {other:?}"),
        })
        .collect()
}

//
// Requests in flight
//

#[test]
fn an_unanswered_request_is_answered_with_an_error_when_the_connection_goes() {
    let mut ledger = SessionLedger::default();
    ledger.route_client(JsonRpcMessage::request(5, "tools/call", None));
    ledger.route_client(JsonRpcMessage::request(6, "tools/call", None));
    ledger.route_server(JsonRpcMessage::response(6, json!({})));

    let notices = ledger.connection_lost();
    assert_eq!(notices.len(), 1, "only the unanswered one: {notices:?}");
    let JsonRpcMessage::Response(error) = &notices[0] else {
        panic!("expected an error response");
    };
    assert_eq!(error.id, RequestId::Number(5));
    let error = error.error.as_ref().unwrap();
    assert_eq!(error.code, -32603);
    assert_eq!(error.data.as_ref().unwrap()["reason"], "connection_lost");

    assert!(
        ledger.connection_lost().is_empty(),
        "each lost request is answered once"
    );
}

#[test]
fn a_request_the_client_cancelled_is_not_answered_again() {
    let mut ledger = SessionLedger::default();
    ledger.route_client(JsonRpcMessage::request(5, "tools/call", None));
    ledger.route_client(JsonRpcMessage::notification(
        "notifications/cancelled",
        Some(json!({ "requestId": 5 })),
    ));
    assert!(ledger.connection_lost().is_empty());
}

#[test]
fn a_reused_id_is_answered_as_many_times_as_it_was_sent() {
    let mut ledger = SessionLedger::default();
    ledger.route_client(JsonRpcMessage::request(5, "ping", None));
    ledger.route_client(JsonRpcMessage::request(5, "ping", None));
    assert_eq!(ledger.connection_lost().len(), 2);
}

//
// The server's requests
//

#[test]
fn the_first_connection_passes_server_request_ids_through_untouched() {
    let mut ledger = SessionLedger::default();
    let ask = JsonRpcMessage::request("sml-0", "elicitation/create", None);
    assert_eq!(forwarded(ledger.route_server(ask.clone())), ask);

    let answer = JsonRpcMessage::response("sml-0", json!({ "action": "accept" }));
    assert_eq!(forwarded(ledger.route_client(answer.clone())), answer);
}

#[test]
fn an_unanswered_server_request_is_cancelled_and_its_late_answer_dropped() {
    let mut ledger = SessionLedger::default();
    ledger.route_server(JsonRpcMessage::request("sml-0", "elicitation/create", None));

    let notices = ledger.connection_lost();
    let JsonRpcMessage::Notification(cancel) = &notices[0] else {
        panic!("expected a cancellation, got {notices:?}");
    };
    assert_eq!(cancel.method, "notifications/cancelled");
    assert_eq!(cancel.params.as_ref().unwrap()["requestId"], "sml-0");

    ledger.next_connection();
    assert_eq!(
        ledger.route_client(JsonRpcMessage::response("sml-0", json!({}))),
        Route::Drop,
        "the daemon that asked is gone, and the successor never did"
    );
}

#[test]
fn later_connections_rewrite_server_ids_so_a_late_answer_cannot_collide() {
    let mut ledger = SessionLedger::default();
    ledger.route_server(JsonRpcMessage::request("sml-0", "elicitation/create", None));
    ledger.connection_lost();
    ledger.next_connection();

    // The successor numbers its requests from the same start.
    let JsonRpcMessage::Request(seen) = forwarded(ledger.route_server(JsonRpcMessage::request(
        "sml-0",
        "elicitation/create",
        None,
    ))) else {
        panic!("expected a request");
    };
    assert_ne!(seen.id, RequestId::String("sml-0".into()));

    // The stale answer is dropped; the fresh one goes back with the id the
    // successor used.
    assert_eq!(
        ledger.route_client(JsonRpcMessage::response("sml-0", json!({}))),
        Route::Drop
    );
    let JsonRpcMessage::Response(back) =
        forwarded(ledger.route_client(JsonRpcMessage::response(seen.id, json!({}))))
    else {
        panic!("expected a response");
    };
    assert_eq!(back.id, RequestId::String("sml-0".into()));
}

#[test]
fn numeric_and_string_server_ids_stay_distinct_when_rewritten() {
    let mut ledger = SessionLedger::default();
    ledger.next_connection();
    let rewrite =
        |ledger: &mut SessionLedger, id: RequestId| {
            let JsonRpcMessage::Request(r) = forwarded(
                ledger.route_server(JsonRpcMessage::request(id, "sampling/createMessage", None)),
            ) else {
                panic!("expected a request");
            };
            r.id
        };
    let number = rewrite(&mut ledger, RequestId::Number(5));
    let string = rewrite(&mut ledger, RequestId::String("5".into()));
    assert_ne!(number, string);
}

#[test]
fn an_answer_to_nothing_we_relayed_is_forwarded_as_it_came() {
    let mut ledger = SessionLedger::default();
    ledger.next_connection();
    let stray = JsonRpcMessage::response(99, json!({}));
    assert_eq!(forwarded(ledger.route_client(stray.clone())), stray);
}

//
// The handshake
//

#[test]
fn a_completed_handshake_is_replayed_under_an_id_of_its_own() {
    let mut ledger = handshaken(json!({ "tools": {} }));

    let replay = ledger.next_connection().expect("a handshake to replay");
    let JsonRpcMessage::Request(init) = &replay.initialize else {
        panic!("expected a request");
    };
    assert_eq!(init.method, "initialize");
    assert_eq!(init.id, replay.id);
    assert_ne!(init.id, RequestId::Number(1), "never an id the client used");
    assert_eq!(
        init.params,
        Some(json!({ "protocolVersion": "2025-06-18", "capabilities": {} })),
        "what the client sent, as it was forwarded"
    );
    assert_eq!(replay.initialized, Some(initialized()));

    let again = ledger.next_connection().unwrap();
    assert_ne!(again.id, replay.id, "each connection's replay is its own");
}

#[test]
fn no_handshake_means_nothing_to_replay_and_nothing_to_announce() {
    let mut ledger = SessionLedger::default();
    assert!(ledger.next_connection().is_none());
    assert!(ledger.list_changed().is_empty());
}

#[test]
fn an_unanswered_initialize_is_not_replayed_and_a_retry_is_remembered() {
    let mut ledger = SessionLedger::default();
    ledger.route_client(initialize(1));
    ledger.connection_lost();
    assert!(ledger.next_connection().is_none());

    // The client tries again on the new connection; that one counts.
    ledger.route_client(initialize(2));
    ledger.route_server(answered(2, json!({})));
    let replay = ledger.next_connection().unwrap();
    let JsonRpcMessage::Request(init) = replay.initialize else {
        panic!("expected a request");
    };
    assert_eq!(init.method, "initialize");
}

#[test]
fn a_refused_initialize_is_not_replayed() {
    let mut ledger = SessionLedger::default();
    ledger.route_client(initialize(1));
    ledger.route_server(JsonRpcMessage::error(
        1i64,
        JsonRpcError::invalid_params("bad version"),
    ));
    assert!(ledger.next_connection().is_none());
}

#[test]
fn the_client_hears_its_tools_changed_and_whatever_else_the_server_has() {
    let tools_only = handshaken(json!({ "tools": {} }));
    assert_eq!(
        methods(&tools_only.list_changed()),
        ["notifications/tools/list_changed"]
    );

    let everything = handshaken(json!({ "tools": {}, "resources": {}, "prompts": {} }));
    assert_eq!(
        methods(&everything.list_changed()),
        [
            "notifications/tools/list_changed",
            "notifications/resources/list_changed",
            "notifications/prompts/list_changed",
        ]
    );

    // Declared without `listChanged`, as this crate's servers declare them:
    // still announced.
    let quiet = handshaken(json!({ "resources": { "subscribe": true } }));
    assert_eq!(
        methods(&quiet.list_changed()),
        [
            "notifications/tools/list_changed",
            "notifications/resources/list_changed",
        ]
    );
}

#[path = "ledger_cancel_tests.rs"]
mod cancels;

//! The server cancelling its own requests: the cancellation must name the id
//! the client saw, and the request is no longer one the client owes an answer.

use super::*;

/// A `notifications/cancelled` from the daemon for `id`.
fn cancel(id: impl Into<RequestId>) -> JsonRpcMessage {
    JsonRpcMessage::notification(
        "notifications/cancelled",
        Some(json!({ "requestId": id.into(), "reason": "timed out" })),
    )
}

/// The params of a forwarded notification.
fn params_of(route: Route) -> Value {
    match forwarded(route) {
        JsonRpcMessage::Notification(n) => n.params.expect("params"),
        other => panic!("expected a notification, got {other:?}"),
    }
}

/// The id the client saw for a server request, once relayed.
fn relayed(ledger: &mut SessionLedger, id: impl Into<RequestId>) -> RequestId {
    match forwarded(ledger.route_server(JsonRpcMessage::request(
        id.into(),
        "elicitation/create",
        None,
    ))) {
        JsonRpcMessage::Request(r) => r.id,
        other => panic!("expected a request, got {other:?}"),
    }
}

#[test]
fn after_a_reconnect_the_servers_cancellation_names_the_id_the_client_saw() {
    let mut ledger = handshaken(json!({}));
    ledger.connection_lost();
    ledger.next_connection();

    // The successor asks, then gives up waiting.
    let seen = relayed(&mut ledger, 0i64);
    assert_ne!(
        seen,
        RequestId::Number(0),
        "rewritten on a later connection"
    );

    let params = params_of(ledger.route_server(cancel(0i64)));
    assert_eq!(params["requestId"], json!(seen));
    assert_eq!(params["reason"], "timed out", "the rest goes as it came");

    assert!(
        ledger.connection_lost().is_empty(),
        "a cancelled request is not cancelled again when the connection goes"
    );
}

#[test]
fn on_the_first_connection_a_cancellation_goes_as_it_came_and_is_forgotten() {
    let mut ledger = SessionLedger::default();
    let seen = relayed(&mut ledger, "sml-0");
    assert_eq!(seen, RequestId::String("sml-0".into()));

    assert_eq!(
        forwarded(ledger.route_server(cancel("sml-0"))),
        cancel("sml-0")
    );
    assert!(
        ledger.connection_lost().is_empty(),
        "the entry was removed, so nothing is left to cancel"
    );
}

#[test]
fn a_cancellation_naming_nothing_relayed_is_forwarded_unchanged() {
    let mut ledger = SessionLedger::default();
    ledger.next_connection();
    assert_eq!(forwarded(ledger.route_server(cancel(7i64))), cancel(7i64));

    // A malformed one, too.
    let odd = JsonRpcMessage::notification("notifications/cancelled", Some(json!({})));
    assert_eq!(forwarded(ledger.route_server(odd.clone())), odd);
}

#[test]
fn a_successors_cancellation_never_touches_a_request_of_the_daemon_before() {
    let mut ledger = SessionLedger::default();
    relayed(&mut ledger, "sml-0");
    ledger.connection_lost();
    ledger.next_connection();

    // The successor cancels an id it never used; the old daemon used it.
    assert_eq!(
        forwarded(ledger.route_server(cancel("sml-0"))),
        cancel("sml-0")
    );
    assert_eq!(
        ledger.route_client(JsonRpcMessage::response("sml-0", json!({}))),
        Route::Drop,
        "the old request is still known, and its late answer still dropped"
    );
}

#[test]
fn the_clients_cancellations_are_left_alone() {
    let mut ledger = SessionLedger::default();
    ledger.next_connection();
    let seen = relayed(&mut ledger, 0i64);

    // A cancellation from the client names its own request, never ours.
    let from_client = JsonRpcMessage::notification(
        "notifications/cancelled",
        Some(json!({ "requestId": seen.clone() })),
    );
    assert_eq!(
        forwarded(ledger.route_client(from_client.clone())),
        from_client
    );

    // The server's request is still mapped back.
    let JsonRpcMessage::Response(back) =
        forwarded(ledger.route_client(JsonRpcMessage::response(seen, json!({}))))
    else {
        panic!("expected a response");
    };
    assert_eq!(back.id, RequestId::Number(0));
}

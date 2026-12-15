use super::*;

fn request(id: i64) -> JsonRpcMessage {
    JsonRpcMessage::request(id, "tools/call", None)
}

fn response(id: i64) -> JsonRpcMessage {
    JsonRpcMessage::response(id, serde_json::json!({}))
}

#[test]
fn a_request_is_in_flight_until_it_is_answered() {
    let mut ledger = Ledger::default();
    assert!(ledger.is_idle());

    ledger.inbound(&request(1));
    assert!(!ledger.is_idle());

    ledger.outbound(&response(2));
    assert!(
        !ledger.is_idle(),
        "an answer to something else changes nothing"
    );

    ledger.outbound(&response(1));
    assert!(ledger.is_idle());
}

#[test]
fn an_error_answer_counts_as_an_answer() {
    let mut ledger = Ledger::default();
    ledger.inbound(&request(1));
    ledger.outbound(&JsonRpcMessage::error(
        1i64,
        crate::types::JsonRpcError::internal_error("no"),
    ));
    assert!(ledger.is_idle());
}

#[test]
fn a_reused_id_needs_two_answers() {
    let mut ledger = Ledger::default();
    ledger.inbound(&request(1));
    ledger.inbound(&request(1));
    ledger.outbound(&response(1));
    assert!(!ledger.is_idle(), "the second request is still waiting");
    ledger.outbound(&response(1));
    assert!(ledger.is_idle());
}

#[test]
fn a_cancelled_request_is_no_longer_waited_for() {
    // The server is not required to answer a cancelled request, so waiting
    // for that answer would hold a drain open forever.
    let mut ledger = Ledger::default();
    ledger.inbound(&request(7));
    ledger.inbound(&JsonRpcMessage::notification(
        "notifications/cancelled",
        Some(serde_json::json!({ "requestId": 7, "reason": "user" })),
    ));
    assert!(ledger.is_idle());
}

#[test]
fn notifications_and_client_answers_are_not_requests() {
    let mut ledger = Ledger::default();
    ledger.inbound(&JsonRpcMessage::notification(
        "notifications/initialized",
        None,
    ));
    ledger.inbound(&response(3));
    ledger.inbound(&JsonRpcMessage::notification(
        "notifications/cancelled",
        Some(serde_json::json!({ "reason": "no id" })),
    ));
    assert!(ledger.is_idle());
}

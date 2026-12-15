//! The reconnecting proxy's failure paths: a session that cannot carry on
//! ends with errors, never a hang or a loop.

use super::*;

#[test]
fn a_daemon_that_keeps_dying_ends_the_session_with_errors_not_a_hang() {
    let (mut h, old) = start(policy(2), None);
    drop(old);

    for _ in 0..2 {
        h.dialing.recv().unwrap();
        let (next, dies) = daemon();
        h.dials.send(Ok(next)).unwrap();
        drop(dies);
    }

    let outcome = h.session.join().unwrap();
    let error = outcome
        .expect_err("over the budget is an error")
        .to_string();
    assert!(error.contains("kept going away"), "{error}");
    // Counted as attempts: a window may also hold attempts that failed.
    assert!(error.contains("reconnect attempts within"), "{error}");
    assert!(h.dialing.try_recv().is_err(), "and no third dial");
    assert!(
        matches!(h.client.read(), Err(McpError::TransportClosed)),
        "the client is told the session is over"
    );
}

#[test]
fn a_failed_reconnect_answers_the_waiting_request_and_ends_the_session() {
    let (mut h, mut old) = start(policy(1), None);
    h.client.write(&request(9, "tools/call")).unwrap();
    expect_request(&mut old);
    drop(old);

    h.dialing.recv().unwrap();
    h.dials
        .send(Err(McpError::Internal("spawn failed".into())))
        .unwrap();

    assert_eq!(expect_response(&mut h.client).id, RequestId::Number(9));
    let error = h.session.join().unwrap().unwrap_err().to_string();
    assert!(
        error.contains("could not reconnect") && error.contains("spawn failed"),
        "the error says what happened: {error}"
    );
    assert!(matches!(h.client.read(), Err(McpError::TransportClosed)));
}

#[test]
fn a_failed_dial_is_tried_again_and_the_session_carries_on() {
    // Failed attempts count against the budget, and are retried while it
    // has room: one failure, then a good daemon, keeps the session.
    let (mut h, mut old) = start(policy(3), None);
    handshake(&mut h.client, &mut old, json!({ "tools": {} }));
    drop(old);

    h.dialing.recv().unwrap();
    h.dials
        .send(Err(McpError::Internal("not up yet".into())))
        .unwrap();
    h.dialing.recv().unwrap();
    let (next, mut new) = daemon();
    h.dials.send(Ok(next)).unwrap();
    accept_replay(&mut new);
    expect_notification(&mut h.client, "notifications/tools/list_changed");

    h.client.write(&request(6, "tools/call")).unwrap();
    assert_eq!(expect_request(&mut new).id, RequestId::Number(6));
    new.write(&JsonRpcMessage::response(6, json!({ "ok": true })))
        .unwrap();
    assert_eq!(expect_response(&mut h.client).id, RequestId::Number(6));

    h.client.close_write().unwrap();
    assert!(matches!(new.read(), Err(McpError::TransportClosed)));
    drop(new);
    h.session.join().unwrap().unwrap();
}

#[test]
fn failed_dials_spend_the_budget_and_then_end_the_session() {
    let (h, old) = start(policy(3), None);
    drop(old);

    for n in 0..3 {
        h.dialing.recv().unwrap();
        h.dials
            .send(Err(McpError::Internal(format!("spawn failed {n}"))))
            .unwrap();
    }

    let error = h.session.join().unwrap().unwrap_err().to_string();
    assert!(
        error.contains("3 attempts") && error.contains("spawn failed 2"),
        "names the attempts and the last failure: {error}"
    );
    assert!(h.dialing.try_recv().is_err(), "and no fourth dial");
}

#[test]
fn a_successor_that_refuses_the_replayed_handshake_ends_the_session() {
    let (mut h, mut old) = start(policy(1), None);
    handshake(&mut h.client, &mut old, json!({}));
    drop(old);

    h.dialing.recv().unwrap();
    let (next, mut new) = daemon();
    h.dials.send(Ok(next)).unwrap();
    let init = expect_request(&mut new);
    new.write(&JsonRpcMessage::error(
        init.id,
        JsonRpcError::invalid_params("unsupported protocol version"),
    ))
    .unwrap();

    assert!(h.session.join().unwrap().is_err());
}

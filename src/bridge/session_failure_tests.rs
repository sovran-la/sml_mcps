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
    assert!(outcome.is_err(), "over the budget is an error: {outcome:?}");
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
    assert!(h.session.join().unwrap().is_err());
    assert!(matches!(h.client.read(), Err(McpError::TransportClosed)));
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

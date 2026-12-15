//! The reconnecting proxy at its edges: a transform that must apply exactly
//! once per message, a session with no handshake to replay, a successor
//! cancelling its own question, and a client asking the daemon to drain.

use super::*;

#[test]
fn the_transform_applies_on_every_connection_and_the_replay_is_not_transformed_twice() {
    let stamp: ShimTransform = Arc::new(|message: &mut JsonRpcMessage| {
        if let JsonRpcMessage::Request(r) = message
            && let Some(Value::Object(params)) = r.params.as_mut()
        {
            let n = params.get("stamps").and_then(Value::as_u64).unwrap_or(0);
            params.insert("stamps".into(), json!(n + 1));
        }
        Ok(())
    });
    let (mut h, mut old) = start(policy(3), Some(stamp));

    h.client.write(&initialize()).unwrap();
    let init = expect_request(&mut old);
    assert_eq!(init.params.as_ref().unwrap()["stamps"], 1);
    old.write(&JsonRpcMessage::response(
        init.id,
        json!({ "capabilities": {} }),
    ))
    .unwrap();
    expect_response(&mut h.client);
    drop(old);

    h.dialing.recv().unwrap();
    let (next, mut new) = daemon();
    h.dials.send(Ok(next)).unwrap();
    let replayed = expect_request(&mut new);
    assert_eq!(
        replayed.params.as_ref().unwrap()["stamps"],
        1,
        "replayed as it was forwarded"
    );
    new.write(&JsonRpcMessage::response(
        replayed.id,
        json!({ "capabilities": {} }),
    ))
    .unwrap();

    h.client.write(&request(2, "tools/call")).unwrap();
    assert_eq!(expect_request(&mut new).params.unwrap()["stamps"], 1);
}

#[test]
fn a_session_that_never_initialized_reconnects_without_replaying_anything() {
    let (mut h, old) = start(policy(3), None);
    drop(old);

    h.dialing.recv().unwrap();
    let (next, mut new) = daemon();
    h.dials.send(Ok(next)).unwrap();

    h.client.write(&request(3, "ping")).unwrap();
    assert_eq!(
        expect_request(&mut new).method,
        "ping",
        "nothing replayed ahead of it"
    );
    new.write(&JsonRpcMessage::response(3, json!({}))).unwrap();
    assert_eq!(
        expect_response(&mut h.client).id,
        RequestId::Number(3),
        "and no list_changed for a client that never had lists"
    );
}

#[test]
fn a_successors_cancelled_question_reaches_the_client_under_the_id_it_saw() {
    let (mut h, mut old) = start(policy(3), None);
    handshake(&mut h.client, &mut old, json!({}));
    drop(old);

    h.dialing.recv().unwrap();
    let (next, mut new) = daemon();
    h.dials.send(Ok(next)).unwrap();
    accept_replay(&mut new);
    expect_notification(&mut h.client, "notifications/tools/list_changed");

    // The successor asks, numbering from the same start as the old daemon...
    new.write(&JsonRpcMessage::request(0, "elicitation/create", None))
        .unwrap();
    let JsonRpcMessage::Request(asked) = h.client.read().unwrap() else {
        panic!("expected the successor's elicitation");
    };
    assert_ne!(asked.id, RequestId::Number(0), "rewritten for the client");

    // ...then gives up waiting, and the client must be able to tell which.
    new.write(&JsonRpcMessage::notification(
        "notifications/cancelled",
        Some(json!({ "requestId": 0, "reason": "timed out" })),
    ))
    .unwrap();
    let cancelled = expect_notification(&mut h.client, "notifications/cancelled").unwrap();
    assert_eq!(cancelled["requestId"], json!(asked.id));
}

#[test]
fn a_clients_drain_request_is_refused_by_the_shim_and_never_reaches_the_daemon() {
    // The daemon honours a drain as a connection's first message, and a
    // client's first message is what the shim would send first. So the shim
    // answers it itself, first message or not, before and after a reconnect.
    let drain = || JsonRpcMessage::request(1, "sml_mcps/drain", None);
    let refused = |client: &mut UnixTransport| {
        let JsonRpcMessage::Response(response) = client.read().unwrap() else {
            panic!("expected the shim's refusal");
        };
        assert_eq!(response.id, RequestId::Number(1));
        let error = response.error.expect("a refusal, not a result");
        assert_eq!(error.code, -32601, "method not found");
    };
    let (mut h, mut old) = start(policy(3), None);

    h.client.write(&drain()).unwrap();
    refused(&mut h.client);
    // What the daemon receives first is the request after it.
    h.client.write(&request(2, "ping")).unwrap();
    assert_eq!(expect_request(&mut old).method, "ping");
    old.write(&JsonRpcMessage::response(2, json!({}))).unwrap();
    expect_response(&mut h.client);

    // A session that never initialized sends nothing ahead of the client's
    // next message on its new connection either.
    drop(old);
    h.dialing.recv().unwrap();
    let (next, mut new) = daemon();
    h.dials.send(Ok(next)).unwrap();
    h.client.write(&drain()).unwrap();
    refused(&mut h.client);
    h.client.write(&request(3, "ping")).unwrap();
    assert_eq!(expect_request(&mut new).method, "ping");
}

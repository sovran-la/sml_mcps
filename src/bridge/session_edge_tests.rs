//! The reconnecting proxy at its edges: a transform that must apply exactly
//! once per message, and a session with no handshake to replay.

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

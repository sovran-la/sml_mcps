use super::*;
use crate::tasks::{TaskConfig, TaskOutcome, TaskStatus};
use crate::transport::UnixTransport;
use crate::transport::daemon_state::{ConnState, mark_released, request_shutdown};
use std::os::unix::net::UnixStream;
use std::sync::Condvar;
use std::sync::mpsc;
use std::thread;

fn shared() -> Shared {
    Arc::new((Mutex::new(ConnState::default()), Condvar::new()))
}

fn drain(shared: &Shared) {
    request_shutdown(shared, &[]);
}

/// A drain transport on one end of a socket pair, and a client on the other.
fn pair(
    shared: &Shared,
    tasks: Option<Arc<TaskStore>>,
    control: Option<Arc<DaemonCtl>>,
) -> (DrainTransport, UnixTransport) {
    let (daemon, client) = UnixStream::pair().unwrap();
    let inner: Box<dyn Transport> = Box::new(UnixTransport::from_stream(daemon));
    (
        DrainTransport::new(inner, shared.clone(), tasks, control),
        UnixTransport::from_stream(client),
    )
}

fn request(id: i64) -> JsonRpcMessage {
    JsonRpcMessage::request(id, "tools/call", None)
}

fn response(id: i64) -> JsonRpcMessage {
    JsonRpcMessage::response(id, serde_json::json!({}))
}

//
// The ledger
//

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

//
// Closing at the idle point
//

#[test]
fn an_idle_connection_parked_in_read_is_closed_when_the_drain_starts() {
    let shared = shared();
    let (mut daemon, _client) = pair(&shared, None, None);

    let (done, finished) = mpsc::channel();
    let reader = thread::spawn(move || {
        let outcome = daemon.read();
        done.send(()).unwrap();
        outcome
    });

    // Parked, and staying parked while nothing has changed.
    assert!(
        finished.recv_timeout(POLL * 2).is_err(),
        "an idle connection is left alone until the daemon drains"
    );

    drain(&shared);
    finished
        .recv_timeout(POLL * 8)
        .expect("the drain reaches a read that was already parked");
    assert!(matches!(
        reader.join().unwrap(),
        Err(McpError::TransportClosed)
    ));
}

#[test]
fn a_connection_with_a_request_in_flight_stays_open_until_it_is_answered() {
    let shared = shared();
    let (mut daemon, mut client) = pair(&shared, None, None);

    client.write(&request(1)).unwrap();
    assert_eq!(daemon.read().unwrap(), request(1));

    drain(&shared);

    // The server loop asks for the next message while the tool is still
    // running elsewhere - which it does not, but a task worker or a second
    // request could. Nothing must close it while the request is in flight.
    daemon.set_read_timeout(Some(POLL * 2)).unwrap();
    assert!(
        matches!(daemon.read(), Err(McpError::Timeout(_))),
        "in flight: the connection waits rather than closing"
    );

    // The answer goes out through the split writer, as the server's does.
    let mut writer = daemon.try_clone_writer().unwrap();
    writer.write(&response(1)).unwrap();
    assert_eq!(client.read().unwrap(), response(1));

    daemon.set_read_timeout(None).unwrap();
    assert!(matches!(daemon.read(), Err(McpError::TransportClosed)));
}

#[test]
fn a_message_that_has_arrived_is_read_before_the_drain_closes_anything() {
    let shared = shared();
    let (mut daemon, mut client) = pair(&shared, None, None);

    client.write(&request(5)).unwrap();
    drain(&shared);

    // The request was on the wire before the read: it is served, and the
    // connection closes only once it has been answered.
    assert_eq!(daemon.read().unwrap(), request(5));
    daemon.write(&response(5)).unwrap();
    assert!(matches!(daemon.read(), Err(McpError::TransportClosed)));
}

#[test]
fn a_running_task_keeps_its_connection_open() {
    let shared = shared();
    let store = Arc::new(TaskStore::new(TaskConfig::default()));
    let (task, _cancelled) = store.create(None, None).unwrap();
    let (mut daemon, _client) = pair(&shared, Some(store.clone()), None);

    drain(&shared);
    daemon.set_read_timeout(Some(POLL * 2)).unwrap();
    assert!(
        matches!(daemon.read(), Err(McpError::Timeout(_))),
        "a task still running is work in hand"
    );

    store
        .finish(
            &task.task_id,
            TaskStatus::Completed,
            TaskOutcome::Value(serde_json::json!({})),
        )
        .unwrap();
    daemon.set_read_timeout(None).unwrap();
    assert!(matches!(daemon.read(), Err(McpError::TransportClosed)));
}

#[test]
fn the_callers_own_deadline_is_still_honoured() {
    let shared = shared();
    let (mut daemon, _client) = pair(&shared, None, None);

    assert!(
        daemon
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap()
    );
    let started = Instant::now();
    assert!(matches!(daemon.read(), Err(McpError::Timeout(_))));
    assert!(
        started.elapsed() < POLL,
        "a deadline shorter than a slice is not rounded up to one"
    );
}

#[test]
fn a_transport_without_deadlines_is_read_as_it_always_was() {
    /// Deadline-blind, like a hand-written listener's transport may be.
    struct Blind(UnixTransport);
    impl Transport for Blind {
        fn read(&mut self) -> Result<JsonRpcMessage> {
            self.0.read()
        }
        fn write(&mut self, message: &JsonRpcMessage) -> Result<()> {
            self.0.write(message)
        }
        fn close(&mut self) -> Result<()> {
            self.0.close()
        }
    }

    let shared = shared();
    let (daemon, client) = UnixStream::pair().unwrap();
    let mut daemon = DrainTransport::new(
        Box::new(Blind(UnixTransport::from_stream(daemon))),
        shared.clone(),
        None,
        None,
    );
    let mut client = UnixTransport::from_stream(client);

    assert!(!daemon.set_read_timeout(Some(POLL)).unwrap());
    drain(&shared);
    // No way to interrupt it, so it is drained at its next message instead.
    client.write(&request(1)).unwrap();
    assert_eq!(daemon.read().unwrap(), request(1));
}

//
// The drain request
//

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

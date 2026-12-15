//! [`DaemonOptions::listener_with`] through the real dispatch: which modes
//! call the bind, how often, and what a failed one leaves behind.

use super::*;
use crate::transport::TcpTransport;
use std::net::{SocketAddr, TcpListener};
use std::os::unix::net::UnixListener;
use std::sync::atomic::{AtomicBool, AtomicUsize};

/// A bind that records it was called and then fails, the way binding a port
/// the running daemon holds does.
fn tripwire(
    called: &Arc<AtomicBool>,
) -> impl FnOnce() -> Result<TcpSocketListener> + Send + 'static {
    let called = called.clone();
    move || {
        called.store(true, Ordering::SeqCst);
        Err(McpError::Internal(
            "the shim bound the daemon's port".into(),
        ))
    }
}

/// Something on `socket` that accepts one connection and closes it when the
/// shim's client has hung up - enough for the shim's fast path to connect and
/// for its proxy loop to end. (A daemon that hung up first would now be
/// reconnected to, not the end of the session.)
fn hang_up_once(socket: &Path) -> thread::JoinHandle<()> {
    let listener = UnixListener::bind(socket).unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut upstream = UnixTransport::from_stream(stream);
        while upstream.read().is_ok() {}
    })
}

/// A client for the shim that has already hung up.
fn gone_client() -> UnixTransport {
    let (shim_side, client_side) = std::os::unix::net::UnixStream::pair().unwrap();
    drop(client_side);
    UnixTransport::from_stream(shim_side)
}

fn ctx_factory() -> impl Fn(&str) -> Ctx + Send + Sync + 'static {
    move |conn_id| Ctx {
        conn_id: conn_id.to_string(),
        counter: Arc::new(AtomicI64::new(0)),
    }
}

#[test]
fn test_the_shim_never_calls_a_deferred_bind() {
    // The finding this exists for: a shim that binds the daemon's port on its
    // way past dies of `EADDRINUSE` before it reaches the daemon. Driven
    // through the dispatch with no mode flag, and a client that hangs up at
    // once, so the session ends as soon as the shim has reached the daemon.
    let socket = temp_path("shim.sock");
    let upstream = hang_up_once(&socket);
    let called = Arc::new(AtomicBool::new(false));

    let outcome = server_with_tools().serve_daemon_for(
        ["prog"],
        DaemonOptions::new(&socket).listener_with(tripwire(&called)),
        ctx_factory(),
        gone_client,
    );
    upstream.join().unwrap();

    assert!(outcome.is_ok(), "{outcome:?}");
    assert!(
        !called.load(Ordering::SeqCst),
        "a shim must not bind the daemon's listeners"
    );

    let _ = std::fs::remove_file(&socket);
}

#[test]
fn test_the_shim_with_a_transform_never_calls_a_deferred_bind() {
    // The other arm of the shim dispatch.
    let socket = temp_path("tshim.sock");
    let upstream = hang_up_once(&socket);
    let called = Arc::new(AtomicBool::new(false));

    let outcome = server_with_tools().serve_daemon_for(
        ["prog"],
        DaemonOptions::new(&socket)
            .listener_with(tripwire(&called))
            .shim_transform(|_| Ok(())),
        ctx_factory(),
        gone_client,
    );
    upstream.join().unwrap();

    assert!(outcome.is_ok(), "{outcome:?}");
    assert!(!called.load(Ordering::SeqCst));

    let _ = std::fs::remove_file(&socket);
}

#[test]
fn test_the_remote_shim_never_calls_a_deferred_bind() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let acceptor = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        drop(stream);
    });
    let called = Arc::new(AtomicBool::new(false));

    let outcome = server_with_tools().serve_daemon_from(
        vec![
            "prog".into(),
            "--connect".into(),
            format!("127.0.0.1:{port}"),
        ],
        DaemonOptions::new(temp_path("unused.sock")).listener_with(tripwire(&called)),
        ctx_factory(),
    );
    acceptor.join().unwrap();

    assert!(outcome.is_ok(), "{outcome:?}");
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn test_foreground_calls_a_deferred_bind_once_and_serves_on_it() {
    let socket = temp_path("fg.sock");
    let calls = Arc::new(AtomicUsize::new(0));
    let (addr_tx, addr_rx) = std::sync::mpsc::channel::<SocketAddr>();

    let options = DaemonOptions::new(&socket)
        .idle_timeout(Duration::from_secs(30))
        .listener_with({
            let calls = calls.clone();
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
                let listener = TcpSocketListener::bind("127.0.0.1:0")?;
                addr_tx.send(listener.local_addr()).unwrap();
                Ok(listener)
            }
        });

    let counter = Arc::new(AtomicI64::new(0));
    let _daemon = {
        let counter = counter.clone();
        thread::spawn(move || {
            server_with_tools().serve_daemon_from(
                ["prog", FOREGROUND_FLAG],
                options,
                move |conn_id| Ctx {
                    conn_id: conn_id.to_string(),
                    counter: counter.clone(),
                },
            )
        })
    };

    let addr = addr_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("foreground mode must call the deferred bind");

    // Served on, alongside the Unix socket, by the one daemon.
    let mut over_tcp = connect_tcp(addr);
    initialize_over(&mut over_tcp);
    assert_eq!(call_tool_over(&mut over_tcp, 2, "increment"), "1");

    let mut over_unix = connect_unix(&socket);
    initialize(&mut over_unix, 1);
    assert_eq!(call_tool(&mut over_unix, 2, "increment"), "2");

    assert_eq!(calls.load(Ordering::SeqCst), 1, "bound exactly once");

    let _ = std::fs::remove_file(&socket);
}

/// Dispatch `options` in foreground mode, expecting it to return.
///
/// On a thread with a deadline, because the regression these guard against -
/// a failed bind that is swallowed - is a daemon that serves forever, and a
/// test that hangs is a worse report of that than one that fails.
fn foreground_within(options: DaemonOptions) -> Result<()> {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let outcome = server_with_tools().serve_daemon_from(
            ["prog", FOREGROUND_FLAG],
            options,
            ctx_factory(),
        );
        let _ = done_tx.send(outcome);
    });
    done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("the dispatch should have returned, not served")
}

#[test]
fn test_a_failed_deferred_bind_aborts_and_leaves_nothing_behind() {
    let base = temp_path("abort");
    let socket = base.join("server.sock");

    // An eager listener ahead of it, to show the failure takes that down too
    // rather than leaving its port held by a daemon that never ran.
    let eager = TcpSocketListener::bind("127.0.0.1:0").unwrap();
    let eager_addr = eager.local_addr();

    let outcome = foreground_within(DaemonOptions::new(&socket).listener(eager).listener_with(
        || -> Result<TcpSocketListener> { Err(McpError::Internal("port 7211 is in use".into())) },
    ));

    let Err(error) = outcome else {
        panic!("a daemon missing a listener must not serve");
    };
    assert!(matches!(error, McpError::Internal(_)), "{error:?}");
    assert_eq!(error.to_string(), "Internal error: port 7211 is in use");

    assert!(!socket.exists(), "no socket may be left behind");
    assert!(!crate::transport::pid_path_for(&socket).exists());
    assert!(
        TcpListener::bind(eager_addr).is_ok(),
        "the eager listener must have been released"
    );

    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn test_a_failed_bind_does_not_stop_the_next_attempt_from_serving() {
    // Nothing of the failed attempt - claim, socket, PID - is in the way of
    // a daemon started straight after it on the same path.
    let socket = temp_path("retry.sock");

    let failed =
        foreground_within(DaemonOptions::new(&socket).listener_with(
            || -> Result<TcpSocketListener> { Err(McpError::Internal("no".into())) },
        ));
    assert!(failed.is_err());

    let counter = Arc::new(AtomicI64::new(0));
    let _daemon = start_foreground(server_with_tools(), &socket, counter);
    let mut client = UnixTransport::connect(&socket).unwrap();
    initialize(&mut client, 1);
    assert_eq!(call_tool(&mut client, 2, "increment"), "1");

    let _ = std::fs::remove_file(&socket);
}

// ---- transports other than the Unix socket --------------------------------

fn connect_tcp(addr: SocketAddr) -> TcpTransport {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match TcpTransport::connect(addr) {
            Ok(t) => return t,
            Err(e) if Instant::now() >= deadline => panic!("could not reach {addr}: {e}"),
            Err(_) => thread::sleep(Duration::from_millis(10)),
        }
    }
}

fn connect_unix(socket: &Path) -> UnixTransport {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match UnixTransport::connect(socket) {
            Ok(t) => return t,
            Err(e) if Instant::now() >= deadline => {
                panic!("could not reach {}: {e}", socket.display())
            }
            Err(_) => thread::sleep(Duration::from_millis(10)),
        }
    }
}

fn initialize_over<T: Transport>(t: &mut T) {
    t.write(&JsonRpcMessage::request(
        1i64,
        "initialize",
        Some(serde_json::json!({
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": { "name": "test", "version": "1.0" }
        })),
    ))
    .unwrap();
    assert!(matches!(t.read().unwrap(), JsonRpcMessage::Response(_)));
}

fn call_tool_over<T: Transport>(t: &mut T, id: i64, name: &str) -> String {
    t.write(&JsonRpcMessage::request(
        id,
        "tools/call",
        Some(serde_json::json!({ "name": name, "arguments": {} })),
    ))
    .unwrap();
    loop {
        match t.read().unwrap() {
            JsonRpcMessage::Response(r) => {
                let result = r.result.unwrap_or_else(|| panic!("{name}: {:?}", r.error));
                return result["content"][0]["text"].as_str().unwrap().to_string();
            }
            JsonRpcMessage::Notification(_) => continue,
            other => panic!("expected a response to `{name}`, got {other:?}"),
        }
    }
}

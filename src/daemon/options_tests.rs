//! What [`DaemonOptions`] holds, and what it binds when it is handed over.

use super::*;
use crate::transport::daemon_state::describe;
use crate::transport::{TcpSocketListener, Transport};
use crate::types::McpError;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A listener that never accepts, named so the order can be read back.
struct Named(&'static str);

impl Listener for Named {
    fn accept(&self) -> io::Result<Box<dyn Transport>> {
        Err(io::Error::other("never accepts"))
    }
    fn wake(&self) -> io::Result<()> {
        Ok(())
    }
    fn describe(&self) -> String {
        self.0.to_string()
    }
}

/// A deferred bind that counts its calls and hands back `Named(name)`.
fn counted(
    name: &'static str,
    calls: &Arc<AtomicUsize>,
) -> impl FnOnce() -> Result<Named> + Send + 'static {
    let calls = calls.clone();
    move || {
        calls.fetch_add(1, Ordering::SeqCst);
        Ok(Named(name))
    }
}

#[test]
fn test_listeners_resolve_in_the_order_they_were_added() {
    // Eager and deferred interleaved: the deferred ones must not be gathered
    // up and bound after (or before) the rest.
    let calls = Arc::new(AtomicUsize::new(0));
    let options = DaemonOptions::new("/tmp/x.sock")
        .listener(Named("eager-1"))
        .listener_with(counted("deferred-1", &calls))
        .listener(Named("eager-2"))
        .listener_with(counted("deferred-2", &calls));

    let resolved = resolve(options.listeners).unwrap();

    assert_eq!(
        describe(&resolved),
        "eager-1, deferred-1, eager-2, deferred-2"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2, "each bind runs once");
}

#[test]
fn test_an_eager_listener_added_first_is_described_first() {
    let calls = Arc::new(AtomicUsize::new(0));
    let options = DaemonOptions::new("/tmp/x.sock")
        .listener(Named("eager"))
        .listener_with(counted("deferred", &calls));

    assert_eq!(
        describe(&resolve(options.listeners).unwrap()),
        "eager, deferred"
    );

    // And the other way round, so the test above is not passing on a rule
    // that puts eager listeners first.
    let options = DaemonOptions::new("/tmp/x.sock")
        .listener_with(counted("deferred", &calls))
        .listener(Named("eager"));

    assert_eq!(
        describe(&resolve(options.listeners).unwrap()),
        "deferred, eager"
    );
}

#[test]
fn test_building_options_never_binds() {
    // The whole point: options are built in every mode, so nothing about
    // building them - or dropping them, which is what a shim does - may run
    // the bind.
    let calls = Arc::new(AtomicUsize::new(0));
    let options = DaemonOptions::new("/tmp/x.sock")
        .listener_with(counted("deferred", &calls))
        .idle_timeout(Duration::from_secs(1));
    let _ = format!("{options:?}");
    drop(options);

    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn test_a_failed_bind_is_the_error_as_it_was_returned() {
    let options = DaemonOptions::new("/tmp/x.sock").listener_with(|| -> Result<Named> {
        Err(McpError::Internal("port 7211 is taken".into()))
    });

    let Err(error) = resolve(options.listeners) else {
        panic!("a bind that failed must fail the resolution");
    };
    assert!(matches!(error, McpError::Internal(_)), "{error:?}");
    assert_eq!(error.to_string(), "Internal error: port 7211 is taken");
}

#[test]
fn test_the_first_failed_bind_stops_the_rest() {
    // A daemon that is not going to serve has no business binding the
    // listeners after the one that failed.
    let calls = Arc::new(AtomicUsize::new(0));
    let options = DaemonOptions::new("/tmp/x.sock")
        .listener_with(counted("before", &calls))
        .listener_with(|| -> Result<Named> { Err(McpError::Internal("taken".into())) })
        .listener_with(counted("after", &calls));

    assert!(resolve(options.listeners).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1, "only `before` was bound");
}

#[test]
fn test_configure_reports_a_failed_bind() {
    // `resolve` is the mechanism; `configure` is what the dispatch calls.
    let options = DaemonOptions::new("/tmp/x.sock")
        .listener_with(|| -> Result<Named> { Err(McpError::Internal("taken".into())) });
    let daemon: UnixServer<()> = UnixServer::new(Default::default());

    let Err(error) = options.configure(daemon) else {
        panic!("configure must not hand back a daemon missing a listener");
    };
    assert!(error.to_string().contains("taken"), "{error}");
}

#[test]
fn test_a_real_tcp_bind_can_be_deferred() {
    // The case this exists for, with the crate's own listener and a port
    // that is genuinely in use.
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = held.local_addr().unwrap();

    let options =
        DaemonOptions::new("/tmp/x.sock").listener_with(move || TcpSocketListener::bind(addr));
    let Err(error) = resolve(options.listeners) else {
        panic!("binding a port that is held must fail");
    };
    assert!(
        error.to_string().contains("failed to bind a TCP listener"),
        "{error}"
    );

    drop(held);
    let options =
        DaemonOptions::new("/tmp/x.sock").listener_with(move || TcpSocketListener::bind(addr));
    let resolved = resolve(options.listeners).unwrap();
    assert_eq!(describe(&resolved), format!("tcp://{addr}"));
}

#[test]
fn test_options_are_still_send_and_sync() {
    // They were before a deferred bind - a `FnOnce + Send` - could be held,
    // and an application may well build them on one thread and serve on
    // another.
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<DaemonOptions>();
}

#[test]
fn test_debug_counts_both_kinds_of_listener() {
    let bare = format!("{:?}", DaemonOptions::new("/tmp/x.sock"));
    assert!(bare.contains("bound_listeners: 0"), "{bare}");
    assert!(bare.contains("deferred_listeners: 0"), "{bare}");
    assert!(bare.contains("listeners: []"), "{bare}");

    let calls = Arc::new(AtomicUsize::new(0));
    let mixed = format!(
        "{:?}",
        DaemonOptions::new("/tmp/x.sock")
            .listener(Named("eager"))
            .listener_with(counted("one", &calls))
            .listener_with(counted("two", &calls))
    );
    assert!(mixed.contains("bound_listeners: 1"), "{mixed}");
    assert!(mixed.contains("deferred_listeners: 2"), "{mixed}");
    // A bound listener can still say where it is; a deferred one cannot.
    assert!(mixed.contains(r#"listeners: ["eager"]"#), "{mixed}");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "Debug must not bind");
}

#[test]
fn test_debug_says_whether_a_shim_transform_is_installed() {
    let bare = format!("{:?}", DaemonOptions::new("/tmp/x.sock"));
    assert!(bare.contains("shim_transform: false"), "{bare}");

    let hooked = format!(
        "{:?}",
        DaemonOptions::new("/tmp/x.sock").shim_transform(|_| Ok(()))
    );
    assert!(hooked.contains("shim_transform: true"), "{hooked}");
}

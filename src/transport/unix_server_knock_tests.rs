//! A whole [`UnixServer`] closing its listeners while somebody else is still
//! knocking on them: whoever raised the shutdown, the daemon never knocks on
//! an address it has given back.

use super::drain_tests::{Gate, WATCH, gate};
use super::*;
use crate::transport::control::{StopOutcome, stop_daemon};
use crate::transport::{TcpSocketListener, Transport};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::time::Instant;

/// The name of the thread `run` serves on, so a listener can tell the
/// daemon's own knock from one made by whoever raised the shutdown.
const DAEMON: &str = "daemon-under-test";

/// A TCP listener whose first knock from anywhere but the daemon's own thread
/// waits on a gate: a raiser that has fallen behind in a slow `wake`.
struct Slow {
    inner: TcpSocketListener,
    gate: Arc<Gate>,
    held: AtomicBool,
}

impl Listener for Slow {
    fn accept(&self) -> io::Result<Box<dyn Transport>> {
        self.inner.accept()
    }

    fn wake(&self) -> io::Result<()> {
        let from_daemon = thread::current().name() == Some(DAEMON);
        if !from_daemon && !self.held.swap(true, Ordering::SeqCst) {
            self.gate.pass();
        }
        self.inner.wake()
    }

    fn describe(&self) -> String {
        "slow://test".to_string()
    }

    fn close(&self) {
        self.inner.close();
    }
}

/// A listener written the way the [`Listener`] docs describe: the socket in a
/// `Mutex<Option<_>>`, dropped in `close`, and a `wake` that connects to its
/// address without asking whether it still owns it.
struct Handwritten {
    socket: Mutex<Option<TcpListener>>,
    addr: SocketAddr,
    closed: Mutex<Sender<()>>,
    /// Knocks that arrived once the socket was gone.
    late: Arc<AtomicUsize>,
}

impl Listener for Handwritten {
    fn accept(&self) -> io::Result<Box<dyn Transport>> {
        let socket = match self.socket.lock().unwrap().as_ref() {
            Some(socket) => socket.try_clone()?,
            None => return Err(io::Error::from(io::ErrorKind::NotConnected)),
        };
        let (stream, _) = socket.accept()?;
        Ok(Box::new(crate::transport::StreamTransport::new(stream)))
    }

    fn wake(&self) -> io::Result<()> {
        if self.socket.lock().unwrap().is_none() {
            self.late.fetch_add(1, Ordering::SeqCst);
        }
        TcpStream::connect_timeout(&self.addr, Duration::from_secs(1)).map(|_| ())
    }

    fn describe(&self) -> String {
        format!("handwritten://{}", self.addr)
    }

    fn close(&self) {
        drop(self.socket.lock().unwrap().take());
        let _ = self.closed.lock().unwrap().send(());
    }
}

#[test]
fn a_listener_is_not_closed_while_a_stop_is_still_knocking_on_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");

    let (gate, knock) = gate();
    let slow = Slow {
        inner: TcpSocketListener::bind("127.0.0.1:0").unwrap(),
        gate,
        held: AtomicBool::new(false),
    };
    let bound = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = bound.local_addr().unwrap();
    let (closed_tx, closed) = channel();
    let late = Arc::new(AtomicUsize::new(0));
    let handwritten = Handwritten {
        socket: Mutex::new(Some(bound)),
        addr,
        closed: Mutex::new(closed_tx),
        late: late.clone(),
    };

    let path = socket.clone();
    let daemon = thread::Builder::new()
        .name(DAEMON.to_string())
        .spawn(move || {
            UnixServer::new(ServerConfig::default())
                .listener(slow)
                .listener(handwritten)
                .serve(&path, |_| ())
        })
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while UnixStream::connect(&socket).is_err() {
        assert!(Instant::now() < deadline, "the daemon never came up");
        thread::sleep(Duration::from_millis(10));
    }

    // The thread answering the stop raises the flag and knocks on every
    // listener in turn - and falls behind in the first extra one.
    let stopping = {
        let path = socket.clone();
        thread::spawn(move || stop_daemon(&path))
    };
    knock.wait_entered();

    // Its knock on the hand-written listener is still to come. If the daemon
    // closes that listener now, a successor can take the port first.
    let closed_early = closed.recv_timeout(WATCH).is_ok();
    let successor = closed_early.then(|| TcpListener::bind(addr).unwrap());

    knock.open.send(()).unwrap();
    assert!(matches!(
        stopping.join().unwrap(),
        Ok(StopOutcome::Stopped { .. })
    ));
    if !closed_early {
        closed
            .recv_timeout(Duration::from_secs(20))
            .expect("released: the hand-written listener is closed");
    }
    let successor = successor.unwrap_or_else(|| TcpListener::bind(addr).expect("its port is free"));

    successor.set_nonblocking(true).unwrap();
    assert!(
        matches!(successor.accept(), Err(e) if e.kind() == io::ErrorKind::WouldBlock),
        "the old daemon knocked on its successor's port"
    );
    assert_eq!(late.load(Ordering::SeqCst), 0, "woken after it was closed");
    assert!(!closed_early, "closed while a knock was still under way");
    daemon.join().unwrap().unwrap();
}

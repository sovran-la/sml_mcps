//! [`Listener::close`]: what a draining daemon does to each listener when it
//! releases its socket path.

use super::*;
use crate::types::JsonRpcMessage;
use std::io::Read;
use std::os::unix::net::UnixStream;

#[test]
fn a_closed_tcp_listener_gives_its_port_back() {
    let listener = TcpSocketListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr();
    assert!(
        TcpListener::bind(addr).is_err(),
        "premise: the port is held while the listener is open"
    );

    listener.close();

    TcpListener::bind(addr).expect("a successor can bind the port at once");
}

#[test]
fn a_closed_tcp_listener_accepts_nothing_and_wakes_nobody() {
    let listener = TcpSocketListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr();
    listener.close();

    let accepted = listener.accept().map(|_| ()).unwrap_err();
    assert_eq!(accepted.kind(), io::ErrorKind::NotConnected);

    // The port may already be a successor's: a wake must not connect to it.
    let successor = TcpListener::bind(addr).unwrap();
    successor.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.wake().unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    assert!(
        successor.accept().is_err(),
        "nothing knocked on the successor's port"
    );
}

#[test]
fn closing_twice_is_harmless() {
    let listener = TcpSocketListener::bind("127.0.0.1:0").unwrap();
    listener.close();
    listener.close();

    let path = temp_socket_path("close_twice");
    let unix = UnixSocketListener::new(UnixListener::bind(&path).unwrap(), &path);
    unix.close();
    unix.close();
    let _ = std::fs::remove_file(&path);
}

#[test]
fn a_tcp_listener_still_accepts_until_it_is_closed() {
    // The descriptor `accept` works on is a duplicate; the listener itself
    // must still be the one listening.
    let listener = TcpSocketListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr();
    for id in 1..=2i64 {
        let client = std::thread::spawn(move || {
            let mut client = TcpTransport::connect(addr).unwrap();
            client
                .write(&JsonRpcMessage::request(id, "ping", None))
                .unwrap();
        });
        let mut accepted = listener.accept().unwrap();
        assert_eq!(
            accepted.read().unwrap(),
            JsonRpcMessage::request(id, "ping", None)
        );
        client.join().unwrap();
    }
}

#[test]
fn closing_the_unix_listener_turns_away_its_backlog() {
    let path = temp_socket_path("backlog");
    let listener = UnixSocketListener::new(UnixListener::bind(&path).unwrap(), &path);

    // Connected, never accepted: waiting in the backlog.
    let mut waiting = UnixStream::connect(&path).unwrap();
    // Before the close: macOS refuses a timeout on a socket whose peer has
    // gone, which is the very thing this test is about to arrange.
    waiting
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    listener.close();

    let mut byte = [0u8; 1];
    match waiting.read(&mut byte) {
        Ok(0) => {}
        Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {}
        other => panic!("a backlogged client must be told at once, got {other:?}"),
    }
}

#[test]
fn a_closed_unix_listener_cannot_be_reached_even_through_another_link() {
    // The socket file is unlinked before the close, but a second name for the
    // same socket still reaches it - and so would a client that resolved the
    // path a moment earlier. A closed listener has to refuse those too.
    let path = temp_socket_path("linked");
    let alias = temp_socket_path("alias");
    let listener = UnixSocketListener::new(UnixListener::bind(&path).unwrap(), &path);
    std::fs::hard_link(&path, &alias).unwrap();
    UnixStream::connect(&alias).expect("premise: the alias reaches the listener");

    std::fs::remove_file(&path).unwrap();
    listener.close();

    assert!(
        UnixStream::connect(&alias).is_err(),
        "a closed listener must not take connections"
    );
    assert_eq!(
        listener.wake().unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    let _ = std::fs::remove_file(&alias);
}

#[test]
fn a_hand_written_listener_need_not_implement_close() {
    // The default is a no-op, so listeners written before `close` existed
    // keep compiling and behave as they did: the address is held until exit.
    struct Plain(TcpListener);
    impl Listener for Plain {
        fn accept(&self) -> io::Result<Box<dyn Transport>> {
            let (stream, _) = self.0.accept()?;
            Ok(Box::new(
                TcpTransport::try_from_stream(stream).map_err(io::Error::other)?,
            ))
        }
        fn wake(&self) -> io::Result<()> {
            TcpStream::connect(self.0.local_addr()?).map(|_| ())
        }
        fn describe(&self) -> String {
            "plain".into()
        }
    }

    let plain = Plain(TcpListener::bind("127.0.0.1:0").unwrap());
    let addr = plain.0.local_addr().unwrap();
    plain.close();
    assert!(
        TcpListener::bind(addr).is_err(),
        "still held: close did nothing"
    );
    plain.wake().expect("and still listening");
}

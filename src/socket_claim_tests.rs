//! The claim against the processes this one starts.
//!
//! A child shares every open file description of its parent's from its fork
//! until its `exec`, close-on-exec or not. These tests stop a child in that
//! window on purpose, so they run [`alone`]: the child holds a copy of every
//! descriptor in the process, and other tests' sockets are none of its
//! business.

use super::*;
use crate::transport::alone::alone;
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command};
use std::thread::{self, JoinHandle};

/// A child of this process, stopped after its fork and before its `exec`.
///
/// Dropping it lets the child go on to `exec` (`true`, which exits) and reaps
/// it.
pub(crate) struct ForkedChild {
    go: UnixStream,
    spawner: Option<JoinHandle<Child>>,
}

/// Fork a child and hold it short of its `exec`, the moment it still shares
/// every open file description of this process's.
pub(crate) fn fork_and_hold() -> ForkedChild {
    let (mut parent_end, child_end) = UnixStream::pair().unwrap();
    let parent_fd = parent_end.as_raw_fd();
    let child_fd = child_end.as_raw_fd();

    let spawner = thread::spawn(move || {
        let mut command = Command::new("true");
        // SAFETY: the closure only calls `close`, `write` and `read`, which
        // are async-signal-safe, on descriptors the child inherited.
        unsafe {
            command.pre_exec(move || {
                // Without its own copy of the parent's end, a parent that dies
                // reads as EOF here and the child gives up rather than waiting
                // forever.
                libc::close(parent_fd);
                let mut byte = [1u8];
                if libc::write(child_fd, byte.as_ptr().cast(), 1) != 1
                    || libc::read(child_fd, byte.as_mut_ptr().cast(), 1) != 1
                {
                    return Err(std::io::Error::other("the parent went away"));
                }
                Ok(())
            });
        }
        let child = command.spawn().unwrap();
        drop(child_end);
        child
    });

    // The child has forked once it says so.
    let mut forked = [0u8];
    parent_end.read_exact(&mut forked).unwrap();
    ForkedChild {
        go: parent_end,
        spawner: Some(spawner),
    }
}

impl Drop for ForkedChild {
    fn drop(&mut self) {
        let _ = self.go.write_all(&[1]);
        if let Some(spawner) = self.spawner.take()
            && let Ok(mut child) = spawner.join()
        {
            let _ = child.wait();
        }
    }
}

#[test]
fn a_dropped_claim_is_free_while_a_child_is_between_fork_and_exec() {
    // The child holds a copy of the claim's descriptor until it execs. The
    // claim is still released the moment it is dropped: a successor told the
    // path is free must find it free.
    alone(
        module_path!(),
        "a_dropped_claim_is_free_while_a_child_is_between_fork_and_exec",
        || {
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("server.sock");
            let claim = SocketLock::acquire(&sock).unwrap().expect("first taker");
            let child = fork_and_hold();

            drop(claim);
            assert!(
                SocketLock::acquire(&sock).unwrap().is_some(),
                "a dropped claim must not outlive its holder in a child"
            );
            drop(child);
        },
    );
}

#[test]
fn a_held_claim_still_excludes_while_a_child_is_between_fork_and_exec() {
    // The other half: the child's copy is not a release either. While the
    // claim is held, nobody else gets it, with or without the child.
    alone(
        module_path!(),
        "a_held_claim_still_excludes_while_a_child_is_between_fork_and_exec",
        || {
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("server.sock");
            let claim = SocketLock::acquire(&sock).unwrap().expect("first taker");
            let child = fork_and_hold();
            assert!(SocketLock::acquire(&sock).unwrap().is_none());
            drop(child);
            assert!(SocketLock::acquire(&sock).unwrap().is_none());
            drop(claim);
            assert!(SocketLock::acquire(&sock).unwrap().is_some());
        },
    );
}

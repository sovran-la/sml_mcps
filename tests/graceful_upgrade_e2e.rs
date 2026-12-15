//! A shim meeting a daemon from another binary, through real processes: copies
//! of the `graceful_upgrade` example, each its own file.
//!
//! What is verified here:
//! - a binary replaced on disk (a new file at the same path, as an installer
//!   leaves it) gets its daemon replaced by the next shim, and the sessions
//!   on the old daemon carry on, state and all, on the new one.
//! - a newer build at another path supersedes the daemon; an older one does
//!   not, so two builds side by side cannot take turns replacing each other.
//! - a binary reached through a symlink and through its real path is one
//!   binary: the daemon is not replaced (Homebrew's opt and Cellar paths).

#![cfg(unix)]

mod upgrade_support;

use std::fs;
use std::time::{Duration, SystemTime};
use upgrade_support::*;

/// Give `binary` a modification time `age` before `now`.
fn backdate(binary: &std::path::Path, now: SystemTime, age: Duration) {
    let file = fs::File::options().write(true).open(binary).unwrap();
    file.set_modified(now - age).unwrap();
}

#[test]
fn a_replaced_binary_replaces_its_daemon_and_the_sessions_carry_on() {
    let mut scene = Scene::new();
    let app = scene.copy_binary("app");

    let mut before = Shim::connected(&app, &scene);
    let first = before.text(2, "increment");
    let old = scene.daemon_pid();
    assert_eq!(first, format!("counter = 1 (pid {old})"));

    // The upgrade: a new file where the old one was.
    scene.copy_binary("app");

    let mut after = Shim::connected(&app, &scene);
    let second = after.text(2, "increment");
    let new = pid_in(&second);
    assert_ne!(new, old, "the out-of-date daemon was replaced");
    assert_eq!(
        second,
        format!("counter = 2 (pid {new})"),
        "and its state handed over"
    );
    wait_for_exit(old);

    // The session that started on the old daemon is on the new one now.
    before.notification("notifications/tools/list_changed");
    assert_eq!(
        before.text(3, "increment"),
        format!("counter = 3 (pid {new})")
    );
    assert_eq!(scene.daemon_pid(), new);
}

#[test]
fn a_newer_build_supersedes_the_daemon_and_an_older_one_does_not() {
    let mut scene = Scene::new();
    let older = scene.copy_binary("older");
    let newer = scene.copy_binary("newer");
    let now = SystemTime::now();
    backdate(&older, now, Duration::from_secs(7200));
    backdate(&newer, now, Duration::from_secs(3600));

    let mut a = Shim::connected(&older, &scene);
    a.text(2, "whoami");
    let from_older = scene.daemon_pid();

    let mut b = Shim::connected(&newer, &scene);
    let from_newer = pid_in(&b.text(2, "whoami"));
    assert_ne!(from_newer, from_older, "the newer build took over");
    wait_for_exit(from_older);

    // The older build joins the newer daemon rather than taking it back.
    let mut c = Shim::connected(&older, &scene);
    assert_eq!(pid_in(&c.text(2, "whoami")), from_newer);
    assert!(alive(from_newer));

    // And the session the older build started is on the newer daemon too.
    a.notification("notifications/tools/list_changed");
    assert_eq!(pid_in(&a.text(3, "whoami")), from_newer);
    assert_eq!(scene.daemon_pid(), from_newer);
}

#[test]
fn a_symlink_and_its_target_are_one_binary() {
    let mut scene = Scene::new();
    let real = scene.copy_binary("real");
    let link = scene.dir.join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();

    let mut via_link = Shim::connected(&link, &scene);
    via_link.text(2, "whoami");
    let daemon = scene.daemon_pid();

    let mut via_real = Shim::connected(&real, &scene);
    assert_eq!(pid_in(&via_real.text(2, "whoami")), daemon);
    let mut via_link_again = Shim::connected(&link, &scene);
    assert_eq!(pid_in(&via_link_again.text(2, "whoami")), daemon);

    assert!(alive(daemon));
    assert_eq!(pid_in(&via_link.text(3, "whoami")), daemon);
}

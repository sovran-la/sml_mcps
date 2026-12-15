use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};

fn file(ino: u64, mtime_ns: i128) -> FileIdentity {
    FileIdentity {
        dev: 1,
        ino,
        size: 100,
        mtime_ns,
    }
}

fn daemon(started: Option<FileIdentity>) -> DaemonIdentity {
    DaemonIdentity {
        pid: 42,
        version: "1.0.0".into(),
        sml_mcps: "0.7.6".into(),
        exe: PathBuf::from("/opt/app/bin/app"),
        file: started,
    }
}

//
// judge
//

#[test]
fn a_daemon_whose_binary_is_untouched_and_is_the_shims_is_current() {
    let started = file(7, 1_000);
    assert_eq!(
        judge(
            &daemon(Some(started.clone())),
            Some(&started),
            Some(&started)
        ),
        Verdict::Current
    );
}

#[test]
fn a_daemon_whose_binary_was_replaced_on_disk_is_replaced() {
    // cargo install, a rebuild: a new file at the same path.
    let started = file(7, 1_000);
    let now = file(8, 2_000);
    assert_eq!(
        judge(&daemon(Some(started)), Some(&now), Some(&now)),
        Verdict::Replaced
    );
}

#[test]
fn a_binary_rewritten_in_place_is_replaced_too() {
    // Same inode, new contents: the size or the mtime moved.
    let started = file(7, 1_000);
    let rewritten = FileIdentity {
        size: 200,
        ..started.clone()
    };
    assert_eq!(
        judge(&daemon(Some(started)), Some(&rewritten), None),
        Verdict::Replaced
    );
}

#[test]
fn a_daemon_whose_binary_is_gone_is_replaced() {
    // brew upgrade deleting the old keg.
    assert_eq!(
        judge(&daemon(Some(file(7, 1_000))), None, Some(&file(9, 3_000))),
        Verdict::Replaced
    );
}

#[test]
fn a_newer_different_binary_supersedes_the_daemon() {
    let started = file(7, 1_000);
    assert_eq!(
        judge(
            &daemon(Some(started.clone())),
            Some(&started),
            Some(&file(9, 2_000))
        ),
        Verdict::Superseded
    );
}

#[test]
fn an_older_different_binary_leaves_the_daemon_alone() {
    // The tiebreak: two builds configured on one socket must not replace each
    // other on every session. The older one's shims use the newer daemon.
    let started = file(7, 2_000);
    assert_eq!(
        judge(
            &daemon(Some(started.clone())),
            Some(&started),
            Some(&file(9, 1_000))
        ),
        Verdict::Current
    );
}

#[test]
fn an_unknown_starting_file_or_target_never_condemns_a_daemon() {
    assert_eq!(
        judge(&daemon(None), None, Some(&file(9, 9_000))),
        Verdict::Current,
        "a daemon that could not stat itself has nothing to compare"
    );
    let started = file(7, 1_000);
    assert_eq!(
        judge(&daemon(Some(started.clone())), Some(&started), None),
        Verdict::Current,
        "a shim that cannot find its own binary cannot say it is newer"
    );
}

//
// The record on disk
//

#[test]
fn the_record_round_trips_and_is_private() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.identity");
    let me = DaemonIdentity::current("2.3.4");

    me.write(&path).unwrap();

    assert_eq!(DaemonIdentity::read(&path), Some(me.clone()));
    assert_eq!(me.pid, std::process::id());
    assert_eq!(me.version, "2.3.4");
    assert_eq!(me.sml_mcps, env!("CARGO_PKG_VERSION"));
    assert!(me.file.is_some(), "the test binary can stat itself");
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[test]
fn a_missing_or_garbled_record_reads_as_none() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.identity");
    assert_eq!(DaemonIdentity::read(&path), None);

    std::fs::write(&path, "not json").unwrap();
    assert_eq!(DaemonIdentity::read(&path), None);
}

#[test]
fn the_identity_path_sits_beside_the_pid_and_lock_files() {
    assert_eq!(
        identity_path_for(Path::new("/run/app/server.sock")),
        PathBuf::from("/run/app/server.identity")
    );
    assert_eq!(
        identity_path_for(Path::new("/run/app/server")),
        PathBuf::from("/run/app/server.identity")
    );
}

//
// Files
//

#[test]
fn two_links_to_one_file_are_one_identity() {
    // Homebrew's opt/ and Cellar/ paths, or bin/ and the real file: shims
    // launched through either must agree, or they would replace each other.
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    std::fs::write(&real, "binary").unwrap();
    let link = dir.path().join("link");
    symlink(&real, &link).unwrap();

    assert_eq!(FileIdentity::of(&real), FileIdentity::of(&link));
    assert!(FileIdentity::of(&dir.path().join("absent")).is_none());
}

#[test]
fn a_copy_is_a_different_file() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    std::fs::write(&a, "binary").unwrap();
    let b = dir.path().join("b");
    std::fs::copy(&a, &b).unwrap();

    assert_ne!(FileIdentity::of(&a), FileIdentity::of(&b));
}

#[test]
fn a_program_with_a_slash_is_taken_as_a_path() {
    assert_eq!(
        resolve_program_in("./bin/app", None),
        Some(PathBuf::from("./bin/app"))
    );
    assert_eq!(resolve_program_in("", None), None);
}

#[test]
fn a_bare_program_name_is_found_on_path_like_exec_would() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first");
    let second = dir.path().join("second");
    std::fs::create_dir(&first).unwrap();
    std::fs::create_dir(&second).unwrap();

    // Not executable in the first directory, executable in the second.
    std::fs::write(first.join("app"), "x").unwrap();
    std::fs::write(second.join("app"), "x").unwrap();
    std::fs::set_permissions(second.join("app"), std::fs::Permissions::from_mode(0o755)).unwrap();

    let path = std::env::join_paths([&first, &second]).unwrap();
    assert_eq!(
        resolve_program_in("app", Some(path.clone())),
        Some(second.join("app"))
    );
    assert_eq!(resolve_program_in("missing", Some(path)), None);
    assert_eq!(resolve_program_in("app", None), None);
}

#[test]
fn a_socket_with_no_record_has_nothing_to_assess() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(assess(&dir.path().join("server.sock"), "/bin/sh"), None);
}

#[test]
fn assess_reads_the_record_and_both_files() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("server.sock");
    let old = dir.path().join("old");
    std::fs::write(&old, "v1").unwrap();

    let record = DaemonIdentity {
        exe: old.clone(),
        file: FileIdentity::of(&old),
        ..DaemonIdentity::current("1")
    };
    record.write(&identity_path_for(&socket)).unwrap();

    let same = old.to_str().unwrap();
    assert_eq!(
        assess(&socket, same),
        Some((Verdict::Current, record.pid)),
        "the verdict, and the daemon it is about"
    );

    // Replace the daemon's file the way an installer does: a new inode.
    let staged = dir.path().join("staged");
    std::fs::write(&staged, "v2, longer").unwrap();
    std::fs::rename(&staged, &old).unwrap();
    assert_eq!(assess(&socket, same), Some((Verdict::Replaced, record.pid)));
}

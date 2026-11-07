//! The `argv` parser both the dispatch and [`launch_mode_from`] use.

use super::*;

// ---- mode dispatch ---------------------------------------------------

#[test]
fn test_daemon_flag_selects_daemon_mode() {
    assert_eq!(mode_from_args(["prog", "--daemon"]), Mode::Daemon);
}

#[test]
fn test_foreground_flag_selects_foreground_mode() {
    assert_eq!(mode_from_args(["prog", "--foreground"]), Mode::Foreground);
}

#[test]
fn test_no_mode_flag_is_the_shim() {
    // What an MCP client launches: the bare binary, or one carrying only a
    // socket path.
    assert_eq!(mode_from_args(["prog"]), Mode::Shim);
    assert_eq!(
        mode_from_args(["prog", "--socket", "/tmp/x.sock"]),
        Mode::Shim
    );
    assert_eq!(mode_from_args(Vec::<String>::new()), Mode::Shim);
}

#[test]
fn test_a_mode_flag_is_found_anywhere_in_the_command_line() {
    assert_eq!(
        mode_from_args(["prog", "--socket", "/tmp/x.sock", "--daemon"]),
        Mode::Daemon
    );
    assert_eq!(
        mode_from_args(["prog", "-v", "--foreground", "--socket", "/tmp/x.sock"]),
        Mode::Foreground
    );
}

#[test]
fn test_the_first_mode_flag_decides() {
    // Both present is a contradiction; resolving it by position is at least
    // something a user can predict.
    assert_eq!(
        mode_from_args(["prog", "--daemon", "--foreground"]),
        Mode::Daemon
    );
    assert_eq!(
        mode_from_args(["prog", "--foreground", "--daemon"]),
        Mode::Foreground
    );
}

#[test]
fn test_the_program_name_is_not_a_mode_flag() {
    // argv[0] is what the caller was invoked *as*. A binary that happens to
    // be named `--daemon` is still being asked to be a shim.
    assert_eq!(mode_from_args(["--daemon"]), Mode::Shim);
    assert_eq!(mode_from_args(["--foreground"]), Mode::Shim);
}

#[test]
fn test_only_the_exact_flag_counts() {
    // Near-misses stay the shim rather than silently daemonizing: an
    // MCP client launching `prog --daemonize` gets a proxy, not a server
    // holding its stdout.
    for near_miss in [
        "--daemon=true",
        "--daemonize",
        "-daemon",
        "daemon",
        "--DAEMON",
        "--foregrounded",
        " --daemon",
    ] {
        assert_eq!(
            mode_from_args(["prog", near_miss]),
            Mode::Shim,
            "`{near_miss}` should not select a mode"
        );
    }
}

// ---- remote mode dispatch --------------------------------------------

/// The address `--connect` was given, if the line selected remote mode.
fn remote(mode: Result<Mode>) -> String {
    match mode {
        Ok(Mode::Remote(addr)) => addr.to_string(),
        other => panic!("expected remote mode, got {other:?}"),
    }
}

#[test]
fn test_connect_selects_remote_mode() {
    assert_eq!(
        remote(parse_mode(["prog", "--connect", "jetson-memory:7211"])),
        "jetson-memory:7211"
    );
    assert_eq!(
        remote(parse_mode(["prog", "--connect=127.0.0.1:7211"])),
        "127.0.0.1:7211"
    );
    // Anywhere in the line, like the other flags - and with the `serve`
    // an installed CLI entry puts in front of it.
    assert_eq!(
        remote(parse_mode(["prog", "serve", "--connect", "h:1"])),
        "h:1"
    );
}

#[test]
fn test_without_connect_the_local_modes_are_unchanged() {
    assert_eq!(parse_mode(["prog", "--daemon"]).unwrap(), Mode::Daemon);
    assert_eq!(
        parse_mode(["prog", "--foreground"]).unwrap(),
        Mode::Foreground
    );
    assert_eq!(parse_mode(["prog"]).unwrap(), Mode::Shim);
    assert_eq!(
        parse_mode(["prog", "--socket", "/tmp/x.sock"]).unwrap(),
        Mode::Shim
    );
    assert_eq!(parse_mode(Vec::<String>::new()).unwrap(), Mode::Shim);
}

#[test]
fn test_connect_without_a_value_is_an_error() {
    let err = parse_mode(["prog", "--connect"]).unwrap_err();
    assert!(matches!(err, McpError::InvalidParams(_)), "{err:?}");
    assert!(err.to_string().contains("needs a host:port"), "{err}");

    let err = parse_mode(["prog", "--connect", "jetson-memory"]).unwrap_err();
    assert!(err.to_string().contains("not a host:port"), "{err}");
}

#[test]
fn test_connect_with_daemon_is_an_error() {
    for line in [
        vec!["prog", "--connect", "h:1", "--daemon"],
        vec!["prog", "--daemon", "--connect", "h:1"],
        vec!["prog", "--daemon", "--connect=h:1"],
    ] {
        let err = parse_mode(line.clone()).unwrap_err();
        assert!(
            matches!(err, McpError::InvalidParams(_)),
            "{line:?}: {err:?}"
        );
        let text = err.to_string();
        assert!(text.contains("`--connect`"), "{line:?}: {text}");
        assert!(text.contains("`--daemon`"), "{line:?}: {text}");
    }
}

#[test]
fn test_connect_with_foreground_is_an_error() {
    for line in [
        vec!["prog", "--connect", "h:1", "--foreground"],
        vec!["prog", "--foreground", "--connect", "h:1"],
    ] {
        let err = parse_mode(line.clone()).unwrap_err();
        assert!(
            matches!(err, McpError::InvalidParams(_)),
            "{line:?}: {err:?}"
        );
        assert!(
            err.to_string().contains("`--foreground`"),
            "{line:?}: {err}"
        );
    }
}

#[test]
fn test_connect_with_socket_is_an_error() {
    // A remote shim promises never to touch a socket path; being handed
    // one is a contradiction, not a hint.
    for line in [
        vec!["prog", "--connect", "h:1", "--socket", "/tmp/x.sock"],
        vec!["prog", "--socket", "/tmp/x.sock", "--connect", "h:1"],
        vec!["prog", "--socket=/tmp/x.sock", "--connect", "h:1"],
    ] {
        let err = parse_mode(line.clone()).unwrap_err();
        assert!(
            matches!(err, McpError::InvalidParams(_)),
            "{line:?}: {err:?}"
        );
        assert!(err.to_string().contains("`--socket`"), "{line:?}: {err}");
    }
}

#[test]
fn test_the_program_name_is_not_a_connect_flag() {
    // A binary named `--connect` followed by an argument that happens to
    // look like an address is still a local shim.
    assert_eq!(parse_mode(["--connect", "h:1"]).unwrap(), Mode::Shim);
}

// ---- the public question -------------------------------------------------

/// Every command line the tests above settle, good and bad.
fn every_case() -> Vec<Vec<&'static str>> {
    let mut lines: Vec<Vec<&'static str>> = vec![
        vec![],
        vec!["prog"],
        vec!["prog", "--daemon"],
        vec!["prog", "--foreground"],
        vec!["prog", "--socket", "/tmp/x.sock"],
        vec!["prog", "--socket", "/tmp/x.sock", "--daemon"],
        vec!["prog", "-v", "--foreground", "--socket", "/tmp/x.sock"],
        vec!["prog", "--daemon", "--foreground"],
        vec!["prog", "--foreground", "--daemon"],
        vec!["--daemon"],
        vec!["--foreground"],
        vec!["prog", "--connect", "jetson-memory:7211"],
        vec!["prog", "--connect=127.0.0.1:7211"],
        vec!["prog", "serve", "--connect", "h:1"],
        vec!["prog", "--connect"],
        vec!["prog", "--connect", "jetson-memory"],
        vec!["prog", "--connect", "h:1", "--daemon"],
        vec!["prog", "--daemon", "--connect", "h:1"],
        vec!["prog", "--daemon", "--connect=h:1"],
        vec!["prog", "--connect", "h:1", "--foreground"],
        vec!["prog", "--foreground", "--connect", "h:1"],
        vec!["prog", "--connect", "h:1", "--socket", "/tmp/x.sock"],
        vec!["prog", "--socket", "/tmp/x.sock", "--connect", "h:1"],
        vec!["prog", "--socket=/tmp/x.sock", "--connect", "h:1"],
        vec!["--connect", "h:1"],
    ];
    for near_miss in [
        "--daemon=true",
        "--daemonize",
        "-daemon",
        "daemon",
        "--DAEMON",
        "--foregrounded",
        " --daemon",
    ] {
        lines.push(vec!["prog", near_miss]);
    }
    lines
}

#[test]
fn test_the_public_answer_is_the_dispatch_s_answer() {
    // Not a second parser that happens to agree today: `launch_mode_from`
    // must say what `serve_daemon_from` acts on, error for error.
    for line in every_case() {
        let private = parse_mode(line.clone());
        let public = launch_mode_from(line.clone());
        match (private, public) {
            (Ok(mode), Ok(launch)) => assert_eq!(LaunchMode::from(mode), launch, "{line:?}"),
            (Err(a), Err(b)) => {
                assert!(matches!(b, McpError::InvalidParams(_)), "{line:?}: {b:?}");
                assert_eq!(a.to_string(), b.to_string(), "{line:?}");
            }
            (a, b) => panic!("{line:?}: dispatch says {a:?}, launch_mode_from says {b:?}"),
        }
    }
}

#[test]
fn test_launch_mode_from_names_all_four_modes() {
    assert_eq!(
        launch_mode_from(["prog", "--daemon"]).unwrap(),
        LaunchMode::Daemon
    );
    assert_eq!(
        launch_mode_from(["prog", "--foreground"]).unwrap(),
        LaunchMode::Foreground
    );
    assert_eq!(launch_mode_from(["prog"]).unwrap(), LaunchMode::Shim);
    assert_eq!(
        launch_mode_from(["prog", "--connect", "jetson-memory:7211"]).unwrap(),
        LaunchMode::Remote("jetson-memory:7211".to_string())
    );
    assert_eq!(
        launch_mode_from(["prog", "--connect=127.0.0.1:7211"]).unwrap(),
        LaunchMode::Remote("127.0.0.1:7211".to_string())
    );
}

#[test]
fn test_launch_mode_from_refuses_what_the_dispatch_refuses() {
    for (line, names) in [
        (vec!["prog", "--connect"], "needs a host:port"),
        (
            vec!["prog", "--connect", "jetson-memory"],
            "not a host:port",
        ),
        (vec!["prog", "--connect", "h:1", "--daemon"], "`--daemon`"),
        (
            vec!["prog", "--foreground", "--connect", "h:1"],
            "`--foreground`",
        ),
        (
            vec!["prog", "--socket=/tmp/x.sock", "--connect", "h:1"],
            "`--socket`",
        ),
    ] {
        let err = launch_mode_from(line.clone()).unwrap_err();
        assert!(
            matches!(err, McpError::InvalidParams(_)),
            "{line:?}: {err:?}"
        );
        assert!(err.to_string().contains(names), "{line:?}: {err}");
    }
}

#[test]
fn test_launch_mode_reads_this_process_s_argv() {
    // Whatever the harness was launched with, `launch_mode` must answer for
    // it exactly as `launch_mode_from` does over the same argv.
    let expected = launch_mode_from(std::env::args());
    assert_eq!(launch_mode().ok(), expected.ok());
}

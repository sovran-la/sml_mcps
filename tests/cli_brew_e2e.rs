//! End-to-end test of the Homebrew `opt` rewrite, through a real binary.
//!
//! The mapping from a `Cellar` path to its `opt` path is unit-tested in
//! `src/cli/install/command_path/`, but those tests run from a test binary that
//! is not in a Cellar, so they cannot show that `install` uses it. Here the
//! `cli` example is copied into a Homebrew-shaped tree and run from its
//! versioned Cellar path, the path Linux reports for a binary launched through
//! any of Homebrew's links. What gets written is the path the running process
//! itself computed.

#![cfg(all(unix, feature = "cli"))]

mod common;

use common::{ENTRY_NAME, EXAMPLE_BINARY, code, home_with_clients, json_at, stderr, stdout};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// A Homebrew prefix holding the example as formula `cli`, version `1.0`.
struct Prefix {
    /// Keeps the tree alive for the length of the test.
    _dir: tempfile::TempDir,
    /// `<prefix>/Cellar/cli/1.0/bin/cli`, where the real file is.
    cellar: PathBuf,
    /// `<prefix>/opt/cli/bin/cli`, the path that survives `brew upgrade`.
    opt: PathBuf,
    /// `<prefix>/opt/cli`, the link Homebrew points at the current version.
    opt_link: PathBuf,
}

/// A prefix with the example installed and `opt/cli -> ../Cellar/cli/1.0`.
///
/// The prefix is canonical, because Linux reports a running binary's path with
/// every link resolved and macOS keeps `/var` where the canonical path is
/// `/private/var`; either way the expected text is the canonical one.
fn homebrew_prefix() -> Prefix {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();

    let keg = root.join("Cellar/cli/1.0");
    std::fs::create_dir_all(keg.join("bin")).unwrap();
    let cellar = keg.join("bin/cli");
    // `fs::copy` carries the permission bits over, so the copy is executable.
    std::fs::copy(&*EXAMPLE_BINARY, &cellar).unwrap();

    std::fs::create_dir(root.join("opt")).unwrap();
    let opt_link = root.join("opt/cli");
    std::os::unix::fs::symlink("../Cellar/cli/1.0", &opt_link).unwrap();

    Prefix {
        opt: opt_link.join("bin/cli"),
        _dir: dir,
        cellar,
        opt_link,
    }
}

/// Run `install` from `binary` with `$HOME` pointed at `home`.
fn install_from(binary: &Path, home: &Path) -> Output {
    Command::new(binary)
        .arg("install")
        .env("HOME", home)
        .output()
        .expect("failed to run the copied example")
}

/// The command `.claude.json` and Codex's TOML hold for the example.
fn written_commands(home: &Path) -> (String, String) {
    let claude = json_at(&home.join(".claude.json"));
    let claude = claude["mcpServers"][ENTRY_NAME]["command"]
        .as_str()
        .expect("the entry has a command")
        .to_string();

    let codex: toml_edit::DocumentMut = std::fs::read_to_string(home.join(".codex/config.toml"))
        .unwrap()
        .parse()
        .unwrap();
    let codex = codex["mcp_servers"][ENTRY_NAME]["command"]
        .as_str()
        .expect("the Codex entry has a command")
        .to_string();

    (claude, codex)
}

#[test]
fn a_cellar_binary_writes_its_opt_path_and_falls_back_without_one() {
    let prefix = homebrew_prefix();
    let cellar = prefix.cellar.display().to_string();
    let opt = prefix.opt.display().to_string();
    let home = home_with_clients();

    // What 0.7.4 wrote for this binary: its versioned Cellar path.
    let old = serde_json::json!({"mcpServers": {ENTRY_NAME: {
        "command": cellar, "args": ["serve"], "env": {"CLI_EXAMPLE_MODE": "demo"}
    }}});
    std::fs::write(home.path().join(".claude.json"), old.to_string()).unwrap();

    let output = install_from(&prefix.cellar, home.path());

    assert_eq!(code(&output), 0, "{}", stderr(&output));
    let report = stdout(&output);
    assert!(
        report.contains(&format!("Installing {opt} as `{ENTRY_NAME}`.")),
        "{report}"
    );
    assert!(
        report.contains(&format!(
            "Claude Code: updated — was pointing at {cellar} ("
        )),
        "the same binary under its old Cellar path is an outdated entry: {report}"
    );
    assert_eq!(written_commands(home.path()), (opt.clone(), opt.clone()));

    // Without the `opt` link there is nothing stable to name, so the path is
    // written exactly as the process reports it, as 0.7.4 did.
    std::fs::remove_file(&prefix.opt_link).unwrap();

    let output = install_from(&prefix.cellar, home.path());

    assert_eq!(code(&output), 0, "{}", stderr(&output));
    let report = stdout(&output);
    assert!(
        report.contains(&format!("Installing {cellar} as `{ENTRY_NAME}`.")),
        "{report}"
    );
    assert!(
        report.contains(&format!("Claude Code: updated — was pointing at {opt} (")),
        "{report}"
    );
    assert_eq!(written_commands(home.path()), (cellar.clone(), cellar));
}

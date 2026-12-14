//! What the end-to-end tests share: the `cli` example, built once, and the
//! helpers for running it against a temporary home and reading what it did.

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

/// The `cli` example, built once for the whole test binary.
///
/// Built once rather than per test: cargo replaces the binary by unlinking and
/// re-linking it, so a test that checked `exists()` just before another build's
/// unlink would go on to spawn a path that had ceased to exist.
pub static EXAMPLE_BINARY: std::sync::LazyLock<PathBuf> = std::sync::LazyLock::new(|| {
    let status = Command::new(env!("CARGO"))
        .args(["build", "--example", "cli", "--features", "cli"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("failed to run cargo build");
    assert!(status.success(), "cargo build --example cli failed");

    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("target");
    path.push("debug");
    path.push("examples");
    path.push("cli");
    assert!(path.exists(), "example binary not found at {path:?}");
    path
});

/// The name the example registers under, from `examples/cli.rs`.
pub const ENTRY_NAME: &str = "cli-example";

/// Everything the example printed to stdout.
pub fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Everything the example printed to stderr.
pub fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// What the process exited with.
pub fn code(output: &Output) -> i32 {
    output
        .status
        .code()
        .expect("the example must not be killed")
}

/// A home directory with the marker directories of three clients in it.
///
/// Claude Desktop, Windsurf and VS Code are deliberately absent, so "not
/// installed" is exercised alongside "configured".
pub fn home_with_clients() -> tempfile::TempDir {
    let home = tempfile::TempDir::new().unwrap();
    for marker in [".claude", ".cursor", ".codex"] {
        std::fs::create_dir(home.path().join(marker)).unwrap();
    }
    home
}

/// A client's config, parsed as JSON.
pub fn json_at(path: &Path) -> Value {
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

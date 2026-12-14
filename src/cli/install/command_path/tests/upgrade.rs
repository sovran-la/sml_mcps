//! A config in the shape 0.7.4 wrote for a Homebrew binary - its versioned
//! Cellar path - goes from outdated to installed through `install` in both
//! formats, and is still removed by `uninstall`.
//!
//! This test binary is not in a Cellar, so these show only that a different
//! command is replaced by [`ServerEntry::command`], whatever it returns. That
//! `install` run from a Cellar path writes the `opt` path is checked with a real
//! binary in `tests/cli_brew_e2e.rs`.

use crate::cli::install::{CodexClient, InstallStatus, JsonClient, McpClient, ServerEntry};
use serde_json::{Value, json};
use tempfile::TempDir;

/// What 0.7.4 wrote for a Linux Homebrew binary.
const CELLAR_COMMAND: &str = "/home/linuxbrew/.linuxbrew/Cellar/my-mcp/0.7.4/bin/my-mcp";

fn entry() -> ServerEntry {
    ServerEntry::new("my-mcp", &["serve"])
}

fn json_client(dir: &TempDir) -> JsonClient {
    let client = JsonClient::new("Test", dir.path().join("config.json"), "mcpServers");
    let old = json!({"mcpServers": {"my-mcp": {
        "command": CELLAR_COMMAND, "args": ["serve"], "env": {}
    }}});
    std::fs::write(client.config_path(), old.to_string()).unwrap();
    client
}

fn codex_client(dir: &TempDir) -> CodexClient {
    let client = CodexClient::new(dir.path().join("config.toml"));
    let old = format!(
        "[mcp_servers.my-mcp]\ncommand = \"{CELLAR_COMMAND}\"\nargs = [\"serve\"]\n\n\
         [mcp_servers.my-mcp.env]\n"
    );
    std::fs::write(client.config_path(), old).unwrap();
    client
}

fn outdated() -> InstallStatus {
    InstallStatus::NeedsUpdate {
        current_command: CELLAR_COMMAND.to_string(),
    }
}

#[test]
fn a_json_cellar_entry_is_outdated_and_rewritten_by_install() {
    let dir = TempDir::new().unwrap();
    let client = json_client(&dir);

    assert_eq!(client.check_existing(&entry()), outdated());

    client.install(&entry()).unwrap();

    let written: Value =
        serde_json::from_str(&std::fs::read_to_string(client.config_path()).unwrap()).unwrap();
    assert_eq!(
        written["mcpServers"]["my-mcp"]["command"],
        entry().command()
    );
    assert_eq!(client.check_existing(&entry()), InstallStatus::Installed);
}

#[test]
fn a_codex_cellar_entry_is_outdated_and_rewritten_by_install() {
    let dir = TempDir::new().unwrap();
    let client = codex_client(&dir);

    assert_eq!(client.check_existing(&entry()), outdated());

    client.install(&entry()).unwrap();

    let written: toml_edit::DocumentMut = std::fs::read_to_string(client.config_path())
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        written["mcp_servers"]["my-mcp"]["command"].as_str(),
        Some(entry().command().as_str())
    );
    assert_eq!(client.check_existing(&entry()), InstallStatus::Installed);
}

#[test]
fn a_cellar_entry_is_still_removed_by_uninstall() {
    let dir = TempDir::new().unwrap();
    let json = json_client(&dir);
    let codex = codex_client(&dir);

    json.uninstall(&entry()).unwrap();
    codex.uninstall(&entry()).unwrap();

    assert_eq!(json.check_existing(&entry()), InstallStatus::NotInstalled);
    assert_eq!(codex.check_existing(&entry()), InstallStatus::NotInstalled);
}

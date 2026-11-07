//! Running one test in a process of its own.
//!
//! For the tests that assert on, or change, process-wide state: signal
//! handlers, the signal pipe, descriptor numbers, whether the process forks.
//! In the shared suite every other thread is fair game to change that state
//! underneath them - the daemon tests install handlers of their own, and any
//! test that opens a file can be handed a descriptor number one of these has
//! just closed. A lock would have to be taken by every test that opens a
//! descriptor; a process of their own needs nothing from anybody.

use std::process::Command;

/// Set in the copy of the test binary that [`alone`] starts, so the test it
/// names knows it is the only one running there.
const ALONE: &str = "SML_MCPS_TEST_ALONE";

/// Run `body` as the only test in a fresh copy of this test binary.
///
/// `module` is the caller's `module_path!()` and `test` the name of the
/// `#[test]` function calling this, which is what the copy is told to run.
/// In that copy `body` runs directly; here, the copy has to report exactly one
/// test passed - which a copy that exited zero midway, or a filter that
/// matched nothing, does not.
pub(crate) fn alone(module: &str, test: &str, body: impl FnOnce()) {
    if std::env::var_os(ALONE).is_some() {
        return body();
    }

    let (_crate, module) = module.split_once("::").expect("a path inside the crate");
    let name = format!("{module}::{test}");
    let out = Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact", "--test-threads=1"])
        .env(ALONE, "1")
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && stdout.contains("test result: ok. 1 passed"),
        "`{name}` did not pass on its own:\n{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

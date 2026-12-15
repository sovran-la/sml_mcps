use super::stable_command_path;
use std::path::{Path, PathBuf};

/// Rewrite `exe` with a predicate that accepts only `accepted`, recording
/// every pair it is asked about.
fn rewrite(exe: &str, accepted: &str) -> (PathBuf, Vec<(PathBuf, PathBuf)>) {
    let mut calls = Vec::new();
    let path = stable_command_path(Path::new(exe), |candidate, exe| {
        calls.push((candidate.to_path_buf(), exe.to_path_buf()));
        candidate == Path::new(accepted)
    });
    (path, calls)
}

/// Rewrite `exe` with a predicate that accepts anything, asserting it was
/// never asked: the path has no Cellar shape at all.
fn not_a_cellar(exe: &str) {
    let path = stable_command_path(Path::new(exe), |candidate, _| {
        panic!("{exe} has no Cellar shape, yet {candidate:?} was proposed")
    });
    assert_eq!(path, Path::new(exe));
}

//
// The mapping
//

#[test]
fn an_apple_silicon_cellar_path_becomes_its_opt_path() {
    let exe = "/opt/homebrew/Cellar/my-mcp/0.7.4/bin/my-mcp";
    let opt = "/opt/homebrew/opt/my-mcp/bin/my-mcp";

    let (path, calls) = rewrite(exe, opt);

    assert_eq!(path, Path::new(opt));
    assert_eq!(calls, vec![(PathBuf::from(opt), PathBuf::from(exe))]);
}

#[test]
fn an_intel_mac_cellar_path_becomes_its_opt_path() {
    let opt = "/usr/local/opt/my-mcp/bin/my-mcp";

    let (path, _) = rewrite("/usr/local/Cellar/my-mcp/1.2.3_1/bin/my-mcp", opt);

    assert_eq!(path, Path::new(opt));
}

#[test]
fn a_linux_cellar_path_becomes_its_opt_path() {
    let opt = "/home/linuxbrew/.linuxbrew/opt/my-mcp/bin/my-mcp";

    let (path, _) = rewrite(
        "/home/linuxbrew/.linuxbrew/Cellar/my-mcp/0.1.0/bin/my-mcp",
        opt,
    );

    assert_eq!(path, Path::new(opt));
}

#[test]
fn a_versioned_formula_name_is_kept_whole() {
    let opt = "/opt/homebrew/opt/python@3.12/bin/python3.12";

    let (path, _) = rewrite(
        "/opt/homebrew/Cellar/python@3.12/3.12.8/bin/python3.12",
        opt,
    );

    assert_eq!(path, Path::new(opt));
}

#[test]
fn a_binary_deeper_in_the_keg_keeps_its_whole_rest() {
    let opt = "/opt/homebrew/opt/x/libexec/bin/x";

    let (path, _) = rewrite("/opt/homebrew/Cellar/x/1.0/libexec/bin/x", opt);

    assert_eq!(path, Path::new(opt));
}

#[test]
fn an_opt_path_that_is_not_the_same_file_leaves_the_path_alone() {
    let exe = "/opt/homebrew/Cellar/x/1.0/bin/x";

    let (path, calls) = rewrite(exe, "nothing is accepted");

    assert_eq!(path, Path::new(exe));
    assert_eq!(calls.len(), 1, "{calls:?}");
}

#[test]
fn paths_that_are_already_stable_are_not_touched() {
    not_a_cellar("/Users/someone/.cargo/bin/my-mcp");
    not_a_cellar("/usr/bin/my-mcp");
    not_a_cellar("/opt/homebrew/bin/my-mcp");
    not_a_cellar("/opt/homebrew/opt/my-mcp/bin/my-mcp");
    not_a_cellar("/home/linuxbrew/.linuxbrew/bin/my-mcp");
}

#[test]
fn look_alikes_are_not_cellars() {
    // Too few components after `Cellar`.
    not_a_cellar("/opt/homebrew/Cellar/x/1.0");
    not_a_cellar("/opt/homebrew/Cellar/x");
    // Not the component `Cellar`.
    not_a_cellar("/opt/homebrew/MyCellar/x/1.0/bin/x");
    not_a_cellar("/opt/homebrew/Cellars/x/1.0/bin/x");
    not_a_cellar("/opt/homebrew/cellar/x/1.0/bin/x");
    not_a_cellar("/opt/homebrew/CELLAR/x/1.0/bin/x");
    // `Cellar` as the file itself, or the last directory.
    not_a_cellar("/opt/homebrew/bin/Cellar");
    not_a_cellar("/opt/homebrew/Cellar");
    not_a_cellar("/opt/homebrew/Cellar/");
}

#[test]
fn irregular_paths_are_not_rewritten() {
    // An empty formula, version or rest - which `Path::components` would
    // otherwise collapse into a Cellar of a different shape.
    not_a_cellar("/opt/homebrew/Cellar//1.0/bin/x");
    not_a_cellar("/opt/homebrew/Cellar/x//bin/x");
    not_a_cellar("/opt/homebrew/Cellar/x/1.0//x");
    not_a_cellar("/opt/homebrew/Cellar/x/1.0/bin/x/");
    // `.` and `..` are not plain components.
    not_a_cellar("/opt/homebrew/Cellar/./x/1.0/bin/x");
    not_a_cellar("/opt/homebrew/Cellar/x/1.0/../bin/x");
    // What macOS reports for `../x/1.0/bin/x` run from `Cellar/x`.
    not_a_cellar("/opt/homebrew/Cellar/x/../x/1.0/bin/x");
    // A relative path is not one a running binary reports.
    not_a_cellar("Cellar/x/1.0/bin/x");
    not_a_cellar("opt/homebrew/Cellar/x/1.0/bin/x");
    not_a_cellar("");
}

#[test]
fn a_parent_component_before_the_cellar_is_part_of_the_prefix() {
    let (path, _) = rewrite(
        "/home/me/../linuxbrew/Cellar/x/1.0/bin/x",
        "/home/me/../linuxbrew/opt/x/bin/x",
    );

    assert_eq!(path, Path::new("/home/me/../linuxbrew/opt/x/bin/x"));
}

#[test]
fn a_cellar_at_the_root_is_a_prefix_of_slash() {
    let (path, _) = rewrite("/Cellar/x/1.0/bin/x", "/opt/x/bin/x");

    assert_eq!(path, Path::new("/opt/x/bin/x"));
}

//
// More than one `Cellar`
//

/// A prefix that itself lives under a directory named `Cellar`.
const NESTED: &str = "/home/someone/Cellar/brew/Cellar/x/1.0/bin/x";
const INNER: &str = "/home/someone/Cellar/brew/opt/x/bin/x";
const OUTER: &str = "/home/someone/opt/brew/x/1.0/bin/x";

#[test]
fn the_innermost_cellar_is_tried_first() {
    let (path, calls) = rewrite(NESTED, INNER);

    assert_eq!(path, Path::new(INNER));
    assert_eq!(calls, vec![(PathBuf::from(INNER), PathBuf::from(NESTED))]);
}

#[test]
fn an_outer_cellar_is_tried_when_the_inner_one_is_not_the_same_file() {
    let (path, calls) = rewrite(NESTED, OUTER);

    assert_eq!(path, Path::new(OUTER));
    assert_eq!(
        calls,
        vec![
            (PathBuf::from(INNER), PathBuf::from(NESTED)),
            (PathBuf::from(OUTER), PathBuf::from(NESTED)),
        ]
    );
}

#[test]
fn no_cellar_that_is_the_same_file_leaves_the_path_alone() {
    let (path, calls) = rewrite(NESTED, "nothing is accepted");

    assert_eq!(path, Path::new(NESTED));
    assert_eq!(calls.len(), 2, "{calls:?}");
}

#[test]
fn a_cellar_too_close_to_the_end_is_skipped_for_an_outer_one() {
    // The inner `Cellar` is followed by a formula and a version with nothing
    // after them, so it has no candidate and only the outer one is asked.
    let exe = "/opt/homebrew/Cellar/x/1.0/Cellar/bin/x";
    let outer = "/opt/homebrew/opt/x/Cellar/bin/x";

    let (path, calls) = rewrite(exe, outer);

    assert_eq!(path, Path::new(outer));
    assert_eq!(calls, vec![(PathBuf::from(outer), PathBuf::from(exe))]);
}

//
// Against a real tree
//

#[cfg(unix)]
mod on_disk;

//
// Configs written by 0.7.4
//

#[cfg(feature = "cli")]
mod upgrade;

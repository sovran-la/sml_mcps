//! The mapping against a real Homebrew-shaped tree, with the real predicate.

use super::super::{command_for, same_file, stable_command_path};
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// `<prefix>/Cellar/x/<version>/bin/x` for each version, as a real file
/// whose contents are the version - identical contents would not make two
/// kegs the same file, but distinct ones keep a mix-up visible.
fn prefix(versions: &[&str]) -> TempDir {
    let dir = TempDir::new().unwrap();
    for version in versions {
        let bin = dir.path().join("Cellar/x").join(version).join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::write(bin.join("x"), version).unwrap();
    }
    std::fs::create_dir_all(dir.path().join("opt")).unwrap();
    std::fs::create_dir_all(dir.path().join("bin")).unwrap();
    dir
}

fn link_opt(dir: &TempDir, version: &str) {
    symlink(format!("../Cellar/x/{version}"), dir.path().join("opt/x")).unwrap();
}

fn cellar_exe(dir: &TempDir, version: &str) -> PathBuf {
    dir.path().join("Cellar/x").join(version).join("bin/x")
}

#[test]
fn a_linked_keg_is_written_as_its_opt_path() {
    let dir = prefix(&["1.0"]);
    link_opt(&dir, "1.0");
    symlink("../Cellar/x/1.0/bin/x", dir.path().join("bin/x")).unwrap();

    let path = stable_command_path(&cellar_exe(&dir, "1.0"), same_file);

    assert_eq!(path, dir.path().join("opt/x/bin/x"));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "1.0");
}

#[test]
fn a_keg_with_no_opt_link_is_left_alone() {
    let dir = prefix(&["1.0"]);
    let exe = cellar_exe(&dir, "1.0");

    assert_eq!(stable_command_path(&exe, same_file), exe);
}

#[test]
fn an_opt_link_to_another_version_is_not_this_binary() {
    let dir = prefix(&["1.0", "2.0"]);
    link_opt(&dir, "2.0");
    let exe = cellar_exe(&dir, "1.0");

    assert_eq!(stable_command_path(&exe, same_file), exe);
}

#[test]
fn an_opt_link_to_a_version_without_the_binary_is_not_this_binary() {
    let dir = prefix(&["1.0"]);
    std::fs::create_dir_all(dir.path().join("Cellar/x/2.0")).unwrap();
    link_opt(&dir, "2.0");
    let exe = cellar_exe(&dir, "1.0");

    assert_eq!(stable_command_path(&exe, same_file), exe);
}

#[test]
fn the_bin_link_is_already_stable() {
    let dir = prefix(&["1.0"]);
    link_opt(&dir, "1.0");
    let bin = dir.path().join("bin/x");
    symlink("../Cellar/x/1.0/bin/x", &bin).unwrap();

    assert_eq!(stable_command_path(&bin, same_file), bin);
}

#[test]
fn same_file_follows_links_and_tells_files_apart() {
    let dir = prefix(&["1.0", "2.0"]);
    link_opt(&dir, "1.0");
    let one = cellar_exe(&dir, "1.0");
    let two = cellar_exe(&dir, "2.0");
    let via_opt = dir.path().join("opt/x/bin/x");

    assert!(same_file(&one, &one));
    assert!(same_file(&via_opt, &one));
    assert!(same_file(&one, &via_opt));
    assert!(!same_file(&one, &two));
    assert!(!same_file(&via_opt, &two));
}

#[test]
fn a_missing_path_is_the_same_as_nothing() {
    let dir = prefix(&["1.0"]);
    let one = cellar_exe(&dir, "1.0");
    let missing = dir.path().join("missing");

    assert!(!same_file(&missing, &one));
    assert!(!same_file(&one, &missing));
    assert!(!same_file(&missing, &missing));
    assert!(!same_file(Path::new(""), &one));
}

#[test]
fn the_command_text_is_the_opt_path_or_the_path_as_given() {
    let dir = prefix(&["1.0"]);
    let exe = cellar_exe(&dir, "1.0");

    assert_eq!(command_for(&exe), exe.display().to_string());

    link_opt(&dir, "1.0");

    let opt = dir.path().join("opt/x/bin/x");
    assert_eq!(command_for(&exe), opt.display().to_string());
}

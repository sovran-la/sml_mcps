//! The path a client config should name for the running binary.
//!
//! Usually that is [`std::env::current_exe`] as it stands. The exception is a
//! Homebrew install. Homebrew puts the real file at
//! `<prefix>/Cellar/<formula>/<version>/bin/<name>` and links it from
//! `<prefix>/bin/<name>` and `<prefix>/opt/<formula>/bin/<name>`, and
//! `brew upgrade` deletes the old `<version>` directory. On Linux
//! `current_exe` reads `/proc/self/exe`, which the kernel always resolves to
//! the real file, so a binary launched through either link reports its
//! versioned Cellar path - and a config that names it stops working at the
//! next upgrade. `opt/<formula>` is the link Homebrew keeps stable across
//! upgrades for exactly this purpose, so that is the path written instead.
//!
//! The shim that relaunches its own daemon uses the same path, for the same
//! reason: a session that outlives a `brew upgrade` reconnects by starting the
//! daemon again, and the versioned path it was launched from may be gone.
//!
//! The rewrite is opt-or-unchanged: the `opt` path is used only when it exists
//! and resolves to the same file as the running binary, and anything else -
//! no `opt` link, one pointing at another version, a path that only looks
//! like a Cellar - leaves the path exactly as `current_exe` gave it.

use std::path::{Component, Path, PathBuf, is_separator};

/// The directory name Homebrew keeps every installed keg under.
const CELLAR: &str = "Cellar";

/// The command to write for the running binary at `exe`:
/// [`stable_command_path`] with the real [`same_file`] check, as text.
#[cfg(any(feature = "cli", test))]
pub(crate) fn command_for(exe: &Path) -> String {
    stable_command_path(exe, same_file).display().to_string()
}

/// The path to write for an executable at `exe`.
///
/// When `exe` sits at `<prefix>/Cellar/<formula>/<version>/<rest>`, this is
/// `<prefix>/opt/<formula>/<rest>` provided `same_file(candidate, exe)` says
/// the two are the same file; otherwise it is `exe`, unchanged. The prefix is
/// whatever precedes `Cellar` - `/opt/homebrew`, `/usr/local` and
/// `/home/linuxbrew/.linuxbrew` all work without being named.
///
/// The shape is matched on whole path components: `Cellar` exactly (not
/// `MyCellar`, not `cellar`), followed by a formula, a version and at least
/// one more component. A path that is relative, or whose text has a `.` or
/// empty component anywhere or a `..` after `Cellar`, is left unchanged by
/// choice, as 0.7.4 left it, rather than resolved; re-running `install`
/// through `bin/` or `opt/` fixes it. Such paths do occur: macOS keeps the `..`
/// in `../cli/1.0/bin/cli` launched from `Cellar/cli`. That `..` fails the
/// plain-component check in [`opt_candidate`]; `.` and empty components are
/// caught by [`has_irregular_component`], since [`Path::components`] drops
/// them. A `..` before `Cellar` is just part of the prefix.
///
/// A path with more than one `Cellar` component has a candidate for each one
/// that has the shape. They are tried innermost first, and the first that
/// `same_file` accepts wins: a prefix that itself lives under a directory
/// named `Cellar` resolves through its own `opt`, and a keg that happens to
/// contain a `Cellar` directory falls back to the outer prefix when the inner
/// guess does not exist.
pub(crate) fn stable_command_path<F>(exe: &Path, mut same_file: F) -> PathBuf
where
    F: FnMut(&Path, &Path) -> bool,
{
    if !exe.is_absolute() || has_irregular_component(exe) {
        return exe.to_path_buf();
    }

    let components: Vec<Component> = exe.components().collect();
    (0..components.len())
        .rev()
        .filter_map(|at| opt_candidate(&components, at))
        .find(|candidate| same_file(candidate, exe))
        .unwrap_or_else(|| exe.to_path_buf())
}

/// Whether `a` and `b` are the same file on disk, following every symlink.
///
/// Both are canonicalized and the results compared, which works on every
/// platform the `cli` feature builds on. A path that does not exist, or that
/// cannot be resolved, is the same as nothing.
pub(crate) fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// `<prefix>/opt/<formula>/<rest>` when `components[at]` is a `Cellar`
/// followed by a formula, a version and at least one more plain component.
fn opt_candidate(components: &[Component], at: usize) -> Option<PathBuf> {
    if components[at] != Component::Normal(CELLAR.as_ref()) {
        return None;
    }

    let after = &components[at + 1..];
    let plain = after.iter().all(|c| matches!(c, Component::Normal(_)));
    let [formula, _version, rest @ ..] = after else {
        return None;
    };
    if !plain || rest.is_empty() {
        return None;
    }

    let mut candidate: PathBuf = components[..at].iter().collect();
    candidate.push("opt");
    candidate.push(formula);
    candidate.extend(rest);
    Some(candidate)
}

/// Whether the text of `path` has an empty or `.` component past its leading
/// separators - something [`Path::components`] would quietly normalize away,
/// turning `Cellar//1.0/bin/x` into a Cellar with formula `1.0`.
fn has_irregular_component(path: &Path) -> bool {
    let bytes = path.as_os_str().as_encoded_bytes();
    let separator = |byte: &u8| byte.is_ascii() && is_separator(char::from(*byte));
    let start = bytes
        .iter()
        .position(|byte| !separator(byte))
        .unwrap_or(bytes.len());

    bytes[start..]
        .split(separator)
        .any(|segment| segment.is_empty() || segment == b".")
}

#[cfg(test)]
mod tests;

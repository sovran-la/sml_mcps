//! Which binary a running daemon is, and whether a shim should replace it.
//!
//! A daemon outlives the install that started it: `brew upgrade`,
//! `cargo install` or a rebuild puts a new binary on disk while the old one
//! keeps serving, and every new shim connects to it. To notice, a daemon
//! records what it is running in `<socket>.identity` (beside the `.pid` and
//! `.lock` files, written under the claim before the socket is bound; see
//! [`PublishedIdentity`]) and a shim compares that with the binary it would
//! start.
//!
//! "What it is running" is the executable *file*, not a version string: the
//! device, inode, size and modification time of whatever `current_exe` names,
//! with symlinks followed. A rebuild with the same version number is a
//! different file, and two shims launched through different links to the same
//! binary - Homebrew's `opt/` and `Cellar/` paths, or `bin/` - stat to the
//! same one, so they agree and never fight. The version and the path are
//! recorded too, for people reading the file, but neither decides anything.
//!
//! The decision is [`judge`], reached through [`assess`]. A daemon is
//! replaced when
//!
//! - the file it was started from has changed or gone from disk (a rebuild,
//!   `cargo install` over it, a `brew upgrade` that removed its keg), or
//! - the binary the shim would start is a different file and a newer one.
//!
//! "Newer" is the tiebreak that keeps two different binaries configured on
//! one socket - a development build and an installed one - from replacing
//! each other on every session: the older one's shims use the newer daemon.

use crate::transport::pid_file::write_private_file;
use crate::types::Result;
use serde::{Deserialize, Serialize};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// The identity-record path for a socket path: `server.sock` ->
/// `server.identity`, next to the `.pid` and `.lock` files.
pub(crate) fn identity_path_for(socket_path: &Path) -> PathBuf {
    let mut p = socket_path.to_path_buf();
    p.set_extension("identity");
    p
}

/// One executable file, as the filesystem identifies it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FileIdentity {
    pub(crate) dev: u64,
    pub(crate) ino: u64,
    pub(crate) size: u64,
    /// Modification time, nanoseconds since the epoch.
    pub(crate) mtime_ns: i128,
}

impl FileIdentity {
    /// The file at `path`, following symlinks; `None` if it is not there.
    pub(crate) fn of(path: &Path) -> Option<Self> {
        let meta = std::fs::metadata(path).ok()?;
        Some(Self {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.size(),
            mtime_ns: i128::from(meta.mtime()) * 1_000_000_000 + i128::from(meta.mtime_nsec()),
        })
    }
}

/// What a daemon records about itself when it takes its socket path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DaemonIdentity {
    pub(crate) pid: u32,
    /// The application's version, from its `ServerConfig`. Informational.
    pub(crate) version: String,
    /// This crate's version. Informational.
    pub(crate) sml_mcps: String,
    /// The executable path as `current_exe` gave it at startup.
    pub(crate) exe: PathBuf,
    /// The file at `exe` at startup. `None` when it could not be read.
    pub(crate) file: Option<FileIdentity>,
}

impl DaemonIdentity {
    /// The running process, as it is right now.
    pub(crate) fn current(version: &str) -> Self {
        let exe = std::env::current_exe().unwrap_or_default();
        let file = FileIdentity::of(&exe);
        Self {
            pid: std::process::id(),
            version: version.to_string(),
            sml_mcps: env!("CARGO_PKG_VERSION").to_string(),
            exe,
            file,
        }
    }

    /// Publish this record at `path`, atomically and privately.
    pub(crate) fn write(&self, path: &Path) -> Result<()> {
        let mut json = serde_json::to_vec_pretty(self)?;
        json.push(b'\n');
        write_private_file(path, &json)
    }

    /// The record at `path`, or `None` if there is none or it is unreadable.
    pub(crate) fn read(path: &Path) -> Option<Self> {
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()
    }
}

/// A daemon's identity record, published for as long as this is alive.
///
/// Published under the claim and before the socket is bound, so every shim
/// that connects reads this daemon's record, never a crashed predecessor's
/// and never none. Dropping it removes the record, which a daemon does
/// before it releases the claim - on its way out, or when it fails to start.
pub(crate) struct PublishedIdentity {
    path: PathBuf,
}

impl PublishedIdentity {
    /// Record the running process at `identity_path_for(socket_path)`.
    ///
    /// Best-effort: a daemon with no record is still a good daemon, and a
    /// shim simply keeps using it. But a record that could not be written
    /// must not leave an older one standing in for it, so on failure
    /// whatever is there goes.
    pub(crate) fn publish(socket_path: &Path, version: &str) -> Self {
        let path = identity_path_for(socket_path);
        if let Err(e) = DaemonIdentity::current(version).write(&path) {
            eprintln!("could not record daemon identity: {}", e);
            let _ = std::fs::remove_file(&path);
        }
        Self { path }
    }
}

impl Drop for PublishedIdentity {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Whether a running daemon should give way to the binary a shim would start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// Keep using it.
    Current,
    /// The file it was started from has been replaced or removed.
    Replaced,
    /// The shim's binary is a different, newer file.
    Superseded,
}

/// Decide [`Verdict`] for `daemon`, given what is at its recorded path now
/// (`on_disk`) and the binary the shim would start (`target`).
///
/// Anything unknown answers [`Verdict::Current`]: a shim that cannot tell
/// must not stop a daemon that may be perfectly good.
pub(crate) fn judge(
    daemon: &DaemonIdentity,
    on_disk: Option<&FileIdentity>,
    target: Option<&FileIdentity>,
) -> Verdict {
    let Some(started) = daemon.file.as_ref() else {
        return Verdict::Current;
    };

    if on_disk != Some(started) {
        return Verdict::Replaced;
    }

    match target {
        Some(target) if target != started && target.mtime_ns > started.mtime_ns => {
            Verdict::Superseded
        }
        _ => Verdict::Current,
    }
}

/// Find `bin` the way `Command::new(bin)` would: as given if it names a path,
/// otherwise the first match in `$PATH`.
pub(crate) fn resolve_program(bin: &str) -> Option<PathBuf> {
    resolve_program_in(bin, std::env::var_os("PATH"))
}

/// [`resolve_program`] over a supplied `$PATH`, so tests need not touch the
/// process environment.
fn resolve_program_in(bin: &str, path: Option<std::ffi::OsString>) -> Option<PathBuf> {
    if bin.is_empty() {
        return None;
    }
    if bin.contains('/') {
        return Some(PathBuf::from(bin));
    }

    std::env::split_paths(&path?)
        .map(|dir| dir.join(bin))
        .find(|candidate| is_executable(candidate))
}

/// A regular file with an execute bit, as `$PATH` lookup requires.
fn is_executable(path: &Path) -> bool {
    std::fs::metadata(path)
        .map(|meta| meta.is_file() && meta.mode() & 0o111 != 0)
        .unwrap_or(false)
}

/// Should the daemon behind `socket_path` give way to `daemon_bin`? And
/// which process is it?
///
/// Reads the daemon's record and stats both files. Both answers come from
/// the same read of the record, so whatever is done about the verdict can be
/// aimed at exactly the daemon it was reached about.
///
/// `None` with no record (a daemon from before records existed, or none at
/// all); [`Verdict::Current`] when a binary cannot be found.
pub(crate) fn assess(socket_path: &Path, daemon_bin: &str) -> Option<(Verdict, u32)> {
    let daemon = DaemonIdentity::read(&identity_path_for(socket_path))?;
    let on_disk = FileIdentity::of(&daemon.exe);
    let target = resolve_program(daemon_bin).and_then(|bin| FileIdentity::of(&bin));
    Some((
        judge(&daemon, on_disk.as_ref(), target.as_ref()),
        daemon.pid,
    ))
}

#[cfg(test)]
#[path = "identity_tests.rs"]
mod tests;

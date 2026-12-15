//! What the upgrade end-to-end tests share: the `graceful_upgrade` example,
//! built once; a shim spoken to over its stdio; and the daemon's files.
//!
//! Every wait here is bounded by [`PATIENCE`] and every read comes off a
//! channel, so a regression fails a test instead of hanging the suite.

#![allow(dead_code)] // each test binary uses its own subset

mod shim;

#[allow(unused_imports)] // each test binary uses its own subset
pub use shim::*;

use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use std::{fs, io, thread};

/// How long any single step gets before the test calls it a failure.
pub const PATIENCE: Duration = Duration::from_secs(20);

/// The `graceful_upgrade` example, built once for the whole test binary.
///
/// Built once rather than per test: cargo replaces the binary by unlinking and
/// re-linking it, so a test that checked `exists()` just before another build's
/// unlink would go on to spawn a path that had ceased to exist.
pub static EXAMPLE: std::sync::LazyLock<PathBuf> = std::sync::LazyLock::new(|| {
    let status = Command::new(env!("CARGO"))
        .args(["build", "--example", "graceful_upgrade"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("failed to run cargo build");
    assert!(
        status.success(),
        "cargo build --example graceful_upgrade failed"
    );
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/debug/examples/graceful_upgrade");
    assert!(path.exists(), "example binary not found at {path:?}");
    path
});

/// A private directory holding one test's socket, claim files, counter and
/// binaries. Dropping it kills every daemon it saw and removes the directory.
pub struct Scene {
    pub dir: PathBuf,
    pids: Vec<i32>,
}

impl Scene {
    pub fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::SeqCst);
        // Short, because a socket path has to fit in `sun_path`.
        let dir = std::env::temp_dir().join(format!("sml_gu_{}_{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self {
            dir,
            pids: Vec::new(),
        }
    }

    pub fn socket(&self) -> PathBuf {
        self.dir.join("server.sock")
    }

    pub fn sibling(&self, extension: &str) -> PathBuf {
        self.socket().with_extension(extension)
    }

    /// The pid the pid file names, waiting for one to be written.
    pub fn daemon_pid(&mut self) -> i32 {
        let pid = wait_until("a pid file", || {
            fs::read_to_string(self.sibling("pid"))
                .ok()?
                .trim()
                .parse()
                .ok()
        });
        self.pids.push(pid);
        pid
    }

    /// A copy of the example under `name`: its own file, so its own identity.
    pub fn copy_binary(&self, name: &str) -> PathBuf {
        let path = self.dir.join(name);
        let staged = self.dir.join(format!(".{name}.new"));
        fs::copy(&*EXAMPLE, &staged).unwrap();
        // A rename, the way an installer swaps a binary: a new inode at the
        // old path, while a running process keeps the old one.
        fs::rename(&staged, &path).unwrap();
        path
    }

    /// Start `--daemon` from `binary` and wait for the launcher to return.
    pub fn launch_daemon(&self, binary: &Path) {
        self.launch_daemon_with(binary, &[]);
    }

    /// [`launch_daemon`](Self::launch_daemon), with `env` added to the
    /// daemon's environment.
    pub fn launch_daemon_with(&self, binary: &Path, env: &[(&str, &str)]) {
        let mut child = spawn(
            Command::new(binary)
                .args(["--daemon", "--socket", self.socket().to_str().unwrap()])
                .envs(env.iter().copied())
                .stdout(Stdio::null())
                .stderr(Stdio::null()),
        )
        .unwrap();
        let status = wait_until("the launcher to return", || child.try_wait().unwrap());
        assert!(status.success(), "the launcher exited with {status}");
    }

    /// Whether someone holds the claim on the socket path.
    pub fn claim_is_held(&self) -> bool {
        let file = fs::File::open(self.sibling("lock")).unwrap();
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        rc != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EWOULDBLOCK)
    }
}

impl Drop for Scene {
    fn drop(&mut self) {
        if let Some(pid) = fs::read_to_string(self.sibling("pid"))
            .ok()
            .and_then(|s| s.trim().parse().ok())
        {
            self.pids.push(pid);
        }
        for pid in &self.pids {
            unsafe { libc::kill(*pid, libc::SIGKILL) };
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

pub fn alive(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

pub fn signal(pid: i32, sig: libc::c_int) {
    assert_eq!(unsafe { libc::kill(pid, sig) }, 0, "could not signal {pid}");
}

/// Poll `f` until it gives `Some`, or fail the test after [`PATIENCE`].
pub fn wait_until<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + PATIENCE;
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(Instant::now() < deadline, "gave up waiting for {what}");
        thread::sleep(Duration::from_millis(20));
    }
}

pub fn wait_for_exit(pid: i32) {
    wait_until(&format!("pid {pid} to exit"), || {
        (!alive(pid)).then_some(())
    });
}

/// `command.spawn()`, retried while the binary is busy being written.
///
/// [`Scene::copy_binary`] holds a writable descriptor on the copy while it
/// fills it, and any other test thread that forks in that moment hands the
/// child a duplicate, which lives until the child execs. On Linux, exec of a
/// file somebody holds open for writing fails with `ETXTBSY`, so a test that
/// spawns its fresh copy straight away can lose that race. It clears within
/// milliseconds; anything else is returned as it came.
pub fn spawn(command: &mut Command) -> io::Result<Child> {
    let deadline = Instant::now() + PATIENCE;
    loop {
        match command.spawn() {
            Err(e)
                if e.kind() == io::ErrorKind::ExecutableFileBusy && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(10));
            }
            result => return result,
        }
    }
}

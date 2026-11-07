use super::*;

#[test]
fn test_a_single_threaded_process_may_fork() {
    assert!(refuse_if_threaded(1).is_ok());
}

#[test]
fn test_a_count_of_zero_is_not_a_refusal() {
    // Not a count a live process can report, but not a reason to refuse one
    // either: the rule is "no other threads", and zero has none.
    assert!(refuse_if_threaded(0).is_ok());
}

#[test]
fn test_a_second_thread_is_refused_by_count_and_with_the_remedy() {
    for threads in [2, 17] {
        let err = refuse_if_threaded(threads).unwrap_err().to_string();
        assert!(
            err.contains(&format!("has {threads} threads")),
            "name the count: {err}"
        );
        assert!(
            err.contains("before starting any thread"),
            "and say what to do: {err}"
        );
        assert!(err.contains("context factory"), "{err}");
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::process::Command;
    use std::sync::mpsc;
    use std::thread;

    /// Hold one extra thread alive for the length of `body`.
    fn with_a_thread_running<T>(body: impl FnOnce() -> T) -> T {
        let (stop, stopped) = mpsc::channel::<()>();
        let (ready, started) = mpsc::channel::<()>();
        let held = thread::spawn(move || {
            ready.send(()).unwrap();
            let _ = stopped.recv();
        });
        started.recv().unwrap();

        let out = body();
        drop(stop);
        held.join().unwrap();
        out
    }

    #[test]
    fn test_the_thread_count_sees_a_thread_that_is_running() {
        // Every other test in this binary may be starting and stopping threads
        // too, so the only claim that survives that is "at least two": this
        // one, and the one it is holding.
        let threads = with_a_thread_running(|| thread_count().unwrap());
        assert!(threads >= 2, "counted {threads}");
    }

    #[test]
    fn test_a_process_with_a_thread_running_is_refused() {
        let err = with_a_thread_running(ensure_single_threaded)
            .unwrap_err()
            .to_string();
        assert!(err.contains("refusing to daemonize"), "{err}");
    }

    /// Set in the copy of this binary that the test below runs its body in.
    const CHILD: &str = "SML_MCPS_DAEMONIZE_TEST_CHILD";

    #[test]
    fn test_serve_daemon_refuses_a_threaded_caller_before_forking() {
        // In a process of its own, because the failure this guards against is
        // a fork: one that went ahead would `_exit(0)` the process the test is
        // running in, and a test binary that exits zero midway reports nothing
        // at all - which the parent below does not mistake for a pass.
        if std::env::var_os(CHILD).is_some() {
            return serve_daemon_refuses_a_threaded_caller();
        }

        let name = "transport::daemonize::tests::linux::\
                    test_serve_daemon_refuses_a_threaded_caller_before_forking";
        let out = Command::new(std::env::current_exe().unwrap())
            .args([name, "--exact", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("test result: ok. 1 passed"),
            "`{name}` did not pass on its own:\n{stdout}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn serve_daemon_refuses_a_threaded_caller() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("threaded.sock");

        let result = with_a_thread_running(|| {
            crate::UnixServer::<()>::new(crate::ServerConfig::default())
                .serve_daemon(&socket, |_| ())
        });

        let err = result.unwrap_err().to_string();
        assert!(err.contains("refusing to daemonize"), "{err}");
        assert!(
            std::fs::symlink_metadata(&socket).is_err(),
            "and nothing was bound on the way"
        );
    }
}

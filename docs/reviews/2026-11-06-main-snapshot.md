# sml_mcps — snapshot review of `main`

**Date:** 2026-11-06
**Reviewer:** Porter, interactively with Brandon (not a background agent run)
**Type:** whole-tree snapshot review. No comparison base.

## Summary

sml_mcps is a sync, tokio-free MCP server library: stdio / Unix-socket / TCP line
transports, a daemon-plus-shim model with an `flock` socket claim, an in-tree
bounded HTTP/1.1 server with sessions and JWT auth, tasks, and an installer CLI.
The code is unusually well-reasoned and the comments carry real rationale; the
HTTP/1.1 layer in particular is defensively correct. The important findings are
concentrated in process lifecycle, not protocol handling: a signal pipe without
`CLOEXEC` that can hang idle-exit for any daemon that spawns a child (C1),
listeners bound in every mode including the shim (M1), an undocumented
fork-with-threads hazard (M2), and running tasks swept by their TTL (M3). The
HTTP layer rebuilds the server and recompiles every tool schema per request (M4).

## Scope and Evidence

- **Checked-out commit:** `f45bd0987085fefd9b2d3a51d5f933275dc488d4` (`main`),
  working tree clean, no untracked inputs. Version 0.7.3.
- **Contract reviewed:** README.md, CHANGELOG.md, docs/plans/*, and the
  2025-11-25 migration notes (consulted for decisions, not re-litigated).
- **Commands run (cargo 1.94.1, macOS):**
  - `cargo clippy --all-features --all-targets` — clean, exit 0.
  - `cargo test --all-features` — 1193 lib + 33 + 5 + 12 + 8 + 5 + 4 + 1
    integration + 13 doctests (18 ignored) all passing, exit 0.
  - `cargo tree --no-default-features` — 77 unique crates.
- **Read line-by-line (implementation portions):** lib.rs, Cargo.toml, ci.yml,
  transport/{mod,line,socket_stream,stdio,stream,tcp,unix,listener,
  daemon_state,unix_server,signals,pid_file,origin,http,http1}.rs,
  socket.rs, bridge.rs, bridge/transform.rs, daemon.rs, remote.rs, broker.rs,
  tasks.rs, server.rs (all 2878 non-test lines), schema_check.rs (head),
  pagination.rs, auth/{jwt,resource}.rs, types/{jsonrpc,error}.rs,
  cli/install/mod.rs (file handling), cli/install/json_client.rs (head).
  Post-0.7.0 diff read in full.
- **Not read line-by-line (disclosed coverage gap):** types/{protocol,
  elicitation,sampling}.rs, cli/{mod,commands,health}.rs,
  cli/install/{clients,codex_client}.rs, and the `#[cfg(test)]` modules and
  `tests/*.rs` (sampled by grep for assertions on the properties cited below).
  A second pass is owed on these.
- **Attacks / probes attempted:** none executed. Every finding below is from
  inspection; the ones marked *reproducible* describe a concrete sequence and
  I offered to build a reproduction. No mutation testing was run.
- **MSRV:** not verified. Local toolchain is 1.94; CI uses `stable`. See N4.
- **Context limitation:** I had read the post-0.7.0 diff and four prior
  review documents' *titles* (`/work/sovran.la/sml-mcps-code-review*.md`) in
  memory search results before starting; I did not open them. This is not a
  blind assessment of the 0.7.x changes.

## Checklist Results

### 1. Panic & Crash Paths

No issues found. Scope: every `unwrap`/`expect`/index/cast in the implementation
portions read. `serve_listeners` has one `expect("a daemon always has its Unix
socket")` that holds by construction; `&task_id[..8.min(len)]` is on hex ASCII;
`from_stream` panics are documented and have `try_` siblings; tool panics are
caught on every path (sync call, task worker, HTTP handler, shim transform).
`civil_from_days` arithmetic is Hinnant's and exact.

### 2. Concurrency & Thread Safety

**C1 — signal pipe descriptors are not `CLOEXEC`; a daemon that has spawned a
child cannot idle-exit.** *Critical, reproducible by inspection.*
`src/transport/signals.rs:34-40` creates the self-pipe with raw `libc::pipe`,
so neither end carries `FD_CLOEXEC`. Rust's `Command` only closes descriptors
it created; raw ones are inherited by every child the daemon spawns (an agent
process, a tool's subprocess). Sequence: idle timeout fires → `run()`
(`unix_server.rs:341-358`) → `serve_listeners` returns → `cleanup()` unlinks
socket and PID file → `_signal_guard` drops → `SignalGuard::drop`
(`signals.rs:154-162`) closes the write end and **joins the watcher** → the
watcher is still in `libc::read(sig_read)` and never sees EOF, because the
child holds a dup of the write end → join blocks forever. Result: a headless
process with its socket gone, still holding the `.lock` flock (`claim` drops
after `cleanup`), so every later shim fails with "being claimed by another
starting server" until someone `kill -9`s it. The SIGTERM path is unaffected
(the watcher consumed the byte and exited before the join).
Fix: `pipe2(O_CLOEXEC)` on Linux and `fcntl(F_SETFD, FD_CLOEXEC)` on both ends
on macOS; additionally make the guard's join bounded or skip it when the
watcher cannot be guaranteed to return. Add a test that spawns `sleep` from a
tool and asserts idle exit still completes.

**M7 — idle-exit window admits a connection and then exits under it.** *Minor
in impact, Major in category.* `daemon_state.rs:239-242`: the idle watcher
drops the lock, then `request_shutdown` re-takes it to set the flag. A
connection accepted in that gap is `Admitted`, a thread is spawned, then the
accept loops exit, `run` cleans up, and the process ends with that session
mid-handshake. Fix: set `state.shutdown = true` under the lock the watcher
already holds, then wake listeners after dropping it.

**M8 — `SocketTransport::write` is many small syscalls per message.**
*Minor.* `socket_stream.rs:132-137`: `serde_json::to_writer` straight onto an
unbuffered socket emits one `write(2)` per JSON token, then `writeln!`, then
`flush`. With `TCP_NODELAY` set (which it is) each becomes its own segment on
the `--connect` path. Serialize to a `Vec`, push `\n`, one `write_all`.

**N6 — second SIGTERM/SIGINT is ignored.** *Nit.* The handler stays installed
after the one-shot watcher exits; a daemon stuck in shutdown (a custom
`Listener` whose `wake` fails) cannot be interrupted with a second Ctrl-C.
Consider restoring `SIG_DFL` after the first delivery.

Everything else checked: `RequestBroker` lock discipline, `TaskGate`,
`ActiveGuard`, `Slot::claim` CAS loop (correct; overshoot test is the right
test), `SharedWriter`, `Sessions` per-entry locks, `await_task` pump.

### 3. Resource Management

**M5 — `drain_if_cheap` buffers a rejected request's body to discard it.**
*Major.* `http1.rs:406-435` → `read_exactly` grows a `Vec` to `declared`
(≤ `max_body_bytes`, 8 MiB) for a request the handler never read — which is
every `401`/`403`/`404`. The module header promises "nothing is allocated on
a peer's say-so"; an unauthenticated peer can hold 8 MiB × `max_connections`
(512) ≈ 4 GiB in buffers that are immediately dropped. Fix: a
`discard_exactly` that reads through a fixed scratch buffer.

**M6 — session LRU eviction is global, and evicting a session drops its task
store.** *Major under `serve_with_auth`.* `http.rs:151,454-472`:
`MAX_SESSIONS = 256` across all tenants, LRU. One tenant sending 257
`initialize`s evicts every other tenant's session; a session with running
tasks loses its `TaskStore` and the workers finish into an orphan. Fix:
per-owner cap, and never evict a session whose store has running tasks while
one without exists.

**N3 — `pid_file.rs` litter and no-op flush.** *Nit.* `flush()` on a
`std::fs::File` does nothing; the header's "never an empty live file" needs
`sync_all()` across a crash, or drop the call. A SIGKILL between `create` and
`publish` leaves `.sml-mcps-pid-<nonce>` in a directory nothing sweeps.

No issues found otherwise: task records are bounded (`max_records`), broker
queues are bounded, connection slots are RAII, temp files in the installer are
cleaned on failure.

### 4. Error Handling & System Boundaries

**M9 — `stdio.rs` EINTR during `poll` falls through to an unbounded read.**
*Minor.* `poll_readable` returns `Ok(true)` on `EINTR` with the comment "the
deadline check will stop it", but the next thing is `libc::read`, which has
no deadline. A signal mid-poll on a deadlined stdio read blocks until data
arrives. Fix: loop in `poll_readable` recomputing the remaining budget.

**N7 — OS error text reaches the client.** *Nit.* `McpError::Io(e)` →
`internal_error(e.to_string())`.

Otherwise clean: every boundary error is classified (`is_malformed` vs
teardown), nothing is swallowed where it matters, the HTTP layer refuses every
ambiguous framing with a named reason.

### 5. Input Validation & Security

**M10 — temp-dir socket fallback trusts a pre-existing directory.** *Minor.*
`socket.rs:97` + `ensure_private_parent_dir`: on the no-`$HOME` path the
directory is `<tmp>/<app>-<uid>`; if another account created it first,
`create_dir_all` succeeds and the daemon binds inside a directory it does not
own. `prepare_socket_path` catches a *socket* owned by someone else, but a
directory owned by someone else lets them rename ours away after bind. Fix:
when the parent already exists, verify `uid == ours` and no group/other bits.

**N8 — `Listener` doc example runs the TLS handshake on the accept thread with
no deadline.** *Minor, doc.* `listener.rs:55-62`: a peer that connects and
never speaks holds `accept` for everyone. The agents daemon does exactly this
in production. Say "set a read timeout on the `TcpStream` before
`handshake`".

Checked and clean: `path_of` for absolute-form targets, `OriginPolicy`
normalization (null, IPv6, `.localhost`), JWT alg pinning and audience
binding, `IDENTITY_SEPARATOR` refusal, header-value injection guard in
`Response::with_header`, challenge escaping, `RemoteAddr` shape, chunk-size
guard against `httparse`'s zero-for-garbage. No new capabilities beyond the
documented design. Dependencies: see N5.

### 6. Semantic Correctness

**M3 — a task that runs longer than its TTL is swept while running.** *Major.*
`tasks.rs:254-261,302-304`: `expired()` measures from creation regardless of
status, and `sweep` runs at the start of every operation. A tool call that
takes longer than `default_ttl_ms` (5 min) disappears: `tasks/get` → not
found, the worker's `finish` is ignored (`tasks.rs:462-464`, commented
"expired and swept while running"), the result is lost. This contradicts
`make_room`, which refuses to discard running work. Fix: `expired()` returns
`false` for non-terminal status, and the TTL clock starts at the terminal
transition (retention is what the spec's `ttl` describes).

**M2 — `daemonize_fork` asserts a precondition the API cannot enforce.**
*Major.* `unix_server.rs:638-639` SAFETY: "we run them before spawning any
threads". `Server::serve_daemon` / `serve_daemon_with` are called by
application code after it has built everything; an app that has started a
thread pool or a logging thread forks a multithreaded process, and the child
inherits every mutex those threads held. First contended `malloc` or log line
deadlocks the daemon. No public doc mentions it. Fix: a `# Forking` section on
both entry points, and on Linux refuse `--daemon` when `/proc/self/task` has
more than one entry.

**N9 — the PID printed by the original parent is the intermediate child's.**
*Nit.* `unix_server.rs:647-650` prints `child`, which `_exit`s immediately;
the doc says "prints the first child's PID" which is accurate but useless. Say
so, or print nothing and point at the PID file.

**N10 — transform docs understate the dropped-response cost.** *Nit.*
`bridge/transform.rs:84-85` "time out on its own deadline": that is
`request_timeout`, two minutes by default, per dropped response. Also
`catch_unwind` does nothing under `panic = "abort"`, which small daemon
binaries commonly set; one sentence each.

### 7. Architecture & Design

**M1 — extra listeners are bound in every mode, including the shim.** *Major.*
`DaemonOptions::listener` takes an already-bound `TcpSocketListener`, and the
application builds options before `serve_daemon_with` reads argv. Every shim
process therefore binds the daemon's TCP port on its way past; while a daemon
is running that is `EADDRINUSE`, the application errors before dispatch, and
the MCP client sees a dead server. The auto-started daemon also never receives
listener configuration, since only `--daemon --socket` is forwarded
(`daemon.rs:309-313`). Evidence this is live: `sovran.la/agents/src/main.rs:
203-219` re-implements mode detection (`is_daemon_relaunch`) and its own
claim to bind only in the daemon, with the comment "the port it used to take
on the way past is the port the daemon on a fleet machine is already holding".
The fix lives in the wrong repository. Proposed: `DaemonOptions::listener_with
(impl FnOnce() -> Result<impl Listener>)`, evaluated in `serve_socket` after
the mode is decided and **before** `daemonize_fork`, so bind errors still
reach the terminal; and/or make `launch_mode` public so applications can gate
their own setup.

**M4 — HTTP builds a fresh `Server` and recompiles every tool schema per
request.** *Major (performance).* `http.rs:1405-1411` runs `setup` for every
request; `add_tool` (`server.rs:1752-1762`) compiles the input and output
schemas through `boon`, including every `pattern` regex. The Unix daemon
solved this with `Blueprint` (build once, `apply` per connection); HTTP did
not get it. Cost is tools × schema complexity on every POST. Fix: build a
`Blueprint` once in `serve_on` and `apply` it per request; `Blueprint` is
currently `#[cfg(unix)]`, which it need not be.

**N5 — `boon` is unconditional and brings 77 crates to a no-default-features
build.** *Minor, context.* ICU, `idna`, `url`, `regex` and friends for a crate
whose pitch is "small". The validator is load-bearing (spec MUST on input
validation), so this is a trade, not a bug; a `validate` feature on by default
would let the minimal stdio build opt out.

**N11 — `SocketStream` went public with `Sized + 'static + try_clone` in a
FIX release.** *Context.* That surface is now a compatibility commitment; if
it went public for the CLI connector's immediate need, `#[doc(hidden)]` buys
room to change it. Versioning itself is correct under
`0.BREAKING.FEATUREORFIX`.

No god objects. `server.rs` at 8.5K lines is 2.9K of implementation and the
rest tests; the implementation is cohesive. `daemon_state.rs` as the
unplanned fifth module was the right split.

### 8. Test Quality

Sampled, not fully read (see Scope). What was read is strong: tests assert the
*property* (the cap is not overshot by the chunk carrying the newline; wake
returns a parked accept; a transform panic answers with the request's id) and
name the bug they pin. `alone()` in `signals.rs` is the right isolation and
checks for "1 passed" rather than trusting exit 0.

**N12 — dead scaffolding in `line.rs:544-567`.** *Nit.* The first `reader` in
`survives_a_multibyte_character_split_across_chunks` is built with
`unwrap_or("")` and then `let _ = &mut reader;`; only `reader2` is exercised.

**Gaps implied by findings:** no test spawns a child from a tool and then
idle-exits (C1); no test runs a tool past its TTL (M3); no test starts a shim
while a daemon holds a configured TCP listener (M1); no test sends an
over-limit-but-under-cap body to a `401` path and checks allocation (M5).

### 9. Code Organization

**N4 — CI never tests the MSRV, `tls`, or macOS.** *Minor.* `ci.yml` uses
`dtolnay/rust-toolchain@stable` everywhere; `rust-version = "1.85"` is a
claim nothing checks (the `Slot::claim` rewrite was motivated by exactly this
kind of drift). The `tls` feature is in no job. The crate is `#[cfg(unix)]`-
heavy and developed on macOS, where `SO_RCVTIMEO` semantics differ (noted in
`line.rs:65-68`), yet only `ubuntu-latest` runs.

**N13 — `Cargo.toml` `repository` says `MemoryCo/sml_mcps`; the git remote is
`memoryco/sml_mcps`.** *Nit.* Same repo, case differs; fine on GitHub, worth
matching.

**M11 — the installer replaces a symlinked config with a regular file.**
*Minor.* `cli/install/mod.rs:466-514` stages beside `path` and `rename`s over
it. A dotfiles-managed `~/.claude.json` or `~/.codex/config.toml` (a symlink
into a repo) becomes a plain file; the repo copy silently stops being the
source of truth. `pid_file.rs` does the same on purpose, for security; here it
is a surprise. Fix: `canonicalize` the target before staging.

Functions over ~30 lines exist (`await_task`, `start_tool_task`,
`auto_start_inner`, `serve_connection`) but each is one linear procedure with
commentary; splitting would not help. No dead code or stale TODOs found.

## Severity Summary

**Critical**
- C1 — `src/transport/signals.rs:34-40, 154-162` — signal pipe not `CLOEXEC`; idle-exit hangs with the socket claim held.

**Major**
- M1 — `src/daemon.rs:166-209, 309-313`; `src/transport/listener.rs:182` — listeners bound in shim mode; downstream re-implements mode detection.
- M2 — `src/transport/unix_server.rs:637-666` — fork-with-threads hazard undocumented and unchecked.
- M3 — `src/tasks.rs:254-261, 302-304, 462-464` — running tasks swept by TTL; results lost.
- M4 — `src/transport/http.rs:1405-1411`; `src/server.rs:1752-1762` — server rebuilt and schemas recompiled per HTTP request.
- M5 — `src/transport/http1.rs:406-435, 1179-1212` — rejected-request bodies buffered to be discarded.
- M6 — `src/transport/http.rs:151, 454-472` — global session LRU; eviction drops task stores across tenants.

**Minor**
- M7 — `src/transport/daemon_state.rs:239-242` — admit-then-exit window at idle shutdown.
- M8 — `src/transport/socket_stream.rs:132-137` — one syscall per JSON token.
- M9 — `src/transport/stdio.rs:168-182` — EINTR in `poll` leads to an unbounded `read`.
- M10 — `src/socket.rs:97, 110-131` — temp-dir fallback trusts a pre-existing directory.
- M11 — `src/cli/install/mod.rs:466-514` — symlinked configs replaced by regular files.
- N4 — `.github/workflows/ci.yml` — no MSRV, `tls`, or macOS coverage.
- N5 — `Cargo.toml:34` — `boon` unconditional; 77 crates minimal.
- N8 — `src/transport/listener.rs:55-62` — mTLS example handshake without a deadline.

**Nit**
- N3 — `src/transport/pid_file.rs:40-43` — no-op `flush`; temp-file litter on SIGKILL.
- N6 — `src/transport/signals.rs:24-31` — second signal ignored.
- N7 — `src/types/error.rs:140` — OS error text to client.
- N9 — `src/transport/unix_server.rs:647-650` — intermediate child PID printed.
- N10 — `src/bridge/transform.rs:84-92` — 2-minute cost and `panic = "abort"` unstated.
- N11 — `src/transport/socket_stream.rs:33-42` — public trait surface committed in a FIX release.
- N12 — `src/transport/line.rs:544-567` — dead test scaffolding.
- N13 — `Cargo.toml:8` — repository URL case.

## What's Done Well

- The HTTP/1.1 layer's three safety properties are real and enforced: no
  buffer sized from a declared length (except M5), an aggregate per-request
  deadline the peer cannot renew, and a connection ceiling with refusals
  answered off the accept thread. `framing_of`, `parse_chunk_size`, the
  CRLF-only chunk grammar and the leading-blank-line cap each close a named
  smuggling or CPU differential.
- `LineReader`: timeouts keep partial bytes, the cap is checked on the branch
  that carries the newline, and multibyte characters survive a split. The
  `armed` flag and its macOS `EINVAL` rationale is the kind of comment that
  saves a day.
- The `flock` socket claim and the bridge's "connect, probe repeatedly, unlink
  only under the claim" discipline resolve the bind-to-listen race correctly,
  and the comments say why in the right places.
- `RequestBroker`: one-reader-at-a-time is stated, enforced, and every queue
  is bounded with the attacker's input named in the comment.
- `shim_transform` fails closed, clones the id before the transform can rewrite
  it, and survives a panicking transform; the test for it names the property.
- `Slot::claim` and its 32-thread overshoot test; `alone()` for process-global
  signal tests; the installer's atomic write that carries the old mode across.
- Prose quality. Nearly every non-obvious decision has its reason beside it,
  with the spec quoted. That is why this review could be done in one sitting.

## Resolutions (2026-11-06, same day)

Fixed on four branches merged to `main` in order lifecycle → tasks → http →
daemon-api; released as 0.7.4. Full gate on the merge: fmt clean, clippy
`-D warnings` clean, 1268 lib + all integration + doc tests passing; the
lifecycle branch additionally ran the suite on Linux under Rust 1.85 (docker,
`--features http,cli,schema,tls`).

| ID | Status | Commit | Evidence |
|---|---|---|---|
| C1 | fixed | `e7ecbf2` | `tests/idle_exit_with_children.rs` hung on unfixed code ("socket already unlinked: true"), passes after; 3 mutants caught |
| M1 | fixed | `87c9908` `e99ce3d` `7fa14a3` | `tests/listener_with_e2e.rs`: old `.listener` reproduces `EADDRINUSE` in the shim; `listener_with` does not |
| M2 | fixed | `1be0bb3` | Linux refusal tested in docker; mutant actually forked and was caught |
| M3 | fixed | `0017767` | 7 behavioural tests fail on unfixed store; 5 mutants caught |
| M4 | fixed | `0f7e8eb` | setup-count test: 1 run across 9 requests, 10 with the old per-request call |
| M5 | fixed | `8a3c135` | tracking allocator: 2,089,856-byte peak before, <64 KiB after |
| M6 | fixed | `2224694` | 9 unit tests with controlled clock + one real `serve_with_auth` run; lock order documented |
| M7 | fixed | `f1554a4` | deterministic `idle_out` sequence test; mutant caught |
| M9 | fixed | `51b3b81` | real-signal EINTR tests under `alone()`; both mutants caught 15/15 |
| N3 | fixed | `a55df0d` | pipe-backed `PendingPid` cannot sync and must not publish |
| N6 | fixed | `71d38a3` | child-process tests for INT/INT, TERM/TERM, TERM/INT |
| N9 | fixed | `e99a3d7` | doc only; test that printed PID ≠ PID-file PID |
| M8, M10, M11, N4, N5, N7, N8, N11, N12, N13 | open | — | deferred to a second round; N4 now has a concrete failure (MSRV false for `auth`) |

Two pre-existing issues surfaced by the fix agents and not in the original
findings: MSRV is false for `--features auth` (`time` 0.3.55 needs 1.88), and
HTTP tests use fixed ports from 13000 with failed binds ignored, so parallel
test processes collide. Both recorded in the 0.7.4 CHANGELOG as known.

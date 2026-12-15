# Changelog

Before 1.0, versioning is `0.BREAKING.FEATUREORFIX`. Compatible additions
and fixes increment the last component; breaking changes increment the middle.

## 0.7.6

Upgrading a server no longer leaves the old binary's daemon serving, and no
session has to reconnect for it. All additions; nothing existing changes shape.

### Draining

- A daemon now stops by draining, whatever stops it: SIGTERM or SIGINT, a
  `stop_daemon` request, or idle exit. It stops accepting, unlinks its socket,
  closes every listener, runs the new `on_drain` hook
  (`DaemonOptions::on_drain`, `UnixServer::on_drain`), removes its PID file and
  releases its claim - after which a successor can bind - then lets each open
  connection finish its in-flight requests (including ones waiting on an
  elicitation, running tasks, and finished tasks whose result the client has
  not fetched yet, until that result's TTL expires), closes it at its next idle
  point once the path is released, and exits with the last one. There is no
  deadline. Before, the first SIGTERM ended the accept loop and the process
  exited with connections mid-request. The old and new daemons overlap;
  `on_drain` is where to flush state the successor reads.
- Once a drain is under way, whatever began it, the next SIGTERM or SIGINT
  terminates: a second signal still does (0.7.4's N6), and after a `stop` or
  idle exit so does the first, since it is the second request to stop.
- `Listener::close`, with a default that does nothing: a draining daemon calls
  it on every listener at release, so a successor can bind the same address
  while the old daemon finishes. `TcpSocketListener` gives its port back
  there. A hand-written listener that keeps the default keeps its address
  until the daemon exits, as before. `close` never runs while a `wake` is
  still under way, from whichever thread asked the daemon to stop, and no
  `wake` follows it - so a knock never lands on a successor that has taken the
  address over. A `wake` must therefore return on its own (connect with a
  timeout), never wait for `close`.
- The daemon's exit no longer removes anything: its PID file, socket and claim
  are released at the start of the drain, under the claim, so a successor's
  files are never touched.
- `stop_daemon(socket_path) -> StopOutcome` asks a daemon to drain over its
  own socket (an `sml_mcps/drain` request) and returns once the path is
  released. It never signals a process, so a stale PID file cannot get an
  unrelated process killed. A daemon from an earlier version answers
  `Unsupported` and is left running. The daemon honours the request only as
  the first message on a Unix-socket connection, and the `serve_daemon` shim
  answers its own client's `sml_mcps/drain` as an unknown method rather than
  forwarding it, so an MCP client cannot stop the daemon under everyone else.
  `Bridge::run` and `Bridge::run_with_transform` stay transparent and forward
  it like any other request; a hand-built proxy that must not let its client
  drain the daemon refuses the method itself.

### Replacing an out-of-date daemon

- A daemon writes `<socket>.identity` beside its PID file: the device, inode,
  size and modification time of its executable, plus versions for people. It
  is written under the claim before the socket is bound, so a shim that can
  connect always reads the record of the daemon it reached, and removed if the
  daemon fails to start. A shim clearing a dead daemon's socket clears its
  record too.
- `Bridge::auto_start` (and so every `serve_daemon` shim) compares that with
  the executable it would start, and drains and replaces a daemon whose
  executable was replaced on disk, or that a newer executable at another path
  is now starting. Files are compared, not version strings or paths, so a
  same-version rebuild counts and a Homebrew `opt` and `Cellar` path to one
  file do not. A daemon that cannot be asked is used as before. The drain
  request names the daemon that was judged, by process id, and a daemon that
  is not that one refuses it, so two shims starting together after an
  upgrade replace the old daemon once.
- The `serve_daemon` shim relaunches its daemon through the Homebrew `opt`
  path when it was started through the `Cellar` path, as `install` already
  writes it.

### Sessions that carry on

- `Bridge::run_reconnecting` and `Bridge::run_reconnecting_with_transform`
  take a `DaemonLauncher` and keep the session when the daemon closes it:
  reconnect, replay the client's `initialize` and `notifications/initialized`,
  discard the replayed answer, and send `notifications/tools/list_changed`
  (plus the `resources` and `prompts` variants the server declared). A client
  request the old daemon had not answered gets a `-32603` error with
  `data.reason = "connection_lost"`; a daemon request the client had not
  answered is cancelled. After a reconnect the successor's request ids are
  rewritten for the client, and so are its `notifications/cancelled` for
  them, so a withdrawn elicitation names the id the client saw. At most
  three reconnect attempts a minute, failed ones included: a failed dial or a
  refused replay is retried while the minute has room, and a session that
  needs more ends with an error.
  `serve_daemon`'s shim uses it. `Bridge::run` and the remote `--connect` shim
  are unchanged.

### CLI

- `Cli::daemon_socket(path)` adds a `stop` command, and makes `install` stop
  the daemon before its hook and before writing any client config. A daemon
  that cannot be stopped is a warning; the install carries on.

### Fix

- On macOS, a `UnixTransport` read with a timeout no longer fails with
  `EINVAL` when the peer has already closed: the kernel refuses to set a
  timeout on a socket shut in both directions, which threw away a message
  that had arrived before the close. Such a read cannot block, so it now goes
  ahead untimed.

### Example

- `examples/graceful_upgrade.rs`: a counter carried across a restart through
  `on_drain`, with a long call and an elicitation to drain around, and a TCP
  listener when `GRACEFUL_UPGRADE_TCP` is set.

## 0.7.5

- When the running binary's path is inside a Homebrew `Cellar` (always so on
  Linux; on macOS only when launched by that path), `install` writes it as
  `<prefix>/opt/<formula>/...` instead, provided that link resolves to it. A
  macOS launch through `<prefix>/bin` already writes that stable path,
  unchanged. Homebrew keeps the real file at
  `<prefix>/Cellar/<formula>/<version>/` and `brew upgrade` deletes that
  directory. On Linux `current_exe()` reads `/proc/self/exe`, which always
  resolves symlinks, so a binary launched through `<prefix>/bin` or
  `<prefix>/opt` still wrote its Cellar path, and every client it configured
  failed to start the server after the next upgrade. On macOS the launch path
  is usually kept, but a binary run from its Cellar path directly had the same
  problem. `ServerEntry::command()` now rewrites
  `<prefix>/Cellar/<formula>/<version>/<rest>` to `<prefix>/opt/<formula>/<rest>`
  for any prefix, only when that path exists and resolves to the running binary;
  anything else is written exactly as before.
- An entry 0.7.4 wrote with a Cellar path is reported as outdated
  (`InstallStatus::NeedsUpdate`), so re-running `install` rewrites it to the
  `opt` path. `uninstall` removes it by name as it always did.

## 0.7.4

Fixes from the 2026-11-06 snapshot review (`docs/reviews/2026-11-06-main-snapshot.md`),
one commit per finding ID.

### Daemon lifecycle

- **C1** - The signal self-pipe is now close-on-exec, and the guard stops its
  watcher with a byte rather than waiting for EOF. A daemon that had spawned a
  child process could not idle-exit: the child held a copy of the pipe, the
  watcher never saw EOF, and the daemon hung with its socket already unlinked
  and its `.lock` still held. `tests/idle_exit_with_children.rs` reproduces it.
- **M2** - `serve_daemon` and `serve_daemon_with` document that they fork, and
  on Linux refuse to fork a process that already has more than one thread.
  Other platforms are unchecked and say so.
- **M7** - The idle watcher decides "idle" and raises the shutdown flag under
  one hold of the lock, so a connection cannot be admitted between the two and
  then have the daemon exit underneath it.
- **M9** - A stdio read with a deadline no longer turns into an unbounded read
  when `poll` is interrupted by a signal.
- **N3** - The PID file is `fsync`ed before the rename that publishes it.
- **N6** - After the first SIGTERM/SIGINT, both dispositions return to
  `SIG_DFL`, so a second signal terminates a daemon stuck in shutdown.
- **N9** - Doc: the PID printed by `--daemon` is the intermediate child's; the
  daemon's is in the PID file.

### Daemon API

- **M1** - Add `DaemonOptions::listener_with(|| TcpSocketListener::bind(..))`.
  The closure runs only in the process that will serve, after the mode is
  decided and before the fork, so a shim no longer binds the daemon's port on
  its way past. `DaemonOptions::listener` still binds eagerly, in every mode,
  and its doc says so. Also add `LaunchMode`, `launch_mode()` and
  `launch_mode_from()` so an application can gate its own setup on the same
  decision the dispatch makes. `examples/multi_listener.rs` and the README use
  the new form.

### Tasks

- **M3** - A running task never expires. The TTL is a retention duration
  counted from the terminal transition (`finish` or `cancel`), not from
  creation. Before, a tool call longer than its TTL (5 minutes by default) was
  swept mid-run and its result lost. `finish()` now refuses a non-terminal
  status, and `max_records` eviction takes the record that finished longest
  ago. A tool that never returns now holds its concurrency slot until cancelled.

### HTTP

- **M4** - `HttpServer` runs the `with_tools` setup once at serve time and
  applies the result to each request, instead of rebuilding the server and
  recompiling every tool's JSON Schema per request. A setup error now fails
  `serve` at startup.
- **M5** - A request body the handler never read is discarded through a fixed
  buffer rather than accumulated. A `401`/`403`/`404` could previously cost up
  to `max_message_bytes` of allocation per connection.
- **M6** - Sessions are capped per identity (`MAX_SESSIONS_PER_OWNER = 32`)
  as well as globally, and eviction takes the least-recently-used session with
  no running tasks first.

### Build and release

- **MSRV is now 1.88** (was 1.85). The 1.85 claim was not true for
  `--features auth`: a fresh resolve takes `jsonwebtoken` -> `simple_asn1` ->
  `time` 0.3.55, which needs 1.88. CI gained an MSRV job that checks every
  feature on 1.88 against a fresh resolve.
- `repository` points at `github.com/sovran-la/sml_mcps`, where the crate now
  lives.
- HTTP tests take a free port from the OS instead of counting up from 13000,
  and a test server that fails to start now fails its test. Two test processes
  at once could collide before, and a request could reach the other process's
  server.
- The release workflow publishes the version and changelog entry already in
  the tree, instead of bumping with semver's major/minor/patch, which
  disagreed with `0.BREAKING.FEATUREORFIX`. It refuses to run if the tag exists
  or `CHANGELOG.md` has no section for the version.

## 0.7.3

- Add `DaemonOptions::shim_transform`: a rewrite the `serve_daemon_with` shim
  applies to every message its MCP client sends, before forwarding it to the
  daemon. It is how a daemon learns what only the client's side knows - which
  agent is calling, what directory it runs in - without its author
  re-implementing the shim around `Bridge`. It runs in the local Unix shim
  only, never in the daemon or the `--connect` shim, and never sees what the
  daemon sends back.
- Add `Bridge::run_with_transform`, the same hook for a shim wired by hand.
- A transform that fails or panics keeps its message from being forwarded: a
  request is answered with a JSON-RPC error carrying its id, and a notification
  or response is dropped. The session carries on. See `bridge::transform`.
- Without a transform, the shim forwards exactly as before.

## 0.7.2

- Publish daemon PID files atomically after writing their complete contents.
  Readers can no longer observe an empty or partial PID during startup.
  Failed writes preserve the previous PID file and clean up temporary files.

## 0.7.1

- Add `Cli::remote_connector` so applications can provide an authenticated
  transport for both remote serve and health. A connector error never falls
  back to plaintext. Installed `serve --connect` entries use that same path.
- Expose `transport::SocketStream` and `SocketTransport` for application-owned
  duplex streams with framing, deadlines, and half-close support.

## 0.7.0

### Remote mode: `--connect <host:port>`

An MCP client on one machine can now reach a daemon on another, over the
`TcpSocketListener` the daemon already opens. The same binary, launched with
`--connect <host:port>`, is a shim that dials that listener instead of looking
for a Unix socket.

- **`Server::serve_daemon` / `serve_daemon_with`** gain a fourth `argv` mode.
  `--connect` takes a hostname or an IP literal (`jetson-memory:7211`; the
  resolver decides), validated only as `host:port` with a numeric port. The
  remote shim proxies stdio through the same `Bridge::run` the Unix shim uses.
  It never spawns a daemon, never touches the socket path or its directory or a
  PID file, never reads local configuration, and never retries: an unreachable
  daemon is an error naming the address and a non-zero exit, within a bounded
  connect timeout (10s per resolved address). `--connect` combined with
  `--daemon`, `--foreground` or `--socket` is an argument error.
- **`TcpTransport::connect_timeout(addr, Duration)`** - `connect` with a
  deadline per resolved address, for hosts that drop rather than refuse.
- **`cli`: `install --connect <host:port>`** writes an entry whose arguments
  end in `--connect <host:port>`, in every registry format (the five JSON
  clients and Codex's TOML), so the client launches the binary as a remote
  shim. An existing local entry is reported *updated*. `uninstall` removes the
  entry by name whatever address it carries; it accepts `--connect` so the
  install line uninstalls with one word changed.
- **`cli`: `health --connect <host:port>`** probes the remote daemon - an
  `initialize` and a `ping` over TCP - and reports `ok - <addr> is serving
  <name> <version>`, instead of calling the author's `on_health` handler. A
  bad value exits 2; an unreachable or non-MCP peer exits 1 naming the address.
- **`cli`: `ServerEntry::with_connect(addr)`** and the public field
  `ServerEntry::connect: Option<String>`. `arguments()` is now the one place
  the argument list is assembled, and both config writers and both
  `check_existing` comparisons go through it.
- A bare-entry server (`ServerEntry::new("x", &[])`) launched as
  `<binary> --connect host:port` dispatches to `serve` with the flag, as it
  does when launched bare.

### Source break

`ServerEntry` has a new public field, `connect`. Code that builds the struct as
a literal must add `connect: None`; `ServerEntry::new` and the builders are
unchanged. This is the break that puts the release at 0.7.0 rather than 0.6.2;
nothing else in the public API changed shape.

### Security note

TCP is in the clear. The daemon's TCP listener must be bound to an interface
only trusted machines can reach - a Tailscale address - never a public one.
This release adds no encryption and no authentication; it adds a client for the
listener that was already there.

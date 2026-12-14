# Changelog

Before 1.0, versioning is `0.BREAKING.FEATUREORFIX`. Compatible additions
and fixes increment the last component; breaking changes increment the middle.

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

# Environment Variables

Environment variables read by the engine, the CLI and the launchers. Test-only
env vars (e.g. `UNIDRIVE_INTEGRATION_TESTS`) and those of the `scripts/` tools
live in their respective documentation, not here.

## IPC

### `UNIDRIVE_IPC_WRITE_TIMEOUT_MS`

How long `IpcServer`'s non-blocking write loop waits for progress.
Applies to every byte written to a connected IPC client (broadcast
events, verb replies, initial state dumps). The deadline starts again
whenever the kernel accepts bytes, so a large reply that keeps moving
is never cut; when it passes without the kernel accepting more bytes,
the client is dropped and the close-listener fires. The wait does not
hold the writer's thread.

- **Default:** `5000` (5 seconds)
- **Accepted range:** `100..600000` (100ms..10min)
- **Out-of-range or unparseable values silently fall back to the default.**
- **Code:** `core/app/daemon/src/main/kotlin/org/krost/unidrive/sync/IpcServer.kt`, `writeNonBlocking`.

Raise this when an operator is seeing legitimate `Write timeout exceeded
for IPC client` log lines on a system with known socket back-pressure
(e.g. laptop sleep cycles, kernel-side throttling, intermittently slow
filesystem on the receiving side). Do not raise it to mask
`Dispatchers.IO` saturation — that's a structural bug, not a tuning
problem. See `docs/dev/specs/ipc-transport-dispatcher-isolation-design.md`
for the history.

### `UNIDRIVE_IPC_IDLE_TIMEOUT_MS`

How long an IPC connection may go without sending a request before
`IpcServer` closes it (no line is written; the client reads end of stream).
Never closed for being idle: a `sync.subscribe` subscriber, a connection
that has used any `hydration.*` verb (a mount client: its open handles and
its event subscription live on its connections), and a connection that has
used `history.subscribe` (its snapshot stream lives on the connection).
Time spent waiting for a reply does not count.

- **Default:** `1800000` (30 minutes)
- **`0`** switches the idle close off.
- **Accepted range:** `60000..86400000` (1 min..24 h); a value outside it is
  clamped to the nearer bound.
- **Negative or unparseable values fall back to the default.**
- **Code:** `core/app/daemon/src/main/kotlin/org/krost/unidrive/sync/IpcServer.kt`, `parseIdleTimeoutMs`, `idleExpired`.

The daemon closes an idle connection only between requests, so a request
that meets that close was not processed. End of stream before any reply byte
does not prove that by itself: a reply that could not be written and a
daemon stop while the handler runs end the stream after the handler ran. A
client that pools connections resends such a request once on a new
connection only when the verb is idempotent (ipc-write-protocol.md section 1).

### `UNIDRIVE_IPC_MAX_CLIENTS`

How many authenticated IPC connections `IpcServer` serves at once. One more
connection reads `{"ok":false,"error":"too_many_clients"}` and is closed; it
is never served. Connections still in their handshake do not count: up to 4
of them may wait beside the served ones (a fifth closes the one that has
waited longest). Read-scope connections may take all but cap/8 of the slots
(at least 1, at most 4 kept for full scope; 28 at the default); a read-scope
handshake over that limit gets `too_many_clients` as its `hello.proof` reply
(ipc-write-protocol.md section 1).

- **Default:** `32`
- **Accepted range:** `4..256`; a value outside it is clamped to the nearer
  bound.
- **Unset, unparseable, `0` or negative values fall back to the default.**
- **Code:** `core/app/daemon/src/main/kotlin/org/krost/unidrive/sync/IpcServer.kt`, `parseMaxClients`.

The Windows client alone may hold 8 connections (a pool of 6 plus 2
subscriptions); the CLI, the tray, the status UI and scripts share the rest.
The daemon logs `IPC: max clients (N) reached, refusing connection` when the
cap is hit, and the start line names the value in use (`max_clients=`).

### `UNIDRIVE_IPC_DIR`

The folder that holds the profiles' IPC sockets (`unidrive-<profile>.sock`),
instead of the default one. Set it to the same value for the daemon and for
every client (CLI, mount co-daemon, front-ends): a client looks for the socket
only in the folder its own environment names.

- **Default (unset or blank):** Linux and macOS: `/run/user/<uid>` when it is
  a real directory owned by the user with mode `700`, else
  `<java.io.tmpdir>/unidrive-ipc-<uid>` (created with mode `700`). Windows:
  `<java.io.tmpdir>\unidrive-ipc` (owner-only).
- **Value:** an absolute path; a relative one is refused. The folder is
  created if missing and must pass the same checks as the default one (a real
  directory, owned by the user, mode `700` on POSIX; on Windows a plain
  directory with an accepted owner, made owner-only). The socket path must fit
  107 bytes, else the start is refused and names this variable.
- **`XDG_RUNTIME_DIR` is not read.** The default uses the fixed path
  `/run/user/<uid>` whatever that variable says; this variable is the only way
  to move the socket.
- On Windows, do not point it into `%LOCALAPPDATA%`: an MSIX-packaged process
  sees that folder through a private view, and a socket written there is
  invisible to processes outside the package.
- The hydration cache folder of a profile does not move with the socket.
- **Code:** `core/app/engine-core/src/main/kotlin/org/krost/unidrive/sync/IpcSocketDir.kt`,
  `core/app/daemon/src/main/kotlin/org/krost/unidrive/sync/IpcSocketPaths.kt`.

## OneDrive

### `UNIDRIVE_ONEDRIVE_OAUTH_PORT`

Loopback port the browser sign-in (`unidrive auth`) listens on for the OAuth
redirect. The redirect URI sent to Microsoft is built from it
(`http://127.0.0.1:<port>/callback`; the profile key `oauth_redirect_host = "localhost"` selects `localhost` instead, a fallback for one release).

- **Default:** `8080`
- **Accepted range:** `1..65535`
- **An unusable value is logged as a warning and the default is used.**
- **Code:** `core/providers/onedrive/src/main/kotlin/org/krost/unidrive/onedrive/OneDriveConfig.kt`.

Set this when another program already holds 8080: sign-in then fails with
`Cannot listen on 127.0.0.1:8080 ...`. Microsoft must accept the redirect URI
for the chosen port. Matching of a `localhost` redirect is documented to ignore
the port, but a non-default port has not been tried against this app
registration. `unidrive auth --device-code` needs no port at all.

## Internxt

### `INTERNXT_NOTIFICATIONS`

Opt-in switch for the socket.io wake-signal client (the connection to
Internxt's change feed that lets a watching daemon sync early instead of
waiting for the next poll).

- **Default:** off (unset): the notifications host is never contacted, the
  engine logs one INFO line (`Internxt notifications are off (opt in with
  INTERNXT_NOTIFICATIONS=on); sync polls only`) and sync polls only.
- **Values:** `on`, `1` or `true` (any case) start the client. Any other value
  leaves it off.
- **Code:** `core/providers/internxt/src/main/kotlin/org/krost/unidrive/internxt/InternxtConfig.kt`,
  `InternxtProvider.ensureNotificationsClient`.

The feed is only a latency optimisation; polling alone is always correct.
Only a process that registers a remote-change listener can open the socket,
and only with the switch on: `sync --watch`, and a daemon with an active
poller and a positive poll interval (`DaemonRuntime`). One-shot commands
register no listener, so they never contact the host and emit no "off" INFO
line when the variable is unset; a polling daemon logs that line once per
provider. If the host (`INTERNXT_NOTIFICATIONS_URL`, default
`https://notifications.internxt.com`) is merely unreachable (offline, timeout,
refused, 5xx), the client logs one WARN per outage and keeps reconnecting in
the background with socket.io's own backoff (1 s up to 60 s). If the endpoint
cannot be the notifications server (its TLS certificate is not valid for the
host name or not trusted, or the websocket upgrade is answered with a
non-upgrade status: 2xx, 3xx, 404, 410), the client logs one WARN and stays off
for the rest of the process; restart the process to try again. These
paragraphs apply only when the switch is on.

### `INTERNXT_NOTIFICATIONS_URL`, `INTERNXT_CLIENT_VERSION`, `INTERNXT_CRYPTO_KEY`

Overrides for what Universal Drive presents to the Internxt gateway; leave them unset.
`INTERNXT_NOTIFICATIONS_URL` is the websocket host above. `INTERNXT_CLIENT_VERSION`
replaces the `internxt-version` header (default: the build's own version) and
exists only for the case that the gateway rejects that string.
`INTERNXT_CRYPTO_KEY` replaces the application key used to wrap the login
password. The client name is fixed to `universal-drive-core`, and no desktop-client header
is sent; the former `INTERNXT_CLIENT_NAME` and `INTERNXT_DESKTOP_HEADER` are
removed and ignored.
- **Code:** `core/providers/internxt/src/main/kotlin/org/krost/unidrive/internxt/InternxtConfig.kt`, `InternxtHeaders.kt`.

### `INTERNXT_API_URL` (tests only)

For test override. Points every Internxt Drive API request of the process —
the auth calls (`/auth/login`, `/users/refresh`) and the listings and folder
walks under `/drive` — at another base URL, so a local fault proxy can fail
the service on demand. Accepted is only a plain `http` URL whose host is
loopback (`http://127.0.0.1:<port>/drive`, `http://localhost:<port>/...` or
`http://[::1]:<port>/...`); any other value (https, a non-loopback host,
garbage) makes the process fail fast with an error naming the variable and
the accepted form. Unset, behaviour is unchanged (the default
`https://gateway.internxt.com/drive`). The metrics classifier counts the
loopback host as the API, so per-endpoint request stats keep working under
the proxy.
- **Default:** unset (the constant above).
- **Code:** `core/providers/internxt/src/main/kotlin/org/krost/unidrive/internxt/InternxtConfig.kt` (`resolveApiBaseUrl`), `InternxtEndpoints.kt`, `InternxtApiService.kt`, `AuthService.kt`.

### `INTERNXT_BRIDGE_URL` (tests only)

For test override. The same seam as `INTERNXT_API_URL`, for the bridge
host: the shard sessions, the file info and the upload finish go to this
base URL instead of `https://api.internxt.com`. Together the two seams let
a process run against a self-hosted, Internxt-compatible stack on
loopback without one request addressing `internxt.com`. The accepted form
is the same (plain `http` on `127.0.0.1`, `localhost` or `::1`, with or
without a path); a trailing slash is dropped; anything else fails the
process fast, naming the variable. Unset, behaviour is unchanged.
- **Default:** unset (the constant above).
- **Code:** `core/providers/internxt/src/main/kotlin/org/krost/unidrive/internxt/InternxtConfig.kt` (`resolveBridgeBaseUrl`), `InternxtEndpoints.kt`, `InternxtApiService.kt`.

## Launchers and the JVM

Read by the launchers (`unidrive`, `unidrive.ps1`) and by `DaemonAutospawn`
when a command starts a daemon; the static flags themselves are in
`dist/launcher/jvm-flags.txt` (the single source for the launchers, `install.sh`
and the Windows client's `EngineHost.JvmFlags`).

### `UNIDRIVE_XMX`

The maximum heap as a bare size without the `-Xmx` prefix (`512m`, `2g`).
- **Default:** `2g`. A blank value counts as unset.

### `UNIDRIVE_LOCALE`

`xx` or `xx_YY` (also `xx-YY`): sets `-Duser.language` and `-Duser.country` of
the JVM; the `--locale=xx_YY` command-line option wins over it. A daemon that a
command autospawns inherits the parent's locale.

### `UNIDRIVE_DIAG_DIR`

The folder for post-mortem diagnostics: fatal-crash `hs_err_pid<pid>.log`
files, the OOM heap dump (only with `UNIDRIVE_HEAP_DUMP=1`) and each daemon's bounded GC log (`gc-<profile>.log`,
5 files of 10 MB per profile, only for `daemon run`, `sync --watch` and
`autostart`); those daemon launches also carry `-XX:TrimNativeHeapInterval=60000` (Linux only: returns glibc's freed native memory) and `-XX:G1PeriodicGCInterval=300000`
(an idle-time G1 collection every 5 minutes that returns the heap an upload burst grew;
one-shot commands do not get it). The profile is the `daemon run <profile>` argument, else the global
`-p`/`--provider` value, else `default` (`gc-default.log`). Before this, every
daemon wrote one shared `gc.log`, which a second daemon could not rotate;
`gc.log` and its `gc.log.N` rotations are the legacy name for one release and
can be deleted once no daemon of an older build runs.
- **Default:** `%LOCALAPPDATA%` + `/unidrive/diagnostics` on Windows,
  `~/.local/share/unidrive/diagnostics` on Linux. Created on start.

### `UNIDRIVE_HEAP_DUMP`

`1` makes a JVM that runs out of memory write a heap dump; anything else, or
unset, writes none (the default). A dump holds what the process had in memory,
the account tokens and the keys included, so it is for debugging only. Asked for,
the diagnostics folder must be private to the user (Linux: mode 700 and owned by
the user; Windows: no access for anyone but the user, SYSTEM and Administrators),
else no dump is written and the launcher says so; the dump is one fixed file per
profile, `heap-<profile>.hprof`. Dumps older than seven days are deleted at every
start. The JVM exits on an out-of-memory error in any case (`-XX:+ExitOnOutOfMemoryError`),
and the supervisor starts the daemon again.

### `UNIDRIVE_LOG_LEVEL`

`warn`, `info` or `debug` (case-insensitive): the level of the engine's own
(`org.krost.unidrive`) log lines in `unidrive.log` and in a daemon's
`unidrive-<profile>.log`. An unset or blank value is `info`; any other value is
`info` too, with one warning line at start.
- **Default:** `info`. A DEBUG session (a capture harness, the Windows client's
  `EngineHost`, a repro run) sets `UNIDRIVE_LOG_LEVEL=debug`.
- A running daemon keeps this value as its configured level. The `daemon
  log-level` command (the `daemon.log_level` verb) changes the level of one logger
  group until a reset or the daemon stops; a level finer than `info` returns to
  the configured one after at most an hour (10 minutes by default).
- The per-request lines (`org.krost.unidrive.http.RequestId`, one for each
  request and each response) are written only at `debug`, and only to
  `requests.<yyyy-MM-dd>.log` in the log folder (2 days, 20 MB in all), not to
  the engine log.
- **Code:** `LogLevelPolicy.kt`, `core/app/cli/src/main/resources/logback.xml`.

### `UNIDRIVE_COROUTINE_DEBUG`

`1` (any non-blank value other than `0`) arms the daemon's coroutine-dump
facility: the launcher adds the probe jar beside the fat jar as a `-javaagent`
(a running JVM cannot be armed), and creating `coroutine-dump.trigger` in the
profile folder makes the daemon write every live coroutine to
`coroutine-dump.txt` next to it. A debugging-session cost; leave it off.
- **Code:** `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/CoroutineDebug.kt`.

### `UNIDRIVE_JAVA`, `UNIDRIVE_JVM_DIR` (launchers)

`UNIDRIVE_JAVA=/path/to/bin/java` picks the runtime on both platforms. Otherwise
the Linux launcher uses `java` on `PATH` when it is 25 or newer, else the newest
25+ JDK under `UNIDRIVE_JVM_DIR` (default `/usr/lib/jvm`), else `java` on `PATH`;
the Windows launcher prefers the bundled runtime image a platform package ships
in a `runtime-image` folder next to the launcher, else next to the fat jar, else `java` on `PATH`. Both refuse Java below 25. See
`dist/README.md` and `README.md`.

### `UNIDRIVE_ASCII`

`1` (any non-empty value other than `0`) forces the ASCII fallback for the
status glyphs; useful for CI and log-scraping pipelines.
- **Code:** `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/GlyphRenderer.kt`.

### `UNIDRIVE_MOUNT_BIN`

Explicit path to the Linux co-daemon binary for `unidrive mount`. Set to a
non-blank value, it is used as given (an empty or blank value counts as unset): a missing file is refused with exit 78 and no fallback (any
existing file qualifies, matching `checkBinaryExists`). Unset, the search takes the
first executable of `~/.local/lib/unidrive/unidrive-mount` (the co-daemon's own
release tarball) and `/usr/lib/unidrive/unidrive-mount` (deb/rpm/AUR packages),
and the refusal message names every path tried.
- **Code:** `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/MountCommand.kt` (`chooseBinary`).

## Configuration and secrets

### `UNIDRIVE_CONFIG_DIR`

The config folder (`config.toml`, the profile folders, the vault). The
`-c`/`--config-dir` option wins over it. Unset, the folder is
`~/.config/unidrive` when a `config.toml` is there, else `%APPDATA%\unidrive`
on Windows, else `~/.config/unidrive`. `XDG_CONFIG_HOME` is not read.
- **Code:** `core/app/sync/src/main/kotlin/org/krost/unidrive/sync/SyncConfig.kt` (`resolveConfigDir`).

### `UNIDRIVE_STRICT_CONFIG`

`1`, `true` or `yes` (any case): an unknown section in `config.toml` stops the
command with an error instead of a warning line.
- **Code:** `SyncConfig.kt` (`isStrictConfigMode`).

### `UNIDRIVE_VAULT_PASS`, `UNIDRIVE_XTRA_PASS`, `CREDENTIALS_DIRECTORY`

The vault passphrase and the X-tra passphrase. Each is resolved in this order:
the environment variable, the systemd credential file in
`$CREDENTIALS_DIRECTORY` (`unidrive-vault-pass`, `unidrive-xtra-pass`), for
the X-tra passphrase the copy in an unlocked vault (`vault xtra-set`), the
unlock helper (`[general] unlock_helper`), the console prompt. The
environment variables are the weakest source (any process of the same user can
read them); see "Unattended vault unlock" in the root README. Neither is passed
on to the processes the engine starts, except the daemon it autospawns.
- **Code:** `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/PassphraseChain.kt`,
  `core/app/core/src/main/kotlin/org/krost/unidrive/io/ChildProcess.kt`.

### `S3_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`

Not read. Neither `unidrive profile add --type s3` nor the start of an S3 profile
takes a value from them (#1475): the bucket and the keys come from `config.toml`
(protected per field), written by `profile add` from `--option bucket=...`,
`--option access_key_id=...` and `--secret-stdin` for the secret. A profile that
lacks one is refused at start with `Required property '<field>' is missing`. See
`core/providers/s3/README.md`.

### `UNIDRIVE_DROPBOX_CLIENT_ID`, `UNIDRIVE_DROPBOX_OAUTH_PORT`

Dropbox: the app key when the profile has no `client_id`, and the loopback
port of the OAuth callback (default `8080`, `1..65535`; an unusable value is
logged and the default used). See `core/providers/dropbox/README.md`.
- **Code:** `core/providers/dropbox/src/main/kotlin/org/krost/unidrive/dropbox/DropboxConfig.kt`.

## Engine

### `UNIDRIVE_WATCHER_DEBOUNCE_MS`

How long the local watcher of `sync --watch` holds a changed path before it
hands it to the next pass; each new event for the path starts the wait again.
- **Default:** `2000`. Negative or unparseable values fall back to the default.
- **Code:** `core/app/sync/src/main/kotlin/org/krost/unidrive/sync/LocalWatcher.kt`.

### `SQLITE_TMPDIR`, `TMPDIR`

SQLite's own choice of temp folder on Linux and macOS (`SQLITE_TMPDIR`, then
`TMPDIR`, then `/var/tmp`, `/usr/tmp`, `/tmp`). The engine reads them the same
way to check for free space before it rewrites (`VACUUM`) a state database.
The Linux launcher also passes `TMPDIR` (default `/tmp`) to the JVM as
`-Djdk.net.unixdomain.tmpdir`.
- **Code:** `core/app/engine-core/src/main/kotlin/org/krost/unidrive/sync/RewriteRoom.kt`.

## Platform and terminal

- `HOME`, `LOCALAPPDATA`, `APPDATA`, `USERPROFILE`: the platform folders the
  defaults above and in [`docs/user/local-data.md`](user/local-data.md) are built from.
- `XDG_CACHE_HOME`: the base of the hydration and ignore-rule caches
  (default `~/.cache`).
- `XDG_DATA_HOME`: where a mirror profile's local deletes go when they go to
  the desktop trash (`$XDG_DATA_HOME/Trash`, default `~/.local/share/Trash`).
  The log and data folders do not follow it: they are always
  `~/.local/share/unidrive` on Linux.
- `RUST_LOG`: the Linux FUSE co-daemon's log filter; `mount` sets it to
  `info` when it is unset or blank.
- `NO_COLOR` (set) or `TERM=dumb` switch ANSI colour off in the CLI output.
- `WT_SESSION` (set by Windows Terminal): on Windows the CLI uses emoji status
  glyphs only when it is set (see also `UNIDRIVE_ASCII`).

Not read: `XDG_RUNTIME_DIR` (see `UNIDRIVE_IPC_DIR`) and `XDG_CONFIG_HOME`
(see `UNIDRIVE_CONFIG_DIR`).

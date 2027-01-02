# `unidrive daemon` — per-profile long-lived IPC server

**Status:** implemented (first draft 2026-05-25; the daemon runs: `daemon.status` and `refresh.run` are registered in `DaemonRuntime`, and `ipc-write-protocol.md` is the wire contract in force). The IPC server, its authentication and the profile lock are in `:app:daemon`, the `hydration.*` handler in `:app:hydration`, `DaemonRuntime` and the daemon's own verb handlers (such as `refresh.run`) in `:app:cli`. A mount daemon builds the core host (`mountCoreHost` in `:app:engine-core`) and no `SyncEngine` (#265), so its `refresh.run` enumerates the cloud into `state.db`; the `SyncEngine` refresh path named below is the mirror daemon's.
**Branches affected:** `unidrive` main repo (`core/app/cli/`, `core/app/sync/` minor), `unidrive-mount-linux` sibling (error-message wording only)
**BACKLOG entry this spec resolves:** "`unidrive mount` has no JVM-side IPC server lifecycle (mount-only mode is dead-on-arrival)" — High tier in `BACKLOG.md`.
**BACKLOG entries this spec defers:**
- "Convert `unidrive sync` into a client of the `unidrive daemon` process (daemon-decomposition phase 2)" — Medium tier.
- "Auto-spawn `unidrive daemon` on first client connection (daemon-decomposition phase 3)" — Medium tier.
- Mode-mutex spec `mount-sync-mode-mutex-design.md` becomes deletable scaffolding once phase 2 lands; this spec amends it but does not retire it.

## 1. Problem

The existing `unidrive mount` command was never functional standalone. `MountCommand.run()` spawns the Rust co-daemon (`unidrive-mount` from `../unidrive-mount-linux`) and supervises it, but it never instantiates an `IpcServer`. The Rust co-daemon connects to `/run/user/<uid>/unidrive-<profile>.sock` expecting a JVM-side handler to be listening — there is none.

Pre-mode-mutex, the workflow happened to work when an operator ran `unidrive sync -w` concurrently in another terminal: `SyncCommand` creates an `IpcServer` (at `SyncCommand.kt:308`) which the co-daemon then connected to. Phase 1 of the mode-mutex work (spec `mount-sync-mode-mutex-design.md`) correctly forbids concurrent sync + mount per profile, closing the only path that ever made standalone mount work. Live smoke on 2026-05-24 surfaced the gap: `failed to connect IPC at /run/user/1000/unidrive-personal_onedrive.sock: io: Connection refused (os error 111)`.

This spec introduces `unidrive daemon` — a per-profile, long-lived JVM that owns the IPC server, auth/provider session, and `state.db` handle. `mount` becomes a thin client of the daemon. `sync` stays unchanged in this phase; conversion to a daemon client is the phase-2 follow-up filed in BACKLOG.

## 2. Goals and non-goals

### Goals

> **Note (2026-10-05):** G3's discovery default and the daemon's timers (the `sync_root` rescan of archive#510) are revisited under [`docs/adr/independent-profiles.md`](../../adr/independent-profiles.md) (archive#560, archive#463).

- **G1:** `unidrive mount` works end-to-end without requiring a concurrent `sync` process.
- **G2:** One daemon process per profile. Multiple profiles run multiple daemons.
- **G3:** Daemon acts on IPC verbs, plus a small set of documented timers. No background reconcile loops (it never plans or executes a local→remote delete on its own) and no auto-bootstrap. **Remote-change discovery (archive#463, mount-view-refresh-design.md §5):** `unidrive daemon run` polls the cloud by default: ONE in-process timer fires the same one-way enumerate path as `sync.enumerate` every `daemon_poll_seconds` (profile key, default 60 s; `--poll-interval <duration>` overrides, `0` = off). The first poll runs at start, so a daemon that comes back from a stop or an outage catches up at once. Each poll is an incremental delta from the stored cursor (Internxt: two `updatedAt`-filtered listings; an unavailable answer ends the poll instead of walking the tree). ±10% jitter; serialised by the `sync.enumerate` in-flight guard and skipped while a `refresh.run` is in flight, so polls never overlap an enumeration or a refresh; on a provider failure the interval backs off (×4 per consecutive failure, capped at 10 min, starting escalated after a restart into a known failure streak), and so does a pass that succeeds but leaves the recovery latch set (the next pass would list the whole drive again, mount-view-refresh-design.md §3.1.1), and a hydration or upload that succeeds ends the back-off (next poll one plain interval after the failed one). Cancelled at shutdown. The notification channel is not reliable, and a mount profile has no other way to learn what changed in the cloud (archive#560 Option 2: a mirror and a mount profile on one account exchange changes only through the cloud). The other documented timers are the pending-upload and dirty-overwrite replay at start (archive#493, archive#605) and the hydration cache sweep (archive#450). The sync-root rescan (archive#504) retired with the archive#560 cutover: a mount profile touches no sync root.
- **G4:** State-of-the-cloud population is the operator's choice via a new IPC verb `refresh.run`, exposed through a thin `unidrive refresh` client (replacing today's standalone refresh JVM).
- **G5:** Lifecycle is explicit and operator-visible: `unidrive daemon run|status|stop` subcommands. Foreground run; operator backgrounds via shell or wrapper.
- **G6:** Mode-mutex extends to two-way exclusion: `sync` ⇄ `daemon` per profile. Mount becomes a daemon client, not a lock holder. The existing `Mode.MOUNT` enum value is removed.
- **G7:** Fail-fast on startup: daemon authenticates BEFORE binding the socket; on auth failure, no socket is ever created. **The locked start (issue#796) is the one exception:** a daemon whose vault has no answering source binds its socket before the provider exists, serves the locked phase's eight verbs (`daemon.status` in its locked shape, section 4.3; `vault.unlock`, `vault.lock`, `vault.internxt_password.set` / `.clear`, `presence.challenge` / `.enroll`, `daemon.shutdown`) and answers every other documented verb (`IpcAuth.VERB_CLASSES`) with `{"ok":false,"error":"vault_locked"}` until `vault.unlock` has let the provider tail authenticate and register its handlers (gkrost/unidrive-cli#1329, contract level 35, capability `vault-locked:v1`). A name that is no documented verb still answers `unknown_verb`; the scope and presence checks still run first. An authentication failure after the unlock ends the daemon as F2 does.
- **G8:** Graceful shutdown with a 20 s deadline: up to 10 s for the uploads that are transferring to finish (gkrost/unidrive-cli#72), then the 10 s cleanup headroom it had before (the `MountCommand.SIGTERM_GRACE_MS` convention). After deadline, in-flight RPCs are abandoned and the daemon exits.

### Non-goals

- **NG1:** Auto-spawning the daemon from clients. Operator runs `unidrive daemon run <profile>` explicitly. Filed as decomposition phase-3 in BACKLOG.
- **NG2:** Converting `unidrive sync` into a daemon client. Sync still owns its own `IpcServer` + reconcile loop. Filed as decomposition phase-2 in BACKLOG.
- **NG3:** Systemd-user-unit generation. Covered inside the phase-3 BACKLOG entry.
- **NG4:** Daemon multiplexing multiple profiles. One profile per daemon process; no shared state across daemons.
- **NG5:** Persisting the refresh cursor between runs. A new `refresh.run` re-enumerates the full cloud root. Persistent cursors are the tracking-set engine's concern, not this spec's.
- **NG6:** Auto-retry on auth failure during normal operation. Token refresh on 401 stays handled by the existing provider HTTP client; whole-session auth failure during normal operation surfaces as `provider_error` to the client, daemon stays up.
- **NG7:** UI changes (the Linux systray UI). The UI already speaks IPC; it will connect to the daemon's socket transparently once the daemon exposes the same verbs the sync `IpcServer` does.
- **NG8:** Backwards-compat for standalone `unidrive refresh`. The pre-spec behaviour was a standalone JVM running the refresh path against the provider directly. Post-spec, `unidrive refresh` becomes a thin client that requires a running daemon. Operators who used `unidrive refresh` standalone (without a sync watcher) get a clear "daemon not running" error and the same hint pointing at `unidrive daemon run`. This is a deliberate UX change consistent with the daemon model — fragmenting the refresh path between "standalone JVM" and "daemon RPC" would defeat the single-source-of-truth invariant the daemon establishes. Trade-off acknowledged: scripts that called `unidrive refresh <profile>` in cron jobs without managing a daemon will break. Migration: wrap with `unidrive daemon run <profile> & sleep 2 && unidrive refresh <profile> && unidrive daemon stop <profile>` or move to systemd-user-unit when phase-3 ships.

## 3. Architecture

### 3.1 Component picture

```
                    ┌──────────────────────────────────────────────┐
                    │  unidrive daemon run personal_onedrive         │
                    │  (long-lived JVM, one per profile)           │
                    │                                              │
                    │  ┌────────────────────────────────────────┐  │
                    │  │  ProcessLock (Mode.DAEMON)             │  │
                    │  └────────────────────────────────────────┘  │
                    │  ┌────────────────────────────────────────┐  │
                    │  │  Provider (OneDrive | Internxt)        │  │
                    │  │  authenticated at startup              │  │
                    │  └────────────────────────────────────────┘  │
                    │  ┌────────────────────────────────────────┐  │
                    │  │  StateDatabase (single connection,     │  │
                    │  │  rollback-journal mode (SQLite default),│ │
                    │  │  daemon-lifetime, @Synchronized API)   │  │
                    │  └────────────────────────────────────────┘  │
                    │  ┌────────────────────────────────────────┐  │
                    │  │  IpcServer @ /run/user/<uid>/          │  │
                    │  │    unidrive-<profile>.sock             │  │
                    │  │  Handlers:                             │  │
                    │  │    hydration.* (existing)              │  │
                    │  │    refresh.run (new)                   │  │
                    │  │    daemon.status (new, read-only)      │  │
                    │  │    sync.subscribe (re-used)            │  │
                    │  └────────────────────────────────────────┘  │
                    └──────────────────────────────────────────────┘
                                       ▲          ▲
                          ┌────────────┘          └─────────────┐
                          │ IPC                                 │ IPC
                ┌─────────┴───────────┐               ┌─────────┴───────────┐
                │ unidrive mount      │               │ unidrive refresh    │
                │ (Kotlin process     │               │ (Kotlin client)     │
                │  + Rust co-daemon)  │               │  issues refresh.run │
                │  uses hydration.*   │               │  + subscribes to    │
                │                     │               │  progress events    │
                └─────────────────────┘               └─────────────────────┘
```

### 3.2 Lifecycle state machine

```
   [ unidrive daemon run <profile> ]
              │
              ▼
   ┌──────────────────────────────┐
   │ Acquire ProcessLock(DAEMON)  │──── fails ───▶ Print contention error, exit 1
   └──────────────────────────────┘    (mirrors Mode.SYNC contention shape)
              │ acquired
              ▼
   ┌──────────────────────────────┐
   │ Open StateDatabase           │──── fails ───▶ Print error, release lock, exit 1 (F4)
   └──────────────────────────────┘──── corrupt ─▶ Mount mode: move it aside, open a fresh one,
              │ opened                (F4a)        rebuild from the cloud (goes on as opened).
              │                                    Other modes, or the move fails: print error,
              │                                    release lock, exit 65 (EX_DATAERR)
              ▼
   ┌──────────────────────────────┐
   │ Issue the IPC tokens         │──── refused ─▶ "IPC startup refused: ..." line,
   │ (ipc-authentication.md §2)   │                release lock, exit 78 (EX_CONFIG)
   └──────────────────────────────┘
              │ issued
              ▼
   ┌──────────────────────────────┐
   │ Vault: no answering source?  │──── yes (locked start, issue#796) ───▶ bind the socket now; serve the
   └──────────────────────────────┘    locked phase: daemon.status {locked:true}, the vault and presence
              │ unlocked / no vault     verbs, daemon.shutdown; every other documented verb answers
              │                         vault_locked (#1329) ── vault.unlock ──▶ on to authenticate,
              │                         the socket stays bound ── daemon.shutdown ──▶ cleanup
              ▼
   ┌──────────────────────────────┐
   │ provider.authenticate()      │──── fails ───▶ Print auth error, release lock, exit 78 (F2)
   └──────────────────────────────┘    (NO socket bound, NO .lock.pid lingering)
              │ authed
              ▼
   ┌──────────────────────────────┐
   │ IpcServer.start() — calls    │──── bind fails ▶ Release lock, exit 1
   │ reclaimStaleSocket internally│   (no retry — see F3)
   └──────────────────────────────┘
              │ bound
              ▼
   ┌──────────────────────────────┐
   │  SERVE (idle/serving RPCs)   │ ◀─── SIGTERM ──┐
   └──────────────────────────────┘                │
              │                                    │ initiate graceful shutdown
              │                                    │
              ▼                                    │
   ┌──────────────────────────────┐                │
   │ Refuse new connections;      │ ──── 20s ────▶ Force shutdown:
   │ wait for in-flight RPCs;     │    deadline    cancel coroutines,
   │ cancel refresh.run if any;   │                drop connections
   │ drain transferring uploads   │
   │ (≤10s), cancel the rest      │
   └──────────────────────────────┘
              │
              ▼
   ┌──────────────────────────────┐
   │ Close IpcServer;             │
   │ close StateDatabase;         │
   │ release ProcessLock;         │
   │ remove socket file           │
   └──────────────────────────────┘
              │
              ▼
            exit 0
```

### 3.3 Component responsibilities

- **`DaemonCommand` (new, `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/DaemonCommand.kt`)** — owns the lifecycle state machine in §3.2. Constructs Provider, StateDatabase, Hydration, IpcServer in that order. Registers handlers. Installs a SIGTERM shutdown hook. Runs `runBlocking { ... }` until socket closes. **Implementer note on testability:** the existing `SyncCommand` reads all its dependencies through `@ParentCommand parent: Main` (see `SyncCommand.kt:213, 230-255`), which prevents instantiation without picocli wiring. T1 requires the daemon's lifecycle to be exercisable from a JUnit test without spawning a JVM. To make T1 cleanly implementable, `DaemonCommand` should be structured as a picocli-thin shell that delegates to a separately-constructable `DaemonRuntime` class taking its dependencies (profile config, provider factory, lock file path, db path, socket path) as constructor arguments. The picocli class reads them off `parent: Main`, the test fixture constructs them directly. This avoids the test-harness friction the audit flagged as Issue 4 (2026-05-25 spec review); the implementation plan handles the exact split.
- **`DaemonStatusCommand` (new)** — reads `~/.config/unidrive/<profile>/.lock.pid`. If absent, prints "no daemon running for profile '<X>'" to stderr and exits 1. If present, prints `pid <N>, mode <X>` immediately from the file, THEN attempts to RPC the daemon for the richer fields (uptime, refresh-in-flight, clients connected). If the RPC fails (daemon mid-shutdown, socket gone), still prints the file-derived data plus a "daemon socket unreachable" note. Read-only; never acquires the lock.
- **`DaemonStopCommand` (new)** — reads `.lock.pid`. If absent, prints "no daemon running" + exit 0 (idempotent stop). If present and mode is `daemon`, sends the `daemon.shutdown` verb over the socket (the daemon's own clean shutdown, the same on every OS) and waits up to 22s (`STOP_DEADLINE_MS`: 20s grace, 10s upload drain + 10s cleanup, + 2s buffer) for the process to exit, then reports the outcome. It calls `Process.destroy()` (SIGTERM on POSIX; `TerminateProcess` on Windows, which skips the shutdown hooks) only as the fallback: after the 22s, or at once when the daemon did not accept the verb (socket unreachable, a refusal), and then waits 5s more. After a presence refusal of `daemon.shutdown` (`[general] require_presence = "admin"`) it calls neither: it exits 1 and names `--force`, with which it destroys the process anyway. Without `--force` it also refuses while a FUSE mount the daemon serves is live. Does not acquire the lock itself. If mode is not `daemon` (e.g. `sync`), refuses with a clear error.
- **`RefreshCommand` (existing, refactored)** — becomes a thin client. Connects to the daemon socket; issues `sync.subscribe` first; then issues `refresh.run`; subscribes to progress events; prints them to stdout; exits when the daemon emits the `refresh.done` terminal event. If `Connection refused`, prints a clear error pointing at `unidrive daemon run`. The pre-existing standalone-JVM refresh path (calling `SyncCommand.run()` with `skipTransfers=true`) is removed from `RefreshCommand`; that code body moves into the daemon's `RefreshRpcHandler`.
- **`MountCommand` (existing, modified)** — removes the `parent.acquireProfileLockForMount()` call. Still constructs the socket path via `IpcServer.defaultSocketPath(profile.name)`. Still supervises the Rust co-daemon subprocess. On a non-zero co-daemon exit, runs one authenticated `daemon.status` round-trip and words the hint from the result (running-and-answering / socket-present-but-silent / not-running; archive#202). Otherwise unchanged.
- **`ProcessLock.Mode` (existing, modified at `core/app/daemon/src/main/kotlin/org/krost/unidrive/sync/ProcessLock.kt`)** — `enum class Mode { SYNC, DAEMON }`. The `MOUNT` value is removed. The unknown-mode forward-compat path (already implemented at the `readHolderInfo()` reader per spec mount-sync-mode-mutex-design.md §3.1) handles any pre-existing `.lock.pid` files containing `mount` token gracefully: `HolderInfo(mode=null, rawMode="mount")`. The contention error names it verbatim ("Profile 'X' is held by an unidrive process running in unknown mode 'mount' — this binary may be older than the holder"), which is honest if a downgrade ever happens.
- **`Main.acquireProfileLock()` (existing, modified)** — keeps Mode.SYNC acquisition. The mount-holder branch becomes a daemon-holder branch (renders "currently in use by `unidrive daemon`"). The unknown-mode branch handles legacy `mount` token gracefully.
- **`Main.acquireProfileLockForMount()` (existing, REMOVED)** — no longer needed. Mount does not acquire the profile lock at all.
- **`lockContentionLines` (`cli/LockContention.kt`)** — the one contention message. `Main.acquireProfileLock()` prints it for `Mode.SYNC`. `DaemonRuntime` prints it for `Mode.DAEMON` and exits. There is no `Main.acquireProfileLockForDaemon()`.
- **`HydrationIpcHandler` (existing, unchanged)** — already supports all hydration verbs (read / open_write / list / subscribe / mkdir / unlink / rmdir). Daemon registers it on its IpcServer with the same wiring SyncCommand uses today.
- **`RefreshRpcHandler` (new)** — new class registered as the `refresh.run` handler. Wraps a call into the existing `SyncEngine` refresh path (`skipTransfers=true, skipRemoteGather=false` — the same flags `RefreshCommand` sets today via `SyncCommand` inheritance). Publishes progress events to subscribers via the `IpcServer`'s subscriber-set mechanism. Owns the in-flight flag for invariant I6 (at most one `refresh.run` at a time).
- **`StaleMountDetector` (existing)** — no change needed. The detector was added in Phase 1 to warn `SyncCommand` about leftover FUSE mounts from `kill -9`'d mounts (see `SyncCommand.kt:218`). The daemon adopts the same warn-but-do-not-abort behaviour: after acquiring the lock, call `StaleMountDetector.detectStaleFuseUnidriveMounts()`; if the returned list is non-empty, print a `WARNING:` line to stderr listing the stale mount paths plus a `fusermount3 -u <path>` cleanup hint, then continue startup. The daemon never aborts on stale mounts — they may have been left behind by a prior daemon's mount client that survived a `kill -9`, but the new daemon can still serve fresh clients.

### 3.4 Data flow examples

**Fresh-machine mount workflow:**

```
operator:  unidrive daemon run personal_onedrive            # terminal A, foreground
operator:  unidrive refresh personal_onedrive               # terminal B, populates state.db
operator:  unidrive mount personal_onedrive /tmp/onedrive   # terminal B, FUSE serves
operator:  ls /tmp/onedrive                                # sees cloud tree (refresh populated)
```

**Just-mount (write-only) workflow:**

```
operator:  unidrive daemon run personal_onedrive            # terminal A
operator:  unidrive mount personal_onedrive /tmp/onedrive   # terminal B
operator:  ls /tmp/onedrive                                # empty (no refresh ran)
operator:  mkdir /tmp/onedrive/new_folder                 # works → folder created on cloud
operator:  echo hello > /tmp/onedrive/new_file.txt        # works → uploaded
```

**Co-daemon exit error path** (archive#202): the co-daemon's inherited stderr already says why it stopped.
After a non-zero co-daemon exit the engine runs one authenticated `daemon.status` round-trip and words
its hint from the result, so it claims the daemon is down only when the status check says so:

```
operator:  unidrive mount personal_onedrive /tmp/onedrive
co-daemon: [Rust] failed to connect IPC at /run/user/1000/unidrive-personal_onedrive.sock:
              io: Connection refused (os error 111)

# the daemon is running and answering → the cause is the co-daemon's own
mount:     unidrive mount: co-daemon exited with code 1. The daemon for profile 'personal_onedrive'
           is running and answering, so the cause is the co-daemon's own (see its output above; run
           again with RUST_LOG=debug for more).

# the socket file is present but silent → it may still be starting, or the socket is stale
mount:     unidrive mount: co-daemon exited with code 1. The daemon for profile 'personal_onedrive'
           has a socket but did not answer: it may still be starting (run the mount again in a
           moment) or a killed daemon left a stale socket (check `unidrive -p personal_onedrive
           daemon status`).

# no socket file at all → the only case that claims the daemon is down
mount:     unidrive mount: co-daemon exited with code 1. The daemon for profile 'personal_onedrive'
           is not running. Start it with: `unidrive -p personal_onedrive daemon run`.
exit <the co-daemon's exit code, unchanged>.
```

## 4. Wire contract

### 4.1 Existing verbs (unchanged, inherited from current IpcServer)

- `hydration.open_read`, `hydration.open_write`, `hydration.list`, `hydration.subscribe`
- `hydration.mkdir`, `hydration.unlink`, `hydration.rmdir` (Phase 2 namespace verbs)

All reply shapes per the established pattern: `{"ok": true, ...}` on success, `{"ok": false, "error": "<wire-string>", "message": "..."}` on failure.

### 4.2 New verb: `refresh.run`

**Request:**

```json
{"verb": "refresh.run"}
```

No parameters in this spec. The verb runs against the daemon's bound profile (one daemon per profile, so the target is unambiguous). Future extensibility: a `path` field could narrow enumeration to a subtree — out of scope; file as follow-up if requested.

**Synchronous reply (returned immediately, before enumeration starts):**

```json
{"ok": true, "job_id": "<uuid>"}
```

If a `refresh.run` is already in flight:

```json
{"ok": false, "error": "busy", "message": "refresh already running (job_id=<existing>)"}
```

The daemon serialises `refresh.run` jobs — at most one in flight at a time (invariant I6). This matches the underlying `SyncEngine` refresh path which is single-shot.

**Progress events (streamed post-reply via the existing subscriber-set mechanism, mechanism β):**

After the synchronous reply, the daemon writes JSON-Lines event records to any client that subscribed via `sync.subscribe` before issuing `refresh.run`. Event shapes match the existing `IpcServer.SyncState` data class wire format (already used by `SyncCommand` for its progress emission). Terminal event:

```json
{"event": "refresh.done", "job_id": "<uuid>", "ok": true}
```

Or on failure:

```json
{"event": "refresh.done", "job_id": "<uuid>", "ok": false, "error": "<wire-string>"}
```

**Wire-contract error strings for `refresh.run`:**

- `"busy"` — another `refresh.run` is in flight (synchronous reply path). Also the terminal event of a `refresh.run` with `"reset": true` on a mounted profile when another enumeration (the daemon's own poll, a `sync.enumerate`) held the single-flight guard: that pass was not joined and the delta cursor was **not** cleared, so a reset is never reported as done when it did not run (archive#1037). A plain `refresh.run` that met a running pass still ends `ok: true`: that pass refreshes the view.
- `"shutdown"` — daemon received SIGTERM and cancelled the refresh (terminal event path).
- `"engine_guard"` — the engine's scope or empty-local guard refused the pass before any provider call (an `IllegalStateException` of the reconcile path); `message` says which. A client scripting on the token does not read it as a provider failure.
- `"provider_error"` — generic provider failure (network, 5xx, authentication that did not recover, etc.); the human-readable detail is in `message`. There is no separate `auth_failed` terminal token for `refresh.run`: an authentication failure ends the job as `provider_error`.
- `"paused"` — only in the synchronous reply, never in a `refresh.done` event: the daemon is paused (§4.7) and the request was not started.
- `"invalid_reset"`, `"invalid_force_delete"` — only in the synchronous reply: a top-level `reset` or `force_delete` that is not a JSON boolean (the string `"true"`, a number, `null`); nothing is started or reserved, and the paused and busy checks come after it. An absent flag means `false`. From contract level 35 (shared with gkrost/unidrive-cli#1329; no capability of its own): an older daemon read any value but the literal `true` as `false` without saying so.

A successful terminal event of a `refresh.run` on a mount profile that carried `"force_delete": true` has `"ok": true,"force_delete_ignored": true`: the mount-routed refresh is an enumeration only and cannot delete remote content, so the flag has no effect, and the reply says so instead of dropping it silently.

The `unidrive refresh` CLI client treats any non-`ok=true` terminal as exit 1 with the `message` field printed to stderr.

### 4.3 New verb: `daemon.status`

**Request:**

```json
{"verb": "daemon.status"}
```

**Reply (always synchronous, `ok: true`):**

```json
{
  "ok": true,
  "uptime_ms": 3600000,
  "clients_connected": 2,
  "refresh_in_flight": false,
  "refresh_job_id": null
}
```

If a refresh is running:

```json
{
  "ok": true,
  "uptime_ms": 3600000,
  "clients_connected": 2,
  "refresh_in_flight": true,
  "refresh_job_id": "9e08915a-..."
}
```

Read-only verb; takes no parameters; never returns `ok: false` (a daemon that can reply to verbs is by definition functional enough to answer this one). PID and profile name are deliberately NOT in the response — those come from `.lock.pid` and are knowable without the daemon being reachable (avoiding the chicken-and-egg case where "is the daemon up?" requires the daemon to be up). The verb adds value only for the data that cannot be derived from the file system: uptime, connected-clients count, refresh-in-flight state, the progress of the remote enumeration.

**The locked shape** (issue#796; gkrost/unidrive-cli#1329, contract level 35). A daemon that started locked (G7) answers, until its provider tail serves, with the members that need no provider and `locked: true`:

```json
{"ok":true,"protocol_version":2,"contract_level":35,"engine_version":"…","engine_build_time_ms":1792672265000,
 "mode":"mount","capabilities":["mount","hydration","enumerate","refresh","status","pause","open_write_create_handle_ids","vault-unlock:v1","vault-locked:v1"],
 "presence":{"policy":"off","enrolled":false},"uptime_ms":0,"clients_connected":1,"locked":true,"ipc":{"requests":{"daemon.status":1}}}
```

`capabilities` is the mode's own set and the vault capabilities (the provider-dependent ones are not known before the tail runs); `refresh_in_flight`, `provider`, `enumeration` and every other provider member are absent. While it is, every documented verb outside the locked phase's eight answers `vault_locked` (a client says "the daemon is locked" and offers the unlock), and `ipc.requests` counts only the eight. `vault-locked:v1` is listed wherever `vault-unlock:v1` is, so a client knows the token before it meets it. A running daemon locked again with `vault.lock` answers its full shape with `locked: true` and the `vault_locked` pause (section 4.7); its verbs keep their handlers. Pinned by `sessions/vault-locked-start.ndjson`.

**The `enumeration` object.** The reply always carries an additive `enumeration` object (the protocol version does not change) that says whether the remote is being enumerated, how far that is, and how the last attempt ended. It covers every run of the engine's one-way remote enumeration (the poller, `sync.enumerate`, the mount-routed `refresh.run`, the enumerate after `hydration.subscribe`). Only `state`, `first` and `attempt` are always present; a field that is unknown is absent, never `null`, and clients must tolerate any other field missing. The engine reports numbers and codes only; the client words them.

```json
{
  "state": "running",
  "first": true,
  "attempt": 2,
  "phase": "listing",
  "listing": "tree",
  "started_at_ms": 1700000000000,
  "elapsed_ms": 61500,
  "items": 47000,
  "folders_done": 310,
  "folders_known": 4100,
  "folders_skipped": 0,
  "rate_per_s": 312.4,
  "eta_s": 905,
  "eta_kind": "lower_bound",
  "last_error": "Server closed connection for GET <url>: the server prematurely closed the connection"
}
```

| field | meaning |
|---|---|
| `state` | `idle`, `running` (an enumeration is in flight) or `failed` (the last attempt failed; a poller, if one runs, waits) |
| `first` | true while no enumeration has completed for this profile (the delta cursor is empty): the view is incomplete until one does |
| `attempt` | attempts since the last success, counting the running one; 0 after a success |
| `phase` | while running: `listing` (gathering from the remote), `resolving_paths` (the listing is over; the provider builds the paths of what it gathered and asks for the folders the listing did not return, see `paths_done`) or `saving` (writing the result to state.db). A client that knows only `listing` and `saving` can word any other value as the listing still going on |
| `listing` | `account` (account-wide offset pagination), `cursor` (account-wide cursor pagination, resumable from the cursor of the last page) or `tree` (folder walk); absent when the provider does not say |
| `started_at_ms`, `elapsed_ms` | start of the running or the last attempt (epoch ms); elapsed time of the running one. While `phase` is `saving`, `elapsed_ms` stays at how long the listing took: the save time is not counted, so a client can word "found N items in X" with it. `elapsed_ms` is absent when no attempt runs |
| `items` | items gathered by the running (or the failed) attempt so far |
| `folders_done`, `folders_known`, `folders_skipped` | folder walk only: folders listed or skipped, folders discovered so far (a lower bound of the total), folders that failed and were skipped |
| `paths_done`, `paths_total` | while `phase` is `resolving_paths` (and in the status of an attempt that failed in it): folders resolved, of the folders the listing did not return and an item hangs below, known so far. `paths_total` is a lower bound and can grow when a folder that was fetched hangs below another one that is missing; neither number goes down. `items` stands at what the listing gathered while this runs; `rate_per_s`, `eta_s` and `eta_kind` are absent in this phase. Absent in every other phase. A provider whose listing returns every folder reports no such step |
| `rate_per_s` | items per second, smoothed over the last minute; absent before ten seconds of data and while the listing stands still |
| `eta_s`, `eta_kind` | seconds left while listing. `lower_bound`: only the known queue of the folder walk is counted, the real value can be larger. `estimate`: the totals of a previous complete full enumeration give the size of the whole. Absent when neither is known |
| `last_success_at_ms` | end of the last completed enumeration (epoch ms) |
| `last_scan_complete` | whether the last gather ended complete (`true`) or not (`false`: a folder could not be listed, or the pass was interrupted); absent while unknown |
| `unreachable_items` | how many items of the last full listing the provider could not place, because a folder above them is gone for good (the server answers 404 or 410 for it), or because the listing could not read them. They are unreachable, not deleted: the scan counts as complete, their rows stay as they are, and nothing is reaped or removed from disk on their account. The items of a tree outside the drive root are not counted here (`outside_root_items`). Absent when there are none; it changes only with a full listing |
| `outside_root_items` | how many items of the last full listing hang below a folder outside the drive root: a tree of its own that is not part of the drive (Internxt: a device folder of the desktop app's backups, which has no parent). Listed, not unreachable: the scan counts as complete, their rows stay as they are, nothing is reaped, hidden or written on their account, and they do not hold the recovery latch or trip the remote-shrink guard. Absent when there are none; it changes only with a full listing |
| `outside_root_folders` | the number of top-level folders those items hang below. Absent when there are none; it changes only with a full listing |
| `recovery` | `true` only while the running attempt lists the whole drive again because the previous scan ended incomplete or held back a bulk deletion that needs a second full listing (the recovery latch was set when it started); absent otherwise and when no attempt runs. A client can word it as "scanning again because the last scan was incomplete or needs a second full listing" |
| `dropped_items` | how many tracked items the last full listing did not return because it ended incomplete. When two full listings in a row end incomplete with the same items missing, the engine accepts that set and ends the recovery instead of listing again; the rows of those items stay as they are and nothing is reaped on their account. Absent when there are none; it changes only with a full listing, and a complete full listing clears it. |
| `duplicate_names` | how many remote items are kept locally under a decorated name (`name (dup-xxxxxxxx).ext`, 8 hex of the remote id) because another live item of the drive has the same path. The item that keeps the path is chosen by a fixed rule (folder, then the item already tracked there, then the smallest id); `unidrive status` lists the decorated paths. Absent when there are none; read from state.db when an attempt ends. |
| `skipped_paths` | the entries the last gather could not read, as an array of paths in the provider's own spelling, at most twenty (archive#1234). The local-folder provider names a directory or file it could not read (or its root, when that is gone), so a client can name the blocked folder instead of blaming the drive. The items below them are not in the view and `last_scan_complete` is `false`. A skip by policy (a system folder, a link that leaves the root) is not listed, and a provider that names none reports none. Absent when there are none; a gather that ends complete clears it; read from state.db when an attempt ends. |
| `last_error` | the reason the last attempt failed, until a success: one line, at most 200 characters, with paths, quoted names, addresses and URLs replaced by placeholders |
| `last_error_code` | A machine-readable cause for the failure, until a success. The full set: `http_<status>` for an API error (`http_408`); `auth_rejected` when the provider refused the credentials; a transport class `timeout`, `dns`, `tls`, `connect`, `reset` or `io` (`io` means transport I/O only); `decode` when an answer arrived but its body cannot be read; `internal` for an unexpected failure inside the engine or provider. Absent when unknown; the field is additive, new codes may appear, and the wording stays the client's |
| `next_attempt_at_ms` | while `failed` and the poller runs: when it tries again (epoch ms, the jittered sleep it takes) |

**The `trash` object** (additive; the protocol version does not change) is present only while something is in the
provider's trash, which the engine shows apart in a read-only virtual folder (ipc-write-protocol.md section 4.1). Absent
means there is none.

```json
{"trash": {"root_path": "/Papierkorb", "folder_name": "Papierkorb", "configured_name": "Papierkorb"}}
```

| field | meaning |
|---|---|
| `root_path` | where the folder is now. Everything at and below it is read-only; its `hydration.list` entry carries `trash_root:true` |
| `folder_name` | its name on disk. It differs from `configured_name` (`Papierkorb (2)`, `(3)`, ...) while a live top-level item already has that name: the live item keeps it, and the engine logs the collision once |
| `configured_name` | the name the profile asks for (`trash_folder_name`, set from the client's language with `profile set`; `Papierkorb` when unset) |

**The `backups` object** (additive; the protocol version does not change) is present only while the read-only backups folder
exists: the profile shows the account's backups, the provider declares them, and a backup device is in it
(ipc-write-protocol.md section 4.1). Absent means there is none.

```json
{"backups": {"root_path": "/Backups", "folder_name": "Backups", "configured_name": "Backups", "devices": 1}}
```

| field | meaning |
|---|---|
| `root_path`, `folder_name`, `configured_name` | as for `trash`; the root's `hydration.list` entry carries `backups_root:true`, and the name differs from `configured_name` while a live top-level item or the trash folder has it. `Backups` when unset |
| `devices` | how many backup devices the folder lists |

**The `views` array** (additive; the protocol version does not change) is present only while the profile shows at least one
read-only view (ipc-write-protocol.md section 4.2), and `capabilities` lists `views` then (and `view_page`: the daemon answers
`view.page`, the pages past the folder's list for a front-end's own list); a daemon that shows none answers as
before. One object per view, in the order `recents`, `favorites`, `shared`:

```json
{"views": [{"kind": "recents", "root_path": "/Recents", "folder_name": "Recents", "configured_name": "Recents", "entries": 12, "skipped": 0, "as_of_ms": 1760000000000, "state": "ok", "truncated": false},
           {"kind": "shared", "root_path": "/Shared", "folder_name": "Shared", "configured_name": "Shared", "entries": 7, "skipped": 1, "as_of_ms": 1760000000000, "state": "ok", "truncated": false}]}
```

| field | meaning |
|---|---|
| `kind` | `recents`, `favorites`, `shared` |
| `root_path` | where the folder is now. Everything at and below it is read-only; its `hydration.list` entry carries `view` |
| `folder_name` | its name on disk. It differs from `configured_name` (`Recents (2)`, `(3)`, ...) while a live top-level item already has that name: the live item keeps it, and the engine logs the collision once |
| `configured_name` | the name the profile asks for (the folder name key of the view: `shared_folder_name` for `shared`, set from the client's language with `profile set`; the kind's English default when unset) |
| `entries`, `skipped` | what the last listing of the view showed, and the references it had no row to show (no live row, inside the Papierkorb, outside `sync_path`). `0` and `0` before the first listing. A folder reference is one entry (a read-only alias of the real folder, browsable below it, ipc-write-protocol.md section 4.2); what lies below an alias is listed from state.db at each call and counted nowhere here |
| `as_of_ms` | when the list was fetched (epoch ms); `null` while it never was |
| `state` | `ok`: the list is the provider's latest answer. `stale`: the last refresh failed, the list before it is served. `unavailable`: there is no list, because it was never fetched (also before anyone has listed the view: the engine asks only while somebody looks) or because the provider declares the view but answers that it has no such view (a server without the route); the folder is shown, empty |
| `truncated` | additive. `true` while the list was cut: at the view's limit (the Shared view asks for 5,000) or at a cap of the provider, so the account has more such items than the folder shows. `false` otherwise, also before the first list. A client can say "showing the first N" instead of presenting the list as complete |
| `previous_root_path` | additive. Present from the root's first move on and kept for the daemon's lifetime: the path the root had before its last move (`/Recents` before `/Recents (2)`), when a live top-level item took the name while the client was away. Absent while the root never moved. A client that was away pairs the moved view with its old placeholder by identity instead of by name |

A view whose kind the provider does not declare (OneDrive, S3, localfs, ... for every kind today) is not shown at all, whatever
the profile key says: no folder, no object here, and no `views` capability when it was the only one. The engine logs that once
at start.

Nothing here asks the provider.

The reply also carries `contract_level` (additive, gkrost/unidrive-cli#445; the protocol version does not change): an integer that rises by one with every additive change of the IPC surface (a new verb, capability or reply field), so a client orders engine builds by what they answer. `protocol_version` moves only on a breaking change, and `engine_version` does not order development builds. A client gates a feature with "`contract_level` >= N" instead of probing; a daemon without the field is older than level 1 and is read through its `capabilities`. Level 1 is the surface at the time the field was introduced. The test `IpcContractLevelTest` pins what each level added (verbs as the corpus fixtures name them, capabilities as the corpus `daemon.status` reply and the profile modes list them) and fails when that surface changes without the level being raised; a change that adds a field without a capability adds a capability for it. The field is not part of the minimal reply before authentication. Level 5 (gkrost/unidrive-cli#717) adds the `hydration.rmdir_not_empty_reason` capability: a rmdir refused with `not_empty` names its `reason` and one `child` in the reply, and the engine refuses a recursive rmdir over a row a delta indexed after the folder was last listed whole to a client (docs/dev/specs/ipc-write-protocol.md section 3.7). Level 7 (gkrost/unidrive-cli#849) adds the `hydration.list_changed_by` capability: a `hydration.list` entry names who last changed the row (`changed_by`, `local` or `remote`) and when the engine saw it (`changed_at_ms`), wherever the row knows (docs/dev/specs/ipc-write-protocol.md, after the `hydration.open_read_etag` paragraph). Level 21 (gkrost/unidrive-cli#445) adds the `hydration.create_parents` capability (`hydration.create` and `hydration.rename` take `create_parents`, the mkdir -p of the folders above the new path; section 3.8 of the same spec) and the `hydration.open_read_size` capability (the `open_read` ok reply carries `size`). Level 23 (gkrost/unidrive-cli#445) adds the `hydration.list_paging` capability: `hydration.list` takes `limit` and `cursor` and answers one page in path order with `next_cursor` while more follow (keyset on path; docs/dev/specs/ipc-write-protocol.md, after the `hydration.list_complete` paragraph). Level 25 (gkrost/unidrive-cli#1104) adds the `uploads.parent_gone` capability: `daemon.status` `uploads.parent_gone` reports the uploads refused because their cloud folder is gone (section 4.3). Level 27 (gkrost/unidrive-cli#1104) adds the `uploads.parent_gone.resolve` capability and verb: what to do with a cloud folder that is gone (section 4.15). Level 28 (gkrost/unidrive-cli#445) adds the `hydration.queued_handle` capability: the `queued` event carries `handle_id`, and an upload's first `uploading` (`bytes_done` 0) is sent when it takes its slot (docs/dev/specs/ipc-write-protocol.md, events table). Level 29 (gkrost/unidrive-cli#664) adds the `trash.list` capability and verb: the provider's own trash by the path its items were trashed from (section 4.16). Level 30 (gkrost/unidrive-cli#445 item 7) adds the `hydration.open_read_async` capability: `hydration.open_read` with `"async":true` answers `queued` at once and the handle's `completed` event carries what the reply would (`cache_path`, `content_id`, `etag`, `size`) or the failure token, so one connection carries many reads that wait (docs/dev/specs/ipc-write-protocol.md, after the `hydration.open_read_size` paragraph, and section 5). Level 31 (gkrost/unidrive-cli#266) adds the `error.tokens:v1` capability: every wire `error` is a stable token of the engine's registry, and where the provider's own code failed the reply answers `provider_error` with the redacted text in a new `message` member instead of in `error` (docs/dev/specs/ipc-write-protocol.md section 7); no client reads `message` today, and a client that does not know the token retry-bounds `provider_error` as it did the free text. Level 36 (gkrost/unidrive-cli#1407) adds the `hydration.open_read_stream` capability: an async `hydration.open_read` takes `"stream":true` and sends `stream_ready` with the staging file its download writes, so a client reads the prefix before the checks and the swap; the new tokens are `invalid_stream` and `version_changed` (docs/dev/specs/ipc-write-protocol.md, the streamed read paragraph of section 3). Level 37 (gkrost/universal-drive-core#1450) adds the verbs `hydration.pin` and `hydration.unpin`: a mount profile's pin rule, stored and applied eagerly (docs/dev/specs/ipc-write-protocol.md, after the `hydration.dehydrate` paragraph). Level 38 (gkrost/universal-drive-core#1319) adds the verb `quota.refresh` and the capability `quota.refresh:v1`: the account's quota read now instead of the snapshot `daemon.status` serves (section 4.19). Level 39 (#968; one raise shared with #1324 and #1413 item 1, owner decision 2026-12-17) adds the verb `hydration.set_times` and the capability of the same name: a file's modification time set in the cloud without an upload, listed where the provider changes a time in place (docs/dev/specs/ipc-write-protocol.md section 3.1). The same level (#1324) adds the verbs `daemon.log_level` and `daemon.diag` and the capabilities `daemon.log_level:v1` and `daemon.diag:v1`: the log level per logger group, read, set and reset at runtime with a timer on a level finer than info (section 4.20), and a flight recording, a native-memory summary and a native-heap trim run inside the daemon (section 4.21). At the same level (#1413 item 1) the CLI's `profile add --json` and `profile list --json` answer a mount profile's root as `mount_root` only, with no `sync_root` member; a mirror or modeless profile keeps `sync_root` and has no `mount_root`. The config key stays `sync_root`, because it holds the mount profile's local root. The text `profile list` shows a MODE and a ROOT column instead of SYNC ROOT, and the `sync_root_not_allowed` refusal of `profile add --mode mount --sync-root` points at the mount point of `unidrive mount <mount point>`. The same level adds `versions.list` and `versions.restore` with their capabilities (#850, owner decision 2026-12-20): the versions the provider keeps of a file, listed and restored (section 4.22). Level 41 (#1808) adds the optional `expected_bytes` of `trash.empty` and the `file_bytes` of its `trash_changed` refusal (section 4.17); a request member has no place in `daemon.status`, so `IpcContractLevelTest` pins it from the corpus requests of the verb. Level 42 (#1723) adds `rows` and `gone` to a `view.invalidated` of a small change (ipc-write-protocol.md section 4), with the capability `hydration.invalidated_rows`. Level 45 (#1849) adds `landed_etag` (and `content_id` where provided) to a landed or skipped upload's `completed` event from the upload response itself, with the capability `hydration.completed_landed_etag`. The level is also readable without a daemon: `unidrive --version` prints it on its third line (`IPC contract level <N>`) and `unidrive doctor --json` carries it as `build.contract_level`; both are the same constant the reply reports, so a packager can refuse an engine below a floor before it ever starts one.

The reply also carries `delete_sweep` (additive, gkrost/unidrive-cli#851; `contract_level` 8, the `hydration.sweep_progress` capability): present only while a released delete hold's sweep is under way, as `{"sweep_id":…,"total":N,"remaining":R,"started_at_ms":…}` — the size the sweep started with, what is still owed, when the first marked delete landed, and the id that changes with every sweep. The client's drain marks each delete it sends with the hold's size (`sweep_total` on `hydration.unlink` and `hydration.rmdir`, docs/dev/specs/ipc-write-protocol.md section 3.7); one marked delete is one item, a failed one stays owed, and the fields clear when the last one lands or when no marked delete reaches the engine for a while. Counts only, no paths, like every shared record of the held deletes.

The reply also carries `state_rows` (additive, gkrost/unidrive-cli#607; `contract_level` 26): `{"live":N,"dead":D}`, the `EXISTS` rows and the `DELETED` rows (tombstones) of the profile's state.db, read with one `COUNT(*) GROUP BY status`; rows of any other status are in neither. Absent where the daemon has no state.db or the read failed. It makes tombstone accumulation visible before the retention purge (`tombstone_retention_days`, #869) is tuned; `unidrive doctor` prints the same counts as its `state-rows` line, with the dead-per-live ratio when a live row exists.

The reply also carries `engine_build_time_ms` (additive; the protocol version does not change; no capability, a daemon without the field is simply older): when the engine was built, epoch milliseconds UTC, `null` when unknown. It is the commit time for a reproducible build (`SOURCE_DATE_EPOCH` or a clean tree), the build clock otherwise, and the same instant `unidrive --version` prints after `built`. It sits beside `engine_version` and is not part of the minimal reply before authentication.

The reply also carries `poll_interval_ms` (additive, archive#463): the effective interval of the remote poll in ms, `0` when it is off. The poll's schedule after a failure is `enumeration.next_attempt_at_ms`.

The enumeration is answered from memory, never from state.db: a running attempt from its tracker, an idle one from the cursor and the listing figures (`first`, `last_scan_complete`, `unreachable_items`, `outside_root_items`, `outside_root_folders`, `dropped_items`, `duplicate_names`, `skipped_paths`, `last_success_at_ms`) that the last attempt left, read when it ended. So a status request does not wait for the batch that saves a result, for a pass over a large listing or for any other reader of state.db. Only the first request of a process that has not run an attempt yet reads them from state.db, once.

**The `uploads`, `cache` and `provider_health` objects** (additive, archive#658; the protocol version does not change). They are the engine's own account of "is everything uploaded?", which a front-end cannot work out from its own journal: the engine knows its start-up replays, its keep-local rows and its stuck uploads. A value the daemon does not have is `null`, or the whole object is absent, never `0` and never a "healthy" default.

```json
{
  "uploads": {"pending": 3, "in_flight": 1, "failed": 1, "oldest_pending_age_ms": 5400000, "as_of_ms": 1760000000000, "retrying": 1, "next_try_at_ms": 1760000060000, "cloud_only": 264858},
  "cache": {"bytes": 1288490188, "budget_bytes": 21474836480},
  "provider_health": {"last_contact_ms": 1700000000000}
}
```

| field | meaning |
|---|---|
| `uploads` | mount profiles only; absent on a mirror profile (no hydration layer) and until the upload queue has been read once after the start |
| `uploads.as_of_ms` | archive#747: when the counts were read (epoch ms). A busy state.db serves the last good reading, so a front-end tells fresh from frozen by the stamp not advancing; `null` (the member is present) until the first reading |
| `uploads.pending` | paths whose bytes are not in the cloud yet and that an upload will take: every never-uploaded (`local:`) row, plus every path holding an upload slot (a dirty overwrite of an uploaded row has no such row). Queued, in flight and failed-awaiting-replay all count, **including the start-up replay's own uploads**. **Keep-local rows (`exclude_patterns`, ignore rules) and rows outside `sync_path` are not counted**: no upload will ever take them. `0` means nothing is waiting; a client that wants "everything is uploaded" also checks that `uploads` is present |
| `uploads.in_flight` | transfer attempts that hold a transfer permit right now (a subset of `pending`); a path waiting for its turn, for the transfer budget or in a retry backoff is pending but not in flight |
| `uploads.failed` | never-uploaded rows with a failed attempt on record (a subset of `pending`); the in-process rounds after the attempts (ipc-write-protocol.md section 6) and a daemon restart replay them. The failed mark stays until an upload succeeds, so a row that waits in a retry backoff, or whose retry is in flight, is `failed` too |
| `uploads.retrying` | additive (archive#1095). Paths whose upload failed at least one attempt and now wait in the retry backoff for the next one (a subset of `pending`; `0` when none; always present with `uploads`). A path is counted from the failed attempt to the end of the backoff delay and then leaves: the retry is due, and it counts in `in_flight` once it holds a transfer permit (while it waits for the transfer budget or the end of a pause it is `pending` only). So `retrying` and `in_flight` do not count the same path (they are read one after the other: a path that changes state at that very moment can show in both for that one reading). A never-uploaded row in a backoff is also in `failed` (see there); a dirty overwrite of an uploaded row is not (it has no row to carry the failed mark). When the last allowed attempt fails the path leaves `retrying`, and a never-uploaded row is `failed` only |
| `uploads.cloud_only` | additive (gkrost/unidrive-cli#706). File rows (not folders) whose bytes are not local: the placeholders of a mount profile. Not a pending transfer and not part of `pending`; always present with `uploads`, `0` when none. Read with the same snapshot as the other counts (one aggregate query per snapshot, never per request). `status --pending` against a running daemon prints it from here and opens no state.db; a client that finds `uploads` without it (an older engine) counts from state.db |
| `uploads.parent_gone` | additive (gkrost/unidrive-cli#1104; `contract_level` 25, capability `uploads.parent_gone`). `{"count": N, "folders": [{"path": "/Photos", "count": 300}, ...]}`: the file rows whose upload the provider refused `parent_gone` (the cloud folder above them is gone; the refusal is final since #962, so they never go again) as one state instead of N identical history rows. `count` is every such row; `folders` the 10 folders with the most (ties by path). A row counts only while the refusal still holds for its bytes: one cleared by a retry, or whose content changed since, does not; neither does one the mount keeps local (outside the scope, ignored), which is no queued work. **Present only while `count` > 0**, like `blocked` and `deferred`. One aggregate over the `upload_refused` column, read with the upload snapshot (never per status request). The engine only reports: it never recreates the folders nor removes the local files; what to offer the user (upload again, remove, keep local) is the client's decision. The folder paths are user data, for the authenticated local IPC reply only |
| `uploads.next_try_at_ms` | additive (archive#1095). The earliest start of the next attempt over the `retrying` paths (epoch ms of the daemon's clock); `null` when `retrying` is `0`. It is the instant the path's history row carries as `next_try_at_ms` (section 4.8), so a status that polls needs no history read for "next try in 10 s". A value in the past is a retry that is due right now: the next reading drops it |
| `uploads.oldest_pending_age_ms` | how long the oldest pending path has been waiting (ms), `null` when nothing is pending. A never-uploaded row waits since it was written, a dirty overwrite since its upload was submitted, so a stalled upload's age keeps growing from one status reply to the next |
| `cache.bytes` | size of the profile's hydration cache directory (every regular file, protected or not: what the budget eviction counts) at the last walk; `null` until the first walk. A walk runs after the start and at most once per 10 s on a status request, never inside it |
| `cache.budget_bytes` | `hydration_cache_max_bytes`; `null` when the profile has no positive budget — without the key (or negative) the content cache is off (gkrost/unidrive-cli#406), and an explicit `0`, the unlimited budget, also reports `null`. `bytes` above the budget is possible: copies that are open, uploading, failed or modified are never evicted |
| `provider_health.last_contact_ms` | epoch ms of the last time the provider answered: the later of the last completed enumeration (`enumeration.last_success_at_ms`) and the last mount-profile download or upload through the daemon that succeeded (a warm-cache serve is not a round trip). A mirror profile has no hydration layer, so only its enumerations stamp it. `null` until the first success since the daemon started. A failure or an outage never moves it, so a client words an outage as "last contact N minutes ago" |

`uploads` is read from state.db at most once per second, and a status request waits for that read for 100 ms at most (1 s for the very first one): an enumeration's save holds the database for as long as it takes, and the reply serves the previous reading (its `oldest_pending_age_ms` carried forward to now) instead of stalling behind it. `retrying` and `next_try_at_ms` come from the daemon's memory (the upload slots) in the same reading: no new lock, and no database read of their own.

**The `state_recovery` object** (additive, gkrost/unidrive-cli#581; the protocol version does not change) is present only on a mount-mode daemon whose start found `state.db` corrupt and moved it aside: `{"state_recovery": {"reason": "corrupt", "moved_to": "<dir>/state.db.corrupt-20261109T143005Z", "at_ms": 1700000000000, "local_changes_lost": true, "message": "..."}}`. The state was rebuilt from the cloud listing; local changes recorded only in the state and not yet sent are lost (`local_changes_lost` is always `true`). It stays for as long as that daemon runs. A daemon that did not recover omits the key. Exit code 65 (`EX_DATAERR`) is the daemon's exit for a corrupt `state.db` it did not recover (F4a).

**The `credential_health` object** (additive, archive#586; the protocol version does not change) says whether the profile's credentials are still good, which `authenticated` does not: that flag only says the credentials were loaded. It is always present, on mount and mirror profiles alike.

```json
{"credential_health": {"state": "expiring", "expires_in_ms": 5400000, "checked_at_ms": 1700000000000}}
```

| field | meaning |
|---|---|
| `state` | `ok`: credentials are present and no near expiry is known (it says nothing about the server's view, and a refreshable OneDrive token is `ok`). `expiring`: the provider reports an expiry that is near (under 24 h and not renewable). `expired`: the credential no longer works, because its expiry passed or because the provider rejected it. `missing`: no usable credential on disk. `unknown`: the daemon does not know: no check has finished yet, none can run, it threw, or it found something it cannot classify (a token file that does not parse) |
| `expires_in_ms` | time left at this reply, counting down between checks; `0` for `expired`; `null` when no expiry is known (`ok`, `missing`, `unknown`). For `expiring` it is the exact time when the provider knows it, otherwise a lower bound in whole hours |
| `checked_at_ms` | epoch ms of the check this reading comes from, or of the rejection that turned it `expired`; `null` until the first check has finished |

The value is the provider factory's offline check (`ProviderFactory.checkCredentialHealth`: token files and their expiry, no network call and no vault prompt), the same one `status` and `doctor` print. It never runs inside a status request: the daemon runs it once at start and again, off the request path, at most once per minute while status requests keep coming, and every reply serves the last result. Before the first result the state is `unknown`, never `ok`. A client shows "sign in again" for `expired`, `missing`, and `expiring` when `expires_in_ms` is small; `unknown` is "not known", not a problem.

**The `auth` object** (additive, gkrost/unidrive-cli#387; the protocol version does not change) is the same credential-health reading read as a sign-in question, not a second check. It is always present.

```json
{"auth": {"state": "needs_sign_in", "reason": "expired", "profile_dir": "~/.config/unidrive/<profile>"}}
```

| field | meaning |
|---|---|
| `state` | `ok`: the credential is present and usable (a near expiry stays `ok`). `needs_sign_in`: the credential is missing or no longer works — a client shows "sign in again". `unknown`: no check has finished yet, or it found something it cannot classify |
| `reason` | with `needs_sign_in`: `no_credentials`, `expired`, or `totp_required` (the session expired and the engine did not sign in again with the vaulted Internxt password because the account needs a two-factor code; gkrost/unidrive-cli#861, contract level 17); `null` otherwise |
| `profile_dir` | the profile folder the check looked in |

`profile list --json` carries the same answer for a client that cannot reach the daemon (`auth_reason`, `profile_dir`).

A provider that rejects the credentials turns the state to `expired` without waiting for the next check: an enumeration or a download or upload that fails with an authentication error (a provider raises it only after its own token refresh has failed) newer than the last time the provider answered. A later success clears it. `missing` is not overridden by a rejection. Other operations (deletes, renames, folder creation) do not feed this signal yet.

**The `requests` object** (additive, gkrost/unidrive-cli#74; the protocol version does not change) is the provider's own account of its HTTP calls, so a stalled transfer can be diagnosed from a status reply without reading the log. It is present only for a provider whose HTTP layer can account for its calls (Internxt today); absent otherwise, like `quota`.

```json
{"requests": {"in_flight": [{"class": "GET /drive/files", "count": 2, "oldest_ms": 45123}], "free_slots": {"bridge": 4, "drive": 0}, "reserved_slots": {"bridge": 0, "drive": 1}, "total": {"GET /drive/files": 812, "PUT /bridge/shard": 40}}}
```

| field | meaning |
|---|---|
| `in_flight` | one entry per endpoint class with calls open now: `count` is how many are open, `oldest_ms` how long the oldest has been. A request whose answer never comes stays here - this is the state a stalled transfer is diagnosed from. A class names an endpoint (`GET /drive/files`), never a path or an id |
| `free_slots` | per throttle budget, the permits still free (Internxt: `drive`, `bridge`). 0 means every permit of that budget is held - a call that waits for a permit waits there, and the in-flight entries above say for what |
| `reserved_slots` | additive. Per throttle budget, the slots only a user-driven call may take now (Internxt: one `drive` slot, none on `bridge`). The background poll takes a free slot only while more than these are free, so its slow listings never hold every slot; a user op may take any free one. At a throttle storm's floor (one slot left) it reads 0: the poll keeps that slot. `free_slots` still counts a reserved slot as free, so what the poll may still take is `free_slots` minus `reserved_slots` (and all of `free_slots` while `reserved_slots` is 0, which is also the storm floor). A daemon older than this does not send it |
| `total` | additive (gkrost/unidrive-cli#460). Per endpoint class, the attempts the provider's HTTP client opened since the daemon started: a retry counts again, an attempt still open counts already. A class not called yet is absent (0). It says how many calls a change saved, which `in_flight` cannot. A daemon older than #460 does not send it, and neither does a provider that sends no `requests` object at all: the field lives inside `requests`, so its absence alone says nothing about the daemon's age. An attempt counts from its send: a call still waiting for a permit or queued locally is not counted yet (`free_slots` shows the wait) |

The reading is taken when the reply is built; it never blocks and never asks the provider anything.

**The `notifications` object** (additive, archive#111; the protocol version does not change; `capabilities` lists `notifications.status`) reports the provider's remote-change push channel, the hint that wakes the poll before its interval. It is always present, on mount and mirror profiles alike.

```json
{"notifications": {"state": "connected", "last_hint_at_ms": 1700000000300, "hints": 7, "expires_at_ms": 1700001800000, "rotations": 2}}
```

| field | meaning |
|---|---|
| `state` | `connected`: the channel's socket is connected to a valid endpoint. `connecting`: fetching an endpoint, connecting, or waiting in the back-off (1 s doubling to 60 s) after a failure. `off`: the provider has a channel but it is not open (the profile set `remote_notifications = false`, the Internxt switch `INTERNXT_NOTIFICATIONS` is not `on` (its default), nothing asked for hints yet, signed out, or the client stopped itself for the process because the endpoint cannot be the notifications server — a TLS identity failure or an upgrade answered with a non-upgrade status; changes then arrive by the timed walk only, gkrost/unidrive-cli#1300). `unsupported`: the provider reports no channel (today Dropbox, whose channel does not report a state yet) |
| `last_hint_at_ms` | epoch ms of the last hint the channel gave; `null` before the first |
| `hints` | hints since the provider was created: a notification, a rotation, a (re)connect |
| `expires_at_ms` | epoch ms at which the current endpoint expires (OneDrive: 30 minutes after it was fetched); `null` when off, while connecting, or when the provider gave none |
| `rotations` | how many times the channel replaced its endpoint (at each expiry, after a server disconnect or a connect error) |

The endpoint itself is never reported: its query carries a token. The poll at `poll_interval_ms` stays the safety net whatever the state.

**The `ignore` object** (additive; the protocol version does not change) is present where the ignore rules apply
to uploads (a mount profile, and a mirror profile, whose scan and plan apply them; docs/dev/specs/ignore-layering-design.md). `held_back` lists the folders whose uploads wait
because a rule file in them cannot be read (unreadable, larger than 1 MiB, or in the cloud and its download failed, is still to come, waits for the end of a pause, or on a mirror has not been downloaded yet):
the rules fail closed, and this is where that is visible. `count` counts the folders found so far: a folder's rules are
read when something below it is written or asked about (on a mirror: at every pass), so a folder nothing was written to is not known yet. `items` is
capped at 20, `more` counts the rest. A folder is released, and leaves the list, once its rule file can be read.

```json
{"ignore": {"held_back": {"count": 1, "more": 0, "items": [
  {"dir": "/work", "file": "/work/.unidrive.ignore", "reason": "java.nio.file.AccessDeniedException: ..."}]}}}
```

**The `paused` object** (additive; see §4.7) is present only while the daemon is paused: `"paused": {"reason": "metered", "since_ms": 1700000000000, "auto": true}`, plus `"until_ms": 1700003600000` (epoch ms) while the pause is timed and absent while it lasts until `daemon.resume`. A status line must show it instead of "up to date". `capabilities` lists `pause` on an engine that has the verbs. On a mount profile `capabilities` also lists `open_write_create_handle_ids`: the daemon issues the write-handle ids of `open_write` and `create` only, not of `open_write_begin` (ipc-write-protocol.md section 2).

**The `remote_incomplete` object** (additive; the protocol version does not change) is present only while the daemon remembers a cloud object whose stored copy is of a different size than the drive reports (shorter or longer), so that every `open_read` and `hydrate` of it is refused with the `remote_incomplete` token (ipc-write-protocol.md section 7). Absent means it knows of none. It carries a count only, no names: `{"remote_incomplete": {"count": 2}}`.

The daemon remembers such a refusal per cloud object (in memory, so a restart forgets it and the first read afterwards asks the cloud once more) and answers a repeat of the request with the same token and numbers without asking the cloud again. An entry ends when a read finds the object whole, when the listing reports a different size, hash or modification time for it (noticed at the next read), or one hour after it was recorded, when the next request asks the cloud once to check. The count therefore says "objects found of the wrong size and not seen to have changed", not a census: an object nobody reads again stays counted until the daemon restarts. The log carries one WARN per object and run; repeats are DEBUG.

**`uploads.blocked`** (additive; the protocol version does not change). Some drives refuse an entry by its *name*, whatever its bytes: OneDrive stores names exactly but compares siblings on a key that ignores some characters (N'Ko, Tifinagh, Vai, Ethiopic, Adlam, Syriac, emoji, ...), so a second sibling that differs from an existing one only in such characters is refused. The engine first lands such an entry on the drive under a stable server name (an ASCII discriminator derived from the original name) and keeps the local name; only when that is refused too is the entry blocked, which is what this object reports. The object is **present only while something is blocked**; absent means nothing is.

```json
"uploads": {"pending": 12, "in_flight": 0, "failed": 12, "oldest_pending_age_ms": 600000,
  "blocked": {"count": 21, "more": 0, "items": [
    {"path": "/african/x", "reason": "similar_name", "sibling": "y"},
    {"path": "/african/x/a.txt", "reason": "blocked_by_parent", "parent": "/african/x"}]}}
```

| field | meaning |
|---|---|
| `blocked.count` | every blocked entry: those the drive refused (`similar_name`) and everything waiting for a blocked folder above it (`blocked_by_parent`, folders and files, as far as they exist only in this mount). Files among them are also counted in `uploads.pending` and `uploads.failed` |
| `blocked.items` | the first 50 by path; each has `path`, `reason`, and `sibling` (`similar_name`: the name it conflicts with, `null` when the engine could not tell) or `parent` (`blocked_by_parent`: the blocked folder it waits for) |
| `blocked.more` | `count` minus the items listed |

**`uploads.running`** (additive, archive#1200; the protocol version does not change; `capabilities` lists `uploads.running` on a mount daemon). Names the uploads holding a transfer permit right now, so "which file is that, and is it moving?" needs no log or thread dump. The object is **present only while an upload runs**; absent means none. It comes from the daemon's memory at the time of the reply (not from the cached `uploads` reading), and the paths go to the authenticated local socket only, never to the log at INFO.

| Field | Meaning |
|---|---|
| `running.count` | every upload holding a permit (equals `in_flight` up to the moment the two are read) |
| `running.items` | the first 20 by start time; each has `path`, `started_at_ms` (epoch ms the current attempt began; a retry is a new attempt), `bytes_done` (as the provider last reported, `0` before its first report) and `bytes_total` (`null` until the provider says) |
| `running.more` | `count` minus the items listed |

Nothing blocked is retried in a loop. The refusal is not repeated per file: a blocked folder is asked once, and the files below it are reported `blocked_by_parent` without a request. A daemon restart asks again (the sibling may be gone); an accepted folder unblocks its subtree. The local files are never touched.

The reply also carries `upload_concurrency` (additive, archive#578): the effective part parallelism of the provider's multipart uploads, or `null` when the provider does not upload in parts. It reflects the profile's `upload_concurrency` key, overridden by `daemon run --upload-concurrency` when given.

The reply also carries `transfer_budget` (additive, gkrost/unidrive-cli#392; the protocol version does not change): an integer, how many hydration downloads a client should run at once (a pin, a folder read ahead). It is the width of the daemon's download budget for small files: the provider type's `maxConcurrentSmallDownloads` (Internxt 8, OneDrive 8, S3 and local files 8, Dropbox and an unknown provider 4). For 60 s after the provider throttled a request (a 429 or a `Retry-After`) it reads the provider's transfer cap instead (Internxt 4, OneDrive 8; a lower `max_concurrent_transfers` in the profile narrows it further), so a client that reads it again before a batch backs off with the daemon. The daemon enforces the same budget on its side, so a client that runs more only queues them there:

| Download | Permits it takes | At once |
|---|---|---|
| a file below 1 MiB (the row's size) | one of the whole pool | `maxConcurrentSmallDownloads` |
| a file of 1 MiB or more, or of unknown size | one of the large pool, then one of the whole pool | the provider's `maxConcurrentLargeDownloads` (Internxt 4, every other provider its `maxConcurrentTransfers`) |
| any file that starts in the 60 s after a throttle | one of the throttle pool, then as a large one | `maxConcurrentTransfers` (Internxt 4; a lower configured `max_concurrent_transfers` wins) |

The large-file width is its own value because a provider's `maxConcurrentTransfers` can be a cap for the uploads alone: Internxt's upload cap of 4 (raised from 2 in gkrost/unidrive-cli#413, the IV hazards being per file and guarded) is a cap for the uploads alone, a download has no IV-pinning race, and 4 is also the width of its Bridge budget (the reference client's). A throttle narrows to `maxConcurrentTransfers` rather than to the large-file width: the provider asked the daemon to slow down, and that is the width audited as safe with it. A download that already runs when the throttle arrives finishes; the large ones in flight still count against the large pool. `transfer_budget` keeps its meaning (the small-file width, or `maxConcurrentTransfers` while throttled).

A daemon that does not send the field is older than #392: a client keeps its own default. The uploads do not use this budget: they share the provider's `maxConcurrentTransfers` with the sync pass, as before. That shared transfer budget is a profile key since #72 (`max_concurrent_transfers`, 1..16): it may narrow the provider's audited cap, never widen past it — a value above the cap is clamped to the cap at the engine's guard, so the throttle fallback above (which narrows to the same value) stays within the audited width. `daemon.status` `transfer_budget` (this section's small-file width) is unaffected by the key, and `unidrive sync` keeps the audited cap. The daemon's start-up limits line prints the effective value.

The reply also carries `upload_budget`, `max_clients` and `max_request_bytes` (additive, gkrost/unidrive-cli#445; `contract_level` 24; the protocol version does not change), the limits a client sizes itself against:

- `upload_budget`: an integer, how many uploads the daemon runs at once. It is the width of the transfer budget the uploads share with the sync pass: the provider's `maxConcurrentTransfers` (Internxt 4), narrowed by the profile's `max_concurrent_transfers`. The uploads' budget is fixed: a throttle narrows the download budget (`transfer_budget`) down to this very width and never narrows this one, so the value is the width at every moment. An upload handed over beyond it waits in the daemon, so a client need not hand over more.
- `max_clients`: an integer, the connections the server serves at once (`UNIDRIVE_IPC_MAX_CLIENTS`, 32 by default, 4..256); one more is refused with `too_many_clients`. A client holding a pool of connections keeps its total below it.
- `max_request_bytes`: an integer, the longest request line in bytes the server accepts (65536); the daemon closes a connection that sends a longer one.

Each value is read from the one the server enforces, not kept as a second copy. A daemon that does not send the fields is older than level 23: a client keeps its own defaults.

The reply also carries `bandwidth_limit_kib` (additive, gkrost/unidrive-cli#715; `contract_level` 4; the protocol version does not change): the byte-rate cap of the daemon's own transfers in KiB/s (1 KiB = 1024 bytes), or an explicit `null` when there is none. It is `daemon run --max-bandwidth-kib N` when given, else the config's `[general] max_bandwidth_kbps` (the same unit despite its name); `--max-bandwidth-kib 0`, or a configured value of 0 or below, means no cap. One budget covers both directions, unless a direction has a key of its own (next paragraph): the hydration downloads (`open_read` and every other read that fetches from the cloud) and the write-path uploads draw from the same token bucket (`BandwidthPacer`, the one `unidrive sync` uses), so the cap bounds their sum. A transfer reserves its size before it takes a permit of its concurrency budget, so a transfer that waits for the line holds no slot; a transfer that has started is not slowed, so the cap holds on average. A daemon that does not send the field is older than #715 and applies no cap to its mount transfers, whatever the config says.

Next to it stand `download_limit_kib` and `upload_limit_kib` (additive, #1445; `contract_level` 40): the cap in KiB/s each direction runs at, or an explicit `null` for none. A direction's own key is `max_download_kbps` or `max_upload_kbps` (KiB/s, 0 = no cap), the profile's own before `[general]`'s; it gives the direction a bucket of its own. A direction without one draws from the shared budget and reports the shared cap. `bandwidth_limit_kib` stays the shared budget's cap, and is `null` when each direction has its own key, because the budget then caps nothing. `--max-bandwidth-kib` replaces all of these keys: one budget for both directions. A mirror's conflict can move bytes both ways; it is charged to the slower of the two buckets. A daemon that does not send the fields is older than level 40 and has the shared budget only.

The wait for the line is part of a read's time. A client that bounds a read by a time budget computed from the file's size at an assumed line speed (gkrost/unidrive-cli#508 proposes 5 MB/s) should compute it from `download_limit_kib` (before level 40: `bandwidth_limit_kib`) when that is lower, or a large read under a low cap runs out of time.

The reply also carries `download_stall_timeout` (additive, gkrost/unidrive-cli#508; `contract_level` 10): `{"seconds": N, "source": "default" | "config"}`, the no-progress limit of the mount's cold downloads. A download whose staged bytes do not change for that long is abandoned and started again; after three stalled attempts the read fails as an I/O error. A download that keeps writing is never cut, however long it takes. `seconds` is the profile key `download_stall_timeout` (60..86400) when set (`source` `config`), else 600 (`source` `default`). The engine owns this limit, so a client no longer needs a wall-clock budget by file size: one that keeps a budget should set it well above the time the file needs at the slowest line it supports (a day, say), and leave stuck downloads to the engine. A daemon that does not send the field is older than #508 and does not cut a stalled download.

**The `ipc` object** (additive, gkrost/unidrive-cli#460; the protocol version does not change) counts the requests the daemon served, per verb, since it started. A client's choice of verbs can then be checked on a live daemon: a client that reads one row with `hydration.stat` instead of listing the folder with `hydration.list` shows it in these numbers, and a client build that still lists does not. It is always present, on mount and mirror profiles alike.

```json
{"ipc": {"requests": {"daemon.status": 41, "hydration.list": 12, "hydration.stat": 340}}}
```

| field | meaning |
|---|---|
| `requests` | per verb, how many requests its handler was given since the daemon started, counted before the handler runs (so a `daemon.status` reply counts itself, and a handler that fails or refuses a request still counts it). Not counted: a request the authentication gate answers or refuses (the handshake, the minimal `daemon.status` of an unauthenticated connection, a verb the connection's scope may not call), a verb no handler serves (`unknown_verb`) and a line without a verb (`missing_verb`); so every key is a verb this daemon registers, and nothing a client sends adds one. A verb not asked yet is absent (0). Verb names only, never a path or an id. Counts restart with the daemon |

To check a client change, read `daemon.status` before and after the action and compare the two: the counts move by the calls made, and `daemon.status` by one for the second reading.

### 4.4 `sync.subscribe` (existing, unchanged semantics)

The verb stays registered on the daemon's `IpcServer` with the same `scheduleAfterReply` post-reply hook mechanism (β) the `SyncCommand` uses today. The stream carries the sync-progress events of `IpcProgressReporter`, `refresh.done`, `enumerate.done`, `paused`/`resumed` (a `vault_locked` pause included), `scope.changed`, `view.invalidated` and the stream's own `lost`; [sync-progress-events.md](sync-progress-events.md#producers) lists each producer and how the lines are delivered (gkrost/unidrive-cli#1333). Both implementations honor the same subscriber-set contract; the event source differs by which IPC server the client connects to.

This is intentional: a single subscription mechanism, multiple event sources. When phase-2 (sync-as-daemon-client) lands, the daemon will emit both refresh AND sync events on the same subscriber stream; `sync.subscribe` semantics don't need to change again.

**The deletion-safeguard warning** (gkrost/unidrive-cli#267, #1029). When a sync pass's planned deletes trip a safeguard and the pass does not stop (`sync --watch` defers the deletes, `deferred:true`; a dry run only reports them, `deferred:false`), each `sync.subscribe` subscriber is pushed the `warning` event with the operator's English `message`, the stable `token` `safeguard_tripped` and the trip's numbers (`events/warning-safeguard-majority.ndjson` in the contract corpus):

```json
{"event":"warning","profile":"personal","message":"Deletion safeguard: 2 of 3 entries (66%) would be deleted, more than half of the tracked entries (max_delete_majority). sync_root='/home/u/OneDrive'. Use --force-delete to override. Deferring deletes this cycle (daemon mode).","token":"safeguard_tripped","safeguard":{"kind":"max_delete_majority","planned":2,"total":3,"threshold":50,"deferred":true},"timestamp":"2026-11-28T12:00:00Z"}
```

`safeguard.kind` is the config key of the cap that tripped: `max_delete_percentage` (more than `threshold` % of the `total` tracked entries, once over 10 deletes), `max_delete_absolute` (more than `threshold` deletes; no `total`), `max_delete_per_subtree_percent` (more than `threshold` % of the `total` entries under the top-level folder `subtree`; `/` is the group of the files at the root) and `max_delete_majority` (#1029: more than half of the `total` tracked entries at any size, two deletes at least; `threshold` is always 50; not sent when `max_delete_percentage` tripped on the same pass). A client keys on `kind` and the numbers, never on the English, and treats a `kind` it does not know as a safeguard all the same: one pass can send several of these events, one per kind that tripped.

**The sync_root and scope guard warnings** (gkrost/unidrive-cli#267). Two more guards of a sync pass reach each `sync.subscribe` subscriber as a `warning` event with the engine's neutral English `message` (it names no CLI flag), a stable `token` and the guard's data under `guard`. A client keys on the `token` and `guard`, never on the English. Both are additive; they need no contract level (no verb or capability changes):

| `token` | When | `guard` |
|---|---|---|
| `sync_root_changed_tripped` | the profile's `sync_root` differs from the root its state DB indexes (`events/warning-sync-root-changed.ndjson`). The pass aborts in every mode, dry run included; the event comes first | `stored_root`, `current_root` (strings) |
| `scope_guard_tripped` | the profile has a persisted effective scope and the pass is an un-scoped bidirectional apply that would treat every cloud path outside it as a deletion candidate (`events/warning-scope-guard.ndjson`). A dry run only reports it; any other run aborts without this event | `persisted_scope` (array of strings) |

### 4.5 Mode-mutex amendment

The `.lock.pid` sidecar wire format stays `<pid> <mode>\n`. The legal `<mode>` values become:

- `sync` — held by `unidrive sync` (existing).
- `daemon` — held by `unidrive daemon run` (new).
- ~~`mount`~~ — **removed.** Any pre-existing `.lock.pid` containing `mount` is treated by `readHolderInfo()` as an unknown mode token (existing forward-compat path), producing `HolderInfo(mode=null, rawMode="mount")`. The contention error names the unknown mode verbatim.

Backwards-compat for legacy pid-only sidecars stays unchanged: `<pid>\n` (no mode token) reads as `Mode.SYNC`.

### 4.6 Path normalisation

Unchanged from existing IPC contract. The new verbs follow the same conventions as the existing ones (`trimEnd('/')` per spec `hydration-namespace-verbs-design.md` §3.1, paths are absolute starting with `/`, empty path or `/` means root).

### 4.7 `daemon.pause`, `daemon.resume` and the paused state

A client knows *when* data should stop moving (a metered connection, power saver, a person's click); only the engine can make the transfers wait. The state is held by the daemon in memory only: a restarted daemon runs, and the client re-applies its rules (a manual pause is remembered by the client). Both verbs are in the admin class ([ipc-authentication.md](ipc-authentication.md) §4: full scope, a `read` connection gets `forbidden`) and exist in both profile modes.

```json
{"verb": "daemon.pause", "reason": "metered", "auto": true}
{"ok": true, "paused": {"reason": "metered", "since_ms": 1700000000000, "auto": true}}

{"verb": "daemon.pause", "reason": "user", "auto": false, "until_ms": 1700003600000}
{"ok": true, "paused": {"reason": "user", "since_ms": 1700000000000, "auto": false, "until_ms": 1700003600000}}

{"verb": "daemon.resume"}
{"ok": true}
```

| member | meaning |
|---|---|
| `reason` | a short machine word the client turns into text (`metered`, `power_saver`, `user`; `quota` is the daemon's own, see "The quota hold" below, and `vault_locked` likewise, see "The vault lock"): 1 to 32 characters of `a-z`, `0-9` and `_`. The daemon's own two are not a client's to take — a pause under such a name would be ended by the vault unlock or the quota hold's release — and are refused. Required |
| `auto` | true when a rule of the client paused, false when a person did. Optional, default false; anything but a JSON boolean is refused |
| `until_ms` | a timed pause: the epoch ms (the unit of `since_ms`) at which the daemon resumes by itself. Optional; absent means the pause lasts until `daemon.resume`. A JSON integer later than the daemon's clock now, else refused. An absolute instant, never a duration: the client turns "for one hour" into `now + 1 h` and the reply echoes the instant it was given |

A refused request answers `{"ok":false,"error":"<token>"}` and changes nothing: `missing_reason` (no `reason` member), `invalid_reason` (not a string, empty, longer than 32, outside that character set, or one of the daemon's own words `quota` and `vault_locked`), `invalid_auto`, `invalid_until` (not a JSON integer: a string, a fraction, `null`, a boolean), `until_in_past` (not later than the daemon's clock now). Unknown members are ignored. A refusal while paused leaves the pause in force, its timer included.

**Idempotence.** `daemon.pause` while paused keeps the first `since_ms` (the pause began then) and takes the new `reason`, `auto` and `until_ms`; the reply carries the resulting object. `daemon.resume` while running is a no-op success. Neither a repeated identical pause nor a resume of a running daemon is announced as an event.

**The quota hold (gkrost/unidrive-cli#1073).** On a mount profile the daemon pauses itself once: when an upload is refused for want of room in the account's storage (the typed `remote_space` refusal), it takes this same pause with `reason` `quota`, `auto: true` and no `until_ms`, and announces it with the `paused` event; the whole upload queue stops. It fires once per crossing: a repeated refusal while the hold stands changes nothing and sends nothing. It never replaces a person's pause (`auto: false`) or the vault lock. It does replace a client's automatic pause, and a client's rules treat a pause of another family as not theirs. While it stands the daemon refreshes the account's quota on the profile's quota refresh interval (every 15 minutes when that is off), with no client connected and although paused, and resumes exactly this pause (a `resumed` event) when a fresh fetch shows room left. The usage a provider reports can lag behind a drive it already refuses writes on, so a released hold meets the refusal again at the next upload and arms again. `daemon.resume` ends it like any pause. A client words the reason `quota` itself.

**The vault lock (gkrost/unidrive-cli#1331; contract level 35, shared with #1329).** `vault.lock` on a running daemon stops sync with this same pause, `reason` `vault_locked`, `auto: true`, no `until_ms`, and follows the quota hold's rules:

- **`daemon.resume` is refused while locked.** From `vault.lock` until `vault.unlock` it answers `{"ok":false,"error":"vault_locked"}` and changes nothing, the timer of a timed pause included; `daemon.status` reports `locked: true` meanwhile. The provider keeps the credentials it merged before the lock, so a resume would sync without the vault.
- **`vault.lock` keeps a person's pause (`auto: false`) and a timed pause (`until_ms`), with its timer, and still stops sync.** The lock is held by the daemon apart from the pause (the `locked` member), and while it holds the daemon stays paused: the person's pause stays the reported one, and no `paused` event is sent for the lock. When a kept timed pause runs out while locked, the daemon does not run: the pause becomes `vault_locked` (a `paused` event with the new reason, `since_ms` kept), not a `resumed`. A client's untimed automatic pause and the quota hold are replaced by `vault_locked` (a `paused` event); the quota hold is not taken while locked, since its headless release would run the daemon.
- **`vault.unlock` ends only a `vault_locked` pause** (a `resumed` event). A person's pause, a timed one (whose timer still runs out at its instant), or a pause a client sent over the lock stands until `daemon.resume` or its timer.

**The timer.** A request names the whole pause, so the last one wins: a `daemon.pause` with a new `until_ms` replaces the timer (earlier or later), and one without `until_ms` makes a timed pause untimed. That holds for a pause of a rule too: an automatic pause (`auto: true`) sent over a person's timed pause replaces it entirely, the daemon keeps no second pause underneath. The client owns that policy; when the timer runs out and the client's rule still applies it sends the pause again. `daemon.resume` cancels the timer. The timer lives in the daemon's memory like the pause: a restarted daemon runs, with no timer, and a client that wants the pause to survive a restart sends it again with the instant it remembers. The instant is on the wall clock, which the daemon reads at least every 30 seconds: a clock that was set forward, or a machine that slept through the instant, resumes the daemon within that interval of the next check; a clock set back postpones the resume to the instant on the new clock.

**Events** (one line each, to every `sync.subscribe` subscriber and, on a mount profile, every `hydration.subscribe` subscriber, whatever its scope):

```json
{"event": "paused", "reason": "metered", "since_ms": 1700000000000, "auto": true}
{"event": "paused", "reason": "user", "since_ms": 1700000000000, "auto": false, "until_ms": 1700003600000}
{"event": "resumed"}
{"event": "resumed", "reason": "timeout"}
```

`paused` is sent when a pause begins and when a pause that is already in force changes its `reason`, `auto` or `until_ms` (`until_ms` only for a timed pause); `resumed` when a pause ends. The `resumed` of `daemon.resume` has no `reason`; the one of a timed pause that ran out carries `"reason": "timeout"`. A `resumed` is sent once per pause, whichever ends it. The user notification is the client's job.

**What a pause does.**

| subject | while paused |
|---|---|
| uploads | no upload starts. A write made meanwhile is accepted into the queue (its row, `pending_upload: true`, counted in `uploads.pending`) and waits: no failure is stamped (`uploads.failed` and `hydration.list`'s `error` stay as they were), `queued` is announced, and the upload runs after the resume. The start-up replay waits the same way. Waiting does not hold the queue's back-pressure: `open_write` is never held back at the queue depth for the length of a pause |
| transfer in flight | judged once, when the pause begins. One whose estimated time remaining is **under 10 seconds** is left to finish; any other is aborted. The estimate is the bytes still to move divided by the rate since the transfer got its permit: for an upload from the provider's own progress reports `(done, total)`, for a download from the size of its staging file against the item's size. A transfer with no reading yet has no estimate and is aborted. An aborted upload goes back into the queue without counting a failed attempt (no `failed` event, no row stamp, the retry ladder is not advanced; `queued` is sent again) and keeps no permit or slot; an aborted download answers `paused` below |
| cloud download | `hydration.open_read` and `hydration.hydrate` of a file that is not in the cache fail at once with `{"ok":false,"error":"paused"}` (the `failed` event, and for `open_read` the `completed` event, carry the token); nothing is started and nothing waits. A file already in the cache is served as usual. The engine cannot ask the user: the front-end asks whether the action may lift the pause, then calls `daemon.resume` and sends the request again |
| cloud enumeration | the poll does not enumerate; its tick waits for the resume and runs at once when the pause ends. `sync.enumerate` and `refresh.run` answer `{"ok":false,"error":"paused"}`. An enumeration that is already running when the pause begins runs to its end |
| quota | `daemon.status` keeps reporting the last snapshot (flagged `stale` once its TTL expired) and starts no fetch |
| local writes, `hydration.list`, `daemon.status`, cache eviction | unaffected |

The namespace verbs that act on the cloud synchronously (`hydration.mkdir`, `unlink`, `rmdir`, `rename`) have no queue to wait in; a pause does not hold them. (`hydration.create` is local until its upload.)

**Stop while paused.** `daemon.shutdown` and the signal path behave as before: waiting uploads are cancelled with the serve scope, their rows stay never-uploaded (or keep the cache copy that differs from the row's baseline), and the next start replays them. Nothing is stamped failed.

### 4.8 `history.list` and `history.subscribe`: the transfer history

A mount daemon keeps one row per logical transfer in `history.db` beside `state.db` (what a front-end shows as its activity list). Both list verbs are in the read class ([ipc-authentication.md](ipc-authentication.md) §4), so the observer token is enough; the engine has no verb that edits, removes or exports history rows (a front-end writes its own exports). Two verbs over the history act, and both only add: `history.retry` (below) queues an upload again, appending a new row and leaving the old one unchanged, and `history.report` (below) lets the mount host add a row for an operation of its own; neither edits or removes a row. Paths and error messages in a row are sensitive, which is why the daemon offers no way to export or change them.

**A daemon without history.** A mirror profile records none, and a mount daemon whose `history.db` did not open (the daemon logged it once and runs on) has none. Both verbs then answer `{"ok":false,"error":"history_unavailable","reason":"mirror"}` or `"reason":"open_failed"`, and so does `history.list` when the file cannot be read (`"reason":"read_failed"`). Never an empty list: an empty `rows` means the history holds no matching transfer.

**Namespace rows** (#1708). `hydration.unlink` and `rmdir` (`delete`), `rename` (`rename`; `path` is the new path) and `mkdir` (`mkdir`, one row per folder that `create_parents` makes) write one row when the verb has its answer, never a `running` one: `success`, or `failed` with the refusal's token as `error_class`. The same refusal of the same path, asked again, stays one row. No row is written for an answer the caller acts on itself (`busy`, `not_empty`, `new_path_exists`, a missing parent, a path that is missing or of the other kind, a folder that exists already), for a cancelled request, for a rename onto itself, and for an item the ignore rules keep on this computer whose row proves no copy of it is in the cloud.

**`history.list`.**

```json
{"verb": "history.list", "filters": {"direction": ["upload", "download"], "result": "failed", "path_prefix": "/docs/", "from_ms": 1700000000000, "to_ms": 1700086400000}, "limit": 100, "cursor": "<next_cursor of the previous reply>"}
```

| member | meaning |
|---|---|
| `filters` | optional object; every member optional, all combined with AND |
| `filters.direction` | one value or an array: `upload`, `download`, `delete`, `rename`, `mkdir`, `other` |
| `filters.result` | one value or an array: `running`, `success`, `failed`, `skipped`, `conflict`, `interrupted` |
| `filters.path_prefix` | a plain, case-sensitive prefix of the path (a folder is asked for with its trailing slash); not a pattern |
| `filters.from_ms`, `filters.to_ms` | the half-open range `[from_ms, to_ms)` of the instant a row sorts by (below); integers, `from_ms <= to_ms` |
| `filters.superseded` | additive (gkrost/unidrive-cli#1111, `capabilities` lists `history.superseded.v1`, contract level 20; a client checks it first — an older daemon ignores the member and lists every row). A JSON boolean. `false` keeps only the rows no later engine row of the same path follows (the comparison `history.retry` uses for `not_retryable`: a later row of the path, in the sort order below, whose `source` is null, i.e. not a host report; a failed `delete`, `rename` or `mkdir` changed nothing, so it follows only rows of its own direction, #1708); `true` keeps only the rows one has superseded; absent is no filter. Combines with every other filter, any `order` and the cursor (an `order` cursor is bound to the member, so a page never mixes two settings) |
| `order` | additive (gkrost/unidrive-cli#848, `capabilities` lists `history.order.v1`; a client checks it first — an older daemon ignores the member and keeps today's order). `{"field": "time|path|size|result", "direction": "asc|desc"}`, both members required; a request without it is today's behaviour. The reply echoes the applied order and carries `"live_keyset": true` under any order but the default (below) |
| `limit` | rows per reply, default 100, **at most 500** (a larger value is 500). A reply also stops at about 512 KiB of row data (the first row always goes in), so it can hold fewer rows than `limit`; `next_cursor` carries on |
| `cursor` | the `next_cursor` of the previous reply; absent for the first page |

```json
{"ok": true, "rows": [ {row}, ... ], "next_cursor": "<opaque>" , "tail_seq": 42, "incomplete": false}
```

`next_cursor` is `null` when no row follows; otherwise it is a token to pass back unchanged, which a client must not parse. A refused request answers `{"ok":false,"error":"<token>"}` and changes nothing: `invalid_request` (not a JSON object), `invalid_filters`, `invalid_direction`, `invalid_result`, `invalid_path_prefix`, `invalid_time_range`, `invalid_superseded` (additive, gkrost/unidrive-cli#1111: `filters.superseded` is not a JSON boolean), `invalid_limit`, `invalid_order` (additive, gkrost/unidrive-cli#848: the `order` object is not the contract's shape), `invalid_cursor`. Unknown members are ignored.

A **row** (every member always present; a value that was not measured or does not apply is `null`, never `0`):

| member | meaning |
|---|---|
| `operation_id` | the transfer's id: stable for its whole life, the key a client merges rows by |
| `direction` | as in the filter |
| `path` | the item's path as the mount sees it |
| `queued_at_ms` | wall clock: the operation was handed to the transfer machinery |
| `started_at_ms` | wall clock: a transfer permit was acquired; `null` while it still waits, and for a skip that never started |
| `finished_at_ms` | wall clock: it ended; `null` while `running` |
| `queue_wait_ms`, `transfer_ms` | the wait for a permit and the time transferring, each measured on a monotonic clock and never one number; `null` until known |
| `bytes_total`, `bytes_done` | `bytes_done` is known only for a transfer that reached its end |
| `result` | as in the filter. `interrupted` is a transfer that was cancelled, aborted by a pause or cut off by a crash |
| `error_class`, `error_message` | the last failed attempt; sanitized (no URL, no secret) |
| `space_reason` | additive, optional (gkrost/unidrive-cli#1091). Present only on the row of an upload that was refused for space, and then the refusal's STABLE token: `remote_space` (the account's storage has no room) or `local_space` (the staging volume on this PC has no room). `error_class` is the same for both (`UploadDeferredForSpaceException`), so a client reads this member, never the wording of `error_message`. Absent, not `null`, on every other row and from an engine that predates it |
| `attempts` | attempts made: while the transfer runs, the attempts that failed (an attempt under way is not counted yet), once it ended all of them; `null` while none is counted |
| `max_attempts` | additive (archive#1095). How many attempts the daemon makes at most for this transfer: for an upload the daemon's upload attempt limit (3 today), the same on every snapshot of the row; `null` for a download and for every other direction (the daemon does not retry them) |
| `next_try_at_ms` | additive (archive#1095). Wall clock (epoch ms of the daemon's clock): when the next attempt starts, while the row waits in a retry backoff; `null` in every other state, a finished row included |

**A row of an upload that is retried** stays one row (one `operation_id`) and is written again at every step, so `result` and `next_try_at_ms` together say where it is:

| the transfer is | `result` | `finished_at_ms` | `attempts` | `next_try_at_ms` |
|---|---|---|---|---|
| waiting in a retry backoff after a failed attempt | `running` | `null` | the failed attempts so far, at least 1 | the instant the next attempt starts (the backoff is 2 s after the first failed attempt, 10 s after each later one) |
| transferring its first attempt (a row exists once the transfer first held a permit), or a retry whose backoff is over: waiting for a permit or for the end of a pause, or transferring | `running` | `null` | `null` for the first attempt, the failed attempts so far for a retry | `null` |
| out of attempts | `failed` | set | `max_attempts` | `null`. The in-process rounds that follow (5, 15, 30, 60 and 60 minutes after the previous one gave up, gkrost/unidrive-cli#70, [ipc-write-protocol.md](ipc-write-protocol.md) section 6) are new submissions with rows of their own; this row stays `failed` |
| ended another way | `success`, `skipped`, `conflict`, `interrupted`, or `failed` when the request was refused or the item was gone (not retried: fewer attempts than `max_attempts`) | set | as made | `null` |

So a row with `result` `running` and a `next_try_at_ms` waits, and the attempt it waits for is number `attempts + 1` of `max_attempts` ("attempt 2 of 3, next try in 2 s"); with `next_try_at_ms` `null` and `attempts` of 1 or more the retry has started or is due. The snapshot that clears `next_try_at_ms` follows within milliseconds of the instant it names, so a value in the past is a retry that is due now, never a state that lasts. A cancel ends the row `interrupted` at once, and a row a crash left in a backoff is `interrupted` at the next start with `next_try_at_ms` `null`: no daemon will make that attempt. `daemon.status` counts the paths in a backoff as `uploads.retrying` with the earliest `next_try_at_ms` over them (section 4.3), the same instants. A history file written by an earlier build gains the two columns when it is opened; its rows read `null` for both.

**Order and paging.** Rows come newest first by the instant they finished, or, while they have not, the instant they were queued; equal instants are ordered by `operation_id`, descending, so the order is total. The cursor is that pair (a keyset, never an offset), so rows that arrive while a client pages sort ahead of the cursor and move nothing behind it, and retention removing old rows leaves the pages that remain where they were; a cursor whose own row is gone still works. A transfer that finishes while a client pages moves from its queued position to its finished one: a client merges by `operation_id` and lets the newer snapshot win. The history serves at most the retention window (90 days or 200 MB by default), and `incomplete: true` says that rows are known to be missing from it (its writer dropped some under load or after a write failure), so a list is never presented as complete when it is not.

**Non-default orders** (additive, gkrost/unidrive-cli#848). With an `order` the page sorts by the field's key, ties by `operation_id` in the same direction, and the reply says `"live_keyset": true` — the guarantee that arriving rows sort ahead of the cursor holds for time descending only. The keys: `time` is the same sort instant as the default (`asc` pages oldest first; naming `time` with `desc` is the default order exactly, cursor and reply included); `path` is the stored path in unsigned UTF-8 byte order (no locale, no case folding); `size` is `bytes_total`, and a `null` (not measured) sorts after every known value in both directions; `result` follows a fixed rank, part of the v1 contract and never the string's bytes: `failed`, `conflict`, `interrupted`, `running`, `skipped`, `success` (a new result value gets a rank only in a new capability version). A non-default order pages with its own versioned cursor, which carries the order, a hash of the normalised filters, whether the last row's key was null, the key and the operation id — self-contained, so a daemon restart leaves it valid while `tail_seq` restarts. A cursor is refused with `invalid_cursor` when it was issued under another order or another normalised filter set (never a wrong page), as is the default order's cursor under a non-default order; the cursor is not an authorisation token. The path order seeks its own index; the size and result orders sort by expressions no plain column index serves and scan, over a history the retention bounds.

**`history.retry`** (additive, gkrost/unidrive-cli#848; `capabilities` lists `history.retry.v1` where a history is open, and the verb is in the write class of [ipc-authentication.md](ipc-authentication.md) §4). It queues one upload of one failed row's path again, in the place of the automatic round the path may have pending (ipc-write-protocol.md section 6): one submission, never a second upload of the path, and the count of rounds resets, like the client's own `open_write`.

```json
{"verb": "history.retry", "operation_id": "<the failed row>", "request_id": "<client UUID>"}
{"ok": true, "accepted": true, "operation_id": "<new row>", "request_id": "<echo>"}
```

The request is strict from the start (exactly these members beyond the verb; `operation_id` a non-empty string, `request_id` a canonical client UUID, stable across resends of one user action): anything else is `invalid_request`. Acceptance means queued, not completed: the submission has its own history row — the `operation_id` of the reply — and the old row stays unchanged.

The row checks run before the admission: the row must be an `upload` that ended `failed` or `interrupted` and still be the newest row of its path (a later success, conflict or rename has superseded it), or the answer is `not_retryable`; a row retention removed is `not_found`. The path checks are the upload round's own, run at the verb and again at execution (so a condition that turned false ends the new row `conflict` or `failed` with the reason, never a blind send): the row still waits for an upload (`not_retryable`), nothing else is uploading the path and the queue has room (`busy`), the cache copy is there (`source_changed` when it is gone), the account's storage is not held full by the daemon's quota hold while this row's own refusal is the missing room (`quota_hold`: nothing is queued into the same refusal; once the hold has ended the row answers `refused_bytes` while its own deferral stands), the provider has not refused these exact bytes (`refused_bytes`), and the cloud version still matches the one the edit began from — a version that moved is `destination_changed`: a conflict is resolved by the user, not by a retry. A download is never retried here: in a mount it is a hydration the host asks for again. No history at all, or a profile that serves none, is `retry_unavailable`; a daemon or queue that could not take the answer is `queue_unavailable`.

Idempotency: the outcome of a request that reached the admission is recorded durably in the history before the reply goes out, kept with the rows' retention and keyed by `request_id` with the row it named as the payload. A resend of the same request replays the stored answer (accepted or refused) and submits nothing, so a lost reply never produces a second transfer; the same request id for another row is `idempotency_conflict`. Refusals the row checks answer are answered the same way on a resend without a record — the rows they read are still there to read.

**`history.report`** (additive, gkrost/unidrive-cli#848 item 3; `capabilities` lists `history.report.v1` where a history is open, and the verb is in the write class of [ipc-authentication.md](ipc-authentication.md) §4). The mount host reports an operation of its own (a journal replay, a placeholder or pin action: Windows-only work that no engine transfer covers) and the daemon writes it as one row of its history, so the host's activity list reads one history and the host never becomes a second writer of `history.db`: the daemon validates the request and its own writer puts the row on file.

```json
{"verb": "history.report", "request_id": "<client UUID>", "source": "windows-host", "operation": "journal_replay", "path": "/docs/a.txt", "result": "success", "started_at_ms": 1700000000000, "finished_at_ms": 1700000000500, "bytes": 42}
{"ok": true, "recorded": true, "operation_id": "host:<request_id>", "request_id": "<echo>"}
```

The request is strict from the start: exactly the members `verb`, `request_id`, `source`, `operation`, `path`, `result` and `finished_at_ms`, plus the optional `started_at_ms`, `bytes`, `error_class` and `error_message`; anything else is `invalid_request`, and a refusal writes nothing. `request_id` is a canonical lower-case UUID, stable across resends of one report. `source` is on the daemon's allow-list (today `windows-host`), else `unknown_source`. `operation` is a short token (`[a-z][a-z0-9_.-]`, at most 32 characters) naming what the host did. `path` is an absolute path of the profile as the other verbs spell it, at most 4096 characters, without a control character. `result` is `success`, `failed`, `conflict`, `skipped` or `interrupted` (never `running`: a host reports what ended). `finished_at_ms` and `started_at_ms` are epoch milliseconds, not negative, the start not after the finish and the finish not more than five minutes ahead of the daemon's clock; `bytes` is not negative; `error_class` (at most 64 characters) and `error_message` (at most 512) are sanitised like an engine row's.

The row has direction `other`, the operation id `host:<request_id>` (the prefix keeps it apart from the engine's ids, so a report can never replace an engine row), and two members an engine row does not have: `source` and `operation`, present in `history.list` and `history.subscribe` rows only for a reported row. It sorts, filters and pages like every other row. Delivered means on file: the reply goes out after the row is committed, and a report the history could not take (a full queue, a failed write) is `report_not_recorded` — never `recorded` for a row that is not there. Idempotency: a resend of the same report replays the same answer and adds no second row; the same `request_id` with another payload is `idempotency_conflict` and changes nothing. No history at all is `history_unavailable`, as for the list verbs. A report is advisory history: it changes nothing in the cloud or the cache, and retention treats it like any other row.

**`count` and `first_paths`** (additive, gkrost/unidrive-cli#954; `capabilities` lists `history.report.count:v1` where a history is open, contract level 16). A host that reports one row for many items (the Windows host's "150 files removed because they are gone from the cloud", one row per refresh pass) names how many and a sample, as data, instead of packing them into `error_message`, which the sanitiser reshapes:

```json
{"verb": "history.report", "request_id": "<client UUID>", "source": "windows-host", "operation": "remove_gone", "path": "/docs/a.txt", "result": "success", "finished_at_ms": 1700000000500, "count": 150, "first_paths": ["/docs/a.txt", "/docs/b c.txt"]}
```

Both members are optional and independent. `count` is a JSON integer from 1 to 2147483647 (a string, a fraction, zero or a negative number is `invalid_request`). `first_paths` is an array of 1 to 10 strings, each validated exactly like `path` (absolute, at most 4096 characters, no control character). Each of these is `invalid_request` and writes nothing: an empty array (a row that lists no path has no `first_paths`: leave the member out), more than 10 entries, a bad or non-string entry, and, when `count` is also given, an array longer than `count` (a sample cannot be larger than the set it samples). `path` still names the row's own path (a representative one for a coalesced row). Neither member is passed through the error sanitiser: they are stored as sent and `history.list` rows and `history.subscribe` snapshots carry `count` and `first_paths` unchanged, only for a row that was reported with them. They take part in the idempotency comparison: a resend with the same values replays, and the same `request_id` with another `count`, other `first_paths`, or one of them added or dropped is `idempotency_conflict`. A client that does not see the capability keeps reporting without them.

**`history.subscribe`.** The reply is `{"ok":true,"tail_seq":42}`; from then on the connection also receives pushed lines, one per row snapshot committed to the file (a transfer is written when it starts, after each failed attempt that will be retried, when the backoff after it ends, and when it ends):

```json
{"event": "history.row", "seq": 43, "row": {row}}
{"event": "history.lost", "since_last": 3}
```

Each subscriber has a bounded queue (256 snapshots). When one falls behind, the oldest queued snapshots are dropped, and the next line is `history.lost` with the number dropped, the shape of `hydration.subscribe`'s `lost` (the hydration stream numbers its events the same way and, unlike this one, replays them from a `since_seq`: [ipc-write-protocol.md](ipc-write-protocol.md) section 4): the client then re-reads from the top with `history.list` (from its last durable position) and never assumes an uninterrupted tail. `seq` numbers the committed snapshots in commit order for the daemon's life (it restarts at 0 with the daemon, as does the connection). `tail_seq`, in both replies, is the last number committed **before** the reply was made: a client that subscribes first and lists second applies exactly the events whose `seq` is above the list's `tail_seq`, which can neither lose a row between the two nor lay an older snapshot over a newer one. A subscribed connection is not closed for being idle.

Replacing a repeated refusal removes its older row. The tail also emits `history.lost` before the replacement snapshot, so a subscriber reloads and does not retain the removed operation.

### 4.9 `metrics.query`

READ class. The per-minute roll-ups of this daemon's provider request attempts (counts, outcome classes, header and total time p50/p95, bytes), read from the profile's `history.db`. A mount daemon records them; a mirror daemon answers `recording:false` and an empty series. No data is an empty series with `has_data:false`, never zeros. The request, the reply, what an attempt is, the retention windows and the byte budget shared with the transfer history are in `request-metrics.md`.

### 4.10 `auth.logout`

ADMIN class, both profile modes. A front-end signs an account out while its daemon is running: the daemon is the profile-lock holder, so the credential removal is its job — the CLI hands it over instead of refusing, the way `logout` used to (and a running account is exactly the case a front-end's sign-out button meets most).

The request is `{"verb": "auth.logout"}`, or `{"verb": "auth.logout", "force": true}` to sign out past pending uploads. The daemon refuses while its state.db still holds uploads on their way — without credentials they cannot finish, and `profile remove` counts them by the same rule (pending minus failed; failed rows alone do not block):

```json
{"verb": "auth.logout"}
{"ok":false,"error":"uploads_pending","pending":3,"failed":1}
{"verb": "auth.logout", "force": true}
{"ok":true,"revoked":true,"revocation":"revoked","credentials_removed":true}
```

A `force` member that is not a JSON boolean (a string such as `"yes"`, a number) is refused with `{"ok":false,"error":"invalid_force"}` and nothing is touched; an absent `force` means `false`.

On acceptance the daemon asks a freshly built provider (the way the quota refresh builds one) to revoke the token at the provider, then lets it forget the token locally, then deletes the credential files (`token.json`, `credentials.json`, `device-flow.json`) from the profile folder. Only a provider that has a revoke call can revoke: Dropbox does (`auth/token/revoke`, which also disables the refresh token behind the access token); OneDrive (the Microsoft identity platform v2 endpoint has no token revocation), Internxt (no revoke call is used) and the providers without an account do not, and for them the sign-out removes the local credentials only. A copy of the credential files made earlier (a backup, a synced config) keeps working at such a provider until the user ends the session in the provider's own account settings. The reply says which of the four cases happened:

| `revocation` | `revoked` | meaning |
|---|---|---|
| `revoked` | `true` | the provider confirmed the revocation; the token and its refresh token no longer work |
| `failed` | `false` | the provider was asked and could not be reached or refused; the token may still work (the local cleanup goes on either way) |
| `unsupported` | `null` | the provider has no revoke call: only the local credentials were removed |
| `not_signed_in` | `null` | there was no valid credential to revoke (the profile was already signed out) |

`revoked` is `true` only after the provider confirmed; a front-end that words "signed out" from it treats every other value as "not revoked at the provider". `revocation` is the reason to word it from; a reader that does not know it keeps working on `revoked`, and a daemon older than archive#1052 sends no `revocation` (and its `revoked:true` meant only that the local logout returned). `credentials_removed` says whether any credential file was deleted (a repeated sign-out answers `false`). A credential marker whose OS secret-store item cannot be removed refuses the whole sign-out with `{"ok":false,"error":"credential_protection_unavailable"}` — nothing is deleted, and it can be retried once the store is unlocked.

The daemon never touches `state.db` or `failures.jsonl` (a front-end's sign-out must not lose the sync state, and the daemon holds state.db open) and keeps running: before the credential files go, the engine's own provider instance forgets the credentials it holds in memory (`CloudProvider.forgetCredentials()`: OneDrive, Internxt and Dropbox drop their in-memory token or credentials, and a token refresh still under way stores nothing; it reads and writes no file, calls no provider endpoint and prompts for nothing), so `daemon.status` reports `authenticated:false` at once, no later request carries the old token, and the next credential-health check reports the missing credentials. Transfers after the sign-out fail with authentication errors until the account signs in again (a request already sent finishes with the token it carried, and a OneDrive upload session or download URL that was already handed out is pre-authenticated, carries no token and is not stopped by this; a sign-out meets an upload only with `force`) — the reply plus `daemon.status` are what a front-end words "this account is signed out" from.

### 4.11 `auth.begin`, `auth.complete`, `auth.login`

ADMIN class, both profile modes (archive#813). A front-end signs an account in again while its daemon is running: it learns that the account needs a sign-in from that daemon (`credential_health` `expired` or `missing`, `authenticated:false`), and the mount must not be stopped for it. The CLI's `auth begin`, `auth complete` and `auth login` therefore no longer refuse a profile held by a daemon with `profile_in_use`: each hands its step to the daemon over the authenticated, full-scope socket, and the daemon runs the same step the CLI runs on a stopped profile. A profile held by a sync is still `profile_in_use`.

| verb | request body | reply |
|---|---|---|
| `auth.begin` | `{}` | as `auth begin --json`: `handle`, the provider's `user_code`, `verification_uri`, `interval_seconds`, `expires_in`, `message`, and `expires_at` |
| `auth.complete` | `"handle"`, optional `"code"` (the authorization code of a no-redirect flow, Dropbox) | as `auth complete --json` for ONE poll: `status` `pending` (with `retry_after_seconds`) or `authenticated` (with `account` when the provider named it). `auth complete --wait` repeats the request at the daemon's interval |
| `auth.login` | `"email"`, `"password"`, optional `"totp"` | as `auth login --json`: `status` `authenticated`, `account` |

```json
{"verb": "auth.login", "email": "user@example.test", "password": "..."}
{"ok":true,"profile":"work","status":"authenticated","account":"user@example.test"}
{"verb": "auth.login", "email": "user@example.test", "password": "wrong"}
{"ok":false,"error":"bad_credentials","message":"wrong e-mail or password"}
```

**Secrets.** The password, the TOTP code and the authorization code travel in the request body only: never in an argument list, never in a reply, never in a log line (the daemon logs the verb and the refusal token). The CLI writes the `verb` member first, so the first characters of a line the daemon cannot dispatch, which it logs, hold no secret. The verbs are admin class: a `read` connection gets `forbidden`.

**The credentials.** The provider stores them, owner-only and atomically as on a stopped profile, only after the account accepted them: a wrong password, a rejected code or an expired flow leaves the stored credentials byte for byte as they were, and the daemon's state unchanged. After a step that stored new credentials (a login, a poll that answered `authenticated`), the daemon's own provider instance reloads them in place (`CloudProvider.reloadCredentials()`: OneDrive and Internxt read the stored token or credentials, never their interactive fallback; the notifications socket of Internxt is opened again with them when `INTERNXT_NOTIFICATIONS=on` opted in; by default there is none), runs the credential check again and treats an authentication rejection from before the sign-in as history. The next `daemon.status` reports `authenticated:true` and the new `credential_health` at once; no event is pushed (as for `auth.logout`). The daemon is not restarted and the mount stays; transfers that failed while the account was signed out are retried by their own retry ladder and use the new credentials.

**Sealing.** The daemon writes the credentials with the seal key it holds: sealed when its vault is unlocked and sealing is on, with the platform protection only while its vault is locked (the next unlocked read seals them). When no daemon holds the profile, the CLI opens the vault itself before the step, and its own `--json` reply of a step that stored credentials may carry `warnings` (strings) when they are not sealed although sealing is on, or are plain text because no Secret Service answered (Linux). The daemon's replies carry no `warnings` member.

**Refusals** are `{"ok":false,"error":token,"message":...}` with the tokens of the CLI commands (`no_device_code_flow`, `missing_handle`, `flow_expired`, `unknown_handle`, `access_denied`, `auth_failed`, `login_not_supported`, `missing_email`, `empty_password`, `tfa_required`, `tfa_invalid`, `bad_credentials`, `credential_protection_unavailable`, `credential_sealed`, `network_error`, `begin_failed`, `complete_failed`, `login_failed`, `account_changed`, `account_unverified`), plus `reload_failed` (the credentials were stored, but the running daemon could not load them; a restart picks them up), `sign_in_unavailable` (the daemon could not read its profile's config at start) and `invalid_request`. One sign-in step runs at a time. The CLI passes a refusal through with its token; a daemon older than these verbs answers `unknown_verb`, which the CLI reports as `daemon_too_old`. A daemon that does not answer at all is `profile_in_use`, unless it stopped meanwhile: then the CLI runs the step itself, under the profile lock.

**Another user.** The step compares the user that signed in with the one the profile's sync state belongs to (`account_id` in the profile folder, [cli-account-name.md](cli-account-name.md) "Account owner") before anything is stored, exactly as on a stopped profile. Another user is `account_changed`; a profile with a stored user whose provider did not say who signed in is `account_unverified`. Either way nothing is stored, the daemon reloads nothing and keeps the credentials it runs with, and the reply names no user and no id.

```json
{"verb": "auth.login", "email": "other@example.test", "password": "..."}
{"ok":false,"error":"account_changed","message":"this is another account than the one this profile belongs to; nothing was stored. Add it as a new account, or delete this profile's sync state first (logout --delete-state) to start the profile over with it"}
```

### 4.12 `auth.check`

ADMIN class, both profile modes (archive#1240). The credential check of `unidrive auth check --json` (`cli-auth-check.md`) for a profile a daemon holds: the CLI hands it to the daemon over the authenticated, full-scope socket, and the daemon makes the one authenticated call through its **own provider instance** (`CloudProvider.checkCredentials()`). That instance is the one that holds the token and refreshes it, so an expired token is refreshed by the one refresher there is and the token file keeps a single writer; the CLI makes no provider call, reads no token and writes nothing while a daemon holds the profile.

| verb | request body | reply |
|---|---|---|
| `auth.check` | optional `"timeout_seconds"` (a JSON number, 1 to 300, default 20; anything else is `invalid_timeout`) | as `auth check --json`: `{"ok":true,"profile":..,"status":"authenticated","account":..}` (`account` only when the provider says it) or the refusal `{"ok":false,"error":token,"message":..}` |

Refusal tokens: `not_signed_in`, `credentials_rejected`, `network_error` (the provider could not be asked, or did not answer within the limit: not a verdict), `provider_error`, `unsupported`, `credential_sealed` (the token is sealed under the vault key and the daemon holds no key, #964), `credential_protection_unavailable` (a protection failure that is not the lock; the sign-in steps' token, #964 second review), `invalid_timeout`, `invalid_request`. One check runs at a time. The daemon does nothing of its own with the result: no `state.db` write, no event, no `daemon.status` field set from it (the call goes through the same provider code as every other request, so a token refresh it triggers is recorded as any refresh is). A daemon older than this verb answers `unknown_verb`, which the CLI reports as `daemon_too_old`.

### 4.13 `share.create`

WRITE class, both profile modes (#615). One share link for one remote path, what `unidrive share` does, served by the daemon's own provider instance instead of a second engine process: a client's share entry (an Explorer context menu) reaches the engine only through this wire.

| verb | request body | reply |
|---|---|---|
| `share.create` | `"path"` (string, the remote path of one file or folder) | `{"ok":true,"url":"https://…"}` or `{"ok":false,"error":token,"message":..}` |

The link's own properties are the engine's defaults for now (24 h expiry, no password — the same defaults as `CloudProvider.share`); a client that needs to choose them sends more fields, added to the wire additively. Refusal tokens: `missing_path` (no `path`, not a string, or empty), `unsupported` (the provider does not declare `Capability.Share`; the verb registers for every provider so a share-less daemon names itself instead of answering `unknown_verb`), `provider_error` (the provider threw; the message is redacted like `refresh.run`'s). The provider call runs on the IO dispatcher; a provider failure answers that one request and the daemon keeps serving. `daemon.status` lists the capability `share.create` only while the provider declares `Capability.Share` — that is a client's gate for showing its share entry for a mount. A daemon older than this verb answers `unknown_verb`, and its `daemon.status` lists no `share.create`.

### 4.14 `trash.restore`

WRITE class, both profile modes (gkrost/unidrive-cli#664). Puts one item of the provider's own trash back in the folder it was trashed from, what `unidrive trash restore --remote <id>` does, served by the daemon's live provider. Never anywhere else: a folder that is trashed or gone is a refusal, not a guessed place.

| verb | request body | reply |
|---|---|---|
| `trash.restore` | `"id"` (string, the trash item's id as `trash list --remote` prints it; on Internxt the item's own remote id) | `{"ok":true,"result":"restored","path":"/…"}` (`path` null when the provider cannot name it) or `{"ok":false,"error":token}` |

Refusal tokens: `missing_id` (no `id`, not a string, or empty), `not_in_trash` (the trash does not hold the item now: never did, restored already, or deleted for good), `parent_gone` (the folder it was trashed from is trashed itself or gone; the engine checks the listing first and the provider maps its own answer), `name_taken` (a live item of that name is in that folder), `unsupported` (the provider does not declare `Capability.RemoteTrashRestore`, or its drive cannot: OneDrive for Business and SharePoint), `provider_error` (the provider threw; the message is redacted). A provider that restores by id and lists no trash (OneDrive Personal: Graph restores `POST /items/{id}/restore` to the original place and has no listing of the recycle bin) is handed the `id` unchecked, so `not_in_trash`, `parent_gone` and `name_taken` are its own answers; the id is one the caller knows from the provider's own record of a delete. After a restore a mount daemon enumerates, so the restored rows land in the state, and then pushes `view.invalidated` for the restored path and its folder (`full` when the provider could not name the path); a mirror daemon learns the restore at its next reconcile. `daemon.status` lists the capability `trash.restore` only where the provider declares `Capability.RemoteTrashRestore`. A daemon older than contract level 22 answers `unknown_verb`.

### 4.15 `uploads.parent_gone.resolve`

WRITE class (full scope; the read token is refused), mount profiles only (a mirror daemon answers `wrong_mode`); the daemon lists the capability `uploads.parent_gone.resolve` (`contract_level` 27, gkrost/unidrive-cli#1104). What to do with the uploads of one cloud folder that is gone (`daemon.status` `uploads.parent_gone`, section 4.3). The decision of what to offer the user is the client's (owner decision 2026-11-30: ask the user); the engine only carries it out.

| verb | request body | reply |
|---|---|---|
| `uploads.parent_gone.resolve` | `"folder"` (string, a folder path as `uploads.parent_gone.folders[].path` names it), `"action"`: `"recreate"` or `"keep_local"` | `{"ok":true,"folder":"/Photos","action":"recreate","offered":N}` or `{"ok":true,"folder":"/Photos","action":"keep_local","acknowledged":N}`, or `{"ok":false,"error":token}` |

- **`recreate`** makes the cloud folder with the folders above it (what `hydration.mkdir` with `"parents":true` does), then clears the refusals of the rows refused for that folder, and for the folders above it which exist now, and offers each row once, the way #951's back-offer does when it sees the folder again. `offered` is the number of rows offered; their uploads run afterwards and report as any upload does. A folder that is gone again refuses them again.
- **`keep_local`** records an acknowledgement of the folder (a set in `sync_state`, so it survives a restart and needs no schema change): the folder leaves `uploads.parent_gone`, and with it its rows from `count`. The rows stay refused and the local files stay. `acknowledged` is the number of rows that stopped being reported. When the folder is seen alive again (#951) its rows are offered as before and the acknowledgement is dropped; `recreate` drops it too.
- Removing the local copies is the client's, through its mass-delete guard; there is no engine verb for it.

Refusal tokens: `missing_folder` (no `folder`, not a string, or empty), `invalid_action`, `folder_unknown` (not an absolute folder path, or the root), `not_parent_gone` (no alive row holds a `parent_gone` refusal for that folder now: never refused, resolved already, or the content changed since), `create_failed` with a redacted `message` (the folder could not be made), `unsupported` (a daemon whose hydration layer cannot).

### 4.16 `trash.list`

READ class, both profile modes (gkrost/unidrive-cli#664; `contract_level` 29). The items of the provider's own trash whose original path is the `prefix` or below it, one page at a time, so a client can offer to restore what it deleted from a folder (`trash.restore` takes the `id`).

| verb | request body | reply |
|---|---|---|
| `trash.list` | optional `"prefix"` (string, an absolute folder or file path; `""` and `"/"` name the whole drive; absent lists every item, also those whose path the provider cannot name), optional `"limit"` (whole number in `1..1000`, default 200), optional `"cursor"` (the `next_cursor` of the previous page of the same `prefix`) | `{"ok":true,"items":[{"id":…,"name":…,"is_folder":…,"original_path":…,"deleted_at_ms":…,"size":…,"parent_live":…}],"total":N,"next_cursor":…}` or `{"ok":false,"error":token}` |

- The match is by path segment: `/Docs` matches `/Docs` and `/Docs/a.txt`, never `/Docs2/a.txt`; both sides are compared NFC-normalised. An item whose original path the provider cannot name is not listed for a prefix.
- Items come in order of `original_path`, then `id` (String order). A page lists the trash afresh and keeps what sorts after the cursor's (path, id), so an item restored or purged between two pages moves no other item. `next_cursor` is null on the last page; a cursor is opaque and refused with `invalid_cursor` for another `prefix` than it was handed out for.
- `total` (from `contract_level` 34) is the number of items under the `prefix` at this listing, the same on every page, so the first page tells a caller the `expected_count` of `trash.empty` without walking the rest. A daemon older than level 34 omits it.
- A member the provider does not report is null (Internxt reports no size for a folder). `parent_live` says whether the folder the item was trashed from is live, so whether a `trash.restore` can land there; null when the provider does not say.
- The provider resolves the paths with one lookup per distinct folder (`CloudProvider.resolveTrashPaths`), so a listing costs more than `trash list --remote`; the daemon lists the whole trash and filters, as the CLI does.
- Refusal tokens: `unsupported` (the provider declares no `Capability.RemoteTrash`: OneDrive lists no recycle bin; checked first), `invalid_prefix`, `invalid_limit`, `invalid_cursor`, `provider_error` (the provider threw; the message is redacted). `daemon.status` lists the capability `trash.list` only where the provider declares `Capability.RemoteTrash`. A daemon older than contract level 29 answers `unknown_verb`.

### 4.17 `trash.empty`

ADMIN class (full scope), both profile modes, presence-guarded (`IpcAuth.PRESENCE_DESTRUCTIVE_VERBS`; `contract_level` 34; design: presence-destructive-verbs-design.md section 3.2). Empties the provider's own trash for good, what `unidrive trash purge --remote --all` does, served by the daemon's live provider with the credentials it already holds, so a caller needs no CLI process (and no vault unlock) of its own. Selected items are `trash.purge` (section 4.18). On Internxt, the one provider with a trash listing, the whole-trash empty deletes server-side only the rows still in the trash; its selective purge deletes by uuid, so it purges behind a fresh listing of the trash (section 4.18).

| verb | request body | reply |
|---|---|---|
| `trash.empty` | optional `"expected_count"` (whole number >= 0, the number of items the caller saw, e.g. from `trash.list`), optional `"expected_bytes"` (`contract_level` 41; whole number >= 0, the sum of the `size` of the files the caller saw), and under `require_presence` `destructive` or `admin` the `presence` proof | `{"ok":true,"result":"emptied"\|"queued","count":N}` (the words of `trash purge --remote --all --json`; `count` is the number of items at listing time) or `{"ok":false,"error":token}` |

- The daemon lists the trash first. With `expected_count` and a trash that holds another number of items it answers `{"ok":false,"error":"trash_changed","count":N}` and deletes nothing. With `expected_bytes` (#1808) it does the same when the files add up to another size, so an item replaced by one of another size is noticed, and the refusal then also carries `file_bytes`, the sum the trash holds now. A folder, and a file whose size the provider does not report, add nothing to the sum on either side. A daemon older than level 41 does not compare `expected_bytes`: it accepts the request, and a proof that covers the member, and checks the count only. The check narrows the race between what was approved and what goes; an item trashed between the listing and the provider call goes too. Only the two totals are compared: a replacement that keeps both (another file of the same size, a folder for a folder) is not noticed and goes too.
- Cost: the listing runs with or without `expected_count` (it also gives the reply's `count`) and walks the whole trash before the delete starts, on Internxt one request per page of 50 items of each kind. A caller's timeout has to allow for the listing as well as the delete.
- `queued`: the provider only enqueued the deletion (Internxt above 10,000 items); the quota follows when the provider finishes. An empty trash answers `emptied` with `count` 0.
- Presence: under `require_presence = "off"` (the default) the full-scope token is enough and nothing prompts. Under `destructive` or `admin` the gate refuses a request without a valid proof (`presence_required`, `presence_invalid`, `presence_expired`) before the handler runs; the proof's `params_hash` covers `expected_count` and `expected_bytes` when sent (a proof of the count alone is `presence_invalid` for a request that carries both), so a proof for one count never empties a trash of another, and a proof without it binds "whatever is in the trash now".
- After a completed empty a daemon whose provider reports a quota, and whose quota facility is on (`quota_refresh_minutes` above 0), refreshes its quota snapshot off the reply, so the next `daemon.status` `quota` shows the freed space (a refresh already in flight is not repeated). `trash_changed` and `queued` refresh nothing.
- Refusal tokens: `unsupported` (the provider declares no `Capability.RemoteTrash`, checked first, or its SPI answers `CapabilityResult.Unsupported`), `invalid_expected_count` and `invalid_expected_bytes` (not a whole number >= 0), `trash_changed`, `provider_error` (the provider threw; the message is redacted). `daemon.status` lists the capability `trash.empty` only where the provider declares `Capability.RemoteTrash`. A daemon older than contract level 34 answers `unknown_verb`.

### 4.18 `trash.purge`

ADMIN class (full scope), both profile modes, presence-guarded (`IpcAuth.PRESENCE_DESTRUCTIVE_VERBS`; `contract_level` 34; owner decision 2026-12-07). Deletes the named items of the provider's own trash for good, what `unidrive trash purge --remote --id …` does, served by the daemon's live provider. Emptying the whole trash is `trash.empty` (section 4.17), and this verb has no "all" form.

| verb | request body | reply |
|---|---|---|
| `trash.purge` | `"ids"` (non-empty array of non-empty strings, the ids `trash.list` answers; a repeated id counts once), and under `require_presence` `destructive` or `admin` the `presence` proof | `{"ok":true,"result":"purged","count":N,"skipped":M}` (the words of `trash purge --remote --id … --json`; `count` is what the provider purged, `skipped` what it left alone) or `{"ok":false,"error":token}` |

- The daemon lists the trash first; every id must name exactly one item of the listing. Otherwise the reply is `{"ok":false,"error":"not_in_trash","ids":[…]}` with the ids that do not, and nothing is purged. Only listed items reach the provider (`CloudProvider.purgeTrash`), in one call.
- A provider whose API cannot delete conditional on the trash status purges behind a fresh listing (Internxt: it lists the trash again right before each delete request and sends only the items still there). An item no longer in the trash by then (restored, or purged elsewhere since the daemon's listing) is left alone and counted in `skipped`, not in `count`. A failure part-way answers `provider_error`, whose message says how many items were purged before it.
- Presence: under `require_presence = "off"` (the default) the full-scope token is enough. Under `destructive` or `admin` the gate refuses a request without a valid proof (`presence_required`, `presence_invalid`, `presence_expired`) before the handler runs. The proof's target is `trash.purge` and its `params_hash` covers the `ids` array as sent (order and repeats included), the target and hash the CLI's `trash purge --remote --id` signs, so a proof for one set of ids never purges another.
- After a purge that purged at least one item, a daemon whose provider reports a quota and whose quota facility is on refreshes its quota snapshot off the reply.
- Refusal tokens: `unsupported` (the provider declares no `Capability.RemoteTrash`, checked first, or its SPI answers `CapabilityResult.Unsupported`), `missing_ids` (absent, not an array, or empty), `invalid_ids` (a member that is not a non-empty string), `not_in_trash`, `provider_error` (redacted). `daemon.status` lists the capability `trash.purge` where the provider declares `Capability.RemoteTrash`. A daemon older than contract level 34 answers `unknown_verb`.

### 4.19 `quota.refresh`

READ class, both profile modes (#1319; `contract_level` 38). The account's quota read now, for a client that shows it when a
person opens the view (an account card, a settings page), where `daemon.status` serves a snapshot up to its TTL old
(`quota_refresh_minutes`, default 15).

| verb | request body | reply |
|---|---|---|
| `quota.refresh` | none (members are ignored) | `{"ok":true,"quota":{…},"from_cache":true\|false}`, or `{"ok":true}` for a provider without an account quota |

- `quota` is `daemon.status`'s `quota` object (section 4.3): `used_bytes`, `total_bytes`, `fetched_at_ms`, `stale`,
  `error`, and `near_full` while at or above 95 %. A fetched value replaces the snapshot `daemon.status` serves and is
  written to the cache `unidrive quota --json` reads.
- The daemon fetches from the provider now, unless its last fetch attempt, failed or not, is younger than 30 s (the floor); then it
  answers the snapshot, `from_cache` true. A fetch already in flight (another `quota.refresh`, a status request's TTL
  refresh, the quota hold's) is joined, not repeated: the reply waits for it, so many clients asking at once cost one
  provider call. A failed fetch starts the floor too, so a failing provider is asked at most once per 30 s. A joined
  fetch that the quota hold or a `trash.empty`/`trash.purge` runs in its own request ends without a result when that
  request is cancelled (its connection dropped); a `quota.refresh` that joined it then answers the snapshot, `from_cache` true.
- A failed fetch answers the last fetched values with `stale` true and `error` naming the failure, `from_cache` true;
  before any successful fetch the values are null, never zero. `fetched_at_ms` stays the time of the last successful fetch.
- `from_cache` false: this reply's values come from a fetch made for it or joined by it. True: the snapshot as it was
  (inside the floor, after a failed fetch, with the quota facility off, or before the provider is built). Inside the floor
  after a failure the reply is that failure's: the cached values, `stale` true, `error` naming it.
- A profile whose quota facility is off (`quota_refresh_minutes = 0`) answers the cached snapshot and makes no provider
  call, as after a `trash.empty`. The fetch runs while the daemon is paused, as the quota hold's does.
- A provider without an account quota (`ProviderMetadata.hasQuota` false, e.g. localfs) gets what `daemon.status` gives it:
  no `quota` member, so the reply is `{"ok":true}`. `daemon.status` lists the capability `quota.refresh:v1` only where
  the provider reports an account quota and the quota facility is on: with it off the verb still answers the cache, but a
  client is not offered a refresh that cannot happen. A daemon older than contract level 38 answers `unknown_verb`.
- Not counted by the read scope's provider budget (ipc-authentication.md section 1a): the floor bounds it daemon-wide.

### 4.20 `daemon.log_level`

ADMIN class (owner-only, the full-scope token), both profile modes (#1324; `contract_level` 39). The log level of the running
daemon per logger group, read, set and reset without a restart: a client's "record while I reproduce" switches a group to
a verbose level for a bounded time, and a Logs settings page sets a level per group.

| verb | request body | reply |
|---|---|---|
| `daemon.log_level` | `action`: `get` (the default), `set` or `reset`; `group`; `level`; `ttl_ms` | `{"ok":true,"groups":[{"group":…,"level":…,"configured":…,"revert_at_ms":…|null},…]}` |

- The groups, in this order, and the loggers (packages) each sets: `engine` (`org.krost.unidrive`, the parent of all the
  others), `daemon` (`org.krost.unidrive.cli`, the daemon runtime and its RPC handlers), `sync` (`org.krost.unidrive.sync`,
  `.engine`, `.tracking`; the IPC server lives in `.sync`), `hydration` (`org.krost.unidrive.hydration`), `providers`
  (`org.krost.unidrive.onedrive`, `.internxt`, `.s3`, `.dropbox`, `.localfs`, `.xtra`) and `http`
  (`org.krost.unidrive.http`, whose `RequestId` lines go to `requests.<yyyy-MM-dd>.log` at `debug`). They are the logger
  names the log lines already carry.
- Levels: `error`, `warn`, `info`, `debug`, `trace` (case-insensitive in, lower case out). `level` is the group's level now;
  `configured` the level it has while nothing is set: the level the engine started with (`UNIDRIVE_LOG_LEVEL`, `info` when
  unset). A group that is not set follows `engine`.
- `set` needs `group` and `level`. A level finer than `info` always carries a timer: `ttl_ms` (1000 to 3600000), 600000
  (10 min) when absent. When it ends, the group returns to `configured` and `revert_at_ms` goes back to null, so a verbose
  level cannot stay on by accident. `info` or a coarser level holds until a reset or the daemon stops, unless `ttl_ms` is
  given. A second `set` of a group replaces the first and its timer.
- `reset` returns `group`, or every group when `group` is absent, to `configured` at once and stops its timer.
- Nothing is persisted: a restarted daemon starts at the configured level. The console keeps its WARN threshold; the levels
  reach the shared log and the daemon's own `unidrive-<profile>.log`.
- Refusal tokens: `invalid_action`, `missing_group`, `unknown_group` (also for `reset`), `missing_level`, `invalid_level`,
  `invalid_ttl_ms` (not an integer, or outside the range), `unsupported` (the logging backend is not logback; not seen with
  the shipped jar). `daemon.status` lists the capability `daemon.log_level:v1` on every daemon. A daemon older than contract
  level 39 answers `unknown_verb`. CLI: `unidrive daemon log-level [<group> <level>] [--minutes N] [--reset] [--json]`.

### 4.21 `daemon.diag`

ADMIN class, both profile modes (#1324; `contract_level` 39). The diagnostics that `jcmd` and `jfr` give a JDK, run inside
the daemon, because the shipped runtime image is a JRE without those tools.

| verb | request body | reply |
|---|---|---|
| `daemon.diag` | `action`: `jfr`, `nmt` or `trim`; `duration_ms` for `jfr` | `nmt`, `trim`: `{"ok":true,"action":…,"report":"<the JVM's text>"}`; `jfr`: `{"ok":true,"action":"jfr","jfr_path":…,"stops_at_ms":…}` |

- `nmt`: the native-memory summary (`VM.native_memory summary` of the `DiagnosticCommand` MBean). The JVM must run with
  `-XX:NativeMemoryTracking=summary` (set it in the daemon's start options); without it the reply is `unsupported` with
  that advice in `message`. The report is cut at 64 KiB.
- `trim`: returns freed native heap to the system (`System.trim_native_heap`). It exists on glibc Linux only; elsewhere the
  reply is `unsupported` ("glibc on Linux only").
- `jfr`: starts a flight recording through the `jdk.jfr` API with the JDK's `default` settings, except that the events
  that copy the environment, the system properties and the list of other processes are off (the file leaves the machine in
  a feedback bundle). It runs `duration_ms` (1000 to 600000, 60000 when absent), then the JVM writes it to `jfr_path`, a
  file under `diag/` in the profile's owner-only config folder; `stops_at_ms` is when. The reply comes at the start, not at
  the end. One recording at a time: another `jfr` while one runs answers `busy`. The folder keeps the five newest
  recordings. A daemon that stops writes the running recording first.
- What a runtime lacks answers `unsupported` with the reason in `message`: no `DiagnosticCommand` MBean (a runtime without
  the module `jdk.management`; the packaged image ships it since level 39, an older image answers this for `nmt` and
  `trim`), native memory tracking off, a trim outside glibc, no `jdk.jfr` module.
- Refusal tokens: `missing_action`, `invalid_action`, `invalid_duration_ms`, `busy`, `unsupported`. `daemon.status` lists
  the capability `daemon.diag:v1` on every daemon; which action a runtime can do is known only from its reply. A daemon
  older than contract level 39 answers `unknown_verb`. CLI: `unidrive daemon diag jfr|nmt|trim [--seconds N] [--json]`.

### 4.22 `versions.list` and `versions.restore`

The versions the daemon's provider keeps of one file (#850; `contract_level` 39), behind `Capability.RemoteVersions`. These are not the local snapshots of a mirror profile's `unidrive versions` command. OneDrive answers Graph's versions (`GET {item}/versions`, `POST {item}/versions/{id}/restoreVersion`). Internxt answers the `keep_overwritten` archives beside the file, `<stem>.unidrive-prev-<yyyy-MM-ddTHH-mm-ss>[-N][.<type>]`. Only that exact stamp shape is a version, so a user's file with other text after `.unidrive-prev-` is never listed, restored or pruned. An archive whose stem was cut to fit the name limit is not found.

| verb | class | request body | reply |
|---|---|---|---|
| `versions.list` | READ | `"path"` (the file's path in the profile, starting with `/`), optional `"id"` (the row's remote id: it decides between two files of one name, and a provider refuses with `not_found` when it is no longer the file at `path`, so a reply never names a path whose file was not the one changed) | `{"ok":true,"versions":[{"id","current","modified_ms","size_bytes","author","archived_ms"}…]}`, newest first and the current content first; a member the provider does not report is `null` |
| `versions.restore` | ADMIN, presence-guarded | `"path"`, `"version_id"` (an id `versions.list` answered), optional `"id"`, and under `require_presence` `destructive` or `admin` the `presence` proof | `{"ok":true,"result":"restored","path":…}` or `{"ok":false,"error":token}` |

- A restore makes old bytes current through the provider's own call, with no upload. OneDrive: Graph records the restore as a new version. Internxt: the current file is renamed to a fresh archive name, then the chosen archive is renamed to the file's name. If the second rename fails, the first is taken back.
- Presence: `versions.restore` is in `IpcAuth.PRESENCE_DESTRUCTIVE_VERBS` (#798). The proof's target is `versions.restore`, and its `params_hash` covers the request body as sent (`path`, `version_id` and `id`).
- After a restore, a mount daemon enumerates until a pass that began after the restore has succeeded. Then it publishes `view.invalidated` for the path and its folder, as after `trash.restore` (section 4.14), so the placeholder rehydrates. A mirror daemon learns the restore at its next reconcile.
- Refusal tokens: `unsupported` (the provider declares no `Capability.RemoteVersions`, checked first, or its SPI answers `CapabilityResult.Unsupported`), `missing_path`, `invalid_path` (not absolute, the root, or an empty, `.` or `..` segment), `missing_id` (`version_id` absent or not a non-empty string), `not_found` (no single file at the path), `not_a_version`, `already_current` (nothing changed), and `provider_error` (redacted). `daemon.status` lists both verbs as capabilities where the provider declares `Capability.RemoteVersions`. A daemon older than contract level 39 answers `unknown_verb`.
- Pruning is not an IPC verb. `unidrive versions prune <path> --keep N | --older-than DAYS` is a dry run unless `--apply`. It moves the selected versions to the provider's trash (never deletes for good) behind `Capability.RemoteVersionsPrune` (Internxt), and never takes the current content. The versions go one after the other: when one fails, the command prints `pruned`, `FAILED` and `not attempted` lines for the completed, the failed and the untried versions and exits non-zero. The lines before the confirmation are only the selection (`selected`, or `would prune` in a dry run).

## 5. Invariants and failure modes

### 5.1 Invariants

- **I1: One daemon per profile.** Enforced by `ProcessLock.Mode.DAEMON` acquisition before any other startup work. If the lock is held, the second daemon refuses to start with a clear contention message.
- **I2: Sync ⇄ Daemon mutual exclusion per profile.** Same lock file, two-way mutex. `Mode.MOUNT` is removed.
  > **Superseded in part (2026-10-05), see [`docs/adr/independent-profiles.md`](../../adr/independent-profiles.md) and archive#560.** The exclusion stays, but becomes a consequence of the profile's explicit `mode = mirror | mount`: a command for the wrong mode is refused before any write, instead of whichever process starts first winning. Since the archive#560 cutover the separation is real: a mount profile touches no `sync_root` (no mirror writes, no rescan — archive#478 and archive#510 are retired), and a mirror profile constructs no hydration runtime.
- **I3: Socket existence implies serving daemon.** If `/run/user/<uid>/unidrive-<profile>.sock` exists, a daemon process is bound to it — except after a daemon was killed (`kill -9`, a crash): nothing removes its socket file, which stays until the next start, so a client reads a socket file that refuses the connection as stale, not as a running daemon. A daemon that started locked is serving too: its `daemon.status` says `locked: true` and its other documented verbs answer `vault_locked` (G7), so a client tells "locked" from "absent" and from "too old" (`unknown_verb`). Stale sockets are detected and cleaned by `IpcServer.reclaimStaleSocket()` (at `core/app/daemon/src/main/kotlin/org/krost/unidrive/sync/IpcServer.kt:611`) on next startup.
- **I4: `.lock.pid` and bound socket are atomic.** Either both exist (daemon running) or neither (daemon stopped). The sequence is: acquire lock + write `.lock.pid` → authenticate → bind socket. On clean shutdown: close socket → release lock + remove `.lock.pid`. On `kill -9`: the kernel releases the file lock, but `.lock.pid` and the socket file may remain. Stale-pid detection (existing in `acquireProfileLock`) and `reclaimStaleSocket` handle this on the next start.
- **I5: Auth state is binary at startup.** Authenticated or refuses to bind; a locked start (G7) is bound but not yet authenticated, and says so (`locked: true`, `vault_locked`) until the unlocked tail serves. Token expiry mid-run does NOT shut down the daemon — the provider HTTP client handles refresh on 401; only an unrecoverable auth failure surfaces as `provider_error` to clients.
- **I6: At most one `refresh.run` in flight.** The daemon serialises `refresh.run` calls via an internal mutex/atomic flag. A second concurrent call gets `{"ok": false, "error": "busy"}`.
- **I7: Graceful-shutdown bounded.** SIGTERM → refuse new connections → wait for in-flight hydration RPCs (each capped at the existing IPC write/read timeout) → cancel in-flight `refresh.run` → upload drain (gkrost/unidrive-cli#72, owner decision 2026-11-02): no new upload attempt starts (queued uploads, retries and replays stay pending rows for the next start); the attempts that are transferring when the stop begins get up to `HydrationImpl.UPLOAD_DRAIN_MS` = 10 s to finish; what still runs then is cancelled (a provider upload session, OneDrive's, is kept for the resume; a provider without one sends the file again from byte 0); a download, a cache pass or an upload waiting for its turn, a permit or a retry backoff does not hold the drain → transfer history and state.db close → hard deadline `DaemonRuntime.SHUTDOWN_DEADLINE_MS` = 20 s (the 10 s drain + the 10 s cleanup headroom) → `exitProcess(143)` by the supervisor or self-exit. `daemon stop` waits 22 s (`DaemonCommand.STOP_DEADLINE_MS`) before it forces the process; `unidrive sync` keeps its own 10 s (`SyncShutdown.DEADLINE_MS`). State.db is closed cleanly in all paths via `try/finally`.
- **I8: State.db transactions are inherited from existing code.** The daemon does NOT introduce new long-lived transactions. Each hydration RPC delegates to one or more `StateDatabase` methods; `refresh.run` delegates to existing `SyncEngine` refresh code paths, which already have battle-tested batching. The writable connection runs SQLite in **WAL** mode with `synchronous=FULL` and `autoCommit = true` (`StateDatabase.initialize()`; a file that does not switch, such as one on a file system without shared memory, stays in its journal mode with one warning), and every public `StateDatabase` method holds the instance monitor. Power-outage durability: each `@Synchronized` method (and the explicit `beginBatch` / `commitBatch` / `rollbackBatch` triplet at lines 318-336) is a single transaction; SQLite's WAL with `synchronous=FULL` makes each committed transaction crash-consistent and durable, as the rollback journal did; a reader in another process (a CLI command) no longer fails the daemon's commits with `SQLITE_BUSY`. The row of a finished mirror transfer is written by `StateGroupCommit` (gkrost/unidrive-cli#567): on a writer thread instead of the engine's event loop, in one transaction with the rows of the transfers that finish beside it, and the transfer's call returns only after that commit, so the guarantee above holds for each such row as before (a kill loses the transfers whose call had not returned, and the next run finds them from the rows it has). The file set of a profile's state is `state.db` with `state.db-wal` and `state.db-shm` while a connection is open (a copy of `state.db` alone misses the commits the WAL still holds: copy with `VACUUM INTO` through a read-only connection, as `--dry-run` does), and `logout --delete-state` deletes all of them. Concurrent-access cost: every refresh-side write serialises on the same monitor as every hydration-side read. During a multi-minute `refresh.run`, mount-side `hydration.list` / `hydration.read` calls block waiting for the monitor between each refresh batch — bounded by the per-batch duration (tens of ms typical), not the full refresh wall-clock. The enumeration merge is chunked for this reason (archive#147): `RemoteEnumeration` upserts the change set in transactions of `MERGE_CHUNK_ROWS` (5,000) rows, ancestors first, so a reader waits at most one chunk rather than the whole enumeration; the alias map and the archive#601 parent guard are derived from the full change set, and the reap keeps its own transaction after the chunks. This is acceptable for the basic mount UX but is a known property that the implementer should be aware of when writing T5 and when sizing the refresh batch interval. WAL is the precondition for read-only connections that do not wait for the writer at all; those are a separate step.

### 5.2 Failure mode catalog

| # | Failure | Detection | Daemon response | Client-visible effect |
|---|---|---|---|---|
| F1 | Lock contention (sync or another daemon running) | `tryLock(Mode.DAEMON)` returns false | Print mode-specific contention error, exit 1 | n/a (daemon never started) |
| F2 | Auth failure at startup | Exception from the start's authentication (`authenticateOrRelogin`: `provider.authenticateAndLog()`, and for an expired Internxt session one sign-in with the vaulted password first, gkrost/unidrive-cli#861) | Release lock. One stderr line: `unidrive daemon: authentication failed for profile '<p>': <message>`, or the `auth_required` line of F2a for a provider that is not signed in. An `AuthenticationException` exits 78 (`EX_CONFIG`, gkrost/unidrive-cli#173: restarting cannot fix credentials, and the shipped units treat 78 as a clean stop instead of retrying); any other exception goes to the CLI's general handler (`Error: <message>`, exit 1) | A `mount` that started the daemon itself and saw it exit 78 (gkrost/unidrive-cli#1454) exits 78 without starting its co-daemon, so the mount unit stops cleanly instead of restart-looping; its output ends with the daemon's own sign-in hint when it printed one, else with the front-end's advice. A mount that did not start the daemon, and `refresh`, see "Connection refused"; operator hint points at `unidrive daemon run` |
| F2a | Credentials need an interactive sign-in at startup (expired, missing or unreadable; archive#865) | Offline credential check (`checkCredentialHealth`, same expired mapping as `daemon.status` `credential_health`) before the runtime is built; a start with a locked vault skips it. Then the provider's authentication itself: since gkrost/unidrive-cli#267 `authenticate()` never signs in, and with nothing usable stored OneDrive and Dropbox throw `NotSignedInException`, Internxt `AuthRequiredException` | Never prompts. The offline check prints `Error: unidrive daemon: auth_required: profile '<p>' needs a sign-in before it can start (<detail>) ...; Sign in again: unidrive -p <p> auth`. At the provider step a `NotSignedInException` prints `Error: unidrive daemon: auth_required: profile '<p>' is not signed in (<message>). Sign in again: unidrive -p <p> auth`; Internxt's refusal carries `auth_required:` in its own message on the F2 line. Each exits 78 (`EX_CONFIG`). A credential still inside its validity (`expiring`) does not refuse | Mount scripts and front-ends match `auth_required` in the start log and offer their own sign-in flow |
| F3 | Socket bind fails post-reclaim (permission denied, FS full, AF_UNIX unsupported) | `IOException` from `IpcServer.start()` after `reclaimStaleSocket` ran | Release lock, exit 1 with explicit "could not bind socket: <cause>" stderr | Operator sees the exact bind failure cause; no retry, no ambiguity |
| F4 | State.db corrupted / locked | SQLException during open | Release lock, exit 1; do NOT delete state.db | Operator instruction: "state.db at <path> could not be opened: ..." |
| F4a | State.db corrupt (SQLITE_CORRUPT / SQLITE_NOTADB at open; gkrost/unidrive-cli#581) | `StateDbCorruptException` from `StateDatabase.initialize()` (truncated file, garbage file) | **Mount mode** (owner decision on #581): the daemon moves `state.db` aside itself as `state.db.corrupt-<yyyyMMddTHHmmssZ>` (with its `-wal`/`-shm` and the scan staging), opens a fresh file and rebuilds from the cloud listing; a stderr `WARNING` line and the log say so, and `daemon.status` carries `state_recovery` (`reason`, `moved_to`, `at_ms`, `local_changes_lost: true`, `message`) for as long as this daemon runs. Local changes recorded only in the state are lost. **Any other mode**: release lock, one stderr line `Error: unidrive daemon: state.db at <path> is corrupt ... move it aside; the engine rebuilds the state from the cloud listing; local changes recorded only in the state are lost`, no stack trace on stderr (the trace is in the log at debug), exit **65** (`EX_DATAERR`; restarting cannot fix it, so not 1); the file is not touched. The same happens in mount mode if the file cannot be moved | Mount: the damaged copy stays beside the new file for the operator. Other modes: operator moves `state.db` (and `-wal`/`-shm`) aside and starts again. `unidrive doctor` gives the same wording |
| F5 | Hydration RPC fails mid-call (provider 500) | `provider_error` from underlying call | Reply `{"ok": false, "error": "provider_error", "message": "..."}` | Mount: EIO from the FUSE op; operator may retry |
| F6 | `refresh.run` fails mid-job (network, 401-loop, etc.) | Exception caught at handler boundary | Emit `{"event": "refresh.done", "ok": false, "error": "..."}` to subscribers; mark job cleared; daemon stays up | `unidrive refresh` CLI prints error and exits 1; daemon ready for retry |
| F7 | Client disconnects mid-RPC | EOF on socket read/write | Drop the connection, mark its subscriptions cleaned (existing `IpcServer` behaviour) | n/a (client already gone) |
| F8 | `kill -9` of daemon | Kernel releases file lock | n/a (process gone) | `.lock.pid` + socket file remain stale; next daemon start sees stale-pid and `reclaimStaleSocket` cleans both |
| F9 | SIGTERM during `refresh.run` | Shutdown hook sets cancel flag; child coroutine receives `CancellationException` | Refresh coroutine cancels at the next suspension point, attempts to emit `{"event": "refresh.done", "ok": false, "error": "shutdown"}` to subscribers, daemon proceeds to close the IpcServer and exits within the I7 deadline (20 s; 10 s when no upload is transferring). Terminal-event delivery is **best-effort**: `IpcServer.close()` at `core/app/daemon/src/main/kotlin/org/krost/unidrive/sync/IpcServer.kt:319-339` cancels the broadcast job BEFORE closing client channels, so if the refresh coroutine's terminal-event emit loses the race against `close()`, the event is dropped silently (RENDEZVOUS channel semantics). Clients MUST treat socket EOF as equivalent to a `refresh.done error=shutdown` event for shutdown-correctness; the `unidrive refresh` CLI implements this by mapping EOF → exit 1 with stderr "daemon shut down before refresh completed." The I7 hard deadline (20 s) is the backstop — if cancellation does not propagate (blocking OkHttp without `Dispatchers.IO` wrapping; SQLite transaction commit in flight that's already past its cancellation point), the supervisor calls `exitProcess(143)` regardless. State.db rollback-journal recovery protects committed work. Implementation note: audit OneDrive + Internxt HTTP clients during implementation for `withContext(Dispatchers.IO)` coverage; file a follow-up if gaps surface. | `unidrive refresh` CLI sees terminal event with `error: shutdown` OR sees socket EOF (handles both paths identically); exits 1 |
| F10 | SIGTERM with no in-flight RPCs | Shutdown hook fires | Close socket immediately, release lock, exit 0 | `daemon stop` returns success |

### 5.3 Out of scope (recorded so the reviewer can confirm)

- **No daemon-side rate limiting on `refresh.run`.** Operator can issue back-to-back refreshes; second one gets `busy` error while the first runs. Acceptable until evidence shows otherwise.
- **No persistent refresh cursor.** A `refresh.run` always re-enumerates from scratch. Persistent cursors are the tracking-set engine's concern.
- **No client-side reconnect logic added.** The Rust co-daemon already has `ReconnectingIpcClient` in `unidrive-mount-linux/mount/src/reconnect.rs` for the existing connection. Daemon restart while mount is running is handled by that pre-existing client-side machinery.
- **No daemon health-check broadcast beyond `daemon.status`.** Clients wanting liveness probes use `daemon.status` polling. No heartbeat.

## 6. Test surface (named)

Five spec-named tests pin the contract changes. Other tests (graceful-shutdown timing, client error rendering, `busy` rejection, `daemon.status` shape, `reclaimStaleSocket` behaviour) are required for shipping but left to implementer judgment for exact naming and module placement.

### T1 — `daemon_binds_socket_and_serves_hydration_verbs`

**Module:** `core/app/cli/` (new test class `DaemonCommandTest`).
**Coverage:** Start the daemon (via a test harness that wires picocli without re-spawning a JVM); connect a fake IPC client; issue `hydration.list` against a fake provider; receive `{"ok": true, ...}`. Tear down via SIGTERM.
**What it pins:** Daemon startup → auth → bind → register handlers → serve → graceful shutdown happy path.

### T2 — `daemon_refuses_to_start_when_sync_holds_lock`

**Module:** `core/app/cli/` (extension to existing `ProfileLockFactoryTest`).
**Coverage:** Acquire `ProcessLock(Mode.SYNC)` from the test; attempt to acquire `ProcessLock(Mode.DAEMON)` from a second `ProcessLock` instance on the same lock file; assert it returns false; assert the rendered contention error names `unidrive sync`.
**What it pins:** Sync ⇒ daemon exclusion + error rendering (G6).

### T3 — `sync_refuses_to_start_when_daemon_holds_lock`

**Module:** same as T2.
**Coverage:** Symmetric to T2. Acquire `ProcessLock(Mode.DAEMON)`; attempt to acquire `Mode.SYNC`; assert refused with daemon-holder error.
**What it pins:** Daemon ⇒ sync exclusion. Symmetric naming so removing T2 OR T3 in a future refactor can't silently weaken the contract (CLAUDE.md orthogonal-invariant-decomposition rule).

### T4 — `daemon_fail_fast_on_auth_failure_does_not_bind_socket`

**Module:** `core/app/cli/`.
**Coverage:** Construct a `Provider` mock that throws `AuthenticationException` from `authenticateAndLog()`; run the daemon's startup sequence; assert (a) the daemon exited with non-zero, (b) the lock file was released (no `.lock.pid` left behind), (c) the socket file at the expected path does NOT exist.
**What it pins:** G7 contract + invariant I4. Failed auth must not leave a half-functional daemon.

### T5 — `refresh_run_emits_terminal_event_after_completing_enumeration`

**Module:** `core/app/cli/` or `core/app/sync/` — whichever has the easier path to the existing fake-provider fixture used by today's `RefreshCommand` tests.
**Coverage:** Start the daemon against a fake provider that yields a small, finite cloud tree (e.g. 3 folders + 5 files); subscribe via `sync.subscribe`; issue `refresh.run`; await the terminal `{"event": "refresh.done", "ok": true}` event; assert state.db contains expected rows; issue `refresh.run` again and assert it succeeds (not stuck in `busy`).
**What it pins:** I6 (refresh serialisation + clearing) + post-reply hook pattern + state.db population end-to-end.

### Tests deliberately NOT named in the spec (implementer's choice)

- Daemon graceful shutdown timing — wall-clock-sensitive; harness choice is implementer's call.
- Mount client error rendering when daemon down — coverage required; exact test name is implementer's call.
- `refresh.run` `busy` rejection on concurrent call — covered by T5's "issue refresh again" step OR a dedicated test, implementer's call.
- `daemon.status` verb returns expected shape — straightforward verb test, no spec-naming needed.
- `reclaimStaleSocket` integration — already covered by IpcServer's own test suite.

## 7. Live smoke (operator runs at close-out)

```
# 1. Start daemon (terminal A, foreground)
unidrive daemon run personal_onedrive
# Expected: prints "daemon ready, pid <N>, socket /run/user/<uid>/unidrive-personal_onedrive.sock"
# Stays foreground.

# 2. Daemon contention (terminal B)
unidrive sync personal_onedrive
# Expected: exit 1, stderr:
#   Profile 'personal_onedrive' is currently in use by `unidrive daemon` (PID <N>).
#   Stop the daemon first: `unidrive daemon stop personal_onedrive`.

# 3. Status (terminal B, daemon still running in A)
unidrive daemon status personal_onedrive
# Expected: prints PID + mode from .lock.pid AND uptime + clients + refresh state from RPC.

# 4. Refresh + mount (terminal B)
unidrive refresh personal_onedrive
# Expected: progress events stream to stdout; exits 0 on completion.
unidrive mount personal_onedrive /tmp/onedrive-smoke
# Expected: foreground; FUSE mount appears.

# 5. (terminal C) Browse, mkdir, unlink, rmdir
ls /tmp/onedrive-smoke
mkdir /tmp/onedrive-smoke/smoke_folder
echo hello > /tmp/onedrive-smoke/smoke_folder/hello.txt
rm /tmp/onedrive-smoke/smoke_folder/hello.txt
rmdir /tmp/onedrive-smoke/smoke_folder
# All must succeed; check webapp for the round-trip.

# 6. Graceful stop (terminal D)
unidrive daemon stop personal_onedrive
# Expected: daemon exits cleanly in <10s, mount terminal A's mount exits (co-daemon
# notices socket gone, FUSE unmounts).

# 7. Co-daemon exit error path (terminal D)
unidrive mount personal_onedrive /tmp/onedrive-smoke
# Expected: exit <co-daemon exit code>, stderr "unidrive mount: co-daemon exited with code <N>.
# The daemon for profile 'personal_onedrive' is not running. Start it with:
# `unidrive -p personal_onedrive daemon run`." (no socket exists; see §3.4 for the other two wordings)
```

If any step diverges from the expected output, file the divergence as a finding before merge.

## 8. Open questions deferred to plan / implementation

None at spec time. The plan will surface concrete questions about:
- Exact picocli wiring for the `daemon` subcommand group (matches existing `vault`, `profile` patterns).
- Whether `DaemonStatusCommand` + `DaemonStopCommand` are nested under `daemon` (`unidrive daemon status`) or top-level (`unidrive daemon-status`). Recommendation: nested per existing pattern.
- The exact `RefreshRpcHandler` coroutine structure (do we launch refresh as a child of the IpcServer's scope, or own a separate `SupervisorJob` for it). Implementation choice; pin via T5.

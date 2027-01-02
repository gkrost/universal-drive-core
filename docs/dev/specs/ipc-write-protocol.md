# Hydration IPC Write Protocol — Spec

**Status:** Implemented. This document is the client-facing contract for the
write-back side of the hydration IPC: the verb sequences a co-client follows
to create, write, move, and delete files through the daemon, the events it
gets back, and the guarantees the daemon makes underneath. A co-client should
be able to implement write-back from this document without reading engine
code. Request/reply byte shapes are pinned by the golden corpus under
`core/app/cli/src/test/resources/ipc-contract/` (replayed by
`IpcContractCorpusTest`), and the end-to-end sequences below are pinned at the SPI level (section 9: `HydrationUploadQueueTest`,
`HydrationScopeAndExclusionTest` and the tests beside them).

**Touches:**
- `core/app/hydration/src/main/kotlin/org/krost/unidrive/hydration/` — SPI, implementation, IPC handler.
- `core/app/sync/src/main/kotlin/org/krost/unidrive/sync/` — transfer budget, state rows, scope.
- `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/DaemonRuntime.kt` — wiring, startup order, replay.

## 1. Transport and lifecycle

- One Unix-domain socket per profile (same socket serves the push-only sync
  progress stream; the two subscriber sets are independent). Framing is NDJSON:
  one JSON object per `\n`-terminated line, UTF-8. One request line in, one
  reply line out, in order, on the same connection.
- The daemon binds the socket only after every handler is registered: **a
  connect that succeeds is guaranteed a reply for every documented verb.**
  Clients poll for the socket file's existence, connect, and send; there is no
  window in which an accepted request is silently dropped. A daemon that started
  with its vault locked binds before its provider exists (unidrive-daemon-design.md
  G7): until `vault.unlock` has let it finish starting, `daemon.status` answers its
  locked shape (`locked: true`) and every other documented verb outside the locked
  phase's eight answers `{"ok":false,"error":"vault_locked"}` (contract level 35,
  gkrost/unidrive-cli#1329) — never `unknown_verb`, which a client reads as "too old". A verb the daemon
  does not know is answered with `{"ok":false,"error":"unknown_verb"}`; a
  request without a `verb` field gets `{"ok":false,"error":"missing_verb"}`. Both apply once the connection has
  authenticated: before that, every request but `hello`, `hello.proof` and `daemon.status`, a verbless one included, is
  answered `{"ok":false,"error":"auth_required"}` (ipc-authentication.md section 3). Never
  silence, with one exception: a request longer than 64 KiB (`MAX_REQUEST_BYTES`, counted before the
  newline) is not answered; the daemon logs a warning and closes the connection, so the client sees end of stream.
  A mirror profile's daemon has no hydration layer: it answers every hydration verb and `sync.enumerate` with
  `{"ok":false,"error":"wrong_mode"}`, and so `ignore.explain` when the engine has no upload-ignore layer. A
  client should still bound its wait for a reply line.
- Every connection authenticates first (`hello`, `hello.proof`) and is limited
  to the verbs of its scope: see [ipc-authentication.md](ipc-authentication.md).
- The verb is the top-level string member `verb` of the request object. A line
  that is not one JSON object, a `verb` that is not a string or appears twice,
  and nesting deeper than 64 levels are all answered with `missing_verb` (after authentication; before it,
  `auth_required`).
- A flag (a boolean member) of a hydration verb is `true`, `false`, or one of
  those words quoted, in any case; only `async` and `stream` refuse any other value
  (`invalid_async`, `invalid_stream`), the others read it as their default. The other verbs take
  only the JSON literals and refuse anything else, a quoted word included, with
  `invalid_<flag>`: `daemon.pause` `auto`, `auth.logout` `force`, `scope.get`
  `list_excluded`, `scope.set` `dry_run`, `ignore.explain` `is_dir`,
  `history.list` `filters.superseded`, `refresh.run` `reset` and
  `force_delete`, and `sync.enumerate` `reset` (gkrost/unidrive-cli#1348); the
  refusal tokens are `invalid_reset` and `invalid_force_delete`. The last three
  refuse from contract level 35, shared with gkrost/unidrive-cli#1329 and without
  a capability of their own; before it a value other than `true` was read as
  false without a word. `ignore.explain` and `history.list` take a `null` as
  absent.
- Replies are `{"ok":true,...}` or `{"ok":false,"error":"<token>"}`. Error
  tokens are the stable cross-repo contract listed in §7.
- Events flow only on connections that have issued `hydration.subscribe`.
  Each subscriber has a bounded queue (capacity 64); when it overflows the
  oldest event that is not an outcome is dropped and one
  `{"event":"lost","since_last":N}` sentinel precedes the next deliverable
  event. Outcomes (`completed`, and `failed` without `retry_scheduled:true`)
  are never dropped: the queue holds them beyond 64, so a `lost` never hides
  how a transfer ended. A subscriber that stops reading while the replay ring
  (the last 1024 events) fills up, or whose queue holds more than 1024
  outcomes, is **disconnected**: the daemon closes its connection
  (gkrost/unidrive-cli#845; no final line, the stream just ends) while the ring
  still holds everything it was not given, instead of dropping an outcome. The
  client reconnects and subscribes again with
  `since_seq` and `run_id` (section 4): the replay ring, not the closed queue,
  supplies what it missed, and `replay:"gap"` says when the ring has moved
  past it. Progress, state
  and `view.invalidated` events can still be lost. A client must treat `lost` as
  "resync your per-file state from `hydration.list`", or catch up with a
  `since_seq` subscribe (section 4, "Sequence numbers and replay").
- The daemon serves at most 32 authenticated connections at a time by default
  (`UNIDRIVE_IPC_MAX_CLIENTS`, `docs/env-vars.md`). Connections that have not
  finished their handshake do not take one of these slots; they have 4 places of
  their own, and when those are full a new connection closes the one that has
  waited longest. In all, at most 32 + 4 connections are open. A connection over
  the cap of 32 reads one line, `{"ok":false,"error":"too_many_clients"}`, and then end
  of stream; it is never served. The line is best effort (a reset can still
  lose it), and a client that sent a request at once reads it in place of the
  reply. Such a client should close that connection, not pool it, and back off
  before it connects again.
- Read scope may hold fewer of the slots: the daemon keeps a cap/8 of them, at least 1
  and at most 4, for full-scope clients, so 28 read-scope connections at the default
  cap of 32. A read-scope handshake that would go over that
  limit learns it only at its last step: a valid `hello.proof` is answered
  `{"ok":false,"error":"too_many_clients"}` in place of the proof reply, and the
  connection is closed. A client treats that reply like the one above.
- A connection that sent no request for `UNIDRIVE_IPC_IDLE_TIMEOUT_MS` (30 min
  by default, `docs/env-vars.md`) is closed between requests, without a line.
  A `sync.subscribe` subscriber is never closed for being idle. A full-scope
  connection that has used a verb of the hydration family (the `hydration.*` verbs,
  `deletes.sweep_*`, `view.page`, `uploads.parent_gone.resolve`) or
  `history.subscribe` is exempt for good.
  A read-scope connection is exempt only while it holds something: a `hydration.subscribe`
  or `history.subscribe` subscription, an open handle or an async read; once it
  holds nothing, the timeout applies again.
- End of stream before any reply byte means "not processed" only when the idle
  timeout closed the connection, which it does between requests. A reply that
  could not be written and a daemon stop while the handler runs also end the
  stream without a reply byte, after the handler ran in part or in full. So a
  pooled client sends such a request again on a new connection only when the
  verb is idempotent; for any other it reads end of stream as "may have acted"
  and checks the state before it repeats anything.

## 2. Handle model

- Write verbs that open state (`hydration.create`, `hydration.open_write`,
  `hydration.open_write_begin`) carry an opaque `handle_id`. Handles live on
  the connection that opened them: when the connection drops, the daemon
  releases that connection's handles automatically (no close storm after a
  crash).
- archive#438: `hydration.close_handle` may arrive on another connection than the
  open (a pooled client hands out any idle connection). The daemon looks on
  the caller's connection first, then on the others — a handle id is the
  client's own name, so a match on another connection is taken only when it
  is unique across them, and one client's close never releases another
  client's handle with the same id. An id two connections held at the same
  time is closed only on its own connection (or by that connection
  dropping) until no connection holds it, so a repeated close from the
  client whose handle is already gone cannot find the other one. A close
  that finds nothing anywhere still answers ok.
- A file another device renames while a handle is open on it stays that handle's
  file (#1759). An `open_write` with the handle's id that still names an earlier
  path of the file writes to the file where it is now; the reply's `cache_path` and
  the events name the new path, and a file that has the old name by then is not
  touched. When the cache copy could not follow the rename (something else is at its
  new place), the write answers `unknown_path` and the bytes stay in the old cache
  copy. Without a handle an old path is `unknown_path`, as for any verb, or names
  the file that is there now. `open_write_begin` opens by name, so it always does.
- A file another device deletes while a handle is open on it is gone for every verb
  that names it, and the handle keeps its copy (#1767). An `open_write` with the
  handle's id uploads that copy as a new file; the reply's `cache_path` and the
  events name it: the old path, or a conflict copy beside it when another item has
  the name by then. A `view.invalidated` names it too. When the last handle closes
  without an `open_write`, an unchanged copy is deleted and a changed one uploaded in
  the same way.
- Daemon-issued ids. `hydration.open_write` and `hydration.create` sent
  WITHOUT `handle_id` make the daemon issue the id, and the ok reply carries
  it: `{"ok":true,"cache_path":...,"handle_id":"dh-<run>-<n>"}`. `<run>` is
  random for each daemon start and `<n>` a counter, so an issued id names
  exactly one handle of that run. The client uses that id for every later
  call (`close_handle`) and to correlate the `uploading` and `completed`
  events; those can reach the subscribe stream before the reply does, so a
  client keeps an event for an id it does not know yet until the reply
  arrives. An issued id is found on any connection (a pooled close works),
  and since no client can name one, a close from one client never releases
  another's handle. A client-named id that starts with `dh-` is refused with
  `invalid_handle_id` on every verb that opens a handle. A retry of that
  `open_write` on the same connection, for the same path, with no `handle_id`,
  while the reply that carries the id has not been returned, is the same open:
  the daemon returns the id it already issued and does not register a second
  one. The client does not send back an id it has not seen. `create` is not
  retried this way: it does not wait on the upload queue, and a second
  `create` of a path that exists answers `path_exists`. `daemon.status`
  lists `open_write_create_handle_ids` in `capabilities` when the daemon
  issues the ids of `open_write` and `create` only — not `open_write_begin`;
  an older engine answers `missing_handle_id` to a request without one.
  `open_write_begin` is unchanged: without `handle_id` it stays a bare
  truncate.
- Client-named ids (`wh-N`, ...) are still accepted, for one release, with
  the rule of the previous point; a client should move to daemon-issued ids.
  The protocol version does not change: the field is optional and additive.
- One connection per mount is the expected shape; a client correlates its own
  `handle_id` on the `completed` event to the write it started.
- `hydration.close_handle` releases a handle early (optional; the daemon
  also cleans up on connection close).

## 3. Write sequences

All remote paths are absolute (`/a/b.txt`). For a scoped profile the mount
root maps to the scope root, so the client prefixes the scope; paths outside
the scope are refused (§7).

### 3.1 New file

```
1. hydration.create  {path}                     -> {"ok":true,"cache_path":<local>,"handle_id":<daemon id>}
2. write the user's bytes into <cache_path>     (local file I/O, no daemon involvement)
3. hydration.open_write {path, cache_path[, mtime_ms]}
                                                -> {"ok":true,"cache_path":...,"handle_id":<daemon id>}
4. await completed (direction=upload) for that handle_id
```

- Step 3 returns immediately: the upload runs in the daemon (queued, then
  transferred under the daemon-wide per-provider budget — see §6).
- The upload phase emits `queued` → `hydrating` → (`uploading`…) → `hydrated`
  → `completed ok:true`.
- **When the wait ends (`hydration.queued_handle`, gkrost/unidrive-cli#445; `contract_level` 28).** `queued` carries the
  `handle_id` of the upload that waits, so a client tells which of its handles waits. When the upload takes its transfer
  slot the engine sends its first `uploading` with `bytes_done:0` (and `bytes_total` the cache copy's size), before any byte
  moves and before the provider is asked; every attempt after a pause or a retry sends it again. A client starts its settle
  clock at that first `uploading`, not at hand-over: an upload that waits in the engine's queue is not stale. The order for
  one handle is `queued` → `uploading` (0) → `hydrating` → `uploading`… → `completed` (`events/upload-order.ndjson`). An
  engine without the capability sends neither the member nor the zero-byte `uploading`; the client then keeps the hand-over
  clock.
- `completed ok:true` is the ONLY signal that the cloud has the content. A
  client must not mark a file in-sync from `hydrated` alone — `hydrated`
  fires for downloads too and, for uploads, only says the daemon finished
  the transfer, which (for providers without atomic replace) is still the
  completion event's job to correlate.
- **The modification time.** A copy tool sets the file's time after closing
  it (`cp -p`, rsync -t, Explorer, `shutil.copy2`), so the stamp races the
  upload step 3 queues. The cache copy's mtime is the only carrier the
  engine has — the row's watermark and the provider's own time field (S3
  `x-amz-meta-mtime`, OneDrive `fileSystemInfo`, Dropbox `client_modified`,
  Internxt `modificationTime`) are read from it at transfer time. The
  intended flow: the client waits until the file's time has settled (the
  copy tool's time set after the close has arrived), then hands the write
  over with that time. A client that saw a set time it cannot guarantee is
  on the cache copy before it hands the write over SHOULD send it as
  `mtime_ms` (epoch milliseconds):
  the engine re-stamps the cache copy with it before the upload is queued,
  so the row and the provider's field carry the client's time whatever the
  copy's own stamp raced. Absent `mtime_ms` the copy's own mtime stays the
  carrier. A `mtime_ms` that is present but not a whole number (sign
  included; a time before the epoch is a legal one), or that lies outside
  the years 0001 to 9999 UTC (`-62135596800000` to `253402300799999`, what
  the providers' ISO-8601 time fields hold), is refused with
  `{"ok":false,"error":"invalid_mtime_ms"}` before the cache copy is
  touched or anything is queued.
  `daemon.status` lists `hydration.open_write_mtime` in `capabilities`
  (gkrost/unidrive-cli#949; `contract_level` 19) on an engine that takes
  the field; an older engine ignores the member, so a client that needs the
  time kept checks the capability.
  This field rides a write only.
- **A time set after the upload (`hydration.set_times`, #968; `contract_level` 39).**
  A time that changes on a file that is already in sync (`utime`, Explorer's
  properties, a sync tool fixing times) is sent on its own, write class:

  ```
  hydration.set_times {path, mtime_ms}          -> {"ok":true,"mtime_ms":<the time the cloud now holds>}
  ```

  The engine sets the time in the cloud without sending the bytes again, guarded by
  the write token of the version the row records, and records the item the provider
  answers, so its next listing reads as no change and the next `hydration.list` /
  `hydration.stat` lists that time (`mtime_ms` and `remote_modified_ms`; `changed_by`
  is `local`); subscribers get `view_invalidated` for the path. The reply's `mtime_ms`
  is the time the cloud now holds, which can differ from the time asked: OneDrive keeps
  whole seconds, and S3 lists the copy's own Last-Modified (a listing carries no user
  metadata, #875; `x-amz-meta-mtime` holds the time asked, for other tools and a HEAD).
  A row that already holds the time answers it without asking the provider, where the
  listing carries the time set (OneDrive); on S3 the row holds Last-Modified, so the
  provider is asked and copies nothing when `x-amz-meta-mtime` holds the time already.
  Requests run one at a time. Providers: OneDrive PATCHes the item's `fileSystemInfo`
  (`If-Match` the recorded eTag); S3 copies the object onto itself with the new
  `x-amz-meta-mtime` (`x-amz-metadata-directive: REPLACE`, `x-amz-copy-source-if-match`;
  its other metadata, content headers, storage class and SSE-S3 encryption named again), one server-side
  request. The copy names no ACL: S3 does not carry an object's ACL over a copy, so the
  object takes the default one (`private`; a bucket with ACLs disabled has none to lose).
  An upload and a rename name none either, so the object stands as after an upload; an ACL
  another tool set on the object is not kept. An object above the 5 GiB single-copy limit or encrypted with a KMS or
  customer key answers `unsupported` untouched. Every other provider, and an X-tra
  profile, answers `unsupported` (Internxt until its own time update is wired).
  `daemon.status` lists `hydration.set_times` in `capabilities` only where the provider
  changes a time in place; a client sends the verb only then, and keeps open_write's
  `mtime_ms` for a time that changes with the content.
  Refusals, each with nothing changed: `missing_path`, `invalid_path`,
  `missing_mtime_ms`, `invalid_mtime_ms` (the rule above), `paused`, `unknown_path`,
  `path_is_folder`, `read_only`, `excluded`, `busy` (the bytes are not in the cloud yet,
  the cache copy holds an unsynced edit, or an upload of the path is queued or running:
  that upload carries the cache copy's time), `unsupported` (nothing is uploaded again),
  `conflict` (the cloud holds another version than the row records; the next listing
  brings it), `provider_error` with the redacted `message`. A mirror profile answers
  `wrong_mode`.

### 3.2 Overwrite (save of an existing file)

Same sequence as 3.1 minus `create`: the client writes the full new content
to the path the engine returned (the staged file of `open_write_begin`, 3.3; the
cache file of `create`; or the cache copy of `open_read` for 3.4) and issues
`open_write` with that path. Clients must send the path the engine returned: a
path outside the profile's hydration cache folder that no `open_write_begin`
staged is refused with `invalid_path` before anything is queued (§7).

- **Only an accepted `open_write` commits an edit** (gkrost/universal-drive-core#1850; `contract_level` 43,
  capability `uploads.attempts`). For a file that exists already, `open_write_begin` changes nothing the engine
  owes: the cache copy, its row and the cloud stay as they were until the hand-over below. A begin whose
  hand-over never comes (the client died, the daemon was stopped or killed) is therefore never uploaded, never
  read as the file's content and never lost: it stays where its writer left it and `uploads.attempts` lists it
  (3.3). An engine before level 43 emptied the cache copy at the begin and sent whatever stood there at its
  next start.
- Base-etag guard: if the client observed an `etag` for the file (via
  `hydration.list`) it SHOULD send it as `base_etag`. The guard runs twice:
  when the row's token no longer matches — someone changed the cloud copy
  since the client last looked — the write is refused with
  `{"ok":false,"error":"conflict"}` BEFORE anything is uploaded; and where
  the provider supports conditional writes, the token is forwarded so a
  change that lands between the guard and the transfer fails the upload with
  `conflict` as well (upload-time convergence). Either way both copies
  survive. Absent `base_etag` the write of a begun edit is based on the token
  the row had at its `open_write_begin`, which the engine kept with the staged
  file: a poll that moved the row to another version since refuses the write
  with `conflict` as well, and nothing newer is substituted on a retry. A row
  with no token cannot be guarded: the write is unconditional. A conflicted
  upload is terminal — it is not retried; the row stays visibly failed until
  the client re-sends with a fresh etag.
- **What a refusal leaves.** A write refused before its acceptance puts nothing at the cache path: `conflict` for
  a stale base, `unknown_path` when the row is another file now. Its bytes are kept outside the cache, listed by
  `uploads.attempts` as `recoverable` with `reason` `conflict` or `target_gone` accordingly, and a later read of the
  path serves the cloud's version. A file deleted in the cloud while its begun write was open keeps the
  deleted-while-open handling: the hand-over brings the edit back under the old name, or as a conflict copy when
  another file took the name, and the staged file is consumed. A conflict the *provider* raises after the
  acceptance keeps the conflict-copy handling (the edit lands as `<stem>.conflict-local-<stamp>.<ext>`), as before.
- **A new file whose name another device took first** (gkrost/universal-drive-core#1870). Where the provider keeps both
  (OneDrive, Internxt), the upload ends like a kept-both edit: `completed` with `ok:true` and without `entry`, after
  `dehydrated` for the path and a `view.invalidated` that names the path and the copy. The path is then the other
  device's item, or has no row until the next poll when the item could not be read; the sent bytes are the copy's.
  Where the provider refuses the create (S3, Dropbox, a local folder), it ends as `conflict`.
  The engine remembers the refusal with the row: a later `unlink` or `rename` touches the item at that name in the
  cloud only when its bytes are proved to be the row's. Otherwise the item stays, and only the local file goes or moves.
  The engine does not send the refused bytes again by itself, neither at its next start nor when a pause ends. They
  go out again after a new `open_write`, with other bytes, or under another name.

### 3.3 Truncate / fresh empty file — staged writes

- `hydration.open_write_begin {path[, handle_id]}` answers an **empty staged file**
  `{"ok":true,"cache_path":"<cache root>/unidrive/hydration-writes/<profile>/<id>"}`. With `handle_id` the open
  is registered (dehydrate refuses while it is open); without one it is a one-shot truncate that registers
  nothing. The staged file lies beside the hydration cache folder, on its volume, outside every scan of the
  cache: the engine's budget walk and replay and a client's recovery scanner never see it. The cache copy of the
  path and its row are not touched; nothing is noted and nothing is queued. The writer relinquishes the file by
  closing it before the hand-over (3.2); until then it may read back what it wrote through the handle, while
  other readers of the path get the cloud's copy (a read of a not-hydrated row downloads it as usual — the
  download cannot touch the staged file).
- `hydration.open_write {path, cache_path}` with a staged path **publishes** the edit: under the path's swap lock
  the engine re-reads the row and accepts the write only if it is still the file the begin opened and the base
  (above) still names its version; the staged bytes are made durable, the acceptance is recorded, the file is
  moved onto the cache path in one atomic step, and the row takes the base in the same transaction. Only then is
  the upload queued and `{"ok":true,"cache_path":"<the cache path>"}` answered. The reply names the cache path:
  the bytes are there now. From here the copy is the copy of record as before: `open_read` and `hydrate` serve it
  as it is, the enumeration's reap leaves it, the start-up replay sends it from its base, and the note ends when
  an upload of the file lands. An explicitly accepted empty file is an edit like any other and replays normally.
- **A repeat of the hand-over** (a reply the client never got) finds the same attempt: while the bytes at the
  cache path are still those the first hand-over published, the verb answers ok and queues nothing more; a later
  write through the same open handle (its fd followed the file onto the cache path) is a new edit of that copy,
  noted and uploaded from the version the first upload landed. A copy another write replaced since (a download,
  once the upload landed) is not the client's: the verb answers ok and sends nothing of it. A client may keep
  handing over the staged path for as long as its handle is open, across a daemon stop.
- **A stop in the middle of a publication** (accepted, file not yet moved, or moved with the row not yet
  written) is finished by the next start before anything reads, sweeps or replays a copy; when the row is
  another file by then, or the file at the cache path is not the one accepted, the bytes are kept for recovery
  instead and the path owes nothing. A staged file whose hand-over never came is left as it is: a client that
  still holds it may hand it over after the restart, and nothing infers an acceptance from its presence, size
  or time.
- **Listing and dropping (`uploads.attempts`).** `daemon.status` lists the capability `uploads.attempts`.

  ```
  {"verb":"uploads.attempts"}
  {"ok":true,"accepted":[...],"accepted_more":N,"recoverable":[...],"recoverable_more":N}
  ```

  Each item is `{"attempt_id","rev","path","state","started_at_ms","bytes"}` with `base` where one was
  observed, `reason` where it was refused or never handed over, and (recoverable only) `file`, the absolute path
  of the kept bytes. `accepted` are the handed-over writes whose upload has not landed (`state` `published`: it
  is the daemon's own, queued, failing or waiting, and the item leaves the list when it lands);
  `recoverable` are those nothing will ever send — `state` `detached` with `reason` `conflict`, `target_gone`,
  `uncertain` or `legacy`, and `state` `open` with reason `unsubmitted` (a begin whose writer is gone). Each list
  holds the oldest 50 of its kind; `*_more` counts the rest. A begun write with its handle still open is in
  neither list. Paths are user data: authenticated local IPC only.

  ```
  {"verb":"uploads.attempts.drop","attempt_id":"...","rev":N}   -> {"ok":true} | {"ok":false,"error":"unknown_attempt" | "stale_attempt" | "busy"}
  ```

  Write class. `rev` is the revision the listing gave the attempt; one that changed since (it was handed over or
  dropped meanwhile) is `stale_attempt` and nothing is touched; an attempt in flight (a publication under way, an
  upload queued or running, a begin with its handle open) is `busy`. A dropped attempt's kept bytes are deleted
  — for an accepted one the cache copy goes, and the row owes nothing more, only while that copy is still the
  edit the attempt published (a copy written since stays). A recovery is the user's: copy the bytes from `file`
  before the drop; no verb resubmits them. There is no drop by path.

- **Upgrade.** An engine before level 43 noted an edit at the begin and kept it in the cache copy, so its rows
  cannot say whether such a copy is a whole save or an abandoned begin. At its first start the new engine moves
  every such copy out of the cache (state `detached`, reason `legacy`, listed as recoverable) and clears the
  note; nothing is uploaded from it and the next read of the path downloads the cloud's version. The log says
  how many. From then on a noted copy is always one the engine accepted.

### 3.4 Append

No dedicated verb: the client reads the cache copy (after `open_read` if the
content is not local), appends, and issues `open_write` with the full new
content. The upload always replaces the remote object. This is an in-place
edit of the cache copy (the path `open_read` returned is inside the cache), so
the copy is the writer's from the first appended byte: a read meanwhile serves
it, and the start-up replay sends it when the daemon stopped before the
`open_write` (section 6). A write of that copy refused with `conflict` has its
bytes moved out of the cache as in 3.2, unless an upload of the path is in
flight.

### 3.5 Rename / move (POSIX safe-save is 3.6)

```
hydration.rename {old_path, new_path}      -> {"ok":true}
errors: old_path_not_found / new_parent_not_found / new_path_exists /
        outside_scope / busy
```

- `"create_parents":true` (gkrost/unidrive-cli#445) makes the folders above `new_path` first, as `mkdir -p` (section 3.8).

- A never-uploaded source is renamed purely locally (row + cache file move);
  an uploaded source is moved in the cloud.
- `replace:false` refuses an existing destination (`new_path_exists`) — the
  historic contract; userland does unlink-then-rename.
- Both ends must lie inside the profile's scope; either end outside refuses
  with `outside_scope` and nothing is moved.
- A begun write (3.3) follows its file's rename: its hand-over names the new
  path and publishes there, whatever remote id the move gave the item. A
  detached attempt stays with its old name.

### 3.6 Replace-rename (editors' safe-save: temp file + rename over target)

```
1. hydration.create {handle_id, path=/dir/.tmp-save}   (or open_write_begin)
2. write the new content into the temp cache file
3. hydration.open_write {handle_id, path=/dir/.tmp-save, cache_path}
4. hydration.rename {old_path=/dir/.tmp-save, new_path=/dir/target, replace:true}
```

- With `replace:true` an existing FILE destination is deleted first through
  the same path `unlink` takes (trash/undo semantics), then the source takes
  its place. A folder destination is never replaced (`new_path_exists`).
- The delete-then-move is not atomic: a crash between the two leaves the
  destination tombstoned (recoverable) and the temp file intact.
- If an upload of the source or the destination is still queued or running,
  the rename is refused with `{"ok":false,"error":"busy"}` and nothing is
  touched; the client retries after the `completed` event for that handle.
  Safe-save closes the temp file before renaming, so this window is the
  normal case, not an edge.

### 3.7 Delete file / delete folder

```
hydration.unlink {path[,permanent][,sweep_total]}   -> {"ok":true} | {"ok":false,"error":"path_is_folder"} | ...
hydration.rmdir   {path[,recursive[,discard_local]][,permanent][,sweep_total]} -> {"ok":true} | {"ok":false,"error":"path_is_file"} |
                                          {"ok":false,"error":"not_empty"[,"reason":"..."[,"child":"..."]]} | ...
```

- A never-uploaded file's row is hard-deleted (there is no cloud object to
  trash); otherwise the delete goes through the provider's trash.
- `"permanent":true` (rm --permanent) deletes for good instead of trashing
  (archive#1178); the provider must declare the permanent-delete capability,
  or the answer is `permanent_unsupported`.
- If the user deleted a file whose upload is still in flight, the client
  first issues `hydration.cancel {path}` (§5), then `unlink`.
- `rmdir` is strict (archive#1035): a folder with alive rows below answers `not_empty`, before
  anything is deleted (no provider refuses a folder with children; they delete the
  tree). A client that means the whole tree sends `"recursive":true`; the folder and
  everything below go in one call, except while a file below holds bytes only this
  computer has (a never-uploaded file, an edit that failed to upload, or a cache copy
  that was changed while the daemon was stopped and differs from what was last synced):
  that is `not_empty` too, and the user deletes such a file on its own (`unlink`). An engine
  before archive#1035 ignores the flag and deletes the tree either way, so a client may
  always send it.
- `"discard_local":true` with `"recursive":true` (gkrost/unidrive-cli#445; `contract_level` 2; `daemon.status` lists
  `hydration.rmdir_discard_local`): the caller vouches that the user deleted the local copies below, so a file
  below that holds bytes only this computer has does not refuse the tree; those bytes go with it (the engine logs how
  many such files there were). Everything else answers as the recursive form does: an upload queued or running below
  is still `busy` (cancel it first, §5), the trash and the views are still `read_only`. Without `recursive` the
  flag is not read. It deletes the user's only copy of those bytes, so a client sends it only for a delete the user
  made, never to get past a refusal. An engine without the capability ignores the flag and answers `not_empty` as
  before.
- A `not_empty` refusal may name its `reason` and one `child` (gkrost/unidrive-cli#717; `contract_level` 5;
  `daemon.status` lists `hydration.rmdir_not_empty_reason`): why the folder was refused (`remote_unobserved` — a
  child the mount never observed, or one a delta indexed after the folder was last listed whole to a client, so the
  client's comparison before the delete cannot have seen it; `alive_descendants`; `unsynced_bytes`;
  `provider_not_empty`; the delete-time snapshot guard may also name `remote_changed` or
  `remote_listing_repeats`) and one path the engine names, where the refusal knows them. A client that reads
  `remote_unobserved` re-lists and reconciles instead of retrying the delete; one that reads a provider lag
  (`provider_not_empty`) may retry. An engine without the capability answers `not_empty` alone, as before.
  With `hydration.rmdir_changed_fields` (gkrost/universal-drive-core#1853; `contract_level` 44) a
  `remote_changed` refusal also carries `changed_fields`, the members that differ between the live item
  and the observed row (`size`, `modified`, `hash`, `content_id`, `version`); omitted when none is named.
- `"sweep_total":N` (gkrost/unidrive-cli#851; `contract_level` 8; `daemon.status` lists
  `hydration.sweep_progress`): the client's mark that this delete is one item of a released hold's drain of N items.
  The engine tracks the sweep and reports it while it is under way as the `delete_sweep` object of `daemon.status` —
  the sweep's `sweep_id`, the `total` it started with, the decreasing `remaining` and the `started_at_ms` of its first
  landing — so a front-end shows "remaining of total" with an ETA and keeps two consecutive sweeps apart. Counts
  only, no paths. One marked delete (an `unlink`, or an `rmdir` recursive or not) is one item, like the client counts
  it; a mark that fails stays owed; the fields clear when the last one lands, or when no marked delete reaches the
  engine for a while. A mark with no sweep under way starts one; a repeat of the same total keeps it; a different
  total starts the next sweep with a new id. An engine without the capability ignores the mark and answers as before.
  A value above `DeleteSweepProgress.SWEEP_TOTAL_MAX` reads as absent.
- `"sweep_id":"…"` (gkrost/unidrive-cli#798; `contract_level` 33; `daemon.status` lists
  `deletes.sweep_guard`): the held-delete sweep token of section 3.11. The delete runs only when a **sealed sweep** —
  approved by `deletes.sweep_begin` under a presence proof — holds an unspent item that matches the verb, the path and
  **every flag exactly** (`recursive`, `discard_local`, `permanent`); that item is then spent. A spent item sent again
  answers `{"ok":true,"spent":true}` without running the delete (the ok reply may have been lost; a new file at that
  path must not go) — but only when its delete landed ok. A spent item whose delete did not land is refused
  `sweep_item_not_landed`, and nothing runs (gkrost/unidrive-cli#1356). With `sweep_id` the `sweep_total` mark is redundant and ignored: the sweep record owns the
  progress bar. Under `[general] require_presence = "destructive"` a delete marked `sweep_total` without a `sweep_id`
  is refused `sweep_required` — a client that forgot the guard fails closed; an ordinary (unmarked) delete stays
  unguarded, the design's recorded limit. An older client's release of held deletes therefore stops working under
  `destructive` after this engine update (deliberate, fail closed); it detects the guard through the
  `deletes.sweep_guard` capability.

### 3.8 Mkdir / rmdir

`hydration.mkdir` creates the folder in the cloud and emits
`hydrating`/`hydrated` for it; `hydration.rmdir` refuses non-empty folders
(`not_empty`, unless `"recursive":true`, section 3.7). Both refuse out-of-scope paths.

**`mkdir -p` (`"parents":true`, gkrost/unidrive-cli#445).** `{"verb":"hydration.mkdir","path":"/a/b/c","parents":true}`
makes every missing folder above the path, then the folder, and is idempotent:

```
{"ok":true}                              the folder was made (and the missing ones above it)
{"ok":true,"existed":true}               the folder was there already; nothing was asked of the provider
{"ok":false,"error":"path_is_file"}      a file is at the path or above it
```

Without `parents`, a folder that is there already (the provider's 409, the folder at the path adopted) answers
`{"ok":false,"error":"path_exists"}` (EEXIST), as `hydration.create` does; `existed` is only the `mkdir -p` answer.
When the drive's 409 says that a file holds the name, the plain verb answers `path_is_file` too.
An engine before this change answers `{"ok":true,"existed":true}` to a plain mkdir over an existing folder; a client that must
work with both treats `path_exists` and `existed` alike.

The other refusals are those of the plain verb (`outside_scope`, `read_only`, `invalid_path`, `name_clash`). Calls for one
path at the same time share one run, and two paths below one missing parent make it once. Without `parents` nothing
changes: the plain verb makes one folder. An engine that does not
know the field ignores it, so a client that gets `parent_not_found` (and no `existed` on success) knows it must make the
parents itself. Pinned by `hydration.mkdir.ndjson`.

**`create_parents` on create and rename (`hydration.create_parents`, gkrost/unidrive-cli#445; `contract_level` 21).** On an
engine that lists `hydration.create_parents` in the `daemon.status` `capabilities`, `hydration.create` and `hydration.rename`
take `"create_parents":true`:

```
{"verb":"hydration.create","path":"/a/b/new.txt","create_parents":true}
{"verb":"hydration.rename","old_path":"/x.txt","new_path":"/a/b/x.txt","create_parents":true}
```

The folders above the new path are made first, exactly as `hydration.mkdir` with `"parents":true` makes them (section 3.8):
idempotent (a folder that is there is not asked of the provider), one run per folder however many calls need it at once (two
creates under one missing parent make it once), and a file at or above the new path's parent answers `path_is_file`
(create and rename) with nothing made below it. Then the verb runs as it does without the flag. Without the flag nothing
changes: a missing parent is `parent_not_found` (create) / `new_parent_not_found` (rename), and so is a file in the place of
the parent. The other refusals of the plain verb stand and are decided before any folder is made where the verb alone
decides them (`path_exists`, `old_path_not_found`, `outside_scope`, `read_only`, `invalid_path`, `name_clash`), and a folder
the engine cannot make answers mkdir's own token (`outside_scope`, `read_only`, a refused name). Folders made stay made if
the verb itself then fails (mkdir -p does not roll back). An engine that does not know the member ignores it, so a client that
gets `parent_not_found` / `new_parent_not_found` for a request that carried it makes the parents itself.
`hydration.open_write_begin` accepts the member for symmetry and changes nothing: it opens a row that is there and answers
`unknown_path` for one that is not, never `parent_not_found`, so there is no parent for it to make and it never creates a
file or a folder. Pinned by `hydration.create.ndjson`, `hydration.rename.ndjson` and `hydration.open_write_begin.ndjson`.

### 3.9 Two spellings of one name (`name_clash`)

The engine keys every path in NFC, so `caf` + U+00E9 and `cafe` + U+0301 are one row and one cloud path. A client
that holds both as two files would have the second one's bytes replace the first one's content in the cloud
(gkrost/unidrive-cli#24; owner decision 2026-10-03: refuse such pairs).

- The daemon remembers, per name below the root, the spelling the first mutating verb used for it (the `path` as the
  client sent it, before the NFC step). A later `create`, `mkdir`, `open_write`, `open_write_begin`, `rename` (either
  end), `unlink` or `rmdir` that names that name, or a folder above it, by another spelling answers
  `{"ok":false,"error":"name_clash","sibling":"<the spelling it clashed with>"}` before anything is touched or queued. The
  client renames one of the two files.
- **The NFC spelling always wins** (owner decision 2026-11-26, gkrost/unidrive-cli#948): a `create`, `open_write` or
  `open_write_begin` that names the NFC spelling of a name a client first used in decomposed form replaces that earlier
  twin (its row is deleted first on `create`). The decomposed spelling after an NFC one is the refused one. A decomposed
  twin that holds bytes the cloud has not seen (never uploaded, an edit or an upload not finished) is never replaced: the
  NFC arrival is refused with `{"ok":false,"error":"name_clash","sibling":"<the decomposed twin>","reason":"unsynced_bytes"}`
  and the twin keeps its row.
- A pair the cloud listing brought in (the item spelled in NFC holds the name, its decomposed twin sits under a decorated
  name) is known without a first verb: the decomposed spelling of its name is a `name_clash`. A decomposed cloud name with
  no twin takes either spelling (#24, 2026-11-02).
- Only names with a non-ASCII character are tracked (a plain ASCII name cannot have a twin). A successful `unlink`,
  `rmdir` or the old end of a `rename` frees the spellings of the name and of everything below it.
- Reads are not guarded: a read verb resolves an NFD request to the NFC row (archive#171).
- The record persists in state.db (the `name_spellings` table): a daemon restart loads it back, so a pair whose first
  mutation after the restart is the other member still clashes. `HydrationIpcHandler` and `NameSpellings` hold the rule;
  the table is additive, an older state.db gains it at its next open.

**A refusal that shows (`hydration.refuse_name`).** A client that sees both spellings on disk uploads neither, so no
mutating verb ever reaches the daemon and nothing above applies; without more, the files are in no count, listing or
status (golden run of 2026-10-27, #24). Such a client records the refusal instead:

```
hydration.refuse_name {path, sibling?}   -> {"ok":true}
hydration.refuse_name {path, clear:true} -> {"ok":true,"cleared":true|false}
```

- `path` is the file's engine path (NFC, as always), `sibling` the other file's name as the client spells it on disk.
  The daemon keeps the refusal as a row blocked by name with the reason `name_collides_after_normalisation`: `blocked`
  on the `hydration.list` entry and an item of `uploads.blocked` in `daemon.status`, like a drive's own `similar_name`.
  Such a row is never pending, never replayed at a start and never dropped as gone. Refusing again is the same
  refusal (the newest sibling is named).
- A name without a row gets a row that holds no bytes. A never-uploaded row (its file was created before the twin
  arrived) keeps its bytes and is marked. A cloud row is not marked (`path_exists`): a blocked row's delete and rename
  stay local, which a cloud item must not. Only files: a folder is `path_is_folder`, a missing parent `parent_not_found`.
  The verb also answers `read_only`, `outside_scope` and `invalid_path`.
- `clear` when the clash is over (one of the two renamed or deleted): a row that was only the refusal goes, a marked row
  keeps its bytes and waits for its upload again. A client clears before it creates the name: the refusal's row would
  otherwise answer that create with `path_exists`.
- `daemon.status` lists `hydration.refuse_name` in `capabilities` on an engine that answers the verb; a client sends it
  only then, and keeps the refusal to itself on an older engine.

**Is a local file the cloud copy (`hydration.matches_local`).** `daemon.status` lists `hydration.matches_local` in
`capabilities` on a daemon with a hydration layer (`MATCHES_LOCAL_CAPABILITY`, `StatusHealthJson.kt`). The verb answers
whether the PLAIN file at `local_path` (an absolute path of the daemon's computer; a cloud placeholder would be recalled
by the read) holds exactly the bytes of the cloud copy of `path`, proven **without** downloading that copy: by the size,
the row's content hash (OneDrive quickXor), the SHA-256 the engine recorded for bytes it wrote or sent itself, or the
provider's stored-object proof (Internxt: the hash of the ciphertext of the local file under the file's own key). It is
write class although it changes nothing, because it reads a file the caller names (`ipc-authentication.md`).

```
{"verb":"hydration.matches_local","path":"/foo.txt","local_path":"C:\\data\\foo.txt"}
{"ok":true,"result":"same","method":"<m>"}       a real comparison found them equal
{"ok":true,"result":"differs","method":"<m>"}    a real comparison found them different
{"ok":true,"result":"unknown","reason":"<r>"}    no proof is possible here
{"ok":false,"error":"invalid_local_path"}        not an absolute path of this computer
{"ok":false,"error":"local_file_unreadable"}     not a regular file, or unreadable
{"ok":false,"error":"missing_local_path"}
```

`unknown` is **never** a difference: the caller falls back to a download and a byte compare. `reason` is `unknown_path`,
`no_cloud_copy`, `no_proof`, `paused` or `proof_failed`. `method` is `size`, `quickxor`, `sha256`, `recorded-sha256`,
`internxt-shard-hash` or `empty`. No reply carries a hash value.

**Browsing before the first scan has finished (`hydration.list_live`).** A profile's first enumeration writes its rows at
the end of a scan that takes hours on a big drive (#27). On an engine that lists `hydration.list_live` in the
`daemon.status` `capabilities`, `hydration.list` of a folder state.db does not know yet reads the folder from the
cloud (one provider listing, paged by the provider) and answers with it. Nothing changes on the wire: the same reply,
the same entries (cloud-only rows: `hydrated:false`, `remote_id` and `remote_modified_ms` set).

- **When.** While no enumeration has completed (`daemon.status` `enumeration.first` is true) and the folder holds no row
  that came from the cloud: the root, or a folder that the scan or an earlier live listing has brought in. A folder
  state.db knows keeps answering from state.db; after the first scan completes nothing here applies and a folder with
  no rows is empty. A path in the trash namespace, a view, or outside the `sync_path` scope is never read live.
- **What is kept.** The rows go into state.db as the scan writes them (same fields, same scope and name checks), so
  the scan later finds them and reaps nothing that exists in the cloud. A pending upload's row stays its own; two
  cloud items of one name are left to the scan, which places both under their decorated names.
- **Failure.** A listing that fails answers `hydration.list` with `ok:false` (ask again), never with an empty folder.
  A folder the cloud no longer has answers from state.db.
- **Cost.** One listing per folder at a time, four at once across folders, and a folder found empty in the cloud is not
  asked again for ten seconds. A client that lists many folders together may do so; the later ones wait for a permit.
- A client needs no new handling: it may read the capability to know that a folder lists at once during the first scan
  (to drop a "waiting for the scan" state for folders it can open), and treats an older engine as before.

**Is the listing the whole folder (`hydration.list_complete`).** On an engine that lists `hydration.list_complete` in
the `daemon.status` `capabilities` (gkrost/unidrive-cli#445; `contract_level` 2), a `hydration.list` reply carries two more fields beside
`entries`: `"complete":true|false` and `"listed_at_ms":<epoch ms>|null`. `complete` is true when the folder is
**covered**, that is when one of these holds at the time of the reply:

- **A completed scan.** A full enumeration has completed since the last cursor reset (`daemon.status`
  `enumeration.first` is false), its last gather did not end incomplete (`enumeration.last_scan_complete` is not
  `false`) and no recovery listing runs (`enumeration.recovery` is not true). The polls since keep state.db current,
  so every folder in scope is covered. `listed_at_ms` is when the last enumeration succeeded
  (`enumeration.last_success_at_ms`), `null` when the daemon does not know it.
- **A live listing.** This daemon read the folder from the cloud (`hydration.list_live` above), in this call or an
  earlier one: `listed_at_ms` is that listing. A later change in the cloud reaches the folder with the next
  enumeration, as for any folder.

Anything else is not covered: `complete` is false and `listed_at_ms` is `null`. That is the folder state.db holds in
part, filled by an earlier scan that did not finish (the case a live listing does not touch, because state.db knows the
folder), or a folder below a scan that skipped a folder it could not list. A client treats a folder that is not covered
as possibly short: an item it has locally and the listing lacks is not proof that the cloud lacks it (do not upload it
again as new, do not delete it). A covered folder's listing is the cloud as of `listed_at_ms`. A folder in a view (§4.2)
and a reply of an older engine carry neither field; a client reads their absence as "not known" and keeps its own
guards.

**One page at a time (`hydration.list_paging`).** On an engine that lists `hydration.list_paging` in the `daemon.status`
`capabilities` (gkrost/unidrive-cli#445; `contract_level` 23), `hydration.list` takes two more members, so a folder of many
entries comes in bounded reply lines:

```json
{"verb":"hydration.list","prefix":"/docs","limit":500}
{"verb":"hydration.list","prefix":"/docs","limit":500,"cursor":"<next_cursor of the previous page>"}
```

- **Unpaged.** A request with neither `limit` nor `cursor` (or with both `null`) is answered as before: the whole folder in
  one line, in the order the engine lists it, byte for byte the reply of an engine without paging.
- **A page.** A request with either member answers the folder's entries in path order (by UTF-16 code units, the order
  of `String` comparison) whose path sorts after the cursor's, at most `limit` of them (`1` to `10000`; `1000` when only
  `cursor` is given). The reply is the unpaged reply's shape with `"next_cursor":"<opaque>"` added while more entries
  follow; the key is absent on the last page, even a full one. `complete` and `listed_at_ms` (above) are on every page and
  describe the listing that page was cut from.
- **Keyset on path.** The cursor holds the last path the page answered; every page lists the folder afresh and starts
  after that path. An entry that is in the folder for the whole walk is answered exactly once, whatever is created or
  deleted between two pages (the cursor's own entry included); an entry created before the cursor's path is not in this
  walk (the next listing brings it). The paths of one listing are
  unique.
- **The cursor** is opaque: pass it back unchanged with the same `prefix` (a trailing slash or the other Unicode spelling of
  the folder names the same folder). A cursor that is not one this engine hands out for that folder (garbage, empty, not a
  string, another folder's) answers `{"ok":false,"error":"invalid_cursor"}`, and a `limit` that is not a whole number in
  `1..10000` answers `{"ok":false,"error":"invalid_limit"}`, both before the folder is listed. A cursor does not expire.
- An older engine ignores both members and answers the whole folder without `next_cursor`, so a client that reads the
  capability, or treats a reply without `next_cursor` as the last page, needs no other fallback.

**Telling a rename from new bytes (`hydration.list_content_id`).** `etag` is the write token, and `remote_modified_ms`
the cloud's modified time. On some providers a rename or move changes both (Internxt stamps a new modification time, and
its token carries it; OneDrive stamps a new modification time and bumps the `eTag`), so neither tells a renamed file from one
with new bytes. On an engine that lists
`hydration.list_content_id` in the `daemon.status` `capabilities`, a `hydration.list` file entry carries `content_id`,
the provider's name for the bytes of the version the row records:

```
{"path":"/a.txt","size":5,...,"etag":"<uuid>|<modificationTime>|5","content_id":"<fileId>|5","pending_upload":false,"error":false}
```

- **What it names.** Internxt: the stored object and the size, `<fileId>|<size>`; an empty file has no stored object and
  is `|0`. A rename or move keeps it; an upload of the file (a save, a re-upload) stores a new object and so gives
  another, even where the token stays the same. OneDrive: the content hash Graph reports in `file.hashes`, tagged with its
  algorithm, and the size, `<algorithm>:<hash>|<size>` (`quickxor:<base64>|49`; sha256, then sha1, when there is no
  quickXorHash). A rename or move keeps it although the item's modified time and `eTag` move; a change of the bytes gives
  another. Compare it as an opaque string.
- **When it is absent.** On a folder, always. On a file whose provider names no bytes this way (every provider but
  Internxt and OneDrive today), whose answer named no stored object (Internxt) or no hash (OneDrive: a draft or unfinished
  item, a drive that omits them; the engine never makes one up and judges that row by its `etag` and size as before), or
  whose row predates the field until the engine fills it. Absent on an engine without the
  capability, too: the capability is how a client tells "no id for this row" from "an engine that sends none".
- **Rows from before the field.** A mount daemon whose provider names bytes this way fills them once per profile, in the
  background after its start and once an enumeration has completed: it lists each folder that holds such rows, one at a
  time, and a row takes the `content_id` of its item only where the listing shows the version the row records (the same
  `etag` and size); another version is left to the next refresh. Nothing else in the entry changes. For each folder in
  which rows learned an id it sends a `view.invalidated` naming that folder, so a client lists it again and can take the
  id of a file whose bytes it holds unchanged. A pass that is stopped resumes after the last folder it finished.
- **Where.** Every entry `hydration.list` writes (a view's entries included) and the entries of `view.page`, beside
  `etag`. No other reply carries a file's `etag` (but `open_read`, below): the replies to `rename`, `open_write` and
  `create`, and the `completed` event, carry neither; a client reads both from the next `hydration.list`.
- **`open_read` too.** The same engine answers `hydration.open_read` with the `content_id` of the bytes it served at
  `cache_path`: `{"ok":true,"cache_path":"...","content_id":"<fileId>|5"}`. That way a client knows what a placeholder it
  fills holds without waiting for a listing, and a rename right after the read compares as one. It names the bytes the
  read served, as the provider named them when it sent them, which need not be the version the last listing gave: a file
  replaced in the cloud since that listing comes down as the new version and is named as it, and a read that a refresh
  overtakes while the bytes come down is named as the older bytes it served. The download records that version with the
  row (its `content_id`, `etag` and `remote_modified_ms`, as it records its size), so the list entry describes the copy
  until the next listing brings the cloud's version, which drops a copy that is not that version. An edit of the copy
  based on that `etag` meets a newer cloud version as a `conflict` instead of replacing it. A provider that names no
  version for a download leaves the entry's `etag` as the last listing gave it. The `content_id` is absent for a cache
  copy that holds an unsynced edit (section 3.3), for a kept-local copy of an excluded name, and wherever the provider
  names no bytes.
- **The `etag` of the read (`hydration.open_read_etag`, gkrost/unidrive-cli#707; `contract_level` 3).** On an engine that
  lists `hydration.open_read_etag` in the `daemon.status` `capabilities`, the `open_read` ok reply also carries `etag`:
  `{"ok":true,"cache_path":"..."[,"content_id":"..."][,"etag":"..."]}`. It is present by the rule of `content_id`: only
  where the bytes at `cache_path` are the version the row records (no unsynced edit, noted or found behind the row; not a
  kept-local copy of an excluded name), and it is then the row's `etag` as `hydration.list` hands it out for that version:
  the row the warm copy was served by, or the row the download wrote (which records the version it read, as above). A
  client may send it back as `base_etag` to `open_write`: an edit of the copy is accepted while the cloud has not changed
  and refused as a `conflict` once the engine has learned a newer version. Unlike `content_id` it does not depend on the
  provider naming its bytes: every provider whose rows carry a write token sends it (OneDrive, S3, localfs and others). A
  provider that names no version for a download leaves the row's token as the last listing gave it, and that is the one
  sent. The key is absent, never `null` or empty, wherever there is none; a client reads it only from an engine that
  lists the capability.
- Nothing else in the entry changes: `etag` stays the base for `base_etag`, and `remote_modified_ms` stays the cloud
  item's modified time (after a read, those of the version the read brought down, as above).
- **The `size` of the read (`hydration.open_read_size`, gkrost/unidrive-cli#445; `contract_level` 21).** On an engine that
  lists `hydration.open_read_size` in the `daemon.status` `capabilities`, the `open_read` ok reply also carries `size`, a whole
  number of bytes: `{"ok":true,"cache_path":"..."[,"content_id":"..."][,"etag":"..."],"size":N}`. It is the length of the file
  at `cache_path`, measured on that file when the reply is made, so it is the number of bytes a client reads from the path
  it was handed, for a warm copy and for one just downloaded alike. Unlike `etag` and `content_id` it does not depend on the
  copy being the version the row records: a copy that holds an unsynced edit and a kept-local copy of an excluded name carry
  it too (they carry no `etag`), and it is that edit's length. For a cloud version it is the size the placeholder is made
  with, so a client updates the placeholder from this reply and needs no listing to learn that a file changed size (a
  download whose length differs from the row's size is refused as an incomplete hydration, so a reply never carries a short
  copy of a known-sized file). `open_write` and `open_write_begin` replies do not carry it. The key is absent, never `null`,
  if the file cannot be measured; a client reads it only from an engine that lists the capability. Pinned by
  `hydration.open_read.ndjson`.
- **Async `open_read` (`hydration.open_read_async`, gkrost/unidrive-cli#445 item 7; `contract_level` 30).** On an engine that
  lists `hydration.open_read_async` in the `daemon.status` `capabilities`, `hydration.open_read` takes `"async":true`. The
  reply then comes at once, before any byte is fetched: `{"ok":true,"queued":true,"handle_id":"h1","path":"/a.txt"}` (the
  path as the engine reads it, NFC). The read runs as before, as the requesting connection's, and its outcome is the handle's
  `completed` event (direction `download`), exactly one per async read:
  - ready: `{"event":"completed","path":"/a.txt","handle_id":"h1","direction":"download","ok":true,"cache_path":"..."[,"content_id":"..."][,"etag":"..."][,"size":N]}`,
    the members the synchronous ok reply carries, by the same rules (`excluded` too, where it would);
  - failed: `{"event":"completed",...,"ok":false,"error":"<token>"}` with the token the synchronous reply would answer
    (`unknown_path`, `not_found`, `paused`, `too_many_handles`, ...). A failed download, and a cancel that reached the
    download, also send `failed` before it, as a synchronous read does; a refusal before any download sends only the
    `completed`.

  `path` is the one the request named (a read through a view alias names the alias). Only a request the engine cannot start
  is refused in the reply: `missing_handle_id`, `invalid_handle_id`, `missing_path`, `invalid_path`, `invalid_async` (the member
  is there but is not a flag: `true`, `false`, or those words quoted, as every flag of the hydration verbs reads; it is
  never read as a synchronous request), and `busy` when an async read under that
  handle id is still pending on the same connection. A read is known by its connection and its handle id: another
  connection's read under the same id is not affected, but its `completed` names the same `handle_id`, so a client keeps its
  ids unique among its connections when it reads the events of more than one. Without `async`, or with `"async":false`,
  nothing changes: the reply waits for the bytes and the event carries no `cache_path`. An engine without the capability
  ignores the member and answers when the bytes are ready, so a client sends it only to one that lists it.

  **One connection, many reads.** The reply does not wait, so one connection carries any number of reads that wait for
  their bytes, and their outcomes arrive on any connection that subscribed (`hydration.subscribe`): the requesting connection
  need not be one. Like every event, the `completed` (with its `cache_path`) goes to every subscriber of the daemon, not only
  to the requesting connection; `path` was in every event before. Lines are not ordered across connections, and a subscriber's pushed lines are not ordered with the replies
  of its own connection either: a warm read's `completed` can arrive before its `queued` reply. A client registers its wait
  for the handle id before it sends the request. The handle the read registers is the requesting connection's, as for a
  synchronous read: `close_read` on that connection releases it, and that connection closing releases it.

  **Delivery.** `completed` is an outcome (section 1): it is never dropped from a subscriber's queue and it is kept in the
  replay ring, so a subscriber that subscribed before the request gets it, also behind a `lost`. A subscriber that stops
  reading is disconnected (gkrost/unidrive-cli#845) and replays it with `since_seq`; after `replay:"gap"`, or with no
  subscriber at all, `hydration.handle_status` answers the same line (with `cache_path`) for ten minutes. A daemon that stops
  sends no outcome, as it sends no reply to a synchronous read: after a restart `handle_status` answers `unknown` and the read
  is sent again. Should the daemon's own event pipeline stall, an outcome that has not reached the subscribers 30 seconds after
  the read ended is handed to them directly and the read is forgotten, so its handle id and its connection are not held.

  **Ending it early.** `hydration.cancel {path, handle_id}` (or `{path}`, every read of the path), `close_read` of the handle on
  its connection, and that connection closing end a pending async read wherever it is, also before it waits for a download:
  `completed ok:false error:cancelled` (section 5). Pinned by `sessions/open-read-async.ndjson`.

**Who last changed a row (`hydration.list_changed_by`, gkrost/unidrive-cli#849; `contract_level` 7).** On an engine that lists
`hydration.list_changed_by` in the `daemon.status` `capabilities`, a `hydration.list` (and `hydration.stat`) file or folder
entry may carry two more fields, at the end of the entry object:

```
{"path":"/a.txt","size":5,...,"pending_upload":false,"error":false,"changed_by":"remote","changed_at_ms":1700000000000}
```

- **Streamed `open_read` (`hydration.open_read_stream`, gkrost/unidrive-cli#1407; `contract_level` 36).** On an engine that
  lists `hydration.open_read_stream`, an async `open_read` takes `"stream":true` (a flag as `async` is; `stream` that is not one, or
  that is true without `"async":true`, is refused `invalid_stream`; an engine without the capability ignores it). The reply is
  `queued` as above. While the download runs, the engine sends one `stream_ready` event for the handle:
  `{"event":"stream_ready","path":"/a.iso","handle_id":"h1","staging_path":"...","size":N}` (`size` is the size the row holds, 0 if
  unknown). `staging_path` is the file the download writes, a prefix of the file that only grows: the client reads
  `[offset, offset+length)` of it once it is that long and never past its length. The length it has is the `bytes_done` of the
  handle's `downloading` events (about twice a second) or its file length; a read beyond it waits, as a read of the whole file waits
  today. No `stream_ready` comes for a read the cache serves. If the download starts over before one byte was readable and the
  file changed, `stream_ready` comes again: the latest one is the file to read.
  The end is as for any async read: the engine checks size and hash, moves the file over `cache_path` and writes the row, then the
  handle's one `completed` carries `cache_path`, and the client reads that file from then on. Three rules the client keeps:
  1. The bytes read from `staging_path` have not passed the checks. If `completed` is `ok:false` the client dehydrates what it
     served (the next read starts clean).
  2. If the download starts over after bytes were readable (a provider retry from zero, an abandoned stalled attempt, another
     provider file), the read ends `ok:false` with `version_changed` (after `failed`): no silent retry. The client dehydrates and
     opens the file again.
  3. The engine moves `staging_path` over `cache_path` at the end: a client opens it with delete sharing (.NET `FileShare.ReadWrite |
     FileShare.Delete`, Java does) or the move waits for it, and it opens no new handle on `staging_path` after `completed`.
  A cancel, `close_read` and a closed connection end the read as for any async read. On Windows the engine's own lock on a
  resumable partial sits on a byte far past the data, so the partial reads while it is written. Pinned by `events/stream_ready.ndjson`
  and, for the flag refusals, `sessions/open-read-async.ndjson`.
- **`changed_by`.** `"local"`: a change the engine made itself: the upload that landed (also the kept-both copy of a
  conflict and the item an upload left in the cloud before a crash, adopted afterwards), a folder the mount created, the
  engine's own rename or move of the row. `"remote"`: a change the cloud told it: a delta item or an enumeration that
  brought the row something it did not hold (a new row, another version, a rename), a folder the cloud already held when
  the mount asked for it, and the version a download or a refused write found in the cloud after the row was listed.
- **`changed_at_ms`.** Epoch milliseconds of when the engine saw that change (the delivery merged, the upload ended), not
  the cloud item's own time (`remote_modified_ms`). After a first enumeration, or one that starts over, every row it
  brought in carries the time of that merge.
- **Absent together** wherever the engine does not know: every row written before the engine had the columns, a row no
  delivery or upload has changed since, and a row whose version the engine knows to be stale (a write refused as a
  conflict whose cloud version could not be read). Never `null`, never a guess: absence is the answer "not known". A
  client reads the fields only from an engine that lists the capability.
- **What does not change the stamp.** A delivery that leaves the row as it holds it, one that repeats what the row holds
  (a provider that lists its whole tree each poll), the echo of the engine's own upload (the same item, bytes, size and
  token, only another modified time), an upload that found the cloud already holding these bytes and sent nothing, and
  housekeeping writes (a download of the recorded version, a cache sweep, a mark).
- **Where.** Every entry `hydration.list`, `hydration.stat` and `view.page` write, also an entry in a view (which is the real
  row's), and the `entry` of a `completed` upload event.

**One row without a listing (`hydration.stat`, gkrost/unidrive-cli#415).** On an engine that lists `hydration.stat` in
the `daemon.status` `capabilities`, the request `{"verb":"hydration.stat","path":"/foo.txt"}` answers the one entry
`hydration.list` would give for that path, under `entry` with the same field names and shapes, so a client reuses its
list-entry parser. The answer is read from the row state.db holds; nothing is fetched from the provider and no folder
is listed.

```
{"ok":true,"entry":{...one hydration.list entry...}}
{"ok":false,"error":"unknown_path"}   no row for the path
{"ok":false,"error":"<msg>"}          EIO
```

**Fetching a file without a handle (`hydration.hydrate`).** Brings the cache copy of `path` up to date and registers
no handle. While the daemon is paused it answers `paused` for a file that is not in the cache.

```
{"verb":"hydration.hydrate","path":"/docs/report.txt"}
{"ok":true}
{"ok":false,"error":"<token>"}        section 7
```

**When the row was last synced (`hydration.last_synced`, read class).** The local mtime state.db recorded for the path
at its last sync, in epoch ms: a client compares its own copy's mtime with it to tell an edit made since. A path in a view
is read as the real item it refers to. Answered from the row; nothing is fetched.

```
{"verb":"hydration.last_synced","path":"/docs/report.txt"}
{"ok":true,"mtime_ms":1234567890123}
{"ok":false,"error":"unknown_path"}   no row for the path
{"ok":false,"error":"no_mtime"}       the row records no local mtime
{"ok":false,"error":"missing_path"}   / "invalid_path", as for every path verb
```

**Releasing a read handle (`hydration.close_read`, read class, contract level 11).** Releases the read handle
`handle_id` that `open_read` registered on this connection, and ends an async read still pending under that id on this
connection (`completed` with `cancelled`). Unlike `close_handle` it never looks on another connection and never closes
a write handle; an id it does not find is no error. Always `{"ok":true}` once `handle_id` is there.

```
{"verb":"hydration.close_read","handle_id":"h-1"}
{"ok":true}
{"ok":false,"error":"missing_handle_id"}
```

**Freeing the cache copy (`hydration.dehydrate`, write class).** Deletes the cache copy of a file whose bytes the cloud
holds and marks the row not hydrated, then sends `dehydrated` (a failure sends `failed`). A path in a view is read as
the real item. It refuses with `busy`, and deletes nothing, while the copy is the only one or is in use: a handle open on
any connection, an upload queued or in flight, a download in flight, a row still waiting for its first upload, an edit
not yet uploaded (or a copy newer than the last sync), a rename the copy has not followed yet. A copy already gone
answers ok.

```
{"verb":"hydration.dehydrate","path":"/docs/report.txt"}
{"ok":true}
{"ok":false,"error":"busy"}            retry after the path's upload or handle is done
{"ok":false,"error":"unknown_path"}    no row for the path
{"ok":false,"error":"invalid_path"}    / "missing_path"
{"ok":false,"error":"provider_error","message":"..."}   the delete failed; the copy stays
```

**Pin rules (`hydration.pin`, `hydration.unpin`, write class, gkrost/universal-drive-core#1450).** A pin is a stored rule,
applied eagerly: `hydration.pin` stores the glob in `pin_rules`, sets `is_pinned` on every file row it matches (the
matcher and the first-match rule of a mirror profile's pins; folders are never pinned), and queues the download of the
pinned files without a local copy, one at a time, after the reply. A file is queued once; a file unpinned before its turn
is skipped; a pause holds the queue until the resume; a file whose download keeps failing is tried at most three times
in a daemon run. Rows that arrive later (a listing, a poll, a file written through the mount) get the rules too, and a
daemon start logs the stored rules and applies them before its cache sweep. A pinned row keeps its cache copy when its
last handle closes, in the budget pass and in the start sweep. A pin that puts the pinned files past the cache budget
still pins; the reply then names the budget and the overshoot. `hydration.unpin` removes the rule and clears
`is_pinned` on the rows no other rule matches; their copies fall to the usual reclaim.

```
{"verb":"hydration.pin","pattern":"docs/*"}
{"ok":true,"pinned":2,"pinned_bytes":1600}                                          files the rule matches; bytes of all pinned files
{"ok":true,"pinned":2,"pinned_bytes":1600,"budget_bytes":1000,"over_by_bytes":600}  past the budget (a budget of 0 is unlimited)
{"verb":"hydration.unpin","pattern":"docs/*"}
{"ok":true,"unpinned":2}                                                            rows no rule keeps pinned any more
{"ok":false,"error":"no_such_rule"}                                                 unpin: the rule is not stored
{"ok":false,"error":"missing_pattern"}  /  "invalid_pattern"                        absent; empty, or not a glob the matcher reads
```

**Where an item is now (`hydration.locate`, read class, gkrost/unidrive-cli#632).** One answer per remote id, in request
order. The state is what the provider answers by the id (an item another client moved is still `listed`); the `path` is
what this daemon's rows hold, which can lag such a move until the next listing, and is `null` when no row names the id.
`is_folder` is there where the provider or the rows say. A provider that cannot answer by id falls back to the rows: a
live row is `listed`, no row `unknown`. Members other than `remote_ids` are ignored. A client whose connection goes away
mid-request cancels it.

```
{"verb":"hydration.locate","remote_ids":["rid-live","rid-trashed","rid-gone"]}
{"ok":true,"items":[{"remote_id":"rid-live","state":"listed","path":"/docs/report.txt","is_folder":false},
                    {"remote_id":"rid-trashed","state":"trashed"},{"remote_id":"rid-gone","state":"unknown"}]}
{"ok":false,"error":"missing_remote_ids"}   absent, or not an array of strings
{"ok":false,"error":"too_many_ids"}         more than 5000 ids
{"ok":false,"error":"<token>"}              the provider could not be asked (`provider_error` with `message`, or
                                            another hydration token)
```

The `auth.*` verbs are specified in unidrive-daemon-design.md sections 4.10 to 4.12, and
`uploads.parent_gone.resolve` in section 4.15 of the same document.

### 3.10 The synced folders (`scope.get`, `scope.set`)

gkrost/unidrive-cli#860, `contract_level` 12. A profile's scope is its `sync_path` set: the remote folders it tracks, the whole drive when
empty. A mount daemon changes it while it runs, without a restart (owner decision 2026-11-21). `daemon.status` lists `scope.get` in
`capabilities` on every daemon and `scope.set` only on a mount daemon that changes it. `sync_paths` in `daemon.status` is the scope as it
stands now.

```
scope.get [list_excluded:true]                  -> {"ok":true,"included":["/A"],"version":"84c4d41062c7af73"[,"excluded":["/B"]]}
scope.set {included:[...], version[, dry_run]}  -> {"ok":true,"applied":true|false,"included":[...],"version":"...","previous_version":"...","effect":{...}}
```

- **`included`** is the set of absolute remote paths, sorted and normalised (NFC, a nested root folds into its parent, `[]` or `["/"]` is
  the whole drive). **`version`** is an opaque string derived from that set. The same set has the same version in every process, so a
  change by `unidrive scope set` while the daemon was stopped moves it too. Compare it, never parse it.
- **`excluded`** (only with `list_excluded:true`): the folders at the cloud root that lie outside the set, from one listing of the root
  (kept 10 s). Files at the root are left out, and so are the read-only namespaces (trash, backups, views). A client that offers
  top-level folders as checkboxes lists `included` plus `excluded`. A listing that fails answers `listing_failed`.
- **`scope.set`** replaces the whole set. The request names the `version` it was read at. When the version is no longer current, the
  daemon answers `version_conflict` with the current `included` and `version` and changes nothing. `dry_run:true` answers what the
  change would do, the same reply with `applied:false`, and changes nothing.
- **What a change does.** Nothing in the cloud is deleted, moved or written. A narrower set makes the engine stop tracking the rows
  of what leaves, drops the clean cache copies of their files, and sends `view.invalidated` with `full:true`. A wider set lists the
  drive again (one enumeration starts at once). `sync_path` in config.toml is written before state.db changes, so a crash between the
  two leaves the next start doing the same transition. A change waits up to 30 s for a running enumeration to end, and answers `busy`
  when that runs out (nothing changed).
- **The hold of the writes** (owner decision 2026-11-24). The verbs that add or move a row (`create`, `mkdir`, `open_write`,
  `open_write_begin`, `close_handle`, `rename`, `refuse_name`) are held for a change. The change first waits until none of them
  is running, for at most 10 s, and answers `busy` when they do not end in time. New writes go on during that wait. It then
  holds them while it swaps the set, checks for local-only files and reshapes state.db. That is work on state.db only, with no
  provider call. It is one scan of the alive rows, the config write and the chunked delete of the rows that leave, so it grows
  with the size of the profile (not measured on a large drive yet). A write
  accepted before the change has therefore added its row before the check. A write that arrives during the hold waits for it,
  then runs against the new set: one into a folder that left answers `outside_scope`. No write waits on a provider request.
- **`effect`** describes what leaves this computer: `leaving` (the top of each subtree that leaves, at most 50, `leaving_more` the
  rest), `entering` (new roots outside the old set), `remove_locally` (`folders`, `placeholders` for files that are only in the
  cloud, `offline_copies` for files with a clean copy here, which go from this computer and stay in the cloud), `unsynced` (`count`
  and the first 10 `paths` of files only this computer holds) and `re_enumerate`. A client removes the placeholders and copies of the
  folders that left (they are no longer in `hydration.list`) **without journalling any delete**.
- **Refusal for local-only files** (owner decision 2026-11-24): when what would leave holds a file only this
  computer has (never uploaded, an edit not uploaded yet, an upload in flight), `scope.set` answers
  `{"ok":false,"error":"unsynced_in_removed_scope","effect":{...}}` with `effect.unsynced` naming the count and the first paths, and
  changes nothing, also for a `dry_run`. The client asks the user to wait for the uploads or to tick the folders again.
- **Event.** A change that applied goes to the subscribers of both streams (`hydration.subscribe`, numbered like every event, and
  `sync.subscribe`): `{"event":"scope.changed","included":[...],"version":"..."}`. A dry run and a refusal send none.
- **Mirror profiles** answer `scope.set` with `wrong_mode`: their planner holds the scope for the run. `unidrive scope set` with the
  daemon stopped changes it.
- Request errors: `missing_version`, `invalid_version` (not a string), `missing_included`, `invalid_included` (not an array of
  absolute remote paths), `invalid_dry_run`, and `invalid_list_excluded` (not a boolean). `write_failed` and `unsupported_layout`:
  config.toml could not take the new set, and nothing changed. Pinned by `scope.get.ndjson`, `scope.set.ndjson` and
  `events/scope-changed.ndjson`, at the engine level by `ScopeSwapTest`, and over a live socket by `DaemonScopeVerbsTest`.

### 3.11 The held-delete sweep token (`deletes.sweep_*`, gkrost/unidrive-cli#798)

The authorisation of one release of the client's delete hold (design 4a of
[presence-destructive-verbs-design.md](presence-destructive-verbs-design.md); `contract_level` 33; `daemon.status` lists
`deletes.sweep_guard`). The client shows the user the exact list of deletes, gets a presence proof for it, and sends:

```
deletes.sweep_begin {count, items_hash, presence:{…}}   -> {"ok":true,"sweep_id":"…"}   (presence-GUARDED)
deletes.sweep_add   {sweep_id, items:[…]}               -> {"ok":true,"sealed":false,"received":N}
                                                        | {"ok":true,"sealed":true}
deletes.sweep_cancel{sweep_id}                          -> {"ok":true}
```

- `deletes.sweep_begin` is guarded (`IpcAuth.PRESENCE_DESTRUCTIVE_VERBS`): without a valid proof it is refused
  `presence_required` / `presence_invalid` / `presence_expired` like any guarded verb, and the proof binds the `count`
  and the `items_hash` — a proof for another list is worthless. `items_hash` is base64url SHA-256 over one canonical
  line per item (the canonical text of `presence.challenge`'s `params_hash`), each line terminated by `\n`, in order.
  A new begin drops the previous sweep; errors: `invalid_count`, `invalid_items_hash`.
- The item list follows in pages (`deletes.sweep_add`; the request cap is 64 KiB). An item is
  `{"op":"unlink"|"rmdir","path":"/a"[,"recursive":…[,"discard_local":…]][,"permanent":…]}`; unknown members are
  allowed (the hash binds them, the match ignores them). When the `count`th item has arrived, the engine hashes the
  list: a match **seals** the sweep, a mismatch answers `sweep_mismatch` and drops it (`sweep_add` past the seal is a
  mismatch too). Malformed items answer `invalid_items`; no live sweep with that id (unknown id, cancelled, expired, a
  restart that found none) answers `sweep_unknown`.
- Every `hydration.unlink` / `hydration.rmdir` may carry `sweep_id` (section 3.7). It runs only when a sealed sweep
  holds an unspent item matching op, path and every flag exactly, and that item is then spent; a spent item answers
  `{"ok":true,"spent":true}` without deleting again; a delete the engine refused (`busy`, `not_empty`,
  `path_is_folder`, `path_is_file`, `name_clash`) leaves the item owed and it may be retried with the same `sweep_id`.
  A refused delete is not one that deleted nothing: a recursive rmdir of a folder whose own row is gone unlinks its
  child rows one by one and answers `busy` at the first busy one, so a `busy` may follow earlier deleted children —
  the item did not complete, and the retry continues the tree. Any other failure spends the item, a provider failure
  (`provider_error`) among them: whether the provider deleted is unknown, so the delete needs a new sweep. A spent item
  answers `{"ok":true,"spent":true}` only when its delete answered ok; the engine records that mark in the stored
  record. A retry of a spent item whose delete did not land — a failure whose reply was lost, a daemon that stopped
  between the spend and the delete, an un-spend that could not be written — is refused `sweep_item_not_landed` and
  nothing runs: the client must not settle a delete that never ran, it asks the user for a new approval
  (gkrost/unidrive-cli#1356). A landed mark that could not be written leaves the item not landed after a restart, and
  a stored record of an older engine, which has no landed marks, reads its spent items as not landed: both ask again
  rather than settle. The new approval's delete of the same path answers `unknown_path` while the row is still
  absent — the first delete landed after all, the delete is done, and the client settles it
  (gkrost/unidrive-cli#1376). Giving a refused item back is
  written to the stored record before the refusal is
  answered; if that write fails the item stays spent and the reply is
  `{"ok":false,"error":"sweep_unspend_failed","refused":"<the refusal's token>","reply":{<the refusal this reply replaces>}}` —
  the original refusal's detail (`not_empty`'s `reason` and `child`, `name_clash`'s `sibling`) rides along
  (gkrost/unidrive-cli#1330; `contract_level` 35, shared with gkrost/unidrive-cli#1329). `deletes.sweep_cancel` drops
  the sweep (unguarded: it can only reduce deleting).
- The sweep is an authorisation that outlives the daemon process (owner decision on the issue): the record is stored
  sealed at rest in the profile folder (`deletes.sweep`, owner-only, the credential files' sealing), and a restart
  resumes it without a second prompt. The quiet expiry of the released-hold progress still applies: a sweep whose
  deletes stop landing for a while is forgotten, and its `sweep_id` answers `sweep_unknown` afterwards. A resumed
  sweep's `delete_sweep` bar comes back with the same `sweep_id` over the items it can still run (its `total` is
  that number, `started_at_ms` the resume) and clears when the stored quiet window ends (gkrost/unidrive-cli#1347).
- Under `require_presence = "destructive"` a delete marked `sweep_total` without a `sweep_id` is refused
  `sweep_required` (fail closed); an ordinary (unmarked) delete stays unguarded — the recorded limit of the design
  (section 3.7). With the policy `off` the deletes behave exactly as before; the sweep verbs themselves are not
  guarded under `off`. Pinned by `deletes.sweep_begin.ndjson`, `deletes.sweep_add.ndjson`,
  `deletes.sweep_cancel.ndjson` and `sessions/presence-delete-sweep.ndjson`.

## 4. Events (subscription stream)

This section lists the hydration events. The sync progress stream of `sync.subscribe` (`sync_started`, `scan_progress`,
`warning`, ...) is in [sync-progress-events.md](sync-progress-events.md).

| Event | Shape | Meaning |
|---|---|---|
| `queued` | `{"event":"queued","path":…[,"handle_id":…]}` | upload accepted, waiting for its turn (column: Waiting). `handle_id` (capability `hydration.queued_handle`) names the handle the waiting upload belongs to; it is absent where there is none. Sent again, with the handle, when a pause puts a running upload back in the queue |
| `hydrating` | `{"event":"hydrating","path":…}` | transfer started (upload or download) |
| `uploading` | `{"event":"uploading","path":…,"handle_id":…,"bytes_done":N,"bytes_total":M}` | upload byte progress, coalesced to a few per second, correlated by handle |
| `downloading` | `{"event":"downloading","path":…[,"handle_id":…],"bytes_done":N,"bytes_total":M}` | download byte progress, about twice a second for each request waiting for the download (also when no byte arrived since the last one), correlated by the `open_read` handle; no `handle_id` for a `hydrate`; `bytes_total` 0 when the size is unknown. None for a read served from the cache. The request ends with `completed` (open_read) or `hydrated` / `failed`. Pinned by `events/downloading.ndjson` and `events/downloading-hydrate.ndjson` |
| `stream_ready` | `{"event":"stream_ready","path":…,"handle_id":…,"staging_path":…,"size":N}` | an async `open_read` with `"stream":true` (`hydration.open_read_stream`, #1407): the file the download writes is there to be read up to its length; once per handle, again only if the file changed before a byte was readable. The bytes have not passed the checks: see the streamed read paragraph of section 3. Pinned by `events/stream_ready.ndjson` |
| `hydrated` | `{"event":"hydrated","path":…,"bytes":N}` | the cache copy is complete |
| `skipped` | `{"event":"skipped","path":…}` | excluded name: accepted, deliberately never uploaded |
| `dehydrated` | `{"event":"dehydrated","path":…}` | cache copy freed |
| `failed` | `{"event":"failed","path":…,"error":"…"[,"retry_scheduled":true\|false]}` | attempt failed; uploads say whether the daemon will retry |
| `completed` | `{"event":"completed","path":…,"handle_id":…,"direction":"upload\|download","ok":true\|false[,"error":"…"]}` | handle-scoped outcome — the in-sync signal. An upload that landed (`ok:true`) also carries, additively, `entry` (the row as state.db holds it once the upload's slot is released, in the exact shape of the `hydration.stat` entry: `etag`, `remote_id`, `remote_modified_ms`, `size`, `content_id`, `pending_upload:false`, …) and, when the cloud already held these bytes and nothing was sent, `"skipped":true` (the entry is then the unchanged row). With capability `hydration.completed_landed_etag` (`contract_level` 45, #1849), a landed or skipped upload also carries `landed_etag` (the upload response's `version`, else `hash`) and `content_id` — taken directly from the upload response (or the unchanged cloud item for a skipped upload), never from the post-read of the row. Both are omitted when the row vanished or moved during upload. Otherwise the two are independent: `landed_etag` is left out when the provider names neither `version` nor `hash`, `content_id` when it names no content ID, so an event may carry `content_id` without `landed_etag` or the reverse. No `entry` for a download, a failure, a kept-both conflict (the row at `path` is then the cloud's version) or a row that cannot be read: a client falls back to `hydration.stat`. A reader that ignores unknown members parses the event as before. Pinned by `events/completed-upload-entry.ndjson`. The outcome of an async `open_read` (the `hydration.open_read_async` paragraph of section 3) carries on success the members of the synchronous reply: `cache_path`, and `content_id`, `etag`, `size`, `excluded` where that reply has them; pinned by `sessions/open-read-async.ndjson` |
| `view.invalidated` | `{"event":"view.invalidated","paths":[…][,"moved":[{"from":…,"to":…}]]}` or `{"event":"view.invalidated","full":true}` | `full:true` stands alone, without `paths` (more than 256 changed paths, or the tracked scope was reshaped: drop every cache); otherwise `paths` is present. Enumeration changed the view, or `hydration.unlink` / `hydration.rmdir` removed `paths` (a delete through the daemon, e.g. `unidrive rm`, archive#1199); drop readdir/getattr caches. A small change also carries `rows` and `gone` (capability `hydration.invalidated_rows`, below) |
| `scope.changed` | `{"event":"scope.changed","included":[…],"version":"…"}` | `scope.set` changed the synced folders (section 3.10); also on `sync.subscribe` |
| `lost` | `{"event":"lost","since_last":N}` | your queue overflowed; resync from `hydration.list`, or subscribe again with `since_seq` (below) |

**Rows of a small change (#1723).** Additive; capability `hydration.invalidated_rows`, `contract_level` 42. A `view.invalidated`
that names at most 50 paths can also say what became of them, so a client need not list a folder again for one changed file:

```
{"event":"view.invalidated","seq":7,"paths":["/docs/a.txt","/docs/b.txt"],"rows":[{"path":"/docs/a.txt","size":5,…}],"gone":["/docs/b.txt"]}
```

- `rows` holds entries in the exact shape of a `hydration.list` entry (NFC paths), read when the event is sent, after the
  commit it speaks of: a `hydration.list` right after it answers the same entries.
- `gone` holds the paths that have no row any more. A gone folder takes what a client holds below it along, as a listing
  without the folder does.
- **A path of `paths` that is in neither is listed again, as before the members existed.** That is a folder that stands for
  what it holds (rows below it learned an id or a refusal, an item was restored into it), both ends of a renamed folder
  (the rows it took along are not named), a path in a read-only view, and a top-level item whose name can move a view's root.
- The row of a folder in `rows` is the folder's own; what changed below it is in `paths` by itself.
- Both members are left out where they would be empty. The event is exactly the one of level 41 when it names more than 50
  paths or is `full`, when the rows and the gone paths would take more than 16 KiB, before the first enumeration has
  completed (`hydration.list` may ask the provider then), and when the rows cannot be read. The daemon reads no row for an
  event of more than 50 paths, nor while nobody subscribes; a `since_seq` replay sends such an event as it was numbered.
- Events are applied in `seq` order: of two that name a path, the later one holds the later row. A replayed row can be older
  than what `hydration.list` answers by then; the events that follow in the replay bring it up to date.
- Only `hydration.subscribe` carries the members (the read class, as `hydration.list`); the copy of a restore's event on
  `sync.subscribe` does not. Pinned by `events/view.invalidated-rows.ndjson`.

**Sequence numbers and replay (gkrost/unidrive-cli#437).** Additive; the shape of `history.subscribe`
([unidrive-daemon-design.md](unidrive-daemon-design.md) §4.8). Every event line carries `seq` right after its name
(`{"event":"hydrated","seq":43,"path":"/a.txt","bytes":5}`): the events of this daemon run, numbered from 1 in the order the
daemon sent them to its subscribers, the same number on every connection. `lost` carries none (it is not an event). `seq`
restarts with the daemon, so it is read together with `run_id`, an opaque string that names the daemon run (a client compares
it, never parses it). The reply to `hydration.subscribe` names both, and `tail_seq`, the last number given **before** the reply
was made:

```
{"verb":"hydration.subscribe"}
{"ok":true,"tail_seq":42,"run_id":"0123456789ab"}
```

A client that saw `lost`, or whose connection dropped, subscribes again (on a new connection, or the same one) with the last
`seq` it applied and the `run_id` it was read in:

```
{"verb":"hydration.subscribe","since_seq":40,"run_id":"0123456789ab"}
{"ok":true,"tail_seq":57,"run_id":"0123456789ab","replay":"complete"}
```

The stream then starts with the kept events after `since_seq`, in order, and goes on with the live ones (numbers above
`tail_seq`); none is missing between the two and none comes twice. The reply is the connection's first line after the
request: the replayed and live events never overtake it, whatever the event writer's scheduling. The daemon keeps the
last 1024 events for this, except
progress (`uploading`, `downloading`), which is numbered but never kept: the next progress line or the outcome supersedes it. The one exception is an upload's first `uploading` (`bytes_done` 0, sent when it takes its transfer slot): it is kept, because no later line says the wait is over and it starts a client's settle clock.
A replay is never cut by the 64-event queue bound; the live events behind it are, as before.

- `replay:"complete"`: every event after `since_seq` that the daemon keeps is in the replay.
- `replay:"gap"`: some are not, because the 1024 moved past `since_seq`, the `run_id` is another run's (the daemon restarted),
  or `since_seq` is above `tail_seq`. The stream still starts with every event the daemon keeps above `since_seq` (all of them
  when the run differs), outcomes included, and the client resyncs as after `lost`.
- `{"ok":false,"error":"invalid_since_seq"}`: `since_seq` is not a non-negative whole number; `{"ok":false,"error":"missing_run_id"}`:
  `since_seq` without `run_id`. Nothing is subscribed (an earlier subscription of the connection stays).

`replay` is present only when the request named `since_seq`. An engine that does this lists `hydration.subscribe_replay` in the
`daemon.status` `capabilities`; an older engine ignores `since_seq` and answers `{"ok":true}`. Pinned by
`hydration.subscribe.ndjson` and `events/hydrated-seq.ndjson`.

`hydration.handle_status {"handle_id":"h1"}` answers how a handle's transfer ended, for a client whose subscribe connection
dropped (a daemon restart, a reset socket) and that missed the `completed`. The daemon keeps the last `completed` of every
handle for ten minutes (at most 4096) in memory, whether or not a subscriber was connected:

- `{"ok":true,"state":"done","completed":{<the completed event exactly as the stream carries it, its seq included>}}`
- `{"ok":true,"state":"unknown"}`: no outcome is recorded. The transfer may still run, the daemon may have restarted and its
  replay of the upload not ended yet (the table itself is not persisted), or the outcome is older than ten minutes. A client
  keeps its own backstop for this answer.
- `{"ok":false,"error":"missing_handle_id"}`

Across a restart: the engine keeps the handle id of every upload a client submitted with `open_write` in state.db until that
upload ends (lands, fails for good, or is cancelled by the client). A daemon that stops or dies before that replays the upload at
its next start under the same handle id, so its `uploading` and `completed` events, and this verb once it ends, carry the
client's own id. A replay with no recorded handle (a state.db from an older engine, a newer submission that replaced the record)
uses the engine's own ids (`engine-replay-<n>`, `engine-dirty-<n>`); the co-daemon's `recovery-<n>` handles keep their ids.
The record is kept in memory and written in batches, off the writer lock the user's creates and opens wait on
(gkrost/unidrive-cli#1085): 250 ms after the `open_write` or the upload's end (plus any wait for that lock), at a daemon stop,
and before the start-up replay reads it. A stop therefore keeps every record, as before. A crash (the process killed, the
machine losing power) loses the changes of its last 250 ms (and of a wait for the lock) at most: before #1085 every record was
on file when `open_write` answered. A record lost that way makes the replay of that upload use the engine's own id, as for a
state.db without the record; the upload itself is replayed all the same (it is owed by its row, not by the record), so nothing
is lost or uploaded twice, and a client that asks `hydration.handle_status` gets `unknown` and falls back on its own backstop.
An end lost that way leaves the record of an upload that landed; the next `open_write` of the path replaces it and the start's
prune removes it once the row is gone, as for an end that could not be written before. A refusal (`upload_refused`) is still on
file when the call that records it returns.

The verb is read class (the stream's events are read scope too). An engine that answers it lists `hydration.handle_status` in the
`daemon.status` `capabilities`. Pinned by `hydration.handle_status.ndjson` and the capability list of `daemon.status.ndjson`.

Blocked names: a drive that refuses an entry by its name (OneDrive's uniqueness check ignores some characters, so a
sibling that differs from an existing one only in such characters is refused) first gets the entry under a stable
server name, invisible to the client: the local name stays and `hydration.list` shows it as an ordinary synced entry. If that
is refused too, the entry is *blocked*. A blocked file keeps its bytes and ends with `failed`
(`error:"similar_name[: <sibling>]"`, `retry_scheduled:false`) and `completed ok:false` with the same error token; a
blocked folder is **accepted by `mkdir` (`ok:true`)** so the client can fill it, with the same `failed` event, and
everything created below it ends with `blocked_by_parent: <folder>` without a request to the drive. `hydration.list`
entries of blocked rows carry `"blocked":"similar_name"` or `"blocked":"blocked_by_parent"` (absent otherwise), next to
`pending_upload:true` and `error:true`. `daemon.status` summarises them as `uploads.blocked`
([unidrive-daemon-design.md](unidrive-daemon-design.md) section 4.3). A daemon restart asks the drive again.

Excluded names (`exclude_patterns`): `create`/`open_write` answer
`{"ok":true,...,"excluded":true}` and the stream carries `skipped` and a
`completed ok:false error:excluded` — never `hydrating`/`hydrated`. The file
is served from local content only. `hydration.list` entries remain visible and
carry `"excluded":true` for such rows. `open_read` serves an excluded file
from local content (created locally, or complete in the cache) and refuses one
that would need a download with `{"ok":false,"error":"excluded"}`, preceded by
`skipped` and a `completed ok:false error:excluded`, never `failed`. `ls` marks excluded rows and `get` skips excluded
paths rather than downloading them.

### 4.1 The trash namespace is read-only

When the provider keeps live items in its trash (Internxt: the items below a trashed folder keep reporting `EXISTS`), the
engine shows them apart, in a virtual top-level folder (default name `Papierkorb`, profile key `trash_folder_name`, set by
the client from the user's language). The root folder and everything below it is **read-only**; an item there keeps the
path it has in the provider's own tree below the root, so the user sees where it came from. The engine is the guarantee:
it never sends an upload, a delete, a move or a rename for such a path to the cloud, ignores local changes there, and a
local delete does not become a remote delete. Reading, hydrating and copying out work as everywhere else.

`hydration.list` entries carry the machine-readable marker, so a client can refuse the action before it asks (a courtesy:
the engine refuses anyway):

| field | meaning |
|---|---|
| `"read_only":true` | the entry is the trash root or lies below it. Absent otherwise (a reply for a live item is unchanged) |
| `"trash_root":true` | the entry is the root folder itself: label it and give it an icon of its own. Its `remote_id` is the stable key `unidrive:trash`, whatever the folder is called. Absent otherwise |

Every verb that would write answers `{"ok":false,"error":"read_only"}` before anything is touched or queued: `create`,
`mkdir`, `unlink`, `rmdir`, `rename` (either end, so nothing moves in, out or within), `open_write_begin` and
`open_write`. A file edited in the namespace behind the engine's back keeps its bytes (a refusal is not a delete); the
engine uploads nothing for it. `daemon.status` carries a `trash` object while something is in the trash
([unidrive-daemon-design.md](unidrive-daemon-design.md) section 4.3).

An item that was shown among the live items by an earlier version arrives under the root with the same `remote_id`: it is a
rename (`view.invalidated` carries it in `moved`), never a delete and a create, and its cache copy follows the row.

**The backups folder.** A second root works the same way for the account's backup devices (Internxt: the folders the
desktop app backs up, one tree per device, outside the drive): a virtual top-level folder (default name `Backups`) whose
children are the devices and, below them, what each device backs up. It is shown only on a mount whose profile shows the
backups and whose provider declares them; it exists only while a device is in it. Everything at and below its root is
read-only exactly as above (`read_only:true`, the same `read_only` answer from every verb that would write). Its root
entry carries `"backups_root":true` (absent otherwise) and the stable `remote_id` `unidrive:backups`; a device's entry
carries the device folder's own `remote_id`. A live top-level item or the trash folder that has the name keeps it, and the
root takes `Backups (2)`, ... . `daemon.status` carries a `backups` object while the folder exists
([unidrive-daemon-design.md](unidrive-daemon-design.md) section 4.3).

### 4.2 Read-only views

A provider can list **views**: ordered references to items that already live in its tree. The engine shows each view the
profile asks for in a mount as a read-only virtual top-level folder (`Recents`: the account's most recently changed files;
`Shared`: the items it shares) whose entries *stand for* the real items. Nothing is copied: no row, no byte and no id is duplicated, the item
stays at its real path and one cache copy is kept, at that path. A mirror profile shows no view. A profile with no view
answers every reply exactly as before.

**The folder.** A view has a stable key, `unidrive:view:<kind>` (`recents`, `favorites`, `shared`), and a name: the
profile's folder name for it, the kind's English default (`Recents`, `Shared`) when unset; the client sets the name from the user's
language, as for the trash. A view is active when the profile asks for it and the provider declares the kind; a provider
that does not declare it shows no folder at all, whatever the profile key says. The folder exists whenever the view is
active, also while it is empty (also when a provider that declares the kind answers at runtime that it has none). A live top-level item that
already has the name keeps it; the folder takes the first free `<name> (2)`, `(3)`, ... A client that creates a real
top-level folder with that name through the mount gets `read_only` while the view holds it.

`hydration.list` marks what belongs to a view, additively:

| field | meaning |
|---|---|
| `"read_only":true` | the entry is a view's root or an entry in a view (as for the trash, section 4.1) |
| `"view":"recents"` | the view the entry belongs to: the root folder itself and every entry in it. Absent otherwise |
| `"view_target":"/Work/Reports/q3.pdf"` | for an entry in a view: the logical path of the real item it stands for. Absent for the root and for every other row |

`hydration.list("/")` has one such folder entry per active view, after the rows; its `remote_id` is the stable key and its
`mtime_ms` is the daemon's start (constant while it runs; `remote_modified_ms` is `null`). `hydration.list("/Recents")` has one
entry per reference, in the provider's order (Recents: the newest change first), its `remote_id` the synthetic key
`unidrive:view:recents:<id of the real item>`, never the bare id (a client must not see one id at two paths). `size`,
`mtime_ms`, `remote_modified_ms`, `etag`, `content_id`, `hydrated`, `pending_upload`, `error`, `excluded`, `blocked`, `changed_by` and `changed_at_ms` are the real row's, read
at each listing. A view is flat except for folders (below): `hydration.list` of a path below a file entry answers an empty list.

**Folder aliases.** A reference to a folder is an entry whose `folder` is `true` and which is a read-only **alias** of the real
folder: `hydration.list("/Favorites/Docs")` answers the real folder's direct children, and so does every path below it, to any
depth. Each child has the alias prefix in `path` (`/Favorites/Docs/sub/a.txt`), `read_only:true`, `view`, the synthetic
`remote_id` `unidrive:view:<kind>:<id of the real item>` and `view_target`, the real logical path
(`/Docs/sub/a.txt`); everything else is the real row's. A folder that has no row (or a name the real folder lacks) lists nothing.
The alias is found by the entry's name, whole segments only (`/Favorites/Doc` is not `/Favorites/Docs`), compared as names are
(NFC, case folded where the file system folds case); the part below it is looked up in the real tree as given. The alias follows
a rename or move of the real folder, because the entry is joined to its row by id: the entry takes the new name at the next
listing. A reference to a folder with no live row, a row inside the trash namespace or outside `sync_path`, or a row that is not
a folder, is skipped and counted like any other. The Favorites list is flat: a favorited file inside a favorited folder, and a favorited folder below another
favorited folder, are each listed at the top of the view (once by id) and again below the alias of the outer folder; that is
intended. Unfavoriting is not a verb of the view: `unlink` of such an entry answers `read_only` and changes nothing. The rule is the same for every view kind whose provider references folders.

An entry is called by the last segment of its real path. When two entries want the same name (compared in NFC, and with case
folded where the file system folds case) the one whose item is a folder, else the one with the smaller id, keeps the plain name
and the others are called `stem (dup-<first 8 characters of the id>).ext`, whatever order the provider lists them in; a longer
part of the id is used only when 8 characters do not tell two apart. A name stays within 255 UTF-16 units.

A reference with no live row, a row inside the trash namespace or a row outside the profile's `sync_path` is not listed;
`daemon.status` counts them (`skipped`). The first listing of a view waits for the provider at most five seconds (past that the
list is empty and the state is `unavailable` until the fill lands, which sends `view.invalidated`); after that the list is
answered at once from memory and refreshed behind the answer when it is older than 60 seconds. Nothing is asked of the provider
while nobody lists the view, and `hydration.list("/")` never waits for it.

**The kinds.** `recents` lists the account's most recently changed files, newest first. `shared` lists the items the account
shares with others, with a person or by a public link: a flat folder, folders first, whose entries are the real items under
their own names, a shared folder being an alias of the real folder (above). It does not list what others share with the account, and it shows neither
with whom an item is shared nor a link. No reply, status or log line carries a key, a link code or a credential of a share.
The engine never creates, changes or removes a share: deleting an entry in `Shared` leaves the item shared. The profile keys
are `shared_folder_name` (the folder's name; `Shared` when unset) and `shared_view` (whether the profile shows the folder; on when unset).

**Reads.** `open_read`, `hydrate`, `dehydrate` and `last_synced` given the path of an entry, or of anything below a folder alias, run on the real item's path: the one
cache copy, the transfer budget, the pause and the memory of a truncated object behave as for the real path, and `open_read`
returns the real item's `cache_path`. The events such a transfer emits (`hydrating`, `hydrated`, `failed`, `completed`) name the
real path; `completed` keeps the client's `handle_id`. The root and a name the view does not list answer `unknown_path`.

**Writes.** Every verb that would write answers `{"ok":false,"error":"read_only"}` before anything is touched or queued, as in
section 4.1: `create`, `mkdir`, `unlink`, `rmdir`, `rename` (either end), `open_write_begin` and `open_write`, on an entry, on a folder alias's root and on every path below it, whether or not the
real item exists. Deleting or moving an entry in a view never deletes or moves the real item. Bytes found in a cache copy at a view path are neither uploaded nor
recorded.

**Change.** When a refresh changes a view's list the engine sends `view.invalidated` with `paths` holding the view's root
(`["/Recents"]`: the folder whose list changed, to be listed again), once per change; the first fill of a list counts as a
change. A change of the real rows (a rename, a download) does not send one for the view: the entries are read from the rows at
each listing.

**Pages.** The folder lists at most the view's limit (Recents: `recents_limit`, 50 by default). A front-end's own list (a
"more" button under the recent files) asks for the ones after them with `view.page`, a read-class verb:

```
{"verb":"view.page","kind":"recents","offset":50,"limit":50}
{"ok":true,"kind":"recents","offset":50,"entries":[...],"skipped":0,"next_offset":100,"state":"ok","as_of_ms":1760000000000}
{"ok":true,"kind":"recents","offset":100,"entries":[...],"skipped":1,"end":true,"state":"ok","as_of_ms":1760000000000}
```

- `kind` is a view the profile shows (`recents`, `favorites`, `shared`); any other answers `unknown_view`, and so does a daemon
  that shows none. `offset` (default 0) counts the provider's references, not the entries; `limit` (default 50, 1 to 1000) is
  how many references the page covers. A bad value answers `invalid_offset` or `invalid_limit`, a missing kind `missing_kind`.
- `entries` are the **real rows** the page's references join to, in the provider's order, each as `hydration.list` of its real
  folder writes it (its own `path` and `remote_id`, no `view` and no `view_target`): a page can reach past the folder's list,
  so its entries are not paths in the view. A reference without a row the mount can show is left out and counted in `skipped`,
  as in the folder. A read verb takes the entry's `path`.
- `next_offset` is where the next page starts; `end:true` (instead) says no reference follows: the provider answered fewer than
  were asked for, or the page reaches the most the view may page to (Recents: 1,000, what the server answers at most; a view
  whose limit is already its cap, Favorites and Shared, pages within its folder's list). `state` and `as_of_ms` are those of the
  list the page was cut from (`ok`, `stale`, `unavailable`, as in `daemon.status`).
- The provider's route has no offset: the engine asks for the first `offset + limit` references and cuts. A page within the
  folder's limit is cut from the folder's own list (the same 60-second time to live and the same single request in flight). A
  page past it is cut from a second, longer list per view, asked for with its size rounded up to a multiple of 50 and kept under
  the same rules: one request in flight per view, no new request within the time to live for a size no larger than one already
  asked for, an older list answered at once and refreshed behind the answer, the first fetch of a longer list waited for at most
  five seconds. So paging through Recents fifty at a time asks the provider once per page and nothing again within the time to
  live. Paging never changes what the folder lists and sends no `view.invalidated`.
- A mirror profile answers `wrong_mode`, as for every hydration verb.

`daemon.status` lists `view_page` in `capabilities` next to `views` on an engine that answers `view.page`.

`daemon.status` carries a `views` array, and lists `views` in `capabilities`, while the profile shows a view
([unidrive-daemon-design.md](unidrive-daemon-design.md) section 4.3).

## 5. Cancel

`hydration.cancel {path}` aborts every in-flight submission for the path —
queued, waiting for the transfer budget, mid-transfer, or in a retry backoff.
Reply `{"ok":true,"cancelled":true}` when something was aborted,
`{"ok":true,"cancelled":false}` when nothing was in flight (idempotent). Each
aborted submission reports `completed ok:false error:cancelled` for its
handle. A cancel mid-transfer cuts the provider call at its next suspension
point, so a provider that commits a partial object before suspending can
still leave a remote item; the caller follows with the row-level verb
(`unlink`/`rename`) for the path itself.

**Downloads.** Every `open_read` and `hydrate` of a path that is not in the cache waits for one
shared download of that path; a second request for it joins the running download instead of starting another.
`hydration.cancel {path}` also ends every one of those waits, and `hydration.cancel {path, handle_id}` ends only the wait
of the `open_read` opened under that handle id (no upload is touched then). `cancelled` in the reply is true when a wait
(or an upload) was ended. Each ended wait answers `{"ok":false,"error":"cancelled"}`; an `open_read` also sends `failed`
and `completed ok:false` with the `cancelled` token, a `hydrate` sends `failed` with it. The download itself stops when
nobody waits for it any more: its partial bytes are removed, the entry stays not hydrated and shows no `error`, and its
history row ends `interrupted`. While another request still waits, the download goes on for it.

An engine that does all of this lists `hydration.cancel_read` in the `daemon.status` `capabilities`, so a client tells an
engine that reads the `handle_id` of a cancel and stops an unwaited download from one that reads the path alone (the
listing is the only way to tell: such an engine answers the same `{"ok":true,"cancelled":false}`). Pinned by the capability
list of `daemon.status.ndjson`.

A connection that closes while it waits ends its own waits the same way: the daemon watches the connection of a request
that runs longer than a moment, so a client that goes away (or shuts down its sending side) during a long download is
noticed at once, not when the download ends. Requests the client sends while one runs are answered after it, in order.

**Async reads (`hydration.open_read_async`, gkrost/unidrive-cli#445 item 7).** An `open_read` sent with `"async":true` is
answered `queued` at once and is pending until its `completed` (the `hydration.open_read_async` paragraph of section 3). A cancel that names it (`{path, handle_id}`,
or `{path}` for every read of the path) ends it wherever it is: while it waits for the shared download (the download stops
when nobody else waits for it, as above), and also before it got there, which a synchronous read cannot be asked. `cancelled`
in the reply is then true, and the read ends with `completed ok:false error:cancelled` (with `failed` before it when the
cancel reached the download). `close_read` (or `close_handle`) of its handle id on its own connection ends it the same way,
and so does that connection closing; the read is not moved to another connection. A read that got its bytes in the moment
the cancel came keeps no handle and still ends `cancelled`.

## 6. Ordering, budget, and durability

- **Per-path FIFO:** same-path uploads run strictly in submission order; a
  burst of saves cannot land an older save after a newer one.
- **Daemon-wide transfer budget:** all uploads — mount submissions and sync
  passes — share one per-provider cap (`ProviderMetadata.maxConcurrentTransfers`: Internxt 4 (the provider default; a lower profile `max_concurrent_transfers` narrows it, never widens it), Dropbox 4, OneDrive,
  S3 and localfs 8; 4 for a provider that declares none). A burst larger
  than the cap waits, not races the provider's rate limits.
- **Bounded waiting queue with back-pressure:** at most
  `uploadQueueDepth` (default 256) uploads wait at a time. A burst beyond
  that suspends the `open_write` caller — the client's own queue is the
  pressure valve, not daemon memory.
- **Retry:** a failed attempt is retried with backoff up to `maxUploadAttempts`
  (default 3). Every failed attempt stamps the row (`error` flag in
  `hydration.list`, doctor surfacing) and emits `failed` with
  `retry_scheduled:true`; the last attempt emits `retry_scheduled:false`. The backoff is 2 s after the first failed
  attempt and 10 s after each later one. While a path waits in it the daemon keeps that on record, so a client that
  was not connected when `failed` went out still learns it: `daemon.status` counts the path in `uploads.retrying`
  with the earliest `uploads.next_try_at_ms`, and the upload's history row (`history.list`) is `running` with
  `attempts` (the failed attempts), `max_attempts` (the limit above) and `next_try_at_ms`
  ([unidrive-daemon-design.md](unidrive-daemon-design.md) sections 4.3 and 4.8). All of it ends when the backoff
  ends: the retry is due, `next_try_at_ms` is `null` again, and the path counts as `in_flight` once the attempt
  holds a transfer permit; after the last attempt the row is `failed` with `next_try_at_ms` `null`.
- **Rounds after the ladder** (gkrost/unidrive-cli#70): the three attempts are one ladder. When it is used up the
  upload is offered again in the same daemon process, up to five times, 5, 15, 30, 60 and 60 minutes after the
  previous round gave up (`HydrationImpl.DEFAULT_EXHAUSTED_RETRY_DELAYS_MS`; the list's length is the cap, an empty list
  switches the rounds off). A round is a new submission with its own queue place, transfer permit and history row; the
  row of the ladder before it stays `failed`. A round starts only if the row still waits for an upload (never uploaded,
  or a dirty overwrite that passes the same cloud-version check as the start-up replay), nothing else is uploading the
  path, the cache copy still exists and the provider has not refused these exact bytes. Terminal outcomes (`conflict`,
  a refused name, a permanent refusal such as `parent_gone`) get no rounds. A client's own `open_write` of the path
  resets the count, a landed upload ends it, and so does the daemon's `history.retry` verb, which starts a
  round in the place of the pending one (unidrive-daemon-design.md section 4.8). The host's own operations reach the
  history through `history.report` (same section): it adds one row with its source named and starts no transfer. The timer lives in the daemon's memory: a restart drops it and replays the
  row through the start-up replay below, as before. While a path waits for a round the daemon keeps no `retrying` or
  `next_try_at_ms` record (those describe the 2 s and 10 s backoff only): it is `pending` and, when never uploaded,
  `failed`. Each round runs the ladder of attempts again.
- **A daemon stop loses no data:** stopping the daemon cancels the upload scope, and the cancellation is rethrown
  before the failure handler, so a stopped upload stamps no failure on its row. A never-uploaded row stays in the
  pending set and is replayed at the next start; an overwrite is found by the dirty replay (the cache copy differs
  from the row's baseline, or an edit base is noted). A begun write nobody handed over is in neither (3.3): a
  stop replays nothing from a staged file. An upload that was cut restarts from byte 0 (multipart per-part
  resume across a restart is not built; #72 closed without it).
- **Limits:** the transfer budget, the queue depth and the cache access grace are profile keys
  (`max_concurrent_transfers`, clamped to `ProviderMetadata.maxConcurrentTransfers`; `upload_queue_depth`, default 256;
  `cache_access_grace_ms`, default 60 s; #72). The attempts (3) are a constant. All are logged once at start
  (`hydration limits: transfer budget …, upload queue depth …`).
  Failures that are never retried emit `retry_scheduled:false` at once: a `conflict` (the cloud copy
  changed under the edit), an upload whose row or cache copy has vanished while it was queued (renamed away,
  unlinked, reaped), a name the drive refuses (`similar_name`, `blocked_by_parent`, below), and an upload whose folder
  the provider proved gone in the cloud (`parent_gone`, below): nothing a later
  attempt can change, and waiting would keep the path busy to `dehydrate` and replace-`rename`.
- **Replay:** state.db rows are the durable queue. Before the pass, a start
  settles the begun writes (3.3): it finishes a publication a stop cut short,
  moves the copies noted by an engine before contract level 43 out of the
  cache, and leaves every staged file that was never handed over where it is.
  Then every
  hydrated file row whose content never reached the cloud is re-enqueued once
  through the same queue — a restart alone drains the backlog with no client
  connected. Excluded and out-of-scope rows are skipped. The same pass
  replays the edits of files that exist in the cloud whose cache copy the
  engine noted as not uploaded (section 3.3) or finds changed against the
  row's baseline. An edit is sent from the cloud version it started from, not
  from the version the row records by now (a poll moves that to whatever
  another device wrote since): when the cloud copy has changed since the
  edit began, nothing is sent, the edit stays in the cache, the row shows the
  failure and the `failed` / `completed` events carry `conflict` — both
  copies survive, as for an upload that met the conflict itself. The co-daemon's own
  `recovery-<n>` scanner remains the client-side complement for cache files
  whose rows it knows better; duplicate replays are harmless (same bytes,
  per-path serialized).
- **Eviction and rename interlocks:** `dehydrate` and replace-`rename` refuse
  with `busy` while an upload of the path is in flight; re-listing after a
  `completed` event observes `pending_upload:false`. If a queued upload's row
  disappears anyway (renamed away, unlinked, reaped), the upload refuses —
  the client gets a failed `completed` and the bytes stay in the cache; the
  daemon never resurrects the old remote path.

## 7. Error tokens (stable cross-repo contract)

The token list, with each token's wire form, is generated from the engine's registry (`IpcErrorTokens`) in [ipc-error-tokens.md](ipc-error-tokens.md). `IpcErrorTokenDocTest` (gkrost/unidrive-cli#266) fails when that file differs from the registry and when the table below names a token the registry lacks. The table below gives meanings and is not the full list: [ipc-authentication.md](ipc-authentication.md) section 6 and [cli-auth-check.md](cli-auth-check.md) name more, and some verbs name their own refusals only in their sections. Two checks hold the wire to the registry: every `error` the golden corpus pins is a registry token (`IpcErrorTokenRegistryTest`), and every reply or event line the daemon's tests encode must carry a registry token in a string `error`, or the test fails where the line is encoded (`IpcWire`, gkrost/unidrive-cli#1332). A token can therefore reach a client unregistered only on a path no test drives. The one exception is the failure `error` of the `completed` event, which still carries the engine's own text (section 4).

| Token | Raised by | Meaning |
|---|---|---|
| `unknown_path` | row-lookup verbs, a delete (unlink, rmdir) | no such row (ENOENT); a re-approved delete whose first attempt landed answers it while the row is still absent — the delete is done, the client settles it |
| `parent_not_found` | create, mkdir | parent row missing or not a folder (with `create_parents` on create, or `parents` on mkdir, only where the cloud has no folder to make it in) |
| `path_exists` | create, mkdir without `parents`, a refused name | row already exists (EEXIST) |
| `new_path_exists` | rename | destination exists and replace was not asked, or it was asked and the destination or the source is a folder (replace overwrites a file with a file only); also when the provider refuses the move with HTTP 409 (the name is taken in the cloud although no row stood at it), where an older engine answered the provider's free text |
| `old_path_not_found` / `new_parent_not_found` | rename | row/parent missing |
| `path_is_folder` / `path_is_file` | unlink/rmdir/open_write_begin; set_times (a folder) | wrong kind |
| `unsupported` | set_times | the provider cannot change a file's time in place, or not this file's (S3 above the single-copy limit or with a KMS or customer key); nothing was changed and nothing is uploaded again (section 3.1) |
| `missing_mtime_ms` | set_times | no `mtime_ms` member (or it is null); nothing was changed (section 3.1) |
| `missing_pattern` / `invalid_pattern` | pin, unpin | no `pattern` member; an empty one, or a glob the matcher cannot build |
| `no_such_rule` | unpin | no pin rule with that pattern is stored; nothing was changed |
| `path_is_file` | mkdir with `parents`, create and rename with `create_parents` | a file is at the path or above it (mkdir), or at or above the parent of the new path (create, rename); nothing was made below it (section 3.8) |
| `not_empty` | rmdir | folder still has children (plain), or a file below holds bytes only this computer has (recursive, archive#1035) |
| `permanent_unsupported` | unlink, rmdir | `"permanent":true` was asked (section 3.7) and the provider cannot delete for good (no permanent-delete capability); nothing was touched |
| `conflict` | open_write; set_times | `base_etag` no longer matches the row, or — a handed-over begun write without one — the row's version moved since its `open_write_begin` (section 3.2); for set_times the cloud holds another version than the row records (section 3.1) |
| `invalid_path` | open_write (`cache_path`) | the cache path lies outside the profile's hydration cache folder, or is not a valid local path; refused before anything is queued. A path inside the staging folder that no `open_write_begin` made, or whose attempt was already refused, is refused the same way: staged paths are reserved and never fall through to an ordinary upload (section 3.3) |
| `invalid_mtime_ms` | open_write, set_times | `mtime_ms` is present but not a whole number, or lies outside the years 0001 to 9999 UTC (`-62135596800000` to `253402300799999`; section 3.1); refused before anything is changed or queued |
| `outside_scope` | create, mkdir, rename (both ends), open_write_begin | path outside the profile's sync_path set |
| `read_only` | create, mkdir, unlink, rmdir, rename (either end), open_write_begin, open_write, set_times | the path is the trash or the backups root or lies below it (section 4.1), or is the root of a view or lies below it (section 4.2); nothing was touched or queued |
| `busy` | dehydrate, replace-rename, unlink, rmdir; async open_read; set_times (section 3.1); open_write and uploads.attempts.drop of an attempt in flight (section 3.3) | an upload is in flight on that path (unlink, dehydrate), below it (rmdir), or on the source or destination of a replace-rename; nothing was touched, retry once the upload's `completed` event has arrived. An `open_read` with `"async":true` answers it when an async read under the same handle id is still pending on that connection: retry after its `completed` |
| `invalid_async` | open_read | the `async` member is there but is not a flag (`true`, `false`, or those words quoted; `hydration.open_read_async`); nothing was read |
| `invalid_stream` | open_read | the `stream` member is there but is not a flag, or is true without `"async":true` (`hydration.open_read_stream`); nothing was read |
| `name_clash` | create, mkdir, open_write, open_write_begin, rename, unlink, rmdir | the path names a name, or a folder above it, by another Unicode spelling (composed / decomposed) than the one a client used for it first (kept in state.db across restarts, section 3.9); both are one row and one cloud path, so the second would overwrite or delete the first. Nothing was touched or queued. The reply names the other spelling (`sibling`) and, when the NFC spelling is refused because the decomposed twin holds unsynced bytes, `"reason":"unsynced_bytes"`. `sibling` and `reason` are contract level 18 (`field:hydration.name_clash.sibling`, `field:hydration.name_clash.reason`); pinned by `hydration.create.ndjson`. Section 3.9 |
| `excluded` | completed event, rename, set_times | keep-local name, never uploaded; a rename of a row that has a cloud copy onto such a name is refused with it (the row and the remote are untouched, `HydrationImpl.rename`) |
| `cancelled` | completed event; open_read, hydrate (and their `failed` / `completed` events) | upload aborted by hydration.cancel; a wait for a download ended by hydration.cancel or by the connection closing (section 5): not a failure, the entry shows no `error`. Pinned by `events/failed-cancelled.ndjson` and `events/completed-download-cancelled.ndjson` |
| `similar_name[: <sibling>]` | failed and completed events, `hydration.list` (`blocked`) | the drive compares the entry's name as equal to a sibling's and refused it under its own name and under a server name; the local file is kept, nothing is retried. `: <sibling>` names the conflicting sibling when known. OneDrive also answers it, without a server name, for a name it folds onto a sibling's by case, NFKC, zero-width characters or an emoji variation selector (`Straße.txt` beside `STRASSE.txt`; gkrost/unidrive-cli#950, owner decision 2026-11-26): the drive would keep the file as `STRASSE 1.txt`, the engine refuses it instead and never renames. A 409 on a create whose parent lists no sibling of exactly that name is refused the same way, with no `: <sibling>` when no sibling can be named |
| `name_incompatible: <rule>` | create, mkdir, rename (the new name); failed and completed events of an upload, `hydration.list` (`blocked`) | the profile asks for names the provider's official clients accept (Internxt: `internxt_strict_names = true`) and this name, or a folder above it, breaks one of their rules. `<rule>` is one of `empty`, `separator`, `control_character`, `windows_character`, `leading_whitespace`, `trailing_whitespace`, `trailing_dot`, `device_name`, `too_long_utf16`, `too_long_utf8`. The verbs answer it before anything is changed or asked of the drive, and before the host's file-system rules of a new name, so the answer is the same on every platform (the request checks of `invalid_path`, a control character or a segment over 255 UTF-16 units, still come first); an upload that reaches the provider with such a name is refused before any request, not retried, and its row is blocked like `similar_name`. A client matches the token up to `": "`. Absent with the key off |
| `shared_item_read_only` | failed and completed events of an upload | the file's row carries a stored `shared:` id (an item in another user's drive, kept since the shared listing was retired, gkrost/universal-drive-core#1527). The provider refuses the upload before sending any request, the same on a mirror pass and on a mount write-back; the local file and the cache copy are kept, the row is kept, nothing is retried, and the same bytes are not offered again (a changed file is refused again). Bare token |
| `name_collides_after_normalisation` | `hydration.list` (`blocked`), `daemon.status` (`uploads.blocked`) | a client refused to upload the file because another file of its folder is the same name after NFC (`hydration.refuse_name`, section 3.9); the file stays local, nothing is retried until the client clears it |
| `blocked_by_parent: <path>` | failed and completed events, `hydration.list` (`blocked`) | a folder above the entry was refused by name and exists only in this mount; no request was made for the entry |
| `parent_gone: <path>` | failed and completed events of an upload (`retry_scheduled:false`) | the folder the file goes into is gone in the cloud (trashed or deleted elsewhere, often before the drive's change feed reports it): the provider listed the folder above `<path>` successfully and `<path>` was not in it. `<path>` is the first folder of the file's path that was not found (the file's own folder or one above it). A listing that failed is never this. The upload is not retried; the same bytes are not sent again at a daemon start or a resubmission (a resubmission is answered with the same token without a request); new content of the file is. The bytes stay in the cache, the row shows the failure (`error` in `hydration.list`). A client shows the file as failed because its folder was deleted in the cloud, and keeps the local copy. A client matches the token up to `": "`; one that does not know the token sees a failed upload that is not retried, as before the token existed. Pinned by `events/failed-parent-gone.ndjson` and `events/completed-parent-gone.ndjson` |
| `not_found` | open_read, hydrate (and their `failed` / `completed` events) | the cloud object is gone: the provider answered a stable "not found" for it, so no download can succeed until the row is refreshed. It means only that: the download by the row's remote id answered gone and the provider shows nothing at the row's path either (gkrost/unidrive-cli#40); a file that exists in the cloud but cannot be served carries one of the tokens below |
| `unresolvable_row: <reason>` | open_read, hydrate (and their `failed` / `completed` events) | the row lists, its download by the remote id it keeps answered gone, and what the provider shows at the row's path cannot stand in for it: the state view and the cloud disagree about the file (gkrost/unidrive-cli#40). `<reason>` is one of `the cloud shows the same id at the path`, `a folder is at the path`, `the file at the path is another row's`, `the path could not be looked up` (for example two items of one name); it names no file. A file at the path under another id that no other row holds is read instead, and the row takes that id, so it never gets this token. The row is marked (`download_quarantined`) and `unidrive doctor` names it (`unresolvable-rows`) until a read comes through or a refresh delivers the item at its path, which adopts the cloud's id. Nothing is deleted or moved in the cloud. A client matches the token up to `": "` and can say the file is in the cloud but cannot be resolved (run refresh); the Linux mount answers ENODATA and logs the reason |
| `content_refused: <reason>` | open_read, hydrate (and their `failed` / `completed` events) | the object was downloaded, but its content failed the integrity check the network recorded for it (`<reason>` is for example `SHA-256 mismatch` or `RIPEMD-160(SHA-256) mismatch`), so the bytes were discarded instead of served as the file. The file is not gone. Another attempt reads the same bytes: a client should not retry in a loop, and the answer changes only when the cloud copy changes. The daemon remembers the refusal per cloud object like `remote_incomplete` below (about an hour, and until the listing reports another size, hash, modification time, version or content id): a repeat of the request is answered with the same token and reason without downloading the object again. `hash_mismatch` is the engine's own check (`verify_integrity`) of the bytes against the hash the row records: it is remembered with no time limit, until the row names another version of the file. `<reason>` is short and names no file; a client matches the token up to `": "` |
| `unsupported_object: <reason>` | open_read, hydrate (and their `failed` / `completed` events) | the object exists, but this client cannot read it as stored: it is stored in several parts or its encryption index is malformed. The file is not gone. `<reason>` is short and names no file; a client matches the token up to `": "` |
| `remote_object_missing: <reason>` | open_read, hydrate (and their `failed` / `completed` events) | the drive lists the file, but its stored cloud object is absent, so no download can succeed. The local bytes are kept; the file is not a deleted one. A client matches the token up to `": "` |
| `remote_incomplete: got <stored> of <declared> bytes` | open_read, hydrate (and their `failed` / `completed` events) | the stored cloud copy is of a different size than the drive reports (shorter, a truncated upload, or longer; `<stored>` may then exceed `<declared>`), so no download can produce the file the drive describes; the file is not gone. The daemon remembers the refusal per cloud object for the run (about an hour, see unidrive-daemon-design.md §4.3, `remote_incomplete`): a repeat of the request is answered with the same token and the same numbers without asking the cloud again. A client should not retry in a loop; the answer changes only when the cloud copy changes |
| `paused` | open_read, hydrate (and their `failed` / `completed` events); set_times | the daemon is paused (`daemon.pause`, unidrive-daemon-design.md §4.7) and the file is not in the cache: nothing was started and nothing waits. A file already in the cache is still served. The client asks the user whether to lift the pause, calls `daemon.resume` and sends the request again |
| `version_changed` | open_read (streamed; its `failed` / `completed` events) | the download of a read that asked to stream (`"stream":true`) started over after bytes of its staging file were readable: what the client read may belong to another attempt. The client dehydrates what it served and opens the file again; nothing is retried silently (#1407) |
| `invalid_path` | every verb with a path | a `.` or `..` segment, a control character, an empty segment other than that of a leading or trailing slash, or a segment over 255 UTF-16 units; a new name the host's file system cannot hold (create, mkdir, rename); a path whose cache file would lie outside the profile's hydration cache folder. Refused before anything is changed |
| `invalid_handle_id` | open_read, open_write, open_write_begin, create | the client named a handle id with the prefix `dh-` of the ids the daemon issues (section 2); nothing was opened |
| `unknown_view` | view.page | the profile shows no view of that kind (section 4.2) |
| `unknown_source` | history.report | the `source` is not on the daemon's allow-list (unidrive-daemon-design.md section 4.8); nothing was written |
| `report_not_recorded` | history.report | the report was valid but the history could not put the row on file (a full queue or a failed write); nothing is recorded and the host may send it again |
| `invalid_since_seq` / `missing_run_id` | subscribe | a `since_seq` that is not a non-negative whole number, or one without the `run_id` it was read in (section 4); nothing was subscribed |
| `missing_kind` / `invalid_offset` / `invalid_limit` | view.page | no `kind`, or an `offset` or `limit` that is not a whole number in its range (section 4.2); the provider was not asked |
| `invalid_cursor` / `invalid_limit` | hydration.list | a paged listing's `cursor` is not one the engine handed out for that folder, or its `limit` is not a whole number in `1..10000` (section 3.9, `hydration.list_paging`); nothing was listed |
| `unknown_verb` / `missing_verb` | any | request-level refusal (startup-safe) |
| `vault_locked` | any documented verb outside the locked phase's eight, on a daemon that started locked (section 1); `vault.internxt_password.set` / `.clear` while the vault is locked | the daemon waits for `vault.unlock`; nothing was done. Since contract level 35 (capability `vault-locked:v1`, gkrost/unidrive-cli#1329); an older locked daemon answered `unknown_verb`. A client says the daemon is locked and offers the unlock; it never reads this as "too old" |
| `provider_error` | set_times; refresh.run and sync.enumerate's `done` event, trash.list, trash.restore, trash.empty, trash.purge, share.create | the provider's own code failed or answered unusably; since contract level 31 (capability `error.tokens:v1`, gkrost/unidrive-cli#266) the redacted text rides in the reply's `message` member and never in `error` — a client that does not know the token retry-bounds it, as it did the free text. The engine log keeps the text |
| `sweep_required` | `hydration.unlink`, `hydration.rmdir` (section 3.7, 3.11) | under `[general] require_presence = "destructive"`, a delete marked `sweep_total` without a `sweep_id`: the release of a held delete needs the sweep token (`deletes.sweep_begin` under a presence proof). Nothing was deleted. An unmarked delete is never refused this way |
| `sweep_unknown` | `deletes.sweep_add`, `deletes.sweep_cancel`, and a delete that carries a `sweep_id` | no live sweep with that id (never was, already cancelled or dropped, expired after its quiet window, or not resumed after a restart). Nothing was deleted. Pinned by `sessions/presence-delete-sweep.ndjson` |
| `sweep_not_sealed` | a delete that carries a `sweep_id` | the sweep's approved list has not fully arrived (or failed its hash check), so nothing is approved yet. Nothing was deleted |
| `sweep_item_unknown` | a delete that carries a `sweep_id` | no unspent item of the sealed sweep matches the verb, the path and **every flag exactly** — including one already spent is not this (that answers `{"ok":true,"spent":true}` or `sweep_item_not_landed`, section 3.11). Nothing was deleted |
| `sweep_item_not_landed` | a delete that carries a `sweep_id` | the matching item is spent, but its delete never answered ok: it failed (a provider failure, a throw), the daemon stopped between the spend and the delete, or its un-spend could not be written. Nothing was deleted now, and whether the earlier attempt deleted is unknown. The client does not settle the delete; it holds it for a new approval (a new sweep). Pinned by `sessions/delete-sweep-not-landed.ndjson` (gkrost/unidrive-cli#1356) |
| `sweep_mismatch` | `deletes.sweep_add` | the list failed its own check when it completed (the hash is not the `items_hash` the proof bound, or more items than the `count`), or a page arrived after the seal: the sweep is dropped, its `sweep_id` answers `sweep_unknown` from then on |
| `invalid_items` | `deletes.sweep_add` | `items` is not an array of well-formed items (each needs `op` `unlink`/`rmdir`, a valid logical `path`, boolean flags where present); the page was not taken |
| `invalid_count` | `deletes.sweep_begin` | `count` is absent, not a whole number, zero, or past the mark cap; no sweep was opened |
| `invalid_items_hash` | `deletes.sweep_begin` | `items_hash` is absent or not a base64url SHA-256; no sweep was opened |
| `sweep_store_failed` | `deletes.sweep_begin` (and an incomplete `deletes.sweep_add`) | the sweep record could not be written to the profile folder: the sweep does not exist (the authorisation never lives in memory alone). Fail closed; retry |
| `sweep_unspend_failed` | a delete that carries a `sweep_id` | the engine refused the delete — it did not complete, and a retry continues it (the reply's `refused` member is the refusal's token: `busy`, `not_empty`, `path_is_folder`, `path_is_file`, `name_clash`; one `busy` path, the recursive rmdir of a rowless folder, has already unlinked earlier child rows) — but giving its item back could not be written to the sweep record: the item stays spent (fail safe), so a retry with the same `sweep_id` is refused `sweep_item_not_landed` and deletes nothing; the delete needs a new sweep. The reply's `reply` member is the refusal this reply replaced, as an object, so its detail is not lost. `contract_level` 35, shared with gkrost/unidrive-cli#1329 (gkrost/unidrive-cli#1330) |
| `missing_sweep_id` | `deletes.sweep_add`, `deletes.sweep_cancel` | the member is absent; nothing was touched |
| `missing_handle_id` / `missing_path` / `missing_cache_path` / `missing_old_path` / `missing_new_path` / `missing_local_path` / `missing_prefix` | the hydration verbs that take the member | the member is absent (or, for `cache_path` and `local_path`, empty); nothing was touched. A path that is present but unusable answers `invalid_path` |
| `missing_attempt_id` / `unknown_attempt` / `stale_attempt` / `invalid_rev` | uploads.attempts.drop (section 3.3) | no `attempt_id` member; no attempt has that id; the `rev` sent is not the attempt's revision now, so it changed since the listing and nothing was touched; `rev` is present but not a positive whole number |
| `wrong_mode` | every hydration verb, `sync.enumerate`, `ignore.explain` | the daemon serves a mirror profile and has no hydration layer (section 1) |
| `auth_required` / `auth_failed` / `forbidden` | any | not authenticated yet, a refused handshake step, a verb outside the connection's scope ([ipc-authentication.md](ipc-authentication.md)) |
| `auth_failed` | auth.complete, auth.login | its second meaning: a refused sign-in step. The provider refused the sign-in without a more specific reason (no `flow_expired`, `access_denied`, `bad_credentials`, ...); nothing was stored and the connection stays authenticated ([ipc-authentication.md](ipc-authentication.md) section 6) |
| `version_conflict` / `unsynced_in_removed_scope` / `busy` | scope.set | the set changed since it was read, what would leave holds a file only this computer has, or an enumeration did not end in time; nothing changed (section 3.10) |
| `too_many_clients` | connection (no request) | the daemon's connection cap is reached; the line is written once and the connection closed (§1) |

**A short download is not a size change** (gkrost/unidrive-cli#80). A download that returns fewer bytes than the row
(or, when the row's remote id no longer resolves, the live item it was re-read from) holds is accepted as the file's
new size only when the provider's metadata for the path reports exactly that size now (the file really shrank). In
every other case the read fails like a transient error (a generic failure, EIO: read again): no `remote_incomplete`
refusal is remembered, and the row and the cache copy stay as they were. A longer body is taken as before (the file
grew). `CloudProvider.download` must throw when it ends short; the check above is the engine's guard for a provider
whose truncation test needs a `Content-Length` it did not get (a chunked response that closes early). The
integrity check of the content (`verifyIntegrity`) is off by default and is not what catches this. A read or hydrate
that is cancelled (a client's cancel, a daemon stop) is a cancellation, not a failed download: its history row ends
`interrupted`.

**The two times of a listed row.** `mtime_ms` of a `hydration.list` entry is the local watermark (the local file's time when there is one,
else the row's last-synced time): for a cloud-only row the time of the enumeration that wrote it, for a hydrated row
the time of its download (`ListResult.Entry`). The provider's own modified time is `remote_modified_ms` (`null` for a
never-uploaded row). Many rows with the same `mtime_ms` are one enumeration batch, not an adoption.

## 8. Who may write the mounted folder

> **In force since the archive#560 cutover (2026-10-08), see [`docs/adr/independent-profiles.md`](../../adr/independent-profiles.md).** The single-writer rule below holds for a mount profile: the mount's co-client is the only local writer — the daemon writes the mount's files only into the hydration cache and uploads from there (archive#478's `sync_root` mirroring and archive#510's rescan are retired). A mirror of the same account is a separate profile, an independent cloud-side writer whose changes reach the view only through enumeration. The verbs and events in this document are unchanged.

While a mount runs, the mount's co-daemon is the single writer of the
profile's view: the daemon serves reads from the hydration cache and writes
from the co-daemon's verbs, and direct cloud edits reach the view only
through enumeration (`refresh.run`, `sync.enumerate`, or the poll). A second
`unidrive sync` on the same profile is excluded by the process lock. A client
that cannot reach the daemon must never write user content into the sync
folder from its own authority — it would desync from the rows.

## 9. Contract tests

- Golden request/reply corpus: `core/app/cli/src/test/resources/ipc-contract/<verb>.ndjson`,
  replayed by `IpcContractCorpusTest` (one fixture per registered verb, both
  sides key-order-insensitive). Lines written without a request live in
  `ipc-contract/connection/<token>.ndjson` (one line each; today
  `too_many_clients`), checked over a live socket by the same test.
  `ipc-contract/sessions/open-read-async.ndjson` is a transcript of async reads (`hydration.open_read_async`, section 3): a line with `verb` is a
  request (`hydration.subscribe` on the subscriber's connection, the others on the client's), the line after it its reply,
  and a line with `event` the next line pushed to the subscriber.
  The pause adds `ipc-contract/sessions/pause-{cycle,timed}.ndjson` (request/reply pairs on one connection) and
  `ipc-contract/events/{paused,paused-timed,resumed,resumed-timeout}.ndjson` (the lines the subscribers read; the
  timeout line is pinned against the serialiser, as a live socket cannot wait for it).
- Connection cap and idle timeout: `IpcServerConnectionLimitsTest`.
- Sequences (this document §3), at the SPI level against a real
  `HydrationImpl` + engine: the full write sequence and the safe-save
  replace-rename sequence in `HydrationUploadQueueTest`; scope refusals and
  the keep-local excluded sequence in `HydrationScopeAndExclusionTest`; the read-only trash
  in `HydrationReadOnlyTrashTest`;
  cancel, progress, and replay sequences in `HydrationUploadProgressAndCancelTest`
  and `HydrationUploadQueueTest`; the recovery-<n> handle contract in
  `HydrationImplTest`.
- Startup liveness: `DaemonRuntimeTest.verbs_sent_as_soon_as_the_socket_appears_all_get_a_reply`.
- Path validation (`invalid_path`): the boundary checks in `HydrationIpcHandlerPathValidationTest`; the
  cache-folder containment of the verbs in `HydrationPathContainmentTest`, `ResolveCachePathContainmentTest`
  and `CachePathsTest`.

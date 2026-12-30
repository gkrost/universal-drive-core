# Sync-Engine Stability — Design Spec

**Status:** partly implemented, otherwise superseded. Built: the default ignore list (`DefaultExcludePatterns.kt`) and the daemon's scheduled enumeration for a mount (`daemon_poll_seconds`). Not built and superseded: `sync.run` / `sync.cancel` and `sync` as a thin daemon client, replaced by one mode per profile (`docs/adr/independent-profiles.md`; archive#141 closes as superseded). Open from this design: a mirror pass triggered by file-system events (#876), and the delete-detection items of OneDrive and Internxt (see #1220). The text below is the draft of its time.
**Supersedes/relates:** `unidrive-daemon-design.md` (amends the G3 "strictly reactive" contract), `sync-progress-subscriber-set-design.md` (reuses its progress channel), `mount-sync-mode-mutex-design.md` (retires its scaffolding).

## Goal

Make the unidrive sync engine trustworthy on the two test accounts: remote changes (deletions, renames, creates) reflect on the FUSE mount **automatically**, remote deletions are detected **correctly per provider**, and desktop/OS junk is **never synced** to the cloud. Validated end-to-end on the two test accounts.

## Scope & accounts

**In scope** (create/delete freely):
- `internxt_test` — alice@example.com
- `personal_onedrive` — bob@example.com

**Out of scope:**
- The **primary** Internxt profile (`internxt_alice_example`, alice@example.org). Remote deletions on it are **forbidden**. Its legacy `SyncEngine` `maxDeleteAbsolute` safeguard is currently tripped (a pass wanted to delete 150 files); **that the safeguard holds is the correct, intended behavior** — it protects real data. This effort does **not** force-unblock it (no `--force-delete`), does not raise its `maxDeleteAbsolute`, and does not migrate it. The backlog framing of unblocking that profile is reinterpreted here as "the safeguard correctly forbids deletion on the primary" and is closed for this effort.
- The **tracking-set engine** migration (a separate Critical effort). This spec hardens the **legacy `SyncEngine` + the daemon**; it does not replace them.
- The `--poll-interval` band-aid (the cheaper alternative to reconcile-in-daemon) — explicitly rejected in favor of the durable reconcile-in-daemon approach.

## Architecture — three sequenced sub-projects

Each sub-project is independently shippable and testable. Dependency: **delete-detection correctness is a prerequisite of reconcile-in-daemon** — a continuous reconcile loop running on broken deletion detection is worse than today's reactive model (it would loop on the OneDrive delta bug or mis-delete). Default ignore list is independent and ships first as a low-risk warm-up.

```
default-ignore-list ──┐
                      ├──> ship independently
delete-detect-correct ──> reconcile-in-daemon
```

---

### Default ignore list

**Problem.** The default `SyncConfig.effectiveExcludePatterns(profile)` contains only `/.unidrive-trash/**` and `/.unidrive-versions/**`. Desktop environments and editors write transient junk into directories — KDE's `.directory.lock`, `.DS_Store`, `Thumbs.db`, `desktop.ini`, office lock files `~$*`, partial-download `*.part`, editor swap `*.swp`, temp `*.tmp` — and unidrive pushes all of it to the cloud (the observed `.directory.lock` upload storm).

**Design.** Extend the **default** exclude set with a curated junk list. Keep the existing per-profile config override (`general.exclude` / per-profile) intact and additive — user patterns extend, never replace, the defaults unless an explicit opt-out is provided. The default set:

| Pattern | Source |
|---|---|
| `**/.directory.lock` | KDE Dolphin |
| `**/.DS_Store`, `**/._*` | macOS |
| `**/Thumbs.db`, `**/desktop.ini`, `**/ehthumbs.db` | Windows |
| `**/~$*` | MS Office lock files |
| `**/*.part`, `**/*.crdownload` | partial downloads |
| `**/*.swp`, `**/*.swx`, `**/.*.sw?` | vim swap |
| `**/*.tmp`, `**/*~` | generic temp / backup |
| `**/*.unidrive-tmp` | a provider's staging file of a download, also the short form `.ud-<hex>.unidrive-tmp` (archive#1049 X2: an interrupted download left it in the sync root and the next scan uploaded the partial) |

**Boundaries + placement (implementation note).** Today exclusions live in three uncoordinated layers: TOML global + per-profile via `SyncConfig.effectiveExcludePatterns(provider)`; CLI `--exclude` folded in at `SyncCommand.kt:424`; and **then** the engine hardcodes `/.unidrive-trash/**` + `/.unidrive-versions/**` at `SyncEngine.kt:119` — so those two are invisible to `doctor` and to `effectiveExcludePatterns`. This sub-project **consolidates**: add the junk list **and** the trash/versions patterns as a `SyncConfig.DEFAULT_EXCLUDE_PATTERNS` companion, fold them into `effectiveExcludePatterns` so a single set flows uniformly to `LocalScanner`, `Reconciler`, and `doctor`, and **remove** the hardcoded list from `SyncEngine.kt:119`. Reuse the existing `Reconciler.matchesGlob` matcher (already handles `**/`, `*`, `?`) — no new matcher. The CLI/TOML user layers stay additive on top of the defaults.

**Acceptance.** Creating any listed file in a sync_root or via the mount does not upload it (verified: it never appears in a provider listing); an explicit user-config pattern still works additively; a file NOT on the list still syncs.

---

### Delete-detection correctness

A continuous reconcile loop (reconcile-in-daemon) demands that "the remote no longer has X" be computed correctly. Two provider-specific defects block that.

**OneDrive — "not in delta, marking deleted" churn loop.**
The full-sync codepath enumerates OneDrive's delta and concludes a path the engine *itself just uploaded* is gone, queues a deletion, then re-uploads it next cycle — steady-state churn that re-uploads the file every minute and pollutes the delta stream. Hypothesised root cause (ordered): (a) the delta page is read before OneDrive has indexed the just-completed `PUT` (Graph delta is eventually consistent vs the item-write endpoint); (b) cursor pagination mid-stream — the item lives on a later page the full-sync path doesn't drain before declaring "not in delta"; (c) local `mtime` racing the upload completion.

*Design:* first **confirm the root cause** by capturing one instance with TRACE-level Graph delta logging (delta-page contents + the upload `req=` timing). **Prior art:** `SyncEngine` already defers deletion-bearing actions to scan-end via `StreamingReconcileBuffer` (`SyncEngine.kt:94-98`), and `detectMissingAfterFullSync` (`SyncEngine.kt:2010`) only emits the "not in delta" verdict at scan-end — so the race is purely the *next* pass seeing a just-uploaded path before the delta has indexed it. The fix extends this with a **recently-written guard**: an in-memory set of paths the engine successfully uploaded this session, consulted by `detectMissingAfterFullSync` so such a path is not marked-deleted on the immediately-following pass; if still absent on a later full drain it may be reconsidered. A `getItemById` existence probe is the fallback if the guard proves insufficient — but it costs a provider round-trip **per candidate-deleted path**, so it must be **batched**, and the in-memory guard (no round-trip) is preferred. The fix must converge (no permanent re-upload) and must not suppress a genuine remote deletion beyond one extra pass.

**Internxt — `/files` status lags a web-UI trash by ≥60 min.**
Deletion detection relies solely on the flat `/files` listing's `status` field, which lagged a confirmed web-UI trash by ≥60 min (the folder-contents endpoint reflected it immediately). So an Internxt remote-delete stays invisible to unidrive until that index flips.

*Design:* **first verify the dependency empirically** — the ≥60 min figure is a single prior observation, not a measured bound, and the fix rests on Internxt's eventual-consistency behaviour. On `internxt_test`: trash a file via the web UI, then measure how long `/files` (`status=ALL` on incremental, `EXISTS` on initial — `InternxtProvider.kt:1017`/`:1105`) keeps reporting it present, and confirm `getFolderContents` (`/folders/content/{uuid}`) reflects the trash promptly. Only once confirmed, switch deletion detection to **cross-check the folder-contents endpoint** (what `unidrive ls` already uses) rather than relying on the lagging `/files` status. The engine already has the folder-contents path; the change makes the deletion-detection gather consult it. Keep `updatedAt`/incremental-cursor as the fast path; folder-contents cross-check is the authority for "is this still present."

**Acceptance** (both test accounts): a file trashed remotely is detected as gone within **one reconcile pass** (not ≥60 min); a just-written file is **not** spuriously re-uploaded (no churn loop); a genuine deletion is still propagated.

---

### Reconcile-in-daemon (continuous remote-change reflection)

**Problem.** Per `unidrive-daemon-design.md` G3 ("strictly reactive — only acts when an IPC verb arrives") + NG5 ("no persistent refresh cursor"), the daemon never re-enumerates on its own. So remote changes are invisible on the mount until the operator runs `unidrive refresh`. `unidrive sync` still owns its own reconcile loop + IpcServer in a separate process (the transitional state the `mount-sync-mode-mutex` scaffolding exists to police).

**Design.** Move reconcile-loop ownership into the daemon:
- The daemon hosts the reconcile loop as a **scheduled in-process task**, mirroring `SubscriptionRenewalScheduler`'s pattern (a coroutine on the daemon scope firing at an interval, default e.g. 60s, configurable, 0 = off). Each fire runs Gather → Reconcile → apply (the existing `syncOnce` machinery), now in the daemon.
- `unidrive sync` becomes a **thin RPC client**: new `sync.run` / `sync.cancel` verbs; the CLI issues `sync.run` then subscribes to progress via the existing **subscriber-set** channel (`sync-progress-subscriber-set-design.md`) and renders to the terminal. All current `sync` flags become RPC parameters with **full per-flag parity** — the full set from `SyncCommand`: `--dry-run`, `--watch`, `--full-tree`/`--allow-full-tree`, `--download-only`, `--upload-only`, `--ignore-top-level-guard`, `--force-delete`, `--exclude`, `--fast-bootstrap`, `--propagate-deletes`, `--no-stream`, `--sync-path`. Exit semantics + stdout stay byte-for-byte equivalent; a parity test covers each flag.
- The **G3 contract is amended**: the daemon gains a scheduled-reconcile exception (spec update to `unidrive-daemon-design.md`). NG5's "no persistent cursor" is reconsidered — the scheduled loop reuses the existing per-pass delta drain; persistent-cursor is **not** required by this effort (each pass re-drains, same as `refresh.run` today).
- The `mount-sync-mode-mutex` / zombie-mount-detector scaffolding becomes **deletable** once the daemon serialises everything per-profile internally — remove it in the same effort (or a one-line follow-up).

**Result.** Remote deletions/renames/creates reflect on the mount within one reconcile interval, no manual `refresh`. Builds on delete-detection correctness (the loop's deletion detection must be correct).

**Boundaries.** The reconcile loop is a daemon-side scheduled task with one job (run `syncOnce` on schedule + on `sync.run`). The RPC surface (`sync.run`/`sync.cancel`) is a thin adapter over the existing engine. Progress streaming reuses the existing subscriber-set — no new channel.

**Lifecycle & RPC semantics.**
- **`sync.cancel`** cancels the in-flight reconcile pass via the engine's existing `CancellationException` handling (`syncOnce` is `suspend`; cancellation points already exist throughout `SyncEngine`). A cancelled pass stops at the next checkpoint; partial work is safe — per-action `state.db` writes are transactional and the delta cursor is promoted only on clean completion, so a cancelled pass does **not** advance the cursor (the next pass re-drains). `sync.cancel` does NOT stop the scheduled loop (the next interval still fires); disabling scheduling is a separate config concern (interval = 0). The CLI returns once cancellation is acknowledged (bounded), not necessarily after full unwind.
- **`--watch`** is reinterpreted for the daemon model: the scheduled reconcile loop **is** the watch. So `--watch` means "issue `sync.run`, then stay attached and stream the daemon's ongoing reconcile progress" rather than spinning a client-side loop (today's `SyncCommand` loops `syncOnce` with a delay — that role moves to the daemon's scheduler). Plain `sync` streams until the triggered pass completes, then exits.
- **Engine lifetime:** `SyncEngine` moves from a per-`sync`-invocation object (constructed fresh each run at `SyncCommand.kt:418`) to a **per-profile, per-daemon singleton** (daemon-lifetime). Existing long-lived state is concurrency-safe (`Reconciler.globCache`, `HydrationImpl.createMutexes` are `ConcurrentHashMap`; `LocalScanner` is stateless; `StateDatabase` is pool-managed). The reconcile-in-daemon plan MUST audit for per-pass assumptions that break under a long-lived engine — in particular the recently-written set (OneDrive 2a) must be **scoped/cleared per pass**, not accumulate unbounded across the daemon's life.

---

## Data flow & IPC

```
unidrive sync [flags]  ──sync.run{params}──▶  daemon
        ▲                                      │ runs syncOnce (Gather→Reconcile→apply)
        └──── progress events ◀── subscriber-set ──┘
FUSE mount ──hydration.* verbs──▶ daemon (unchanged); sees a continuously-reconciled state.db
scheduled timer (interval) ──▶ daemon fires syncOnce in-process
```

## Error handling & adversarial design (red-team)

- **Daemon crash mid-reconcile** → `state.db` writes are transactional (existing); the next scheduled pass resumes. No partial-apply corruption (the existing apply-phase recovery loops cover unhydrated / no-remoteId rows).
- **Process killed inside the mirror's merge (#1715)** → a change set of more than `MirrorMerge.CHUNK_ROWS` (1,000) items is merged in several transactions: each ends with the chunk that takes it past `HOLD_MS` (1 s), and a pause of `ScanWriteBatch.YIELD_MS` follows, so that another process gets the write lock in between. **Safety rule: the transaction that writes a row's new cloud version also marks the row as waiting for its content** (`is_hydrated = 0`) while the file holds the old bytes. `MirrorMergeCrashTest`, "a row is never committed with the new cloud version as in sync while its file holds the old bytes", enforces it; if that test is removed or loosened, the rule regresses silently, and after a crash the old file reads as in sync, so the next local edit replaces the newer cloud version without a conflict. Two more facts make a half-merged database safe. The delta cursor moves only at the end of a pass, so the next pass is delivered the same changes again. And only an item that touches no row but its own is merged there: items that move or replace another item's row share the last transaction, because a renamed folder with a part of its rows moved reads as a local deletion of the rest and would be deleted in the cloud ("rows that move or replace another row are committed together, after the others"). That last transaction has no size limit. Known gap, older than this split (#1752): `apply` promotes the pending cursor even when the refresh before it died in the merge.
- **A file renamed and edited in the cloud, and the pass killed after its merge (#1796)** → the plan compares the delivered item with the row at its new path. When that row is another item's and reads the same, nothing is fetched, and so nothing was marked. **Rule: the transaction that moves a row to another path marks it as waiting for its content when the content is not the row's own any more** (`PlannedMoves.record`), whatever the plan says. `MirrorMergeCrashTest`, "a renamed and edited file waits for its content also when its new name had a file that reads the same", enforces it; if that test is removed or loosened, the rule regresses silently, as for #1715: the old file reads as in sync with the new version, and the next local edit replaces that version. A rename without an edit fetches nothing ("guard - a renamed file whose content stayed does not wait for it").
- **Pass ended between the merge and its moves (#1751)** → a kill, a tripped delete safeguard or an `--upload-only` pass leaves the row of a renamed item at its new path and the file at the old one. **Rule: the transaction that moves a row also marks it with the old path** (`pending_local`, `move<TAB>/old<TAB>#0`; `#0` means that no pass has tried the move yet), and the next pass that may write locally moves the file before it scans (`PlannedMoves`). `InterruptedRenameTest`, "a folder rename from the cloud survives a pass killed before it moved the folder on disk", enforces it; if that test is removed or loosened, the rule regresses silently, and an interrupted pass deletes a renamed folder in the cloud. One mark on a folder covers what lies below it. When a new item takes the old name in the same delivery, the rows below the renamed folder follow it in the merge's transaction, and only what has its bytes in the folder on disk travels with it; `InterruptedRenameTest`, "a new folder at the old name keeps its own file when the renamed one comes alone", enforces it, and without it the two folders' files end up crossed. An item the user took away from the old path since is left to the normal plan, so the user's delete or rename goes up. A target that is occupied, or a move that fails, becomes an ordinary retry mark (#256), and that pass does not stream. A pass that finds the sync root empty (a disk that is not mounted) moves nothing and keeps the marks; a later pass that finds content settles them, and an item that is deleted takes its mark along. Not covered: with streaming, new content that lands at or below the old name before the merge, which goes wrong without a kill too; a second pass on an unmounted disk after a `--download-only` pass has written files to the mount point; and a dry run after an interrupted pass still previews the undo.
- **An `--upload-only` pass after a rename in the cloud (#1751)** → such a pass never moves local files, so the local name wins, by decision. **Rule: the item gets its old name back in the cloud by one move, before the scan, and until then nothing at or below either name is sent** (`UploadOnlyNames`). Nothing is deleted in the cloud for it, also with `--propagate-deletes`; a delete the user makes here still goes up. The pass warns once per rename. When another item has the old name in the cloud, when both names exist here, or when the move fails, everything stays as it is, the mark too, and the pass says what to do. An item the user renamed or deleted here follows the user. `UploadOnlyRenameTest`, "a renamed folder gets its old name back by one move and one warning", enforces it; if that test is removed or loosened, the rule regresses silently: the old folder is created a second time, and `--propagate-deletes` deletes the renamed one with its files.
- **A one-way pass and a file changed on both sides (#1777)** → **Rule: a one-way pass settles a conflict only when the result changes nothing on the side it leaves alone** (`SyncDirection.settles`); every other conflict waits for a normal sync (`WaitingConflicts`). The row alone brings it back, because the change is not delivered twice: with a version in the cloud, the merge has marked the row as waiting for its content while the file here differs from it; with a delete in the cloud, `pending_local` holds `delete<TAB>#0`; a folder deleted here and changed there holds `mkdir<TAB>#0`. So a later local edit is a conflict again and never an upload. The first pass warns and writes a `WAITING` entry to the conflict log; later passes stay silent until the cloud's version changes. A write that the provider refuses follows the same rule, and a refresh keeps the `delete` mark too. Three rules keep the `delete` mark from removing a file the cloud holds: it goes only to the row with the deleted item's id, an upload clears it in the transaction that writes the row, and a delivery of the item clears it, also for a path the plan skips. `OneWayConflictTest` enforces all of this. If one of these is removed or loosened, the rule regresses silently, and content is lost: "an upload-only pass changes no local file when a file was changed on both sides", "a download-only pass sends nothing when a file was changed on both sides", "an edit made after a one-way pass left a conflict does not replace the cloud's version", "a delete mark does not go to an item that took the path in the same delivery", "a sent file keeps no mark of the delete it outlived", "an item that came back while its path was excluded has no delete mark left".
- **A cloud delete during an `--upload-only` pass (#1783)** → such a pass deletes nothing here, and the delete is delivered once. **Rule: the row keeps the same `delete<TAB>#0` mark, and the next normal sync deletes the file here**, by decision, through the delete safeguards and the local trash like any other delete. The three rules above for that mark apply, so it never removes a file the cloud holds; an edit made meanwhile makes it a conflict, and the edit is sent. `UploadOnlyCloudDeleteTest` enforces it: "a cloud delete that upload-only passes did not apply is applied by the next normal sync", "a file that came back in the cloud under its path is not deleted here", "an edit made after the delete was left survives, and is sent". If one of these is removed or loosened, the rule regresses silently: a deleted file stays and reads as in sync, or a file the cloud holds is deleted here. Not covered: an item that is first renamed and then deleted in the cloud while only upload-only passes run.
- **Delta cursor expiry / 410 Gone** → existing self-heal (full re-enumeration) applies inside the scheduled loop.
- **`apply` after a refresh that did not finish (#1752)** → the gather stores the pending cursor page by page, before its changes are in state.db. **Rule: `apply` moves the delta cursor only to the cursor of a refresh that ran to its end** (`refreshed_cursor`, written after the refresh's metadata actions, and not while its deletes are deferred). Otherwise the cursor stays and the next `sync` gets the changes again. `ApplyAfterRefreshTest`, "apply after a refresh killed before its merge does not lose the change", enforces it; if that test is removed or loosened, the rule regresses silently: the change is never delivered again, and an edit of the old file can replace the newer cloud version. This closes the `apply` gap named above.
- **Concurrent triggers — scheduled fire, `sync.run` RPC, and subscription-renewal** → ONE per-profile reconcile in-flight guard governs ALL reconcile triggers (mirroring `RefreshRpcHandler`'s `AtomicReference`). Policy: (a) an in-flight reconcile makes a new trigger **coalesce** — `sync.run` returns/awaits `busy` rather than starting a second pass; a scheduled fire that finds one in-flight is **skipped** to the next interval; (b) an explicit `sync.run` **resets the scheduled timer** (next auto-fire is one interval later); (c) `SubscriptionRenewalScheduler` and the reconcile loop both run on the daemon scope and both can hit the provider's delta endpoint — they must NOT enumerate concurrently: gate renewal behind the same per-profile reconcile lock, or sequence it outside the reconcile critical section. Mount hydration verbs continue concurrently (open-set/cache, not the reconcile transaction) but must not race a delete-apply on the same path — reconcile takes the path lock the apply already uses.
- **Delete-detection false-positive** (delete-detection regression) → the **`maxDeleteAbsolute` safeguard stays in force** as the backstop; a runaway delete batch still trips it rather than destroying data. (This is why the safeguard is never weakened.)
- **A folder renamed in the cloud, with new content below its new name in the same delta (#1758)** → **Rule: the folder's local move runs before anything is created below its target**: folder creates wait for it (`sortReconcileActions`), and a streamed download below the target waits for Pass 2, also when it comes on a later page (`streamableNow`). `FolderRenameWithNewSubfolderTest`, "a folder rename with a new subfolder is followed when the children are delivered", enforces it; if that test is removed or loosened, the rule regresses silently: the move finds its target taken, every retry fails the same way, and the folder stays split over two names. Not covered: a streamed download that comes on an earlier page than the rename, and a move that fails for another reason, after which the creates still run.
- **A new cloud item under the name of a renamed, moved or deleted one, with streaming (#1768)** → **Rule: no transfer is streamed to a path whose row belongs to another cloud item, or below it** (`streamableNow`, `StreamingReconcileBuffer.taken`); it runs in Pass 2, after the local moves. This needs no order of the pages: until the pass has merged its listing, the row still names the old item. Only a file below a folder can land before anything tells that the folder is another one; it is dropped at the end of the listing and fetched again (`StreamingWithdrawals.repeatBelowTaken`). `StreamedOldNameTakenTest` enforces it by comparing each case with the buffered gather, "a new file on an earlier page than the rename crosses no content" and "a file that landed before its new folder is known is fetched again after the move" above all; if they are removed or loosened, the rule regresses silently: the renamed file holds the new file's content and reads as in sync.
- **Reconcile loop on still-broken detection** → mitigated structurally by sequencing delete-detection correctness before reconcile-in-daemon.
- **Ignore-list too broad** → conservative, well-known patterns only; per-profile override; `doctor` surfaces excluded-but-present files so a mistaken exclude is visible.
- **OneDrive delta eventual-consistency** → the recently-written guard prevents the self-inflicted delete; a genuine deletion still propagates within one extra pass.
- **Scheduled interval too aggressive** → default conservative (≥60s), configurable, 0=off; the reconcile is idempotent so overlapping fires are guarded (in-flight guard).

## Testing strategy

- **Default ignore list:** unit tests for the default-exclude matcher (each pattern matches/▷ doesn't over-match); live smoke — create each junk file on both test accounts' mounts, assert it never reaches the provider.
- **Delete-detection correctness:** OneDrive — a test reproducing the upload-then-delta-miss cycle (TRACE-captured), asserting no re-upload churn + the recently-written guard; Internxt — a test that a folder-contents-visible trash is detected as gone while `/files` still lags. Live: trash a file via each provider's web UI, assert detection within one pass.
- **Reconcile-in-daemon:** unit tests for the scheduled loop (fires on interval; in-flight guard coalesces; `sync.run`/`sync.cancel` semantics); `sync` CLI parity tests (flags → RPC params, stdout/exit unchanged); live — delete/rename a file remotely on both test accounts, assert the mount reflects it within one interval with no manual refresh. The 5+5+2 live-smoke target is the backdrop.

## Out of scope (restated)

- Primary profile force-unblock, `maxDeleteAbsolute` changes.
- Tracking-set engine migration.
- `--poll-interval` (superseded by reconcile-in-daemon).
- Persistent delta cursor in the daemon (each pass re-drains; revisit only if interval cost is shown to matter).

## Risks / open questions

- **OneDrive delta root cause** is hypothesised, not confirmed — the fix shape depends on the TRACE investigation; the plan must front-load that diagnosis before committing to the guard-vs-probe fix.
- **Reconcile ↔ mount serialisation** is the highest-risk interaction; the path-lock discipline must be verified against the existing hydration write path.
- **`sync` CLI parity** — migrating every flag to an RPC param without behavioural drift needs a parity test per flag.

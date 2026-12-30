package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.engineKey
import org.krost.unidrive.ScanHeartbeat
import org.krost.unidrive.engine.DuplicateNames
import org.krost.unidrive.engine.NameKey
import org.krost.unidrive.sync.model.*
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

/**
 * UD-240i: lightweight stand-in for `Files.isRegularFile` + `Files.size`
 * that combines both into a single Windows `GetFileAttributesEx` syscall.
 * Returning `null` means "not a regular file" (or stat failed) — the
 * same negative outcome as `!Files.isRegularFile`. Tests inject a
 * counting / synthetic probe; production calls [Reconciler.probeRealFs].
 */
data class LocalFileInfo(
    val size: Long,
)

// A hash is only comparable when both sides have one. A row written before the provider reported a hash (Internxt rows have
// remote_hash = null; archive#464 gave its listing a version token) must not look remotely modified just because the listing now
// carries one: that would re-download every existing file on the first sync after the upgrade. mtime still decides then.
// A folder can carry a newer modified time with no content change: its mtime moves whenever a child is added or removed (the uploads
// of a first sync touch the remote folder after its row was recorded). resolveAction plans nothing for it; against a local delete it is
// a conflict, settled as a delete when nothing live is below it (#713, settleTouchedFolderConflicts). A file turning into a folder, or the reverse, is a change either way.
// Compare a version when an item has no content hash; the first such delivery after a hash-only row is uncertain.
internal fun remoteMetadataChanged(remoteItem: CloudItem, entry: SyncEntry): Boolean =
    remoteItem.isFolder != entry.isFolder ||
        remoteHashChanged(remoteItem.hash, entry.remoteHash) ||
        ((!remoteItem.isFolder && (remoteItem.hash == null || entry.remoteHash == null)) &&
            remoteHashChanged(remoteItem.version, entry.remoteVersion)) ||
        (!remoteItem.isFolder && remoteItem.hash == null && remoteItem.version != null &&
            entry.remoteHash != null && entry.remoteVersion == null) ||
        remoteItem.modified != entry.remoteModified

private fun remoteHashChanged(remote: String?, recorded: String?): Boolean = remote != null && recorded != null && remote != recorded

// #264: the delivered item names the same bytes the row records — equal content hashes when both
// sides carry one, else equal content ids. A remote "modified" that changes no content is a
// metadata-only touch: the bytes a download would fetch are the ones already on disk.
internal fun remoteContentUnchanged(
    remoteItem: CloudItem,
    entry: SyncEntry?,
): Boolean =
    entry != null &&
        ((remoteItem.hash != null && entry.remoteHash != null && remoteItem.hash == entry.remoteHash) ||
            (remoteItem.contentId != null && entry.remoteContentId != null && remoteItem.contentId == entry.remoteContentId))

// The mirror stamps the bare token (SyncEngine.handlePermanentUploadFailure); a mount's `plan_limit: <sentence>` keeps its
// own deadline in the hydration layer's replay and is skipped here like any other refusal. A scheme refusal (#1352) is
// stamped with the same deadline shape and skipped the same way (see [UploadRefusals.isDeadlineToken]).
internal const val PLAN_REFUSAL_TOKEN = org.krost.unidrive.PlanLimitException.REASON
internal const val PLAN_REFUSAL_DELAY_MS = 6L * 60 * 60 * 1000

// A stamped refusal that lifts (plan limit, insecure shard URL) is tied to the refused bytes and expires so a
// change on the server's side is eventually observed.
private fun activeRefusal(db: StateDatabase, root: Path, path: String): Boolean {
    val parts = db.uploadRefusal(path)?.split('|', limit = 4) ?: return false
    if (parts.size != 4 || !UploadRefusals.isDeadlineToken(parts[3])) return false
    val deadline = parts[2].toLongOrNull() ?: return false
    if (System.currentTimeMillis() >= deadline) return false
    val local = safeResolveLocalOrNull(root, path) ?: return false
    return runCatching {
        val attrs = Files.readAttributes(local, BasicFileAttributes::class.java)
        attrs.isRegularFile && attrs.lastModifiedTime().toMillis().toString() == parts[0] && attrs.size().toString() == parts[1]
    }.getOrDefault(false)
}

private fun skipRefusedPending(db: StateDatabase, root: Path, entry: SyncEntry): Boolean {
    val refusal = db.uploadRefusal(entry.path) ?: return false
    if (!refusal.startsWith("${entry.localMtime}|${entry.localSize}|")) return false
    val parts = refusal.split('|', limit = 4)
    return if (parts.size == 4 && UploadRefusals.isDeadlineToken(parts[3])) activeRefusal(db, root, entry.path) else true
}

class Reconciler(
    private val db: StateDatabase,
    private val syncRoot: Path,
    private val defaultPolicy: ConflictPolicy,
    private val conflictOverrides: Map<String, ConflictPolicy> = emptyMap(),
    private val excludePatterns: List<String> = emptyList(),
    // UD-240i: seam for tests + future caching. detectMoves used to call
    // `Files.isRegularFile` + `Files.size` directly inside an O(D × U)
    // double loop — on a 67k-upload first-sync that was ~5M Windows
    // GetFileAttributesEx syscalls. Routing through this probe lets the
    // regression test inject a counting stub and assert the bound, and
    // the algorithm fix groups uploads by size from a single pre-pass.
    private val localFsProbe: (Path) -> LocalFileInfo? = ::probeRealFs,
    // archive#115: XDG-user-dir locale aliasing.  Injectable user-dirs.dirs content
    // (XDG_*_DIR key → basename).  Empty map = rely on the static alias table
    // alone.  SyncEngine wires the real ~/.config/user-dirs.dirs content here
    // at construction time; tests inject synthetic maps so they are host-
    // independent.  Alias resolution happens at the start of each reconcile()
    // / resolveSlice() call using the remote top-level names from that call's
    // remoteChanges argument (canonical name = existing cloud folder).
    private val xdgUserDirsOverrides: Map<String, String> = emptyMap(),
    // archive#532: content-equality for the MODIFIED/MODIFIED branch. The engine wires HashVerifier
    // (hash of the local file, provider algorithm, vs the remote item's hash). Null keeps the
    // plain conflict — a provider without a content hash has nothing to compare.
    // gkrost/unidrive-cli#97: the answer is true (same bytes), false (proven different) or null (cannot tell: no
    // remote hash, no provider algorithm); the both-new branch adopts on null, the both-modified one keeps the conflict.
    private val sameContent: ((localFile: java.nio.file.Path, remoteItem: CloudItem) -> Boolean?)? = null,
    // archive#439: SHA-256 of a local file, compared against a delete row's recorded localHash (archive#396)
    // before a DeleteRemote+Upload pair is converted into a file MoveRemote. Null when the file
    // cannot be read — an unverifiable candidate counts as a mismatch, the safe side.
    private val localHashOf: (java.nio.file.Path) -> String? = {
        try {
            HashVerifier.computeSha256Hex(it)
        } catch (_: java.io.IOException) {
            null
        }
    },
) {
    private val log = LoggerFactory.getLogger(Reconciler::class.java)

    // archive#660: the ignore rules of a mirror, asked wherever [excludePatterns] are: an ignored path is planned like an
    // excluded one (nothing at all). The default ignores nothing. A property rather than a constructor parameter, so
    // the constructor's signature stays as it is (as SyncEngine.conflictClock).
    internal var isIgnored: (path: String, isDir: Boolean) -> Boolean = { _, _ -> false }

    // The paths the last local scan refused (an NFC clash, archive#503): the scan reports no change for them, so the
    // folder walk of keepFoldersHoldingUnsyncedLocalContent asks here. The engine wires the scanner's clash keys, whose
    // set is rebuilt by every scan. The default blocks nothing. A property, as [isIgnored].
    internal var isBlocked: (path: String) -> Boolean = { _ -> false }

    // archive#309: the profile's case policy (NameKey.foldsCase): true when the provider or the local file system folds case,
    // so two paths that differ only in case are one name and a second one is refused; false only for a case-sensitive
    // provider on a case-sensitive file system. The default keeps the guards on. A property, as [isIgnored].
    internal var foldCase: Boolean = true
    internal val ignoredTombstones = IgnoredTombstones() // #743: the tombstones ignored for their id, drained by the engine

    // A directory-only rule (`photos/`, `!keep/`) must see a directory. A tombstone's `isFolder` is a non-null
    // Boolean and is often false when the provider has no folder facet (a deleted tag, a minimal tombstone), so it
    // must not hide a folder row or a directory that is on disk. A file stays a file when none of the three says folder.
    private fun directoryFacet(
        path: String,
        remote: CloudItem?,
        entry: SyncEntry?,
    ): Boolean {
        if (remote?.isFolder == true || entry?.isFolder == true) return true
        val local = safeResolveLocalOrNull(syncRoot, path) ?: return false
        return isDirectoryOnDisk(local)
    }

    // #770: the ignore verdict for a path whose folder facet is not known up front. The rules are asked as a file and as a
    // directory first: when both answers agree (always, with no rules wired or with rules blind to the facet), the
    // facet cannot change the verdict and the disk is not asked. Only a verdict that depends on it pays the stat.
    private fun ignoredWithFacet(
        path: String,
        remote: CloudItem?,
        entry: SyncEntry?,
    ): Boolean {
        if (remote?.isFolder == true || entry?.isFolder == true) return isIgnored(path, true)
        val asFile = isIgnored(path, false)
        if (asFile == isIgnored(path, true)) return asFile
        return isIgnored(path, directoryFacet(path, remote, entry))
    }

    // #770: the disk side of [directoryFacet]; a test substitutes a counting wrapper (as [entryLookup]).
    internal var isDirectoryOnDisk: (java.nio.file.Path) -> Boolean = { Files.isDirectory(it) }

    // archive#316: how resolveSlice reads the rows its page needs. The default asks the state database in
    // bounded chunks of indexed path lookups, so a streamed gather reads the page's and the local
    // changes' rows, not the whole table once per delta page. A test substitutes a counting wrapper.
    internal var entryLookup: (Collection<String>) -> Map<String, SyncEntry> = { paths -> entriesByPathsChunked(db, paths) }

    var lastUnhydratedFolderDeletes: List<String> = emptyList()
        private set

    // Internal so the engine can set the profile's retry count (max_pending_attempts) on it.
    internal val unappliedRemoteChanges =
        UnappliedRemoteChanges(
            db,
            excludePatterns,
            { path, isDir -> isIgnored(path, isDir) },
            { policyForPath(it) },
            { isAbsentLocally(it) },
        )

    fun reconcile(
        remoteChanges: Map<String, CloudItem>,
        localChanges: Map<String, ChangeState>,
        // UD-240g: defaulted so existing callers (tests, anything pre-UD-240g)
        // stay source-compatible. SyncEngine wires the live reporter through
        // so the CLI and IPC clients see reconcile-phase movement.
        reporter: ProgressReporter = ProgressReporter.Silent,
        // UD-901a: syncPath filter must reach the recovery loops below — they
        // iterate `db.getAllEntries()` directly, NOT the already-scope-filtered
        // remoteChanges/localChanges. Without this parameter a `--sync-path
        // /foo` invocation would still resurrect every pending-upload row in
        // the DB regardless of its path. Confirmed live 2026-05-03: 107k
        // unrelated orphans surfaced when the user asked for ~106 in-scope
        // changes.
        syncPaths: List<String> = emptyList(),
        // archive#160: when true, a hydrated row whose local file is absent is planned
        // as a re-download instead of DeleteRemote. Only safe in download-only
        // mode — in bidirectional mode a locally-deleted hydrated file is a
        // legitimate user delete that must propagate to remote.
        downloadOnly: Boolean = false,
        // archive#200(b): when false, the remote enumeration that produced [remoteChanges]
        // was incomplete, so a local-present/remote-absent path may be an
        // un-enumerated subtree rather than a genuinely-new file. Defer new-local
        // creates (Upload/CreateRemoteFolder) until a complete enumeration confirms
        // remote-absence — mirror of the delete-side "reap only on complete".
        enumerationComplete: Boolean = true,
    ): List<SyncAction> {
        // UD-240g: bookend the reconcile pass with log breadcrumbs. Before this, the phase between `Delta: N items, hasMore=false` (gatherRemoteChanges)
        // and `reporter.onActionCount` (post-reconcile) emitted ZERO log lines —
        // a 67k-local + 19k-remote first-sync looked like a hang for many seconds
        // while ~86k single-row SELECTs ran. The duration line at exit gives
        // operators a baseline to spot future regressions.
        val reconcileStart = System.currentTimeMillis()
        log.info("Reconcile started: {} remote, {} local", remoteChanges.size, localChanges.size)
        if (nothingToPlan(db, remoteChanges, localChanges)) return idlePlan(log, reporter, reconcileStart).also { lastUnhydratedFolderDeletes = emptyList() }

        // UD-240g: bulk-load DB entries once at the top of reconcile and route every
        // subsequent lookup through in-memory maps. The pre-fix path issued one
        // db.getEntry(path) per (remote ∪ local) path PLUS two full-table scans PLUS
        // per-action lookups in detectMoves / detectRemoteRenames — ~86k single-row
        // SELECTs on a 67k-local + 19k-remote first-sync. SQLite's per-statement
        // overhead on Windows dominated wall time; the silent reconcile pass that
        // motivated this ticket was 90% I/O syscalls, not query plan.
        //
        // Un-trash pre-pass. A delta-reported alive item whose `remote_id`
        // matches a TRASHED row flips status back to EXISTS — the reconciler
        // then treats it as either a re-download (local copy gone) or a
        // no-op (local copy present and hash matches cloud). Local-modified-
        // while-TRASHED is explicitly out of scope (v1 last-write-wins).
        //
        // Done BEFORE loading alive entries so the main loop sees the row as
        // alive and doesn't double-process. `resurrectedPaths` tracks the cloud paths so the main loop
        // skips them after we've already emitted (or deliberately not emitted) the right action;
        // `resurrectedFromPaths` tracks the rows' stored paths so the recovery loops skip them (#1350).
        // archive#115: alias context for transparent locale-alias adoption. The action
        // `path` stays real-local everywhere; the canonical remote path is
        // carried out-of-band via SyncAction.remoteTarget. Remote-delta keys
        // (canonical) are reverse-mapped into the real-local namespace so they
        // pair with the alias-named local row / on-disk folder. Built before the
        // un-trash pre-pass so resurrected paths are already real-local-keyed
        // and the main loop's `path in resurrectedPaths` skip matches.
        val alias = buildAliasContext(remoteChanges)

        // Reverse-map remote-delta keys (canonical) into the real-local
        // namespace so the main loop reconciles against the alias-named local
        // folder. Identity when no alias is active.
        val remoteChangesLocal =
            if (alias.isEmpty) remoteChanges
            else remoteChanges.entries.associate { (k, v) -> alias.remoteToLocal(k) to v }

        val trashedByRemoteId = db.recovery.trashedEntries().mapNotNull { e -> e.remoteId?.let { it to e } }.toMap()
        val resurrectedPaths = mutableSetOf<String>()
        val resurrectedFromPaths = mutableSetOf<String>()
        val resurrectedActions = mutableListOf<SyncAction>()
        if (trashedByRemoteId.isNotEmpty()) {
            for ((path, item) in remoteChangesLocal) {
                if (item.deleted) continue
                trashedByRemoteId[item.id] ?: continue
                // Check local presence at the cloud's CURRENT path (the
                // trashed row's stored path may differ in a rename-during-
                // trash edge case; v1 is last-write-wins so the cloud path
                // wins). Folders never need re-download — the metadata flip
                // is enough. `path` here is real-local (reverse-mapped), so
                // resolveLocal lands on the alias-named on-disk folder.
                // archive#526: an unresolvable local name plans the download; its apply quarantines
                // the row (archive#230) instead of aborting the resurrection pass.
                val localPath = safeResolveLocalOrNull(syncRoot, path)
                val needsRefill = !item.isFolder && (localPath == null || !Files.isRegularFile(localPath))
                // #448: a refill that does not run this pass must not leave a hydrated row with no file — the next
                // pass would read it as a local delete and trash the restored file again. Unhydrated, it is re-planned.
                if (!db.setStatusExists(item.id, unhydrate = needsRefill)) continue
                resurrectedPaths.add(path)
                trashedByRemoteId[item.id]?.let { resurrectedFromPaths.add(it.path) }
                if (needsRefill) resurrectedActions.add(SyncAction.DownloadContent(path, item))
                // Local copy present + hash matches → no-op (main loop's
                // UNCHANGED+UNCHANGED branch handles the absence of action).
            }
        }

        // entriesByCaseKey replaces db.getEntryCaseInsensitive (SQLite COLLATE NOCASE
        // is ASCII-only; lowercase(Locale.ROOT) folds Unicode too — a slight
        // behavioural improvement on case-insensitive filesystems with non-ASCII
        // names, fully covered by existing case-collision tests with ASCII paths).
        // archive#309: keyed by caseKey, so with a case-sensitive provider on a case-sensitive
        // file system (foldCase false) no two paths share a key and the guards stay off.
        val allDbEntries = db.getAllEntries()
        val entryByPath = allDbEntries.associateBy { it.path }
        val entriesByCaseKey = allDbEntries.groupBy { caseKey(it.path) }
        val caseCollisionKeys = entriesByCaseKey.filterValues { entries -> entries.size > 1 }.keys
        val entryByRemoteId = allDbEntries.mapNotNull { e -> e.remoteId?.let { it to e } }.toMap()

        val actions = mutableListOf<SyncAction>()
        actions.addAll(resurrectedActions)

        val allPaths =
            (remoteChangesLocal.keys + localChanges.keys)
                .filter { path -> excludePatterns.none { pattern -> matchesGlob(path, pattern) } }
                .filterNot { path -> ignoredWithFacet(path, remoteChangesLocal[path], entryByPath[path]) }
        val pinRules = db.getPinRules()

        // UD-240g: heartbeat into reporter every 5k items / 10s during the main
        // path walk (mirrors LocalScanner / SyncEngine.gatherRemoteChanges). The
        // bulk-load above made reconcile fast enough that on small drives the
        // heartbeat may never fire — that's fine; the bookend `total` event
        // below still tells the reporter the phase happened.
        val totalPaths = allPaths.size
        reporter.onReconcileProgress(0, totalPaths)
        val heartbeat = ScanHeartbeat({ count -> reporter.onReconcileProgress(count, totalPaths) })
        var processed = 0

        for (path in allPaths) {
            // Skip paths the un-trash pre-pass already handled; otherwise a
            // LocalScanner-reported NEW (file present, was not in alive view
            // pre-flip) would trip the "Local only changes" branch and emit
            // an Upload for an already-synced file.
            if (path in resurrectedPaths) continue
            val remoteItem = remoteChangesLocal[path]
            val localState = localChanges[path] ?: ChangeState.UNCHANGED
            val entry = entryByPath[path]

            val remoteState =
                when {
                    remoteItem == null || ignoredTombstones.ignores(path, remoteItem, entry) -> ChangeState.UNCHANGED
                    remoteItem.deleted -> ChangeState.DELETED
                    entry == null -> ChangeState.NEW
                    // UD-209b: a UD-901 pending-upload row (remoteId=null, no remote
                    // metadata yet) is not a "remote-modified" signal — the remote side
                    // hasn't been observed before. Treat as remote-NEW so the "both new"
                    // branch can adopt-or-download instead of falling through to the
                    // unhandled (NEW, MODIFIED) case and silently dropping the action.
                    entry.remoteId == null && entry.remoteHash == null -> ChangeState.NEW
                    remoteMetadataChanged(remoteItem, entry) -> ChangeState.MODIFIED
                    else -> ChangeState.UNCHANGED
                }

            // Skip if nothing changed on either side
            if (remoteState == ChangeState.UNCHANGED && localState == ChangeState.UNCHANGED) continue
            if (remoteState == ChangeState.UNCHANGED && localState == ChangeState.MODIFIED && activeRefusal(db, syncRoot, path)) continue

            val action = resolveAction(path, localState, remoteState, remoteItem, entry, pinRules, alias, downloadOnly)
            if (action != null) actions.addAll(withDeleteOfOtherKind(action, localState, remoteState, entry) { Files.isDirectory(resolveLocal(path)) })
            processed++
            heartbeat.tick(processed)
        }
        reporter.onReconcileProgress(totalPaths, totalPaths)

        val renamedInCase = pairCaseOnlyRenames(actions, remoteChangesLocal, localChanges, entriesByCaseKey, alias)
        refuseCaseTwins(actions, remoteChangesLocal, localChanges, entryByPath, entriesByCaseKey, renamedInCase)

        // UD-225: previously-failed downloads leave DB entries with isHydrated=false + 0-byte
        // local stubs. Reconciler's UNCHANGED+UNCHANGED skip (line 41) would silently drop
        // them on the next sync, and if the cursor gets promoted in between they are orphaned.
        // Before action sort, synthesise a DownloadContent for any such entry that no action
        // already covers.
        val coveredPaths = actions.mapTo(mutableSetOf()) { it.path }
        // A case-only move covers the new names below a renamed folder too: their pending-upload rows are no orphans.
        coveredPaths.addAll(renamedInCase)
        coveredPaths.addAll(resurrectedFromPaths)
        // UD-901b: snapshot action count before the recovery loops so the post-pass below
        // can identify exactly which actions came from recovery and walk their ancestor
        // chains for missing-parent CreateRemoteFolder synthesis.
        val recoveryStartIdx = actions.size
        for (entry in allDbEntries) {
            if (entry.isFolder || entry.isHydrated) continue
            if (entry.remoteSize <= 0) continue
            if (entry.path in coveredPaths) continue
            if (excludePatterns.any { matchesGlob(entry.path, it) } || isIgnored(entry.path, false)) continue
            // UD-901a: respect syncPath scope; orphans outside the user's requested
            // subtree must NOT be silently surfaced.
            if (!SyncScope.contains(entry.path, syncPaths)) continue
            // Permanent-failure quarantine: skip rows whose last download
            // returned a stable 404 ("Bucket entry … not found"). Without
            // this guard, UD-225 recovery re-emits a DownloadContent every
            // pass and the engine burns cycles retrying the same dead
            // identifier (live evidence: 1,248 retries over 8h). The flag
            // clears automatically when a fresh delta event re-reports the
            // same remote_id via SyncEngine.updateRemoteEntries.
            if (entry.downloadQuarantined) continue
            // archive#115: the entry's canonical remote path is `remotePath ?: path`;
            // the delta is keyed there. The DownloadContent `path` stays real-
            // local (entry.path) so the bytes land in the alias-named folder.
            val effectiveRemote = entry.remotePath ?: entry.path
            // archive#403: a twin's row shares the effective remote path with the item that holds the name: never the
            // other twin's bytes into this row.
            val remoteItem =
                remoteChanges[DuplicateNames.keyOf(entry.path, entry.remotePath) ?: PathNormalizer.nfc(effectiveRemote)]
                    ?.takeIf { entry.remoteId == null || it.id == entry.remoteId } ?: CloudItem(
                    id = entry.remoteId ?: "",
                    name = entry.path.substringAfterLast('/'),
                    path = effectiveRemote,
                    size = entry.remoteSize,
                    isFolder = false,
                    modified = entry.remoteModified,
                    created = null,
                    hash = entry.remoteHash,
                    mimeType = null,
                    version = entry.remoteVersion,
                )
            actions.add(SyncAction.DownloadContent(entry.path, remoteItem))
        }

        // UD-901: previously-interrupted uploads leave DB entries with remoteId=null and
        // isHydrated=true (LocalScanner's pending-upload placeholder). On the first scan the
        // path also fires ChangeState.NEW so resolveAction emits Upload. On subsequent scans,
        // the file exists with no mtime/size delta — scanner reports nothing, the
        // UNCHANGED+UNCHANGED skip drops the path, and the upload never retries. Synthesise
        // an Upload here so the next sync cycle picks up where the last one left off. Mirrors
        // the UD-225 download-recovery loop above.
        for (entry in allDbEntries) {
            if (entry.isFolder) continue
            // archive#136: the whole UD-901 predicate, not halves — a sparse
            // partial-download row (remoteId == null, isHydrated == false) has no
            // real bytes to upload and belongs to the download-recovery lane above.
            if (!entry.isPendingUpload) continue
            if (entry.path in coveredPaths) continue
            if (skipRefusedPending(db, syncRoot, entry)) continue
            if (excludePatterns.any { matchesGlob(entry.path, it) } || isIgnored(entry.path, false)) continue
            // UD-901a: same scope guard as the UD-225 loop above.
            if (!SyncScope.contains(entry.path, syncPaths)) continue
            // archive#526: an unresolvable name must not abort the recovery loop — skip the row.
            val localPath = safeResolveLocalOrNull(syncRoot, entry.path) ?: continue
            if (!Files.isRegularFile(localPath)) continue
            if (caseKey(entry.path) in caseCollisionKeys) {
                actions.add(SyncAction.Conflict(entry.path, ChangeState.NEW, ChangeState.UNCHANGED, null, policyForPath(entry.path)))
                continue
            }
            // archive#115: preserve any persisted canonical remote path as remoteTarget
            // so the retry uploads to the same canonical the row was keyed at.
            actions.add(SyncAction.Upload(entry.path, remoteTarget = entry.remotePath))
        }

        // UD-901b: orphan recovery emits Upload (and DownloadContent) for files
        // whose parent folder may not exist on remote — when a previous sync
        // was killed before its CreateRemoteFolder ran. Without parent-folder
        // synthesis here, every retry fails identically with "Folder not
        // found" and the orphan stays in DB forever.
        //
        // Strategy: for each recovery-emitted action, walk its ancestor path
        // chain. Emit CreateRemoteFolder for any ancestor that is neither
        // already in the action set nor known to exist on remote (via an
        // entryByPath row with non-null remoteId). Internxt's createFolder
        // handles 409-conflict gracefully (UD-317), so emitting a folder
        // create that turns out to already exist is a cheap no-op rather
        // than a hard failure — we err on the side of emitting.
        //
        // Sort the synthesised mkdirs by depth so Pass 1's sequential apply
        // creates parents before children inside the same prefix family.
        // sortReconcileActions() at exit will re-sort by priority + slash count
        // anyway, but the explicit ordering here keeps the behaviour
        // testable without depending on sortReconcileActions's internals.
        val recoveryEmitted = actions.subList(recoveryStartIdx, actions.size).toList()
        if (recoveryEmitted.isNotEmpty()) {
            val ancestorsToCreate = mutableSetOf<String>()
            for (action in recoveryEmitted) {
                val parts = action.path.removePrefix("/").split('/')
                if (parts.size <= 1) continue // top-level item, no parent to create
                for (i in 1 until parts.size) {
                    val ancestor = "/" + parts.take(i).joinToString("/")
                    if (ancestor in coveredPaths) continue
                    if (ancestor in ancestorsToCreate) continue
                    val existing = entryByPath[ancestor]
                    if (existing != null && existing.remoteId != null) continue
                    ancestorsToCreate.add(ancestor)
                }
            }
            for (ancestor in ancestorsToCreate.sortedBy { it.count { c -> c == '/' } }) {
                actions.add(SyncAction.CreateRemoteFolder(ancestor, remoteTarget = aliasTarget(alias, ancestor)))
                coveredPaths.add(ancestor)
            }
        }

        unappliedRemoteChanges.replan(actions, remoteChanges, syncPaths, alias.remoteToLocal, ::renamedContentChanged) { aliasTarget(alias, it) }
        dropDownloadsOntoLocalCaseTwins(actions, localChanges)
        settleTouchedFolderConflicts(actions, remoteChangesLocal, entryByPath)
        detectMoves(actions, entryByPath, alias)
        detectRemoteRenames(actions, remoteChanges, entryByRemoteId, localChanges, alias, resurrectedPaths)
        lastUnhydratedFolderDeletes = dropUnhydratedFolderDeletes(actions, entryByPath)
        keepFoldersHoldingChangedRemoteChildren(actions, entryByPath)
        keepFoldersHoldingUntrackedRemoteContent(actions, remoteChangesLocal, entryByPath)
        dropScopedAncestorRemoteDeletes(actions, syncPaths)
        deferIncompleteRemoteCreatesIn(actions, localChanges, enumerationComplete)
        keepFoldersHoldingUnsyncedLocalContent(actions, localChanges, allDbEntries, alias)
        retargetBelowTwinFolders(actions, allDbEntries)

        val sorted = sortReconcileActions(actions)
        log.info(
            "Reconcile complete: {} actions in {}ms",
            sorted.size,
            System.currentTimeMillis() - reconcileStart,
        )
        return sorted
    }

    /** archive#115: the real-local path of the remote [path] under the XDG alias context of [stable]. */
    fun remoteToLocal(path: String, stable: Set<String>): String = buildAliasContext(emptyMap(), stable).remoteToLocal(path)

    /**
     * Streaming reconciliation entry point — per-page slice.
     *
     * Runs only the main resolution loop (the `for (path in allPaths)` body
     * from [reconcile]) on the page's remote items, each paired with its
     * local state. Returns raw page actions without recovery-loop synthesis,
     * case-collision detection, move detection, or final sort — those run
     * once at scan-end via [finalizeStreaming] against the union of all
     * page actions plus the deferred-bucket flush.
     *
     * Why not call [reconcile] per page: the recovery loops would emit
     * duplicate actions for every pending row on every page, and move
     * detection looks across the full action set (per-page detection
     * misses cross-page moves and double-counts intra-page ones).
     *
     * Local changes scope: pass the FULL local map (LocalScanner runs to
     * completion before streaming starts per spec §1 decision 1). The
     * slice resolves only `pageRemote.keys`, each against its local state.
     * A local change no page carries is resolved once at scan-end by
     * [finalizeStreaming] ([resolveLocalOnly]): a page that does not mention
     * a path says nothing about its remote state.
     */
    fun resolveSlice(
        pageRemote: Map<String, CloudItem>,
        localChanges: Map<String, ChangeState>,
        syncPaths: List<String> = emptyList(),
        // archive#115 streaming fix: stable set of ALL remote top-level folder names known
        // across all pages, supplied by the streaming gather before any slice fires.
        // When null (single-shot reconcile or test call without the argument), the
        // alias context falls back to deriving top-level names from pageRemote alone
        // — which is the pre-fix behaviour and is correct for non-streaming callers.
        stableRemoteTopLevelNames: Set<String>? = null,
        // archive#160: mirror of the same flag on reconcile() — re-download hydrated rows
        // whose local file is absent instead of emitting DeleteRemote.
        downloadOnly: Boolean = false,
        // Remote id of the content a streamed download already dispatched at a path this gather. Its row and
        // file are written when the transfer ends, so a tombstone of that id must not read "no row, nothing on
        // disk" as an applied delete: the download lands afterwards and would stay.
        landedRemoteId: (String) -> String? = { null },
    ): List<SyncAction> {
        // archive#115: alias context, using the stable full-scan top-level set when
        // provided by the streaming gather. Action paths stay real-local; the
        // canonical remote path is carried out-of-band via remoteTarget.
        val alias = buildAliasContext(pageRemote, stableRemoteTopLevelNames)
        // Reverse-map this page's remote-delta keys (canonical) into the
        // real-local namespace so they pair with the alias-named local row.
        val pageRemoteLocal =
            if (alias.isEmpty) pageRemote
            else pageRemote.entries.associate { (k, v) -> alias.remoteToLocal(k) to v }

        return resolvePaths(pageRemoteLocal, pageRemoteLocal.keys, localChanges, syncPaths, alias, downloadOnly, landedRemoteId)
    }

    // Local changes no page carried, resolved once as "remote unchanged" (like [reconcile]) after all pages are in.
    private fun resolveLocalOnly(
        alias: AliasContext,
        carried: Set<String>,
        fullLocal: Map<String, ChangeState>,
        syncPaths: List<String>,
        downloadOnly: Boolean,
    ): List<SyncAction> {
        val localOnly = fullLocal.filterKeys { it !in carried }
        if (localOnly.isEmpty()) return emptyList()
        return resolvePaths(emptyMap(), localOnly.keys, localOnly, syncPaths, alias, downloadOnly) { null }
    }

    private fun resolvePaths(
        pageRemoteLocal: Map<String, CloudItem>,
        paths: Set<String>,
        localChanges: Map<String, ChangeState>,
        syncPaths: List<String>,
        alias: AliasContext,
        downloadOnly: Boolean,
        landedRemoteId: (String) -> String?,
    ): List<SyncAction> {
        val pinRules = db.getPinRules()
        val actions = mutableListOf<SyncAction>()
        // The row is read before the ignore filter: a directory-only rule needs the folder facet, and a
        // tombstone on this page must not decide that before the row (or a local directory) is consulted.
        val candidates = paths.filter { path -> excludePatterns.none { matchesGlob(path, it) } && SyncScope.contains(path, syncPaths) }
        // archive#316: the loop below looks up exactly the paths this slice asks about, so read only those rows. The batch
        // lookup can return an NFC row under an NFD caller key when both spellings occur in this slice; key by the
        // stored spelling, as the old whole-table map did, and keep only paths this slice asks about.
        val requestedPaths = candidates.toHashSet()
        val entryByPath = entryLookup(candidates).values.filter { it.path in requestedPaths }.associateBy { it.path }
        val allPaths =
            candidates.filterNot { path -> ignoredWithFacet(path, pageRemoteLocal[path], entryByPath[path]) }

        for (path in allPaths) {
            val remoteItem = pageRemoteLocal[path]
            val localState = localChanges[path] ?: ChangeState.UNCHANGED
            val entry = entryByPath[path]

            val remoteState =
                when {
                    remoteItem == null || ignoredTombstones.ignores(path, remoteItem, entry) -> ChangeState.UNCHANGED
                    remoteItem.deleted -> ChangeState.DELETED
                    entry == null -> ChangeState.NEW
                    entry.remoteId == null && entry.remoteHash == null -> ChangeState.NEW
                    remoteMetadataChanged(remoteItem, entry) -> ChangeState.MODIFIED
                    else -> ChangeState.UNCHANGED
                }

            if (remoteState == ChangeState.UNCHANGED && localState == ChangeState.UNCHANGED) continue
            if (remoteState == ChangeState.UNCHANGED && localState == ChangeState.MODIFIED && activeRefusal(db, syncRoot, path)) continue
            val action = resolveAction(path, localState, remoteState, remoteItem, entry, pinRules, alias, downloadOnly)
            if (action != null) {
                actions.addAll(withDeleteOfOtherKind(action, localState, remoteState, entry) { Files.isDirectory(resolveLocal(path)) })
            } else if (remoteItem != null && deleteOfInFlightDownload(path, localState, remoteState, entry, remoteItem, landedRemoteId)) {
                // "No row, nothing on disk" is read as an applied delete, but this id's download is dispatched
                // and writes its row and file when it ends: the delete has to remove what lands.
                actions.add(SyncAction.DeleteLocal(path, remoteId = remoteItem.id))
            }
        }
        detectSliceRenames(actions, pageRemoteLocal, localChanges, alias)
        // archive#309: a streamed download starts before the scan ends, so a case twin's download is held back here already.
        dropDownloadsOntoLocalCaseTwins(actions, localChanges)
        dropStreamedDownloadsOntoCaseTwinsOnDisk(actions, entryByPath)
        return actions
    }

    /**
     * gkrost/unidrive-cli#845: a streamed slice's download is dispatched before the scan ends, so the rename of a tracked
     * item must turn into a move here, not at scan-end ([finalizeStreaming]): by then the bytes are fetched anew at the new
     * path, the old path's file has no row, and the next pass uploads it as a new file. The pairing is by remote id (one
     * batched read for the slice's downloads and placeholders), so a rename with an edit is a move too; its download
     * waits for the move ([streamableNow]).
     */
    private fun detectSliceRenames(
        actions: MutableList<SyncAction>,
        pageRemoteLocal: Map<String, CloudItem>,
        localChanges: Map<String, ChangeState>,
        alias: AliasContext,
    ) {
        val planned = HashMap<String, CloudItem>()
        for (action in actions) {
            val item =
                when (action) {
                    is SyncAction.DownloadContent -> action.remoteItem
                    is SyncAction.CreatePlaceholder -> action.remoteItem
                    else -> null
                }
            if (item != null && item.id.isNotEmpty()) planned[item.id] = item
        }
        if (planned.isEmpty()) return
        val entries = db.getEntriesByRemoteIds(planned.keys)
        if (entries.isEmpty()) return
        val remoteChanges = if (alias.isEmpty) pageRemoteLocal else pageRemoteLocal.entries.associate { (k, v) -> alias.localToRemote(k) to v }
        detectRemoteRenames(actions, remoteChanges, entries, localChanges, alias)
    }

    /**
     * Streaming reconciliation entry point — scan-end finalization.
     *
     * Takes the union of [streamedActions] (safe-now + deferred drained
     * from [StreamingReconcileBuffer]) plus the accumulated [fullRemote]
     * map and runs the recovery loops, case-collision detection, move
     * detection, and final sort. Mirrors the bookkeeping at the bottom
     * of [reconcile] without re-running the main path loop (that's
     * already been done per page in [resolveSlice]).
     *
     * Recovery loops iterate `db.getAllEntries()` once here, as [reconcile] does. The `coveredPaths` set absorbs
     * everything [resolveSlice] already emitted so the synthesis only fires for genuinely-uncovered orphans.
     */
    fun finalizeStreaming(
        streamedActions: List<SyncAction>,
        fullRemote: Map<String, CloudItem>,
        fullLocal: Map<String, ChangeState>,
        syncPaths: List<String> = emptyList(),
        // archive#160: mirror of the same flag on reconcile(); the local-only paths resolved here use it.
        downloadOnly: Boolean = false,
        // archive#200(b): mirror of the same flag on reconcile() — defer new-local creates
        // when the (cross-page) enumeration that produced fullRemote was incomplete.
        enumerationComplete: Boolean = true,
        // archive#115: the stable top-level names the pages used; the local-only paths are alias-mapped with the same set.
        stableRemoteTopLevelNames: Set<String>? = null,
    ): List<SyncAction> {
        if (streamedActions.isEmpty() && nothingToPlan(db, fullRemote, fullLocal)) return emptyList<SyncAction>().also { lastUnhydratedFolderDeletes = emptyList() }
        val allDbEntries = db.getAllEntries()
        val entryByPath = allDbEntries.associateBy { it.path }
        val entriesByCaseKey = allDbEntries.groupBy { caseKey(it.path) }
        val caseCollisionKeys = entriesByCaseKey.filterValues { entries -> entries.size > 1 }.keys
        val entryByRemoteId = allDbEntries.mapNotNull { e -> e.remoteId?.let { it to e } }.toMap()

        // archive#115: alias context, the stable set the pages used: action paths stay real-local, remoteTarget carries the canonical one.
        val alias = buildAliasContext(fullRemote, stableRemoteTopLevelNames)
        // fullLocal is real-local-keyed; the remote keys are reverse-mapped like reconcile does.
        val fullRemoteLocal =
            if (alias.isEmpty) fullRemote else fullRemote.entries.associate { (k, v) -> alias.remoteToLocal(k) to v }
        val actions = asBufferedPlan(streamedActions + resolveLocalOnly(alias, fullRemoteLocal.keys + movedAwayWithLocalEdit(streamedActions, fullLocal, entryByRemoteId, ::renamedContentChanged), fullLocal, syncPaths, downloadOnly))
        val coveredPaths = actions.mapTo(mutableSetOf()) { it.path }

        // Case-collision detection on new local files — see [reconcile] for rationale.
        val renamedInCase = pairCaseOnlyRenames(actions, fullRemoteLocal, fullLocal, entriesByCaseKey, alias)
        refuseCaseTwins(actions, fullRemoteLocal, fullLocal, entryByPath, entriesByCaseKey, renamedInCase)
        // The move covers the new name: its pending-upload row is no orphan for the recovery below to refuse.
        coveredPaths.addAll(renamedInCase)
        val recoveryStartIdx = actions.size
        // UD-225 recovery — unhydrated DB rows surfacing as orphan downloads; a quarantined row waits for a changed delivery (#1426).
        for (entry in allDbEntries) {
            if (entry.isFolder || entry.isHydrated || entry.downloadQuarantined) continue
            if (entry.remoteSize <= 0) continue
            if (entry.path in coveredPaths) continue
            if (excludePatterns.any { matchesGlob(entry.path, it) } || isIgnored(entry.path, false)) continue
            if (!SyncScope.contains(entry.path, syncPaths)) continue
            // archive#115: delta keyed at the canonical remote path; DownloadContent
            // path stays real-local so bytes land in the alias-named folder.
            val effectiveRemote = entry.remotePath ?: entry.path
            // archive#403: see the same loop in reconcile().
            val remoteItem =
                fullRemote[DuplicateNames.keyOf(entry.path, entry.remotePath) ?: PathNormalizer.nfc(effectiveRemote)]
                    ?.takeIf { entry.remoteId == null || it.id == entry.remoteId } ?: CloudItem(
                    id = entry.remoteId ?: "",
                    name = entry.path.substringAfterLast('/'),
                    path = effectiveRemote,
                    size = entry.remoteSize,
                    isFolder = false,
                    modified = entry.remoteModified,
                    created = null,
                    hash = entry.remoteHash,
                    mimeType = null,
                    version = entry.remoteVersion,
                )
            actions.add(SyncAction.DownloadContent(entry.path, remoteItem))
        }

        // UD-901 recovery — pending-upload DB rows.
        for (entry in allDbEntries) {
            if (entry.isFolder) continue
            // archive#136: whole predicate, not halves (sparse partial-download rows have
            // no bytes to upload — see the first UD-901 loop).
            if (!entry.isPendingUpload) continue
            if (entry.path in coveredPaths) continue
            if (skipRefusedPending(db, syncRoot, entry)) continue
            if (excludePatterns.any { matchesGlob(entry.path, it) } || isIgnored(entry.path, false)) continue
            if (!SyncScope.contains(entry.path, syncPaths)) continue
            // archive#526: an unresolvable name must not abort the recovery loop — skip the row.
            val localPath = safeResolveLocalOrNull(syncRoot, entry.path) ?: continue
            if (!Files.isRegularFile(localPath)) continue
            if (caseKey(entry.path) in caseCollisionKeys) {
                actions.add(SyncAction.Conflict(entry.path, ChangeState.NEW, ChangeState.UNCHANGED, null, policyForPath(entry.path)))
                continue
            }
            // archive#115: preserve persisted canonical remote path as remoteTarget.
            actions.add(SyncAction.Upload(entry.path, remoteTarget = entry.remotePath))
        }

        // UD-901b — synthesize missing-parent CreateRemoteFolder for recovery-emitted actions.
        val recoveryEmitted = actions.subList(recoveryStartIdx, actions.size).toList()
        if (recoveryEmitted.isNotEmpty()) {
            val ancestorsToCreate = mutableSetOf<String>()
            for (action in recoveryEmitted) {
                val parts = action.path.removePrefix("/").split('/')
                if (parts.size <= 1) continue
                for (i in 1 until parts.size) {
                    val ancestor = "/" + parts.take(i).joinToString("/")
                    if (ancestor in coveredPaths) continue
                    if (ancestor in ancestorsToCreate) continue
                    val existing = entryByPath[ancestor]
                    if (existing != null && existing.remoteId != null) continue
                    ancestorsToCreate.add(ancestor)
                }
            }
            for (ancestor in ancestorsToCreate.sortedBy { it.count { c -> c == '/' } }) {
                actions.add(SyncAction.CreateRemoteFolder(ancestor, remoteTarget = aliasTarget(alias, ancestor)))
                coveredPaths.add(ancestor)
            }
        }

        unappliedRemoteChanges.replan(actions, fullRemote, syncPaths, alias.remoteToLocal, ::renamedContentChanged) { aliasTarget(alias, it) }
        // Cross-page move detection runs here on the combined action set — per-page detection would miss renames that span page boundaries.
        dropDownloadsOntoLocalCaseTwins(actions, fullLocal)
        settleTouchedFolderConflicts(actions, fullRemoteLocal, entryByPath)
        detectMoves(actions, entryByPath, alias)
        detectRemoteRenames(actions, fullRemote, entryByRemoteId, fullLocal, alias)
        lastUnhydratedFolderDeletes = dropUnhydratedFolderDeletes(actions, entryByPath)
        keepFoldersHoldingChangedRemoteChildren(actions, entryByPath)
        keepFoldersHoldingUntrackedRemoteContent(actions, fullRemoteLocal, entryByPath)
        dropScopedAncestorRemoteDeletes(actions, syncPaths)
        deferIncompleteRemoteCreatesIn(actions, fullLocal, enumerationComplete)
        keepFoldersHoldingUnsyncedLocalContent(actions, fullLocal, allDbEntries, alias)
        retargetBelowTwinFolders(actions, allDbEntries)

        return sortReconcileActions(actions)
    }

    // archive#309: the key two paths are compared by: folded where the case policy folds ([foldCase]), so only then do two
    // paths that differ only in case share one.
    private fun caseKey(path: String): String = NameKey.of(path, foldCase)

    // archive#309: a local case-only rename of a tracked name is one remote move, planned before the case guard refuses it
    // ([LocalCaseOnlyRenames]). Returns the new paths the moves cover.
    private fun pairCaseOnlyRenames(
        actions: MutableList<SyncAction>,
        remoteByLocalPath: Map<String, CloudItem>,
        localChanges: Map<String, ChangeState>,
        entriesByCaseKey: Map<String, List<SyncEntry>>,
        alias: AliasContext,
    ): Set<String> {
        if (!foldCase) return emptySet()
        return LocalCaseOnlyRenames(
            syncRoot = syncRoot,
            caseKey = ::caseKey,
            holdsRowBytes = { row, path, hashes ->
                localFsProbe(resolveLocal(path))?.size == row.localSize && movesVerifiedBytes(row, path, hashes)
            },
            remoteChanged = ::remoteMetadataChanged,
        ).plan(actions, remoteByLocalPath, localChanges, entriesByCaseKey) { aliasTarget(alias, it) }
    }

    // archive#309: the case twins the plan refuses, where the case policy folds (on a case-sensitive provider and file system
    // every key is the path itself and nothing collides). Each refusal is a Conflict with no remote item (local NEW,
    // remote unchanged), which the apply never transfers (RefusedCaseCollisionTest):
    // - a local NEW path whose name a tracked row holds in another case;
    // - two local NEW paths that differ only in case;
    // - a local NEW file and a remote NEW file that differ only in case, neither tracked: two devices created one name in
    //   two cases. The download would land on the local bytes (one file on a folding disk) and the upload on the remote
    //   item (one item at a folding provider), so neither is planned; adopting on equal content is not attempted.
    private fun refuseCaseTwins(
        actions: MutableList<SyncAction>,
        remoteByLocalPath: Map<String, CloudItem>,
        localChanges: Map<String, ChangeState>,
        entryByPath: Map<String, SyncEntry>,
        entriesByCaseKey: Map<String, List<SyncEntry>>,
        // The new names [pairCaseOnlyRenames] planned as a move of the tracked row: not a twin, the same file renamed.
        renamedInCase: Set<String>,
    ) {
        if (!foldCase) return
        val newLocalPaths = localChanges.filterValues { it == ChangeState.NEW }.keys.filter { it !in renamedInCase }
        for (path in newLocalPaths) {
            // Any other row of the key, not one picked by the order of the table: the new file's own pending-upload row
            // shares the key with the tracked row it collides with.
            if (entriesByCaseKey[caseKey(path)].orEmpty().any { it.path != path }) {
                actions.removeAll { it.path == path && it is SyncAction.Upload }
                actions.add(refusal(path))
            }
        }
        for (paths in newLocalPaths.groupBy(::caseKey).values) {
            if (paths.size < 2) continue
            for (path in paths) refuseLocalNew(actions, path)
        }
        refuseNewTwinsAcrossSides(actions, remoteByLocalPath, newLocalPaths, entryByPath)
    }

    private fun refuseNewTwinsAcrossSides(
        actions: MutableList<SyncAction>,
        remoteByLocalPath: Map<String, CloudItem>,
        newLocalPaths: List<String>,
        entryByPath: Map<String, SyncEntry>,
    ) {
        val remoteNewByKey = HashMap<String, MutableList<String>>()
        for ((path, item) in remoteByLocalPath) {
            if (item.deleted || item.isFolder || isTracked(entryByPath[path])) continue
            remoteNewByKey.getOrPut(caseKey(path)) { mutableListOf() }.add(path)
        }
        if (remoteNewByKey.isEmpty()) return
        for (path in newLocalPaths) {
            if (isTracked(entryByPath[path])) continue
            val remotePaths = remoteNewByKey[caseKey(path)]?.filter { it != path }.orEmpty()
            // A folder on either side is out of scope: both-new folders merge, as at one path.
            if (remotePaths.isEmpty() || Files.isDirectory(resolveLocal(path))) continue
            actions.removeAll { it.path in remotePaths && it is SyncAction.DownloadContent }
            refuseLocalNew(actions, path)
            LogPath.warn(
                log, "#309: {} and {} differ only in case, and neither is tracked: one name where case folds; " +
                    "nothing transferred, resolve the conflict by renaming one of them",
                LogPath.hashed(path),
                LogPath.hashedList(remotePaths.toList()),
            )
        }
    }

    // archive#309: a download of a remote file whose name a new local file holds in another case would land on that file where
    // the disk folds case, and would make a twin of it where only the provider does. Once the gather has recorded the
    // remote item, the recovery of unhydrated rows and every later remote edit plan such a download; none is applied
    // while the local twin is there (its upload is refused as a conflict above), so neither side's bytes are lost.
    private fun dropDownloadsOntoLocalCaseTwins(
        actions: MutableList<SyncAction>,
        localChanges: Map<String, ChangeState>,
    ) {
        if (!foldCase) return
        // The local twins: new local files, and the files refused as a case twin (a pending-upload row's file is no longer
        // reported new once the scan has written its row; the recovery loop refuses it again).
        val refused = actions.filterIsInstance<SyncAction.Conflict>().filter { it.remoteItem == null && it.localState == ChangeState.NEW }
        val newLocalByKey =
            (localChanges.filterValues { it == ChangeState.NEW }.keys + refused.map { it.path }).distinct().groupBy(::caseKey)
        if (newLocalByKey.isEmpty()) return
        val dropped =
            actions.filter { a ->
                val item =
                    when (a) {
                        is SyncAction.DownloadContent -> a.remoteItem
                        is SyncAction.CreatePlaceholder -> a.remoteItem
                        // Where only the provider folds case, the remote twin's row has no file of its own on disk: a later
                        // remote edit reads as "deleted here, changed there", and the keep-both of that conflict downloads
                        // the twin next to the local file. It is the same download, so it waits too.
                        is SyncAction.Conflict -> a.remoteItem
                        else -> null
                    }
                item != null && !item.isFolder && newLocalByKey[caseKey(a.path)].orEmpty().any { it != a.path }
            }
        if (dropped.isEmpty()) return
        actions.removeAll(dropped.toSet())
        for (a in dropped) {
            LogPath.warn(log, "#309: {} not downloaded: a new local file holds the same name in another case", LogPath.hashed(a.path))
        }
    }

    // archive#309: the streamed slice of [dropDownloadsOntoLocalCaseTwins] for a row that was never hydrated (the remote twin the
    // gather recorded): once its local twin's pending-upload row exists, the scan no longer reports that file new, and the
    // slice does not see the recovery's refusal. The sync root itself is asked whether a name of another case is there.
    private fun dropStreamedDownloadsOntoCaseTwinsOnDisk(
        actions: MutableList<SyncAction>,
        entryByPath: Map<String, SyncEntry>,
    ) {
        if (!foldCase) return
        actions.removeAll { a ->
            a is SyncAction.DownloadContent && entryByPath[a.path]?.isHydrated == false && hasLocalCaseTwin(a.path)
        }
    }

    // Whether the folder of [path] holds an entry whose name differs from the path's own name only in case.
    private fun hasLocalCaseTwin(path: String): Boolean {
        val name = path.substringAfterLast('/')
        val folder = safeResolveLocalOrNull(syncRoot, path)?.parent ?: return false
        return try {
            Files.newDirectoryStream(folder).use { children ->
                children.any { c -> PathNormalizer.nfc(c.fileName.toString()).let { it != name && caseKey(it) == caseKey(name) } }
            }
        } catch (_: java.io.IOException) {
            false
        }
    }

    // A row that knows its remote item. The local scan writes a pending-upload row (no remote id) for a new local file
    // before the plan runs; that one is not tracked yet.
    private fun isTracked(entry: SyncEntry?): Boolean = entry?.remoteId != null

    private fun refuseLocalNew(
        actions: MutableList<SyncAction>,
        path: String,
    ) {
        actions.removeAll { it.path == path && it is SyncAction.Upload }
        if (actions.none { it.path == path && it is SyncAction.Conflict }) actions.add(refusal(path))
    }

    private fun refusal(path: String): SyncAction.Conflict =
        SyncAction.Conflict(
            path = path,
            localState = ChangeState.NEW,
            remoteState = ChangeState.UNCHANGED,
            remoteItem = null,
            policy = policyForPath(path),
        )

    // archive#200(b): when the remote enumeration was INCOMPLETE, a local-present/
    // remote-absent path may be a subtree we simply failed to enumerate, not a
    // genuinely-new local file — so emitting Upload/CreateRemoteFolder risks
    // duplicating a file that exists remotely but went unseen. The deferral lives in
    // IncompleteEnumeration.kt (deferIncompleteRemoteCreatesIn); it takes a kind
    // change's same-path delete with its create (#723). Mirror of the
    // delete-side "reap only on a complete enumeration".

    // archive#115: alias-context for transparent locale-alias adoption.
    //
    // The action `path` is ALWAYS the real local sync_root-relative path
    // (LocalScanner keys/scans there); a separate canonical REMOTE path is
    // carried out-of-band (SyncEntry.remotePath / SyncAction.remoteTarget).
    // This context provides the two translators that bridge the two
    // namespaces without ever rewriting `path`:
    //
    //  - [localToRemote] maps a real-local path to its canonical remote path
    //    (top-level alias substitution, e.g. /Bilder/x → /Pictures/x). Used to
    //    populate remoteTarget on Upload / CreateRemoteFolder / MoveRemote and
    //    to compute a row's effective remote path. Identity when no alias.
    //
    //  - [remoteToLocal] maps a canonical remote path back to the real-local
    //    path (e.g. /Pictures/x → /Bilder/x) so a remote delta reported at the
    //    canonical key is reconciled against the alias-named local folder and
    //    LOCAL ops (Download / placeholder / delete-local) write to the right
    //    on-disk location. The reverse top-level is resolved against the
    //    on-disk folder so a host with /Bilder (not /Pictures) maps the
    //    canonical /Pictures back to /Bilder; absent any matching local alias
    //    folder it is identity (download into a canonical-named folder).
    private data class AliasContext(
        val isEmpty: Boolean,
        val localToRemote: (String) -> String,
        val remoteToLocal: (String) -> String,
    ) {
        companion object {
            val IDENTITY = AliasContext(isEmpty = true, localToRemote = { it }, remoteToLocal = { it })
        }
    }

    private fun buildAliasContext(
        remoteTopLevelMap: Map<String, CloudItem>,
        // archive#115: when non-null, the stable set of ALL top-level names across pages, used instead of remoteTopLevelMap's.
        stableRemoteTopLevelNames: Set<String>? = null,
    ): AliasContext {
        val topLevelNames = stableRemoteTopLevelNames
            ?: remoteTopLevelMap.keys
                .filter { it.count { c -> c == '/' } == 1 && !remoteTopLevelMap[it]!!.deleted }
                .map { it.removePrefix("/") }
                .toSet()
        val xdgAliases = XdgLocaleDirAliases.build(
            remoteTopLevelNames = topLevelNames,
            userDirsOverrides = xdgUserDirsOverrides,
        )
        if (xdgAliases.isEmpty) return AliasContext.IDENTITY

        // Reverse top-level map (canonical → local alias). Built from the
        // local→canonical mapping, but only for alias folders that ACTUALLY
        // exist on disk under the sync root — that's the local folder the
        // canonical remote tree must reconcile against. Multiple locale
        // variants can share a canonical; the on-disk check disambiguates.
        val reverseTopLevel = HashMap<String, String>()
        for ((localTop, canonical) in xdgAliases.localToCanonicalMap()) {
            if (canonical in reverseTopLevel.values) continue // first on-disk wins
            if (Files.isDirectory(safeResolveLocal(syncRoot, "/$localTop"))) {
                reverseTopLevel[canonical] = localTop
            }
        }

        fun substituteTop(path: String, newTop: String): String {
            val noSlash = path.removePrefix("/")
            val slash = noSlash.indexOf('/')
            val rest = if (slash < 0) "" else noSlash.substring(slash)
            return "/$newTop$rest"
        }

        val localToRemote: (String) -> String = { path -> xdgAliases.translatePath(path) }
        val remoteToLocal: (String) -> String = { path ->
            val noSlash = path.removePrefix("/")
            val slash = noSlash.indexOf('/')
            val top = if (slash < 0) noSlash else noSlash.substring(0, slash)
            val localTop = reverseTopLevel[top]
            if (localTop != null) substituteTop(path, localTop) else path
        }
        return AliasContext(isEmpty = false, localToRemote = localToRemote, remoteToLocal = remoteToLocal)
    }

    // archive#115: canonical remote path for [path] under the current alias context,
    // or null when it equals [path] (non-aliased → remoteTarget left null so
    // behaviour is byte-identical to today).
    private fun aliasTarget(
        alias: AliasContext,
        path: String,
    ): String? {
        if (alias.isEmpty) return null
        val remote = alias.localToRemote(path)
        return if (remote != path) remote else null
    }

    // archive#115: a top-level alias folder (e.g. /Bilder) is a single path component.
    // Only the alias folder ITSELF is adopted (suppress CreateRemoteFolder);
    // genuine subfolders under it still get created on remote (under canonical).
    private fun isTopLevelAliasFolder(path: String): Boolean = path.removePrefix("/").count { it == '/' } == 0

    private fun resolveAction(
        path: String,
        localState: ChangeState,
        remoteState: ChangeState,
        remoteItem: CloudItem?,
        entry: SyncEntry?,
        pinRules: List<Pair<String, Boolean>>,
        // archive#115: alias context. `path` is ALWAYS the real-local path; LOCAL ops
        // resolve it directly via resolveLocal, REMOTE-write actions carry the
        // canonical remote path out-of-band via remoteTarget.
        alias: AliasContext = AliasContext.IDENTITY,
        // archive#160: when true, a hydrated row whose local file is absent is re-downloaded
        // instead of propagated as DeleteRemote. Only safe in download-only mode —
        // in bidirectional mode the same state is a legitimate user delete.
        downloadOnly: Boolean = false,
    ): SyncAction? =
        when {
            // Both deleted
            localState == ChangeState.DELETED && remoteState == ChangeState.DELETED ->
                SyncAction.RemoveEntry(path)

            // Both new — a pending upload whose path the remote later answered with takes the same branch (PendingUploadNewcomer.kt)
            isBothNewPlan(localState, remoteState, entry, remoteItem) -> {
                val localPath = resolveLocal(path)
                when {
                    // Both created a folder — merge, no conflict
                    remoteItem != null && remoteItem.isFolder && Files.isDirectory(localPath) ->
                        SyncAction.CreatePlaceholder(path, remoteItem, shouldHydrate = false)
                    // File exists locally with matching size — adopt (pin rules may still hydrate), unless the
                    // content check proves the bytes differ (#97).
                    remoteItem != null && !remoteItem.isFolder &&
                        if (entry?.isPendingUpload == true) {
                            // a pending upload's bytes were never synced: only a proven match adopts, "cannot tell"
                            // (no hash algorithm, an S3 multipart ETag, an unreadable file) keeps both
                            provenSame(localPath, remoteItem, sameContent) || SparseProbe.isStub(localPath, remoteItem.size)
                        } else {
                            adoptableAsSameFile(localPath, remoteItem, sameContent)
                        } ->
                        SyncAction.CreatePlaceholder(path, remoteItem, shouldHydrate = shouldPin(path, remoteItem, pinRules))
                    // Real conflict — sizes differ or other mismatch
                    else ->
                        SyncAction.Conflict(path, bothNewLocalState(localState, entry), remoteState, remoteItem, policyForPath(path))
                }
            }

            // Both modified
            localState == ChangeState.MODIFIED && remoteState == ChangeState.MODIFIED -> {
                // archive#532: the same bytes written on both sides between two syncs is convergence,
                // not a conflict — the report showed both devices writing 42 identical bytes
                // and the second sync renaming one copy to *.conflict-local-*. Adopt the remote
                // metadata instead (CreatePlaceholder keeps the local bytes: with real content
                // of the remote's size it records the row without re-downloading).
                val localFile = resolveLocal(path)
                if (remoteItem != null && !remoteItem.isFolder && provenSame(localFile, remoteItem, sameContent)) {
                    SyncAction.CreatePlaceholder(path, remoteItem, shouldHydrate = false)
                } else {
                    SyncAction.Conflict(path, localState, remoteState, remoteItem, policyForPath(path))
                }
            }

            // Delete vs modify conflicts (a folder whose only change is its own metadata: settleTouchedFolderConflicts)
            localState == ChangeState.DELETED && remoteState == ChangeState.MODIFIED ->
                SyncAction.Conflict(path, localState, remoteState, remoteItem, policyForPath(path))
            localState == ChangeState.MODIFIED && remoteState == ChangeState.DELETED ->
                SyncAction.Conflict(path, localState, remoteState, remoteItem, policyForPath(path))

            // Remote only changes
            // UD-222: files always hydrate (real bytes, via Pass 2 concurrent DownloadContent);
            // folders emit a metadata-only CreatePlaceholder/UpdatePlaceholder in Pass 1. Previously
            // CreatePlaceholder defaulted to shouldPin(...) → false without pin rules → NUL-byte
            // stubs (346 GB burn on UD-712 run). Pin rules are reserved for future CfApi
            // (UD-401/402/403).
            localState == ChangeState.UNCHANGED && remoteState == ChangeState.NEW && remoteItem != null ->
                if (remoteItem.isFolder) {
                    SyncAction.CreatePlaceholder(path, remoteItem, shouldHydrate = false)
                } else {
                    SyncAction.DownloadContent(path, remoteItem)
                }
            localState == ChangeState.UNCHANGED && remoteState == ChangeState.MODIFIED && remoteItem != null ->
                if (remoteItem.isFolder) {
                    // archive#694: a folder's modified time moves with its children: nothing to apply or fetch, so no
                    // action; updateRemoteEntries records the new metadata. A tracked FILE the remote replaced with a
                    // folder is a real change and keeps its update.
                    if (entry?.isFolder == true) null else SyncAction.UpdatePlaceholder(path, remoteItem, wasHydrated = false)
                } else if (remoteContentUnchanged(remoteItem, entry)) {
                    // #264: metadata-only remote change on a file — record the new metadata and
                    // restore the local mtime instead of re-downloading unchanged bytes.
                    SyncAction.TouchMetadata(path, remoteItem)
                } else {
                    SyncAction.DownloadContent(path, remoteItem)
                }
            localState == ChangeState.UNCHANGED && remoteState == ChangeState.DELETED ->
                // archive#419: `entry` comes from the alive view, so null means the row is already a
                // TRASHED tombstone (or was never tracked). With nothing on disk either there is
                // nothing left to delete — applyDeleteLocal would be a pure no-op that only
                // pollutes the preview ("N del-local") every time a rewound delta cursor
                // re-delivers the same deletion. Alive rows and files still on disk keep the action.
                if (entry == null && isAbsentLocally(path)) {
                    null
                } else {
                    SyncAction.DeleteLocal(path, remoteId = remoteItem?.id)
                }

            // Local only changes
            localState == ChangeState.NEW && remoteState == ChangeState.UNCHANGED -> {
                val local = resolveLocal(path)
                if (Files.isDirectory(local)) {
                    // archive#115: an XDG alias top-level folder whose canonical already
                    // exists on remote is ADOPTED — its remoteTarget resolves to
                    // the canonical, which already exists, so no CreateRemoteFolder
                    // is needed for the alias folder itself. Suppress it. Sub-paths
                    // under an alias still create their (non-aliased) subfolders.
                    val target = aliasTarget(alias, path)
                    if (target != null && isTopLevelAliasFolder(path)) {
                        null
                    } else {
                        SyncAction.CreateRemoteFolder(path, remoteTarget = target)
                    }
                } else {
                    SyncAction.Upload(path, remoteTarget = aliasTarget(alias, path))
                }
            }
            // A row that was never hydrated has no local version the user's bytes could be an edit OF:
            // their content replaced a placeholder stub, and the remote bytes were never seen here.
            // Uploading would overwrite those, downloading would overwrite the user's: keep both.
            localState == ChangeState.MODIFIED && remoteState == ChangeState.UNCHANGED &&
                entry != null && !entry.isHydrated && !entry.isFolder && entry.remoteId != null ->
                SyncAction.Conflict(
                    path,
                    localState,
                    remoteState,
                    remoteItem ?: CloudItem(
                        id = entry.remoteId!!, // checked above; no smart cast across modules (archive#560 U2)
                        name = path.substringAfterLast('/'),
                        path = entry.remotePath ?: path,
                        size = entry.remoteSize,
                        isFolder = false,
                        modified = entry.remoteModified,
                        created = null,
                        hash = entry.remoteHash,
                        mimeType = null,
                        version = entry.remoteVersion,
                    ),
                    policyForPath(path),
                )
            localState == ChangeState.MODIFIED && remoteState == ChangeState.UNCHANGED ->
                // UD-366: pass the existing remote UUID so the provider can route through
                // PUT /files/{uuid} (replace-in-place) rather than POSTing a duplicate that
                // 409s on Internxt.
                // archive#403: a twin row uploads to its canonical remote path (by its id), never to its decorated name.
                SyncAction.Upload(path, remoteId = entry?.remoteId, remoteTarget = entry?.remotePath ?: aliasTarget(alias, path))
            localState == ChangeState.DELETED && remoteState == ChangeState.UNCHANGED ->
                when {
                    // UD-901: a pending-upload row (entry.remoteId == null) that vanished
                    // before its first upload has nothing to delete on the remote side —
                    // just drop the placeholder row. archive#136: the remoteId half alone is
                    // INTENTIONAL here — this is cleanup of any never-uploaded row whose
                    // file is gone, including a sparse partial-download row
                    // (isHydrated == false): nothing exists locally or remotely, so the
                    // row goes regardless of hydration.
                    entry != null && entry.remoteId == null -> SyncAction.RemoveEntry(path)
                    // UD-225a: unhydrated file row where the local stub was never
                    // created (or was wiped before content arrived). isHydrated=false
                    // means "this row represents a planned-but-unfulfilled local
                    // presence" — the local-missing state IS the original state, not
                    // user intent. Pre-fix the reconciler emitted DeleteRemote which
                    // (a) was filtered out in --download-only and made the placeholders
                    // unreachable forever, and (b) in bidirectional mode would destroy
                    // remote data based on a false inference.
                    //
                    // Use the delta's remoteItem if present; synthesise from DB
                    // metadata otherwise. The delta may not carry the row (live
                    // 2026-05-03 incident: Internxt's `/folders` cursor window
                    // omitted the parent folder, the provider's path resolution
                    // collapsed /_INBOX/* paths to drive root, and the engine's
                    // syncPath filter eliminated all of them — 0 entries in
                    // remoteChanges post-filter despite 1,550 unhydrated DB rows).
                    // The synthesised CloudItem mirrors UD-225's recovery-loop
                    // synthesis shape so Pass 2's downloadById picks up where
                    // either path leaves off.
                    //
                    // Sibling to UD-225 (closed) which fixed the same bug class for
                    // the UNCHANGED+UNCHANGED skip path. UD-225a fixes the
                    // DELETED+UNCHANGED case in the main loop directly so detectMoves
                    // (which converts DeleteRemote+Upload pairs into MoveRemote) is
                    // not corrupted by phantom DeleteRemote actions for unhydrated
                    // rows that were never user-deleted.
                    //
                    // Folders are not handled here; isHydrated semantics for folders
                    // are different (they represent on-disk directory presence, not
                    // file content). Unhydrated folder rows whose path is missing
                    // on disk fall through to DeleteRemote below; the
                    // post-detectMoves dropUnhydratedFolderDeletes filter strips
                    // those actions once move-detection has had a chance to pair
                    // them with a matching CreateRemoteFolder destination.
                    entry != null && !entry.isHydrated && !entry.isFolder -> {
                        // Sibling skip to the UD-225 recovery loop above: a
                        // quarantined row has already burned through the
                        // recovery cycle once and was confirmed permanently
                        // gone. Drop the action; the next delta event
                        // clears the flag.
                        if (entry.downloadQuarantined) {
                            null
                        } else {
                            SyncAction.DownloadContent(path, remoteItem ?: recordedItem(entry, path))
                        }
                    }
                    // archive#160: download-only mode — a hydrated row whose local file is
                    // absent must be re-downloaded, not propagated as DeleteRemote
                    // (which the direction filter would drop, making the file
                    // unreachable forever). In bidirectional mode the same state is
                    // a legitimate user delete and must propagate.
                    downloadOnly && entry != null && entry.isHydrated && !entry.isFolder -> {
                        SyncAction.DownloadContent(path, remoteItem ?: recordedItem(entry, path))
                    }
                    // Otherwise: real user delete on a hydrated row → propagate.
                    else -> SyncAction.DeleteRemote(path)
                }

            else -> null
        }

    private fun shouldPin(
        path: String,
        item: CloudItem,
        pinRules: List<Pair<String, Boolean>>,
    ): Boolean {
        if (item.isFolder) return false
        if (item.size == 0L) return true

        for ((pattern, pinned) in pinRules) {
            if (matchesGlob(path, pattern)) return pinned
        }
        return false
    }

    private fun policyForPath(path: String): ConflictPolicy =
        conflictPolicyFor(conflictOverrides, path, defaultPolicy)

    // archive#403: a new local item below a twin folder (kept under its decorated name) has no remote place of its own name:
    // the folder is the canonical one in the cloud. Aim the create at the canonical path; a provider that holds two
    // folders there refuses the ambiguous path (Internxt fails closed) instead of creating a folder of the decorated name.
    private fun retargetBelowTwinFolders(
        actions: MutableList<SyncAction>,
        allDbEntries: List<SyncEntry>,
    ) {
        val twinFolders = allDbEntries.filter { it.isFolder && DuplicateNames.keyOf(it.path, it.remotePath) != null }
        if (twinFolders.isEmpty()) return
        fun canonical(path: String): String? {
            val folder = twinFolders.filter { path.startsWith(it.path + "/") }.maxByOrNull { it.path.length } ?: return null
            return (folder.remotePath ?: return null) + path.substring(folder.path.length)
        }
        for (i in actions.indices) {
            val action = actions[i]
            actions[i] =
                when {
                    action is SyncAction.Upload && action.remoteTarget == null ->
                        canonical(action.path)?.let { action.copy(remoteTarget = it) } ?: action
                    action is SyncAction.CreateRemoteFolder && action.remoteTarget == null ->
                        canonical(action.path)?.let { action.copy(remoteTarget = it) } ?: action
                    else -> action
                }
        }
    }

    // A remote folder deletion must not take local content with it that never reached the remote. applyDeleteLocal
    // removes a folder with its whole subtree, so the DeleteLocal of a folder that holds such content is replaced by a
    // CreateRemoteFolder: the folder stays on disk, the remote folder is made again in Pass 1 (the uploads of Pass 2
    // need it as their parent), and the folder's stale row is re-keyed to the new one. The tracked, unchanged files
    // below it keep their own deletes. Unsynced content is whatever the scan reports NEW or MODIFIED, a file whose
    // pending-upload row an earlier scan wrote (its upload failed or was interrupted), and anything on disk the scan
    // never reports at all: excluded paths, ignored files, blocked NFC twins, entries without an alive row that has a
    // remote id. That last kind is invisible to the scan by construction, so each folder the plan deletes is walked.
    private fun keepFoldersHoldingUnsyncedLocalContent(
        actions: MutableList<SyncAction>,
        localChanges: Map<String, ChangeState>,
        dbEntries: List<SyncEntry>,
        alias: AliasContext,
    ) {
        if (actions.none { it is SyncAction.DeleteLocal }) return
        val holders = HashSet<String>()

        fun holdsContent(path: String) {
            var parent = path.substringBeforeLast('/', "")
            while (parent.isNotEmpty() && holders.add(parent)) parent = parent.substringBeforeLast('/', "")
        }
        for ((path, state) in localChanges) {
            if (state == ChangeState.NEW || state == ChangeState.MODIFIED) holdsContent(path)
        }
        for (entry in dbEntries) {
            if (entry.isFolder || !entry.isPendingUpload) continue
            val local = safeResolveLocalOrNull(syncRoot, entry.path) ?: continue
            if (Files.isRegularFile(local)) holdsContent(entry.path)
        }
        holders +=
            foldersHoldingUnreportedLocalEntries(actions, dbEntries, syncRoot) { path, isDir ->
                excludePatterns.any { matchesGlob(path, it) } || isIgnored(path, isDir) || isBlocked(path)
            }
        if (holders.isEmpty()) return
        val kept = mutableListOf<String>()
        val iterator = actions.listIterator()
        while (iterator.hasNext()) {
            val action = iterator.next()
            if (action !is SyncAction.DeleteLocal || action.path !in holders) continue
            kept.add(action.path)
            iterator.set(SyncAction.CreateRemoteFolder(action.path, remoteTarget = aliasTarget(alias, action.path)))
        }
        if (kept.isNotEmpty()) {
            LogPath.warn(log, "Not deleting {} local folder(s) the remote deleted: they hold local files the scan never reported, e.g. {}", kept.size, LogPath.hashed(kept.first()))
        }
    }

    private fun dropUnhydratedFolderDeletes(
        actions: MutableList<SyncAction>,
        entryByPath: Map<String, SyncEntry>,
    ): List<String> {
        val dropped = mutableListOf<String>()
        actions.removeAll { action ->
            if (action !is SyncAction.DeleteRemote) return@removeAll false
            val entry = entryByPath[action.path] ?: return@removeAll false
            val match = entry.isFolder && !entry.isHydrated
            if (match) dropped.add(action.path)
            match
        }
        if (dropped.isNotEmpty()) {
            LogPath.warn(
                log, "Dropped {} DeleteRemote action(s) for unhydrated folder rows: {}",
                dropped.size,
                LogPath.hashedList(dropped.take(5), if (dropped.size > 5) ",… (${dropped.size - 5} more)" else ""),
            )
        }
        return dropped
    }

    // The remote-side mirror of keepFoldersHoldingUnsyncedLocalContent. A hydrated folder that is missing locally
    // plans one DeleteRemote of the folder, and the provider's delete takes the folder's whole subtree with it. That
    // delete ran in Pass 1, before the downloads and conflicts the same plan made for the remote-new and
    // remote-modified children below it — the children's content went to the provider's trash (gone for good where
    // trash is a hard delete). When the plan still fetches remote content below the folder, drop the folder delete
    // and let the changed children come down: the tracked, unchanged children keep their own file-level deletes, and
    // the engine's empty-directory reaper removes the folder on a later pass once nothing survives below it.
    private fun keepFoldersHoldingChangedRemoteChildren(
        actions: MutableList<SyncAction>,
        entryByPath: Map<String, SyncEntry>,
    ) {
        val folderDeletes =
            actions.filterIsInstance<SyncAction.DeleteRemote>()
                .filter { entryByPath[it.path]?.isFolder == true }
        if (folderDeletes.isEmpty()) return
        val holders = foldersWithLiveRemoteItemsBelow(actions)
        if (holders.isEmpty()) return
        val held = folderDeletes.filter { it.path in holders }
        if (held.isEmpty()) return
        actions.removeAll(held.toSet())
        LogPath.warn(
            log, "Dropped {} DeleteRemote action(s) for folders the plan still fetches content under: {}",
            held.size,
            LogPath.hashedList(held.map { it.path }),
        )
    }

    private fun settleTouchedFolderConflicts(actions: MutableList<SyncAction>, remote: Map<String, CloudItem>, entryByPath: Map<String, SyncEntry>) =
        settleTouchedFolderConflictsIn(actions, remote, entryByPath) { p, item -> excludePatterns.any { matchesGlob(p, it) } || ignoredWithFacet(p, item, entryByPath[p]) }

    // The second remote-side guard: a folder delete must not run when the listing this plan reconciled on shows
    // live content below it that no action deletes — a path the scan skips (excluded or ignored), or one without
    // an alive tracked row. Such paths never produce actions, so no filter above sees them (#451), and the
    // provider's delete takes the folder's whole subtree with it. The tracked children keep their own file-level
    // deletes; the engine's empty-directory reaper removes the folder on a later pass once its live listing shows
    // nothing surviving below it.
    private fun keepFoldersHoldingUntrackedRemoteContent(
        actions: MutableList<SyncAction>,
        remoteChangesLocal: Map<String, CloudItem>,
        entryByPath: Map<String, SyncEntry>,
    ) {
        val held =
            folderDeletesHoldingUnplannedRemoteItems(actions, remoteChangesLocal, entryByPath) { path, item ->
                excludePatterns.any { matchesGlob(path, it) } || ignoredWithFacet(path, item, entryByPath[path])
            }
        if (held.isEmpty()) return
        actions.removeAll(held.toSet())
        LogPath.warn(
            log, "Dropped {} DeleteRemote action(s) for folders holding live content the plan does not delete: {}",
            held.size,
            LogPath.hashedList(held.map { it.path }),
        )
    }

    private fun dropScopedAncestorRemoteDeletes(actions: MutableList<SyncAction>, syncPaths: List<String>) {
        val dropped = dropScopedAncestorRemoteDeletesOf(actions, syncPaths)
        if (dropped.isNotEmpty()) {
            LogPath.warn(
                log, "Dropped {} DeleteRemote action(s) for ancestors of the sync scope ({}): {}",
                dropped.size,
                LogPath.hashedList(syncPaths),
                LogPath.hashedList(dropped.take(5), if (dropped.size > 5) ",… (${dropped.size - 5} more)" else ""),
            )
        }
    }

    private fun detectMoves(
        actions: MutableList<SyncAction>,
        entryByPath: Map<String, SyncEntry>,
        // archive#115: alias context. All action paths are real-local; the MoveRemote
        // this emits carries the canonical remote source (fromPath = the source
        // row's effective remote path) and canonical destination (remoteTarget).
        alias: AliasContext = AliasContext.IDENTITY,
    ) {
        val deletes = actions.filterIsInstance<SyncAction.DeleteRemote>()
        if (deletes.isEmpty()) return

        // Folder moves: DeleteRemote(oldFolder) + CreateRemoteFolder(newFolder) (FolderMovePairing.kt).
        val matchedFolderDeletes = pairFolderMoves(actions, deletes, entryByPath, ::isAbsentLocally) { aliasTarget(alias, it) }

        // File moves: DeleteRemote(oldFile) + Upload(newFile) with matching size.
        // UD-240i: the original implementation walked every (delete × upload) pair
        // and called Files.isRegularFile + Files.size on the upload's local path
        // once per pair — O(D × U) Windows GetFileAttributesEx syscalls. Captured
        // live 2026-05-02 17:48 via jstack on PID 12764: ~5M syscalls / ~4 min on
        // a 67k-upload first-sync. The fix is a single pre-pass over uploads,
        // grouping them by size in a Map<Long, List<Upload>>; each delete then
        // does an O(1) bySize lookup and picks the first un-matched candidate.
        // Total probe calls drops from D × U to U.
        // An upload with a remote id is an edit of a file the remote already holds, never the destination of a move.
        val uploads = actions.filterIsInstance<SyncAction.Upload>().filter { it.remoteId == null }
        val uploadsBySize: Map<Long, List<SyncAction.Upload>> =
            uploads
                .mapNotNull { up ->
                    // archive#115: up.path is real-local; probe it directly.
                    val info = localFsProbe(resolveLocal(up.path)) ?: return@mapNotNull null
                    up to info.size
                }.groupBy({ it.second }, { it.first })

        // archive#439: hash each upload candidate at most once, even when several deletes consider it.
        val candidateHashes = HashMap<String, String?>()

        val matchedUploads = mutableSetOf<String>()
        // The delete and upload of each pair, taken out of the plan after the loop.
        val pairedActions = identitySet<SyncAction>()
        for (del in deletes) {
            if (del.path in matchedFolderDeletes) continue
            val entry = entryByPath[del.path] ?: continue
            if (entry.isFolder || entry.remoteId == null) continue

            // archive#296: size alone is NOT evidence of a move. An unrelated new file
            // that happens to byte-match a deleted one (padded formats, templates,
            // camera files) used to be converted into a remote rename — the cloud
            // kept the deleted file's bytes under the new name and the new file's
            // real content was never uploaded. Require a structural anchor on top
            // of the size match, mirroring the folder branch above: same basename
            // (cross-folder move) OR same parent (rename in place — the archive#115
            // alias-folder rename invariant depends on this arm). The anchor only
            // narrows the candidates; movesVerifiedBytes decides on the content.
            val delName = del.path.substringAfterLast("/")
            val delParent = del.path.substringBeforeLast("/")
            val candidates =
                uploadsBySize[entry.remoteSize]
                    ?.filter { up ->
                        up.path !in matchedUploads &&
                            (
                                up.path.substringAfterLast("/") == delName ||
                                    up.path.substringBeforeLast("/") == delParent
                            )
                    }.orEmpty()
            // 2+ anchored candidates → ambiguous; guessing wrong converts a real
            // file into a rename of unrelated bytes. Fall back to the independent
            // DeleteRemote + Upload — correct, just less efficient.
            //
            // archive#439/#296: when the delete row carries the engine's own SHA-256 (archive#396), the pair
            // is only a move if the candidate still holds those bytes. An unrelated same-size,
            // same-name file used to be converted anyway: the cloud kept the deleted file's
            // bytes under the new name and the new file's content was never sent until an
            // unrelated later touch. A mismatch — or an unreadable candidate — keeps the
            // independent actions.
            val candidate =
                candidates.singleOrNull()?.takeIf {
                    movesVerifiedBytes(entry, it.path, candidateHashes)
                } ?: continue
            pairedActions.add(del)
            pairedActions.add(candidate)
            actions.add(
                SyncAction.MoveRemote(
                    path = candidate.path,
                    // archive#115: fromPath stays real-local; canonical remote source is
                    // derived in the executor from the source row. remoteTarget
                    // carries the canonical destination.
                    fromPath = del.path,
                    remoteId = entry.remoteId!!, // checked above; no smart cast across modules (archive#560 U2)
                    remoteTarget = aliasTarget(alias, candidate.path),
                ),
            )
            matchedUploads.add(candidate.path)
        }
        // One pass instead of a linear `remove` per pair (two data-class scans of the whole plan per move, quadratic
        // for a batch rename). The pairs are the very objects of the plan, so they are removed by identity; nothing
        // in the loop reads the plan, and the moves stay appended in the order they were found.
        actions.removeAll { it in pairedActions }
    }

    // archive#439: does [candidatePath] hold the bytes the delete row describes? The row's localHash (archive#396)
    // where the engine recorded one (a provider without a remote hash); otherwise the provider's hash
    // of the row, compared through [sameContent] with the provider's algorithm — on OneDrive, Dropbox
    // and S3 that is the only hash a row has. A row with neither has nothing to compare: then only the
    // same name in another folder counts, since a different name in the same folder is a new file as
    // often as a rename.
    private fun movesVerifiedBytes(
        entry: SyncEntry,
        candidatePath: String,
        hashes: MutableMap<String, String?>,
    ): Boolean {
        entry.localHash?.let { recorded ->
            return hashes.getOrPut(candidatePath) { localHashOf(resolveLocal(candidatePath)) } == recorded
        }
        val compare = sameContent
        if (entry.remoteHash == null || compare == null) {
            return candidatePath.substringAfterLast("/") == entry.path.substringAfterLast("/")
        }
        // An unreadable candidate cannot be verified: a mismatch, the safe side.
        return try {
            compare(resolveLocal(candidatePath), recordedItem(entry, entry.path)) == true
        } catch (_: java.io.IOException) {
            false
        }
    }

    // The remote item a row recorded, for where the delta carries none.
    private fun recordedItem(
        entry: SyncEntry,
        path: String,
    ) = CloudItem(
        id = entry.remoteId ?: "",
        name = path.substringAfterLast('/'),
        path = path,
        size = entry.remoteSize,
        isFolder = false,
        modified = entry.remoteModified,
        created = null,
        hash = entry.remoteHash,
        mimeType = null,
        version = entry.remoteVersion,
    )

    private fun detectRemoteRenames(
        actions: MutableList<SyncAction>,
        remoteChanges: Map<String, CloudItem>,
        entryByRemoteId: Map<String, SyncEntry>,
        // archive#1044: what the scan found at the old names, to tell an unuploaded edit from an untouched file.
        localChanges: Map<String, ChangeState>,
        // archive#115: alias context. Candidate action paths are real-local; the remote
        // delta is canonical-keyed. We look the delta up by the candidate's
        // canonical path and compare the matched row's EFFECTIVE remote path
        // (remotePath ?: path) against the delta path — NOT against candidate.path.
        // This defeats single-path failure mode 2: an uploaded-to-canonical row
        // whose local path is the alias name (e.g. /Bilder/x.jpg ↔ /Pictures/x.jpg)
        // is NOT mistaken for a rename, so no spurious MoveLocal physically moves
        // the file out of the locale-named folder.
        alias: AliasContext = AliasContext.IDENTITY,
        resurrectedPaths: Set<String> = emptySet(),
    ) {
        // A both-new conflict can be a rename onto an unsynced local file. The move preserves the destination
        // occupant and avoids leaving the source without a row, where the next pass could upload it as new.
        val candidates = actions.filter {
            it is SyncAction.CreatePlaceholder || it is SyncAction.DownloadContent || isBothNewFileConflict(it, ::resolveLocal)
        }
        if (candidates.isEmpty()) return

        // Taken out of the plan after the loop in one pass, not by a linear scan of the plan per rename: the candidates
        // a move replaces (removed by identity), and the deletes planned at the old paths. The loop never adds a
        // delete and never reads one, so removing them later removes the same ones.
        val replacedCandidates = identitySet<SyncAction>()
        val carried = CarriedRenameChildren() // #743 finding 7: below the renamed folders' old paths, one pass
        val movedFromPaths = HashSet<String>()
        val plannedMoves = actions.mapNotNullTo(HashSet()) { (it as? SyncAction.MoveLocal)?.let { m -> m.fromPath to m.path } }
        for (candidate in candidates) {
            // The remote delta key is canonical; the candidate path is real-local.
            val canonicalPath = if (alias.isEmpty) candidate.path else alias.localToRemote(candidate.path)
            val remoteItem = remoteChanges[canonicalPath] ?: continue
            val oldEntry = entryByRemoteId[remoteItem.id] ?: continue
            // Compare against the row's EFFECTIVE remote path so an aliased row
            // already living at this canonical path is treated as UNCHANGED, not
            // a rename. `remoteItem.path` is the canonical delta path.
            val oldEffectiveRemote = PathNormalizer.nfc(oldEntry.remotePath ?: oldEntry.path)
            // archive#403: a twin keeps the canonical remote path; when it leaves the name to another item (a folder took the
            // path) its row moves to the decorated name, which is a local rename.
            val becameTwin = oldEntry.path != candidate.path && DuplicateNames.keyOf(canonicalPath, remoteItem.path) != null
            if (oldEffectiveRemote == remoteItem.path && !becameTwin) continue
            if ((oldEntry.path to candidate.path) in plannedMoves && renamedContentChanged(remoteItem, oldEntry)) continue

            replacedCandidates.add(candidate)
            // The old path's remote id is the item that now lives at the new path. A DeleteRemote of the old
            // path (the folder was deleted locally, so the scan reports the child deleted too) addresses that
            // id and would destroy the renamed item. The move keeps it.
            movedFromPaths.add(oldEntry.path)
            // Another live item took the folder's old place (the trash root moves aside for a folder of its name): what
            // is planned below that place is that item's, not left over from the move.
            val oldPlaceTaken = remoteChanges[oldEffectiveRemote]?.let { !it.deleted && it.id != remoteItem.id } == true
            if (oldEntry.isFolder && !oldPlaceTaken) carried.folderLeft(oldEntry.path)
            actions.add(
                SyncAction.MoveLocal(
                    // candidate.path is real-local — the local move destination.
                    path = candidate.path,
                    fromPath = oldEntry.path,
                    remoteItem = remoteItem,
                ),
            )
            val planned = actions.size
            planContentAfterRemoteRename(actions, candidate, remoteItem, oldEntry, localChanges[oldEntry.path], candidate.path in resurrectedPaths)
            if (actions.size > planned) carried.appended(actions.last())
        }
        if (replacedCandidates.isNotEmpty()) {
            actions.removeAll { action ->
                action in replacedCandidates ||
                    (
                        (action is SyncAction.DeleteLocal || action is SyncAction.DeleteRemote) &&
                            action.path in movedFromPaths
                    )
            }
        }
        carried.dropFrom(actions)
        dropMovesCarriedByFolderMoves(actions)
    }

    private fun planContentAfterRemoteRename(
        actions: MutableList<SyncAction>,
        candidate: SyncAction,
        remoteItem: CloudItem,
        oldEntry: SyncEntry,
        localState: ChangeState?,
        resurrected: Boolean,
    ) {
        val changed = renamedContentChanged(remoteItem, oldEntry)
        val restoredDownload = resurrected && candidate is SyncAction.DownloadContent
        if (!changed && !(restoredDownload && isAbsentLocally(oldEntry.path))) return
        if (changed && localState == ChangeState.MODIFIED) {
            actions.removeAll { it is SyncAction.Upload && it.path == oldEntry.path }
            actions.add(SyncAction.Conflict(candidate.path, ChangeState.MODIFIED, ChangeState.MODIFIED, remoteItem, policyForPath(candidate.path)))
        } else {
            actions.add(SyncAction.DownloadContent(candidate.path, remoteItem))
        }
    }

    // A hash on both sides decides whether the bytes changed; without one the size and the modified time do. A
    // folder has no content of its own.
    private fun renamedContentChanged(
        item: CloudItem,
        old: SyncEntry,
    ): Boolean =
        when {
            item.isFolder || old.isFolder -> false
            item.hash != null && old.remoteHash != null -> item.hash != old.remoteHash
            else -> item.size != old.remoteSize || item.modified != old.remoteModified
        }

    private fun resolveLocal(remotePath: String): java.nio.file.Path = safeResolveLocal(syncRoot, remotePath)

    // archive#419: true only when [path] is provably absent on disk (a dangling symlink still counts as
    // present). A path that resolves outside sync_root has nothing inside it to delete, so it
    // counts as absent and its delete is dropped here rather than handed to the apply step.
    // resolveLocal throws InvalidPathException for a remote name a Windows path cannot represent
    // (the archive#230 quarantine class) — that is "cannot resolve", not "absent": the caller keeps its
    // action and the apply step rejects it as it always did.
    private fun isAbsentLocally(path: String): Boolean =
        try {
            !Files.exists(resolveLocal(path), java.nio.file.LinkOption.NOFOLLOW_LINKS)
        } catch (_: SecurityException) {
            LogPath.warn(log, "Not deleting {} locally: the path resolves outside the sync root", LogPath.hashed(path))
            true
        } catch (_: java.nio.file.InvalidPathException) {
            false
        }

    companion object {
        // archive#316: paths per state-database lookup; each call holds the database monitor, so keep it short
        // and far below SQLite's bound-parameter ceiling.
        const val ENTRY_LOOKUP_CHUNK = 500

        internal fun entriesByPathsChunked(
            db: StateDatabase,
            paths: Collection<String>,
        ): Map<String, SyncEntry> {
            val found = HashMap<String, SyncEntry>(paths.size * 2)
            for (chunk in paths.chunked(ENTRY_LOOKUP_CHUNK)) found.putAll(db.getEntriesByPaths(chunk))
            return found
        }

        /**
         * UD-240k: split a path into its parent's segment list.
         *
         *   `/A/B/C/file.bin` → `["A", "B", "C"]`
         *   `/file.bin`        → `[]`
         *   `/`                → `[]`
         *   `""`               → `[]`
         */
        fun parentSegments(path: String): List<String> {
            val trimmed = path.removePrefix("/")
            if (trimmed.isEmpty()) return emptyList()
            val parts = trimmed.split('/')
            return if (parts.size <= 1) emptyList() else parts.dropLast(1)
        }

        /**
         * UD-240k: number of leading segments two paths share.
         *
         *   `["A","B","C"]` vs `["A","B","D"]` → 2
         *   `["A","B"]`     vs `["X","Y"]`     → 0
         *   `["A"]`         vs `["A","B"]`     → 1
         */
        fun commonPrefixSegments(
            a: List<String>,
            b: List<String>,
        ): Int {
            var i = 0
            while (i < a.size && i < b.size && a[i] == b[i]) i++
            return i
        }

        /**
         * UD-240i: combined isRegularFile + size in a single
         * `Files.readAttributes` call (one Windows GetFileAttributesEx
         * syscall). Mirrors the previous `if (!Files.isRegularFile(p))
         * continue; Files.size(p)` pair without changing behaviour:
         *   - returns null on non-regular path, ENOENT, or any IOException
         *     (matches the old "skip on bad path" semantic)
         *   - returns size for regular files only
         * Production default for [Reconciler.localFsProbe].
         */
        fun probeRealFs(p: Path): LocalFileInfo? =
            try {
                val attrs = Files.readAttributes(p, BasicFileAttributes::class.java)
                if (attrs.isRegularFile) LocalFileInfo(attrs.size()) else null
            } catch (_: java.io.IOException) {
                null
            }

        fun matchesGlob(
            path: String,
            pattern: String,
        ): Boolean = ExcludeGlob.matches(path, pattern)
    }
}

/**
 * The folders that have a live remote item applied below them by [actions]: a download of a remote-new item, a conflict
 * whose remote side is alive, a placeholder create or update, or a local move of a remote item renamed or moved into
 * place (detectRemoteRenames runs before the folder-delete guard and turns the download of a renamed item into a
 * MoveLocal). A delete does not hold a folder — the provider removes that item alone, and the empty-directory reaper
 * decides about the folder after. One pass: every ancestor folder of a qualifying action goes into a set, stopping at
 * the first ancestor already in it, the same walk as keepFoldersHoldingUnsyncedLocalContent.
 */
internal fun foldersWithLiveRemoteItemsBelow(actions: List<SyncAction>): Set<String> {
    val holders = HashSet<String>()
    for (action in actions) {
        val remoteItem =
            when (action) {
                is SyncAction.DownloadContent -> action.remoteItem
                is SyncAction.Conflict -> action.remoteItem
                is SyncAction.CreatePlaceholder -> action.remoteItem
                is SyncAction.UpdatePlaceholder -> action.remoteItem
                is SyncAction.MoveLocal -> action.remoteItem
                else -> null
            }
        if (remoteItem == null || remoteItem.deleted) continue
        var parent = action.path.substringBeforeLast('/', "")
        while (parent.isNotEmpty() && holders.add(parent)) parent = parent.substringBeforeLast('/', "")
    }
    return holders
}

// #1715: with no change on either side only a row that awaits recovery can become an action, so the table is not loaded.
private fun nothingToPlan(
    db: StateDatabase,
    remoteChanges: Map<String, CloudItem>,
    localChanges: Map<String, ChangeState>,
): Boolean = remoteChanges.isEmpty() && localChanges.isEmpty() && !db.mayAwaitRecovery()

private fun idlePlan(
    log: org.slf4j.Logger,
    reporter: ProgressReporter,
    startedAt: Long,
): List<SyncAction> {
    reporter.onReconcileProgress(0, 0)
    log.info("Reconcile complete: 0 actions in {}ms", System.currentTimeMillis() - startedAt)
    return emptyList()
}

// #99: a scoped run never deletes in the cloud above its scope. A scope ancestor that is gone
// locally — a profile narrowed after an unscoped sync leaves hydrated ancestor rows — is the
// scope's bookkeeping, not a user delete: propagating it would delete the remote subtree the run
// never looked at. The scope root's own actions stay, and the ancestors' row bookkeeping is
// unchanged; the recovery loops that synthesize remote creates for ancestors are untouched —
// creating a missing ancestor is how in-scope content lands.
private fun dropScopedAncestorRemoteDeletesOf(actions: MutableList<SyncAction>, syncPaths: List<String>): List<String> {
    if (syncPaths.isEmpty()) return emptyList()
    val ancestors = mutableSetOf<String>()
    for (scope in syncPaths) {
        val parts = scope.trimEnd('/').removePrefix("/").split('/')
        for (i in 1 until parts.size) {
            ancestors.add("/" + parts.take(i).joinToString("/"))
        }
    }
    if (ancestors.isEmpty()) return emptyList()
    val dropped = mutableListOf<String>()
    actions.removeAll { action ->
        val match = action is SyncAction.DeleteRemote && action.path in ancestors
        if (match) dropped.add(action.path)
        match
    }
    return dropped
}

// #100: an override names a folder, not a string. It covers the folder itself and what is inside it
// (a segment boundary), never a sibling that only shares the prefix (`Docs` is not `Docs-old`), and
// the most specific override wins, whatever the map order. An override for the root covers everything.
internal fun conflictPolicyFor(
    overrides: Map<String, ConflictPolicy>,
    path: String,
    default: ConflictPolicy,
): ConflictPolicy =
    overrides
        .filterKeys { prefix -> overrideCovers(path, prefix) }
        .maxByOrNull { (prefix, _) -> prefix.trim('/').length }
        ?.value
        ?: default

private fun overrideCovers(path: String, prefixRaw: String): Boolean {
    val prefix = prefixRaw.trim('/').removePrefix("/").trimEnd('/')
    if (prefix.isEmpty()) return true
    val p = path.removePrefix("/")
    return p == prefix || p.startsWith("$prefix/")
}

/**
 * gkrost/unidrive-cli#97: a local and a remote file new at one path with equal sizes are the same file unless the content
 * check proves otherwise. "Cannot tell" (no hash, no comparator, an unreadable file) adopts, so re-widening a scope does not
 * duplicate every file that stayed on disk. A local file of zeros only is no user data (a freed stub that lost its row): the
 * cloud's bytes fill it, which the adoption does on apply (the stub probe), where a conflict would upload the zeros as a copy.
 */
private fun adoptableAsSameFile(
    localFile: Path,
    remoteItem: CloudItem,
    sameContent: ((Path, CloudItem) -> Boolean?)?,
): Boolean {
    if (!Files.isRegularFile(localFile) || Files.size(localFile) != remoteItem.size) return false
    val compare = sameContent ?: return true
    val same =
        try {
            compare(localFile, remoteItem)
        } catch (_: java.io.IOException) {
            null
        }
    return same != false || SparseProbe.isStub(localFile, remoteItem.size)
}

// archive#532: the both-modified pair holds the same bytes; "cannot tell" (#97) is not "same" there — an unreadable file (a lock, the scanner's #1056 sibling) is cannot-tell too, and its conflict is kept.
private fun provenSame(
    localFile: Path,
    remoteItem: CloudItem,
    sameContent: ((Path, CloudItem) -> Boolean?)?,
): Boolean = Files.isRegularFile(localFile) && try { sameContent?.invoke(localFile, remoteItem) == true } catch (_: java.io.IOException) { false }

// gkrost/unidrive-cli#97: a both-new conflict of two files, a candidate for a remote rename onto the local file.
private fun isBothNewFileConflict(
    action: SyncAction,
    localFile: (String) -> Path,
): Boolean =
    action is SyncAction.Conflict &&
        action.localState == ChangeState.NEW &&
        action.remoteState == ChangeState.NEW &&
        action.remoteItem?.isFolder == false &&
        Files.isRegularFile(localFile(action.path), java.nio.file.LinkOption.NOFOLLOW_LINKS)

// gkrost/unidrive-cli#79: the folders of [actions]' DeleteLocals that hold a local entry the scan never reports
// (firstUnreportedLocalEntry), in plan order. A tracked file row is an alive row of [dbEntries] with a remote id.
// [skippedByScan] is the reconciler's own rule for an entry the scan skips: excluded, ignored or blocked.
private fun foldersHoldingUnreportedLocalEntries(
    actions: List<SyncAction>,
    dbEntries: List<SyncEntry>,
    syncRoot: Path,
    skippedByScan: (path: String, isDir: Boolean) -> Boolean,
): List<String> {
    val tracked = dbEntries.filter { it.remoteId != null && it.status == EntryStatus.EXISTS }.mapTo(HashSet()) { it.path }
    return actions
        .filterIsInstance<SyncAction.DeleteLocal>()
        .filter { firstUnreportedLocalEntry(syncRoot, it.path, tracked, skippedByScan) != null }
        .map { it.path }
}

// The first path under the folder [folderPath] (which itself is not judged) that deleteLocal would take with it
// and the scan never reports: an entry [skippedByScan] (excluded, ignored or blocked), or one without a tracked file
// row (an alive row with a remote id). Null: everything below is tracked, the folder can go with its subtree. An
// excluded directory ends the walk: the scan skips such a subtree whole, so nothing below it is reported either.
// A walk that cannot read its way through (#451: an unreadable subfolder, an entry gone mid-walk) refuses the
// folder itself: what the walk cannot see may hold content the scan never reports, and null would read as
// "everything tracked" and clear the folder for deletion.
internal fun firstUnreportedLocalEntry(
    syncRoot: Path,
    folderPath: String,
    tracked: Set<String>,
    skippedByScan: (path: String, isDir: Boolean) -> Boolean,
): String? {
    val folderLocal = safeResolveLocalOrNull(syncRoot, folderPath) ?: return null
    if (!Files.isDirectory(folderLocal)) return null
    var found: String? = null
    try {
        Files.walkFileTree(
            folderLocal,
            object : java.nio.file.SimpleFileVisitor<Path>() {
                fun judge(local: Path, isDir: Boolean): java.nio.file.FileVisitResult {
                    val path = PathNormalizer.nfc(engineKey(syncRoot.relativize(local)))
                    val unreported = skippedByScan(path, isDir) || path !in tracked
                    if (unreported) found = path
                    return if (unreported && isDir) java.nio.file.FileVisitResult.TERMINATE else java.nio.file.FileVisitResult.CONTINUE
                }

                override fun preVisitDirectory(
                    dir: Path,
                    attrs: BasicFileAttributes,
                ): java.nio.file.FileVisitResult =
                    // The folder itself is the plan's business, not the walk's: only what it holds decides.
                    if (dir == folderLocal) java.nio.file.FileVisitResult.CONTINUE else judge(dir, isDir = true)

                override fun visitFile(
                    file: Path,
                    attrs: BasicFileAttributes,
                ): java.nio.file.FileVisitResult = judge(file, isDir = false)
            },
        )
    } catch (_: java.io.IOException) {
        return folderPath
    }
    return found
}

private fun deleteOfInFlightDownload(
    path: String,
    localState: ChangeState,
    remoteState: ChangeState,
    entry: SyncEntry?,
    tombstone: CloudItem,
    landedRemoteId: (String) -> String?,
): Boolean =
    remoteState == ChangeState.DELETED && localState == ChangeState.UNCHANGED && entry == null &&
        landedRemoteId(path)?.let { tombstone.id.isEmpty() || it == tombstone.id } == true

// A set that tells its members apart by identity: the actions of a plan are data classes, and two equal ones are
// still two entries of the plan.
private fun <T> identitySet(): MutableSet<T> = java.util.Collections.newSetFromMap(java.util.IdentityHashMap())

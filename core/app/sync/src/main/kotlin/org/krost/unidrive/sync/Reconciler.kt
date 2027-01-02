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

/** Combines `isRegularFile` + `size` into a single stat call; null means not a regular file or stat failed. */
data class LocalFileInfo(
    val size: Long,
)

// Hashes are compared only when both sides carry one; folder mtime changes alone are not edits.
// When an item has no content hash, compare version (first delivery after a hash-only row is uncertain).
internal fun remoteMetadataChanged(remoteItem: CloudItem, entry: SyncEntry): Boolean =
    remoteItem.isFolder != entry.isFolder ||
        remoteHashChanged(remoteItem.hash, entry.remoteHash) ||
        ((!remoteItem.isFolder && (remoteItem.hash == null || entry.remoteHash == null)) &&
            remoteHashChanged(remoteItem.version, entry.remoteVersion)) ||
        (!remoteItem.isFolder && remoteItem.hash == null && remoteItem.version != null &&
            entry.remoteHash != null && entry.remoteVersion == null) ||
        remoteItem.modified != entry.remoteModified

private fun remoteHashChanged(remote: String?, recorded: String?): Boolean = remote != null && recorded != null && remote != recorded

// True when the delivered item references the same bytes already recorded (equal hash or content id).
internal fun remoteContentUnchanged(
    remoteItem: CloudItem,
    entry: SyncEntry?,
): Boolean =
    entry != null &&
        ((remoteItem.hash != null && entry.remoteHash != null && remoteItem.hash == entry.remoteHash) ||
            (remoteItem.contentId != null && entry.remoteContentId != null && remoteItem.contentId == entry.remoteContentId))

internal const val PLAN_REFUSAL_TOKEN = org.krost.unidrive.PlanLimitException.REASON
internal const val PLAN_REFUSAL_DELAY_MS = 6L * 60 * 60 * 1000

// Deadline-backed refusals (plan limit, insecure shard URL) expire so server-side fixes are eventually retried.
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
    private val localFsProbe: (Path) -> LocalFileInfo? = ::probeRealFs,
    // Returns true (same bytes), false (different), or null (cannot tell).
    private val sameContent: ((localFile: java.nio.file.Path, remoteItem: CloudItem) -> Boolean?)? = null,
    // Local SHA-256 check before pairing a delete+upload as a file MoveRemote; null counts as mismatch.
    private val localHashOf: (java.nio.file.Path) -> String? = {
        try {
            HashVerifier.computeSha256Hex(it)
        } catch (_: java.io.IOException) {
            null
        }
    },
) {
    private val log = LoggerFactory.getLogger(Reconciler::class.java)

    internal var isIgnored: (path: String, isDir: Boolean) -> Boolean = { _, _ -> false }

    // NFC-clashed local paths refused by the last scan; consulted by keepFoldersHoldingUnsyncedLocalContent.
    internal var isBlocked: (path: String) -> Boolean = { _ -> false }

    // True when provider or local FS folds case (NameKey.foldsCase).
    internal var foldCase: Boolean = true
    internal val ignoredTombstones = IgnoredTombstones()

    // Tombstone isFolder is often false when the provider omits the facet; trust row or disk too.
    private fun directoryFacet(
        path: String,
        remote: CloudItem?,
        entry: SyncEntry?,
    ): Boolean {
        if (remote?.isFolder == true || entry?.isFolder == true) return true
        val local = safeResolveLocalOrNull(syncRoot, path) ?: return false
        return isDirectoryOnDisk(local)
    }

    // Avoid stat when file and directory ignore verdicts agree.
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

    internal var isDirectoryOnDisk: (java.nio.file.Path) -> Boolean = { Files.isDirectory(it) }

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
        reporter: ProgressReporter = ProgressReporter.Silent,
        syncPaths: List<String> = emptyList(),
        // When true, absent local hydrated rows re-download instead of emitting DeleteRemote.
        downloadOnly: Boolean = false,
        // When false, defer new-local creates because un-enumerated subtrees may already exist remotely.
        enumerationComplete: Boolean = true,
    ): List<SyncAction> {
        val reconcileStart = System.currentTimeMillis()
        log.info("Reconcile started: {} remote, {} local", remoteChanges.size, localChanges.size)
        if (nothingToPlan(db, remoteChanges, localChanges)) return idlePlan(log, reporter, reconcileStart).also { lastUnhydratedFolderDeletes = emptyList() }

        // Action paths stay real-local; canonical remote paths ride out-of-band via remoteTarget.
        val alias = aliasContext()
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
                val localPath = safeResolveLocalOrNull(syncRoot, path)
                val needsRefill = !item.isFolder && (localPath == null || !Files.isRegularFile(localPath))
                // Unhydrate when refill is needed so a missing file is not treated as a local delete next pass.
                if (!db.setStatusExists(item.id, unhydrate = needsRefill)) continue
                resurrectedPaths.add(path)
                trashedByRemoteId[item.id]?.let { resurrectedFromPaths.add(it.path) }
                if (needsRefill) resurrectedActions.add(SyncAction.DownloadContent(path, item))
            }
        }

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

        val totalPaths = allPaths.size
        reporter.onReconcileProgress(0, totalPaths)
        val heartbeat = ScanHeartbeat({ count -> reporter.onReconcileProgress(count, totalPaths) })
        var processed = 0

        for (path in allPaths) {
            if (path in resurrectedPaths) continue
            val remoteItem = remoteChangesLocal[path]
            val localState = localChanges[path] ?: ChangeState.UNCHANGED
            val entry = entryByPath[path]

            val remoteState =
                when {
                    remoteItem == null || ignoredTombstones.ignores(path, remoteItem, entry) -> ChangeState.UNCHANGED
                    remoteItem.deleted -> ChangeState.DELETED
                    entry == null -> ChangeState.NEW
                    // Pending-upload row has no remote observation yet: treat as remote NEW so both-new resolves it.
                    entry.remoteId == null && entry.remoteHash == null -> ChangeState.NEW
                    remoteMetadataChanged(remoteItem, entry) -> ChangeState.MODIFIED
                    else -> ChangeState.UNCHANGED
                }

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

        val coveredPaths = actions.mapTo(mutableSetOf()) { it.path }
        coveredPaths.addAll(renamedInCase)
        coveredPaths.addAll(resurrectedFromPaths)
        val recoveryStartIdx = actions.size
        // Recovery loop: re-emit DownloadContent for unhydrated rows with no active action.
        for (entry in allDbEntries) {
            if (entry.isFolder || entry.isHydrated) continue
            if (entry.remoteSize <= 0) continue
            if (entry.path in coveredPaths) continue
            if (excludePatterns.any { matchesGlob(entry.path, it) } || isIgnored(entry.path, false)) continue
            if (!SyncScope.contains(entry.path, syncPaths)) continue
            // Skip rows quarantined after a permanent 404 until a fresh delta event clears the flag.
            if (entry.downloadQuarantined) continue
            val effectiveRemote = entry.remotePath ?: entry.path
            // Never deliver another twin's bytes into this row.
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

        // Recovery loop: re-emit Upload for pending-upload rows whose file still exists unchanged.
        for (entry in allDbEntries) {
            if (entry.isFolder) continue
            if (!entry.isPendingUpload) continue
            if (entry.path in coveredPaths) continue
            if (skipRefusedPending(db, syncRoot, entry)) continue
            if (excludePatterns.any { matchesGlob(entry.path, it) } || isIgnored(entry.path, false)) continue
            if (!SyncScope.contains(entry.path, syncPaths)) continue
            val localPath = safeResolveLocalOrNull(syncRoot, entry.path) ?: continue
            if (!Files.isRegularFile(localPath)) continue
            if (caseKey(entry.path) in caseCollisionKeys) {
                actions.add(SyncAction.Conflict(entry.path, ChangeState.NEW, ChangeState.UNCHANGED, null, policyForPath(entry.path)))
                continue
            }
            actions.add(SyncAction.Upload(entry.path, remoteTarget = entry.remotePath ?: aliasTarget(alias, entry.path)))
        }

        // Synthesize missing ancestor CreateRemoteFolder actions for recovery-emitted items (sorted shallowest first).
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
        keepFolderPairsApart(actions, folderPairs(), pairing, entryByPath, ::refusal)

        val sorted = sortReconcileActions(actions)
        log.info(
            "Reconcile complete: {} actions in {}ms",
            sorted.size,
            System.currentTimeMillis() - reconcileStart,
        )
        return sorted
    }

    fun remoteToLocal(path: String): String = folderPairs().toLocal(path)

    /** Per-page streaming slice; recovery, collision guards, move detection, and sorting run in [finalizeStreaming]. */
    fun resolveSlice(
        pageRemote: Map<String, CloudItem>,
        localChanges: Map<String, ChangeState>,
        syncPaths: List<String> = emptyList(),
        downloadOnly: Boolean = false,
        // Tracks remote ids of already-dispatched streamed downloads so same-id tombstones are not dropped.
        landedRemoteId: LandedIds = LandedIds { null },
    ): List<SyncAction> {
        val alias = aliasContext()
        val pageRemoteLocal =
            if (alias.isEmpty) pageRemote
            else pageRemote.entries.associate { (k, v) -> alias.remoteToLocal(k) to v }

        return resolvePaths(pageRemoteLocal, pageRemoteLocal.keys, localChanges, syncPaths, alias, downloadOnly, landedRemoteId)
    }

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
        landedRemoteId: LandedIds,
    ): List<SyncAction> {
        val pinRules = db.getPinRules()
        val actions = mutableListOf<SyncAction>()
        val candidates = paths.filter { path -> excludePatterns.none { matchesGlob(path, it) } && SyncScope.contains(path, syncPaths) }
        // Key by stored spelling in case NFC/NFD spellings coexist in the slice.
        val requestedPaths = candidates.toHashSet()
        val entryByPath = entryLookup(candidates).values.filter { it.path in requestedPaths }.associateBy { it.path }
        val allPaths =
            candidates.filterNot { path -> ignoredWithFacet(path, pageRemoteLocal[path], entryByPath[path]) }

        for (path in allPaths) {
            val remoteItem = pageRemoteLocal[path]
            val localState = localChanges[path] ?: ChangeState.UNCHANGED
            val entry = entryByPath[path].also { landedRemoteId.noteTaken(path, remoteItem, it) }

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
                // In-flight streamed download will write this row/file; emit DeleteLocal so it gets removed.
                actions.add(SyncAction.DeleteLocal(path, remoteId = remoteItem.id))
            }
        }
        detectSliceRenames(actions, pageRemoteLocal, localChanges, alias)
        dropDownloadsOntoLocalCaseTwins(actions, localChanges)
        dropStreamedDownloadsOntoCaseTwinsOnDisk(actions, entryByPath)
        return actions
    }

    // Turn renames into moves per slice so streamed downloads do not fetch under the new path before scan-end.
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

    /** Scan-end pass for streaming reconciliation: recovery loops, collision guards, move detection, and sort. */
    fun finalizeStreaming(
        streamedActions: List<SyncAction>,
        fullRemote: Map<String, CloudItem>,
        fullLocal: Map<String, ChangeState>,
        syncPaths: List<String> = emptyList(),
        downloadOnly: Boolean = false,
        enumerationComplete: Boolean = true,
    ): List<SyncAction> {
        if (streamedActions.isEmpty() && nothingToPlan(db, fullRemote, fullLocal)) return emptyList<SyncAction>().also { lastUnhydratedFolderDeletes = emptyList() }
        val allDbEntries = db.getAllEntries()
        val entryByPath = allDbEntries.associateBy { it.path }
        val entriesByCaseKey = allDbEntries.groupBy { caseKey(it.path) }
        val caseCollisionKeys = entriesByCaseKey.filterValues { entries -> entries.size > 1 }.keys
        val entryByRemoteId = allDbEntries.mapNotNull { e -> e.remoteId?.let { it to e } }.toMap()

        val alias = aliasContext()
        val fullRemoteLocal =
            if (alias.isEmpty) fullRemote else fullRemote.entries.associate { (k, v) -> alias.remoteToLocal(k) to v }
        val actions = asBufferedPlan(streamedActions + resolveLocalOnly(alias, fullRemoteLocal.keys + movedAwayWithLocalEdit(streamedActions, fullLocal, entryByRemoteId, ::renamedContentChanged), fullLocal, syncPaths, downloadOnly))
        val coveredPaths = actions.mapTo(mutableSetOf()) { it.path }

        val renamedInCase = pairCaseOnlyRenames(actions, fullRemoteLocal, fullLocal, entriesByCaseKey, alias)
        refuseCaseTwins(actions, fullRemoteLocal, fullLocal, entryByPath, entriesByCaseKey, renamedInCase)
        coveredPaths.addAll(renamedInCase)
        val recoveryStartIdx = actions.size
        for (entry in allDbEntries) {
            if (entry.isFolder || entry.isHydrated || entry.downloadQuarantined) continue
            if (entry.remoteSize <= 0) continue
            if (entry.path in coveredPaths) continue
            if (excludePatterns.any { matchesGlob(entry.path, it) } || isIgnored(entry.path, false)) continue
            if (!SyncScope.contains(entry.path, syncPaths)) continue
            val effectiveRemote = entry.remotePath ?: entry.path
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
            actions.add(SyncAction.Upload(entry.path, remoteTarget = entry.remotePath ?: aliasTarget(alias, entry.path)))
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
        keepFolderPairsApart(actions, folderPairs(), pairing, entryByPath, ::refusal)

        return sortReconcileActions(actions)
    }

    private fun caseKey(path: String): String = NameKey.of(path, foldCase)

    // Pair local case-only renames as single remote moves before the case guard refuses them.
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

    // Refuse case twins when case folds so neither side overwrites the other (tracked vs new, local new vs new, cross-side new).
    private fun refuseCaseTwins(
        actions: MutableList<SyncAction>,
        remoteByLocalPath: Map<String, CloudItem>,
        localChanges: Map<String, ChangeState>,
        entryByPath: Map<String, SyncEntry>,
        entriesByCaseKey: Map<String, List<SyncEntry>>,
        renamedInCase: Set<String>,
    ) {
        if (!foldCase) return
        val newLocalPaths = localChanges.filterValues { it == ChangeState.NEW }.keys.filter { it !in renamedInCase }
        for (path in newLocalPaths) {
            // Check any other row sharing the key; the new file may already have its own pending-upload row.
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

    // Hold back downloads onto paths occupied by a new local case twin so neither side's bytes are lost.
    private fun dropDownloadsOntoLocalCaseTwins(
        actions: MutableList<SyncAction>,
        localChanges: Map<String, ChangeState>,
    ) {
        if (!foldCase) return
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
                        // Keep-both conflicts also download the twin next to the local file.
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

    // Streaming equivalent of [dropDownloadsOntoLocalCaseTwins]: check disk when pending-upload rows hide NEW state.
    private fun dropStreamedDownloadsOntoCaseTwinsOnDisk(
        actions: MutableList<SyncAction>,
        entryByPath: Map<String, SyncEntry>,
    ) {
        if (!foldCase) return
        actions.removeAll { a ->
            a is SyncAction.DownloadContent && entryByPath[a.path]?.isHydrated == false && hasLocalCaseTwin(a.path)
        }
    }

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

    // Translates between real-local action paths and canonical remote paths (identity when no alias is active).
    private data class AliasContext(
        val isEmpty: Boolean,
        val localToRemote: (String) -> String,
        val remoteToLocal: (String) -> String,
    ) {
        companion object {
            val IDENTITY = AliasContext(isEmpty = true, localToRemote = { it }, remoteToLocal = { it })
        }
    }

    internal var folderPairs: () -> FolderPairs = { FolderPairs.NONE }
    internal var pairing: FolderPairing? = null

    private fun aliasContext(): AliasContext =
        folderPairs().let { if (it.isEmpty) AliasContext.IDENTITY else AliasContext(isEmpty = false, localToRemote = it::toCloud, remoteToLocal = it::toLocal) }

    private fun aliasTarget(
        alias: AliasContext,
        path: String,
    ): String? {
        if (alias.isEmpty) return null
        val remote = alias.localToRemote(path)
        return if (remote != path) remote else null
    }

    private fun isTopLevelAliasFolder(path: String): Boolean = path.removePrefix("/").count { it == '/' } == 0

    private fun resolveAction(
        path: String,
        localState: ChangeState,
        remoteState: ChangeState,
        remoteItem: CloudItem?,
        entry: SyncEntry?,
        pinRules: List<Pair<String, Boolean>>,
        alias: AliasContext = AliasContext.IDENTITY,
        downloadOnly: Boolean = false,
    ): SyncAction? =
        when {
            // Both deleted
            localState == ChangeState.DELETED && remoteState == ChangeState.DELETED ->
                SyncAction.RemoveEntry(path)

            // Both new (including pending uploads whose path later appeared remotely)
            isBothNewPlan(localState, remoteState, entry, remoteItem) -> {
                val localPath = resolveLocal(path)
                when {
                    remoteItem != null && remoteItem.isFolder && Files.isDirectory(localPath) ->
                        SyncAction.CreatePlaceholder(path, remoteItem, shouldHydrate = false)
                    remoteItem != null && !remoteItem.isFolder &&
                        if (entry?.isPendingUpload == true) {
                            // Pending upload was never synced: only a proven match or sparse stub adopts.
                            provenSame(localPath, remoteItem, sameContent) || SparseProbe.isStub(localPath, remoteItem.size)
                        } else {
                            adoptableAsSameFile(localPath, remoteItem, sameContent)
                        } ->
                        SyncAction.CreatePlaceholder(path, remoteItem, shouldHydrate = shouldPin(path, remoteItem, pinRules))
                    else ->
                        SyncAction.Conflict(path, bothNewLocalState(localState, entry), remoteState, remoteItem, policyForPath(path))
                }
            }

            // Both modified
            localState == ChangeState.MODIFIED && remoteState == ChangeState.MODIFIED -> {
                val localFile = resolveLocal(path)
                if (remoteItem != null && !remoteItem.isFolder && provenSame(localFile, remoteItem, sameContent)) {
                    SyncAction.CreatePlaceholder(path, remoteItem, shouldHydrate = false)
                } else {
                    SyncAction.Conflict(path, localState, remoteState, remoteItem, policyForPath(path))
                }
            }

            // Delete vs modify conflicts
            localState == ChangeState.DELETED && remoteState == ChangeState.MODIFIED ->
                SyncAction.Conflict(path, localState, remoteState, remoteItem, policyForPath(path))
            localState == ChangeState.MODIFIED && remoteState == ChangeState.DELETED ->
                SyncAction.Conflict(path, localState, remoteState, remoteItem, policyForPath(path))

            // Remote only changes: files always hydrate via DownloadContent; folders are metadata-only.
            localState == ChangeState.UNCHANGED && remoteState == ChangeState.NEW && remoteItem != null ->
                if (remoteItem.isFolder) {
                    SyncAction.CreatePlaceholder(path, remoteItem, shouldHydrate = false)
                } else {
                    SyncAction.DownloadContent(path, remoteItem)
                }
            localState == ChangeState.UNCHANGED && remoteState == ChangeState.MODIFIED && remoteItem != null ->
                if (remoteItem.isFolder) {
                    // Folder mtime moves with its children; only a tracked file turning into a folder updates.
                    if (entry?.isFolder == true) null else SyncAction.UpdatePlaceholder(path, remoteItem, wasHydrated = false)
                } else if (remoteContentUnchanged(remoteItem, entry)) {
                    SyncAction.TouchMetadata(path, remoteItem)
                } else {
                    SyncAction.DownloadContent(path, remoteItem)
                }
            localState == ChangeState.UNCHANGED && remoteState == ChangeState.DELETED ->
                // Nothing left to delete when no alive row exists and disk is already absent.
                if (entry == null && isAbsentLocally(path)) {
                    null
                } else {
                    SyncAction.DeleteLocal(path, remoteId = remoteItem?.id)
                }

            // Local only changes
            localState == ChangeState.NEW && remoteState == ChangeState.UNCHANGED -> {
                val local = resolveLocal(path)
                if (Files.isDirectory(local)) {
                    val target = aliasTarget(alias, path)
                    // Top-level alias folder is adopted as-is; only subfolders create remote folders.
                    if (target != null && isTopLevelAliasFolder(path)) {
                        null
                    } else {
                        SyncAction.CreateRemoteFolder(path, remoteTarget = target)
                    }
                } else {
                    SyncAction.Upload(path, remoteTarget = aliasTarget(alias, path))
                }
            }
            // Unhydrated row modified locally: local bytes replaced an unseen remote version, so keep both.
            localState == ChangeState.MODIFIED && remoteState == ChangeState.UNCHANGED &&
                entry != null && !entry.isHydrated && !entry.isFolder && entry.remoteId != null ->
                SyncAction.Conflict(
                    path,
                    localState,
                    remoteState,
                    remoteItem ?: CloudItem(
                        id = entry.remoteId!!, // no smart cast across modules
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
                // Pass remoteId for replace-in-place and remotePath so twins never upload to their decorated name.
                SyncAction.Upload(path, remoteId = entry?.remoteId, remoteTarget = entry?.remotePath ?: aliasTarget(alias, path))
            localState == ChangeState.DELETED && remoteState == ChangeState.UNCHANGED ->
                when {
                    // Never-uploaded row vanished locally: drop the row regardless of hydration.
                    entry != null && entry.remoteId == null -> SyncAction.RemoveEntry(path)
                    // Unhydrated file row missing locally was never fulfilled, not user-deleted; re-download unless quarantined.
                    entry != null && !entry.isHydrated && !entry.isFolder -> {
                        if (entry.downloadQuarantined) {
                            null
                        } else {
                            SyncAction.DownloadContent(path, remoteItem ?: recordedItem(entry, path))
                        }
                    }
                    // In download-only mode, absent hydrated files re-download instead of deleting remotely.
                    downloadOnly && entry != null && entry.isHydrated && !entry.isFolder -> {
                        SyncAction.DownloadContent(path, remoteItem ?: recordedItem(entry, path))
                    }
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
        if (pairing?.keepsBoth(path) == true) ConflictPolicy.KEEP_BOTH else conflictPolicyFor(conflictOverrides, path, defaultPolicy)

    // Aim new local items below a twin folder at its canonical remote path.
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

    // Keep local folders holding unsynced or unreported entries; recreate them remotely instead of deleting the subtree.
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

    // Drop remote folder deletes when the plan still fetches live remote children below them.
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

    // Drop remote folder deletes when the listing shows live unplanned children below them (excluded, ignored, or untracked).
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
        alias: AliasContext = AliasContext.IDENTITY,
    ) {
        val deletes = actions.filterIsInstance<SyncAction.DeleteRemote>()
        if (deletes.isEmpty()) return

        val matchedFolderDeletes = pairFolderMoves(actions, deletes, entryByPath, ::isAbsentLocally) { aliasTarget(alias, it) }

        // Group uploads by size once (O(U) probes) instead of probing per (delete × upload) pair.
        // An upload with a remote id is an in-place edit, never a move destination.
        val uploads = actions.filterIsInstance<SyncAction.Upload>().filter { it.remoteId == null }
        val uploadsBySize: Map<Long, List<SyncAction.Upload>> =
            uploads
                .mapNotNull { up ->
                    val info = localFsProbe(resolveLocal(up.path)) ?: return@mapNotNull null
                    up to info.size
                }.groupBy({ it.second }, { it.first })

        val candidateHashes = HashMap<String, String?>()

        val matchedUploads = mutableSetOf<String>()
        val pairedActions = identitySet<SyncAction>()
        for (del in deletes) {
            if (del.path in matchedFolderDeletes) continue
            val entry = entryByPath[del.path] ?: continue
            if (entry.isFolder || entry.remoteId == null) continue

            // Require same basename or same parent in addition to size match; bytes are verified below.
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
            // Ambiguous (2+) or unverified byte mismatch falls back to independent DeleteRemote + Upload.
            val candidate =
                candidates.singleOrNull()?.takeIf {
                    movesVerifiedBytes(entry, it.path, candidateHashes)
                } ?: continue
            pairedActions.add(del)
            pairedActions.add(candidate)
            actions.add(
                SyncAction.MoveRemote(
                    path = candidate.path,
                    fromPath = del.path,
                    remoteId = entry.remoteId!!, // no smart cast across modules
                    remoteTarget = aliasTarget(alias, candidate.path),
                ),
            )
            matchedUploads.add(candidate.path)
        }
        // Remove paired objects by identity in a single pass.
        actions.removeAll { it in pairedActions }
    }

    // Verify candidate bytes via localHash or provider hash; with neither, require same basename across folders.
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
        return try {
            compare(resolveLocal(candidatePath), recordedItem(entry, entry.path)) == true
        } catch (_: java.io.IOException) {
            false
        }
    }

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
        localChanges: Map<String, ChangeState>,
        alias: AliasContext = AliasContext.IDENTITY,
        resurrectedPaths: Set<String> = emptySet(),
    ) {
        // Include both-new file conflicts so a rename onto an unsynced local file preserves the occupant.
        val candidates = actions.filter {
            it is SyncAction.CreatePlaceholder || it is SyncAction.DownloadContent || isBothNewFileConflict(it, ::resolveLocal)
        }
        if (candidates.isEmpty()) return

        val replacedCandidates = identitySet<SyncAction>()
        val carried = CarriedRenameChildren()
        val movedFromPaths = HashMap<String, String>()
        val plannedMoves = actions.mapNotNullTo(HashSet()) { (it as? SyncAction.MoveLocal)?.let { m -> m.fromPath to m.path } }
        for (candidate in candidates) {
            val canonicalPath = if (alias.isEmpty) candidate.path else alias.localToRemote(candidate.path)
            val remoteItem = remoteChanges[canonicalPath] ?: continue
            val oldEntry = entryByRemoteId[remoteItem.id] ?: continue
            // Compare against the row's effective remote path so aliased rows are not mistaken for renames.
            val oldEffectiveRemote = PathNormalizer.nfc(oldEntry.remotePath ?: oldEntry.path)
            val becameTwin = oldEntry.path != candidate.path && DuplicateNames.keyOf(canonicalPath, remoteItem.path) != null
            if (oldEffectiveRemote == remoteItem.path && !becameTwin) continue
            if ((oldEntry.path to candidate.path) in plannedMoves && renamedContentChanged(remoteItem, oldEntry)) continue

            replacedCandidates.add(candidate)
            movedFromPaths[oldEntry.path] = remoteItem.id
            // Another live item took the folder's old path: keep actions below it.
            val oldPlaceTaken = remoteChanges[oldEffectiveRemote]?.let { !it.deleted && it.id != remoteItem.id } == true
            if (oldEntry.isFolder && !oldPlaceTaken) carried.folderLeft(oldEntry.path)
            actions.add(
                SyncAction.MoveLocal(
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
                action in replacedCandidates || leftAtOldPath(action, movedFromPaths)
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

    private fun resolveLocal(remotePath: String): java.nio.file.Path = safeResolveLocal(syncRoot, remotePath)

    // SecurityException (outside sync root) counts as absent; InvalidPathException keeps the action for apply-time rejection.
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
        // Bounded below SQLite's parameter limit to keep database monitor holds short.
        const val ENTRY_LOOKUP_CHUNK = 500

        internal fun renamedContentChanged(
            item: CloudItem,
            old: SyncEntry,
        ): Boolean =
            when {
                item.isFolder || old.isFolder -> false
                item.hash != null && old.remoteHash != null -> item.hash != old.remoteHash
                else -> item.size != old.remoteSize || item.modified != old.remoteModified
            }

        internal fun entriesByPathsChunked(
            db: StateDatabase,
            paths: Collection<String>,
        ): Map<String, SyncEntry> {
            val found = HashMap<String, SyncEntry>(paths.size * 2)
            for (chunk in paths.chunked(ENTRY_LOOKUP_CHUNK)) found.putAll(db.getEntriesByPaths(chunk))
            return found
        }

        /** Parent path segments: `/A/B/file.bin` -> `["A", "B"]`. */
        fun parentSegments(path: String): List<String> {
            val trimmed = path.removePrefix("/")
            if (trimmed.isEmpty()) return emptyList()
            val parts = trimmed.split('/')
            return if (parts.size <= 1) emptyList() else parts.dropLast(1)
        }

        /** Number of leading path segments shared by [a] and [b]. */
        fun commonPrefixSegments(
            a: List<String>,
            b: List<String>,
        ): Int {
            var i = 0
            while (i < a.size && i < b.size && a[i] == b[i]) i++
            return i
        }

        /** Combined `isRegularFile` + `size` in one `readAttributes` call; null on non-regular or IO error. */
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

// Ancestor folders with a live remote action (non-delete) planned below them.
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

// Skip loading the table when both sides are empty and no rows await recovery.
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

// Never delete remote folders above the active sync scope.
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

// Match overrides on segment boundaries; most specific wins regardless of map order.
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

// Both-new equal-size files adopt unless content check proves mismatch; zero-only stubs always adopt.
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

// Unreadable or indeterminate files return false so both-modified conflicts are kept.
private fun provenSame(
    localFile: Path,
    remoteItem: CloudItem,
    sameContent: ((Path, CloudItem) -> Boolean?)?,
): Boolean = Files.isRegularFile(localFile) && try { sameContent?.invoke(localFile, remoteItem) == true } catch (_: java.io.IOException) { false }

private fun isBothNewFileConflict(
    action: SyncAction,
    localFile: (String) -> Path,
): Boolean =
    action is SyncAction.Conflict &&
        action.localState == ChangeState.NEW &&
        action.remoteState == ChangeState.NEW &&
        action.remoteItem?.isFolder == false &&
        Files.isRegularFile(localFile(action.path), java.nio.file.LinkOption.NOFOLLOW_LINKS)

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

// Returns the first unreported child under folderPath, or folderPath itself if the walk fails with IOException.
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
    landedRemoteId: LandedIds,
): Boolean =
    remoteState == ChangeState.DELETED && localState == ChangeState.UNCHANGED && entry == null &&
        landedRemoteId.landedIdAt(path)?.let { tombstone.id.isEmpty() || it == tombstone.id } == true

// Identity set so two equal data-class actions stay distinct entries in the plan.
private fun <T> identitySet(): MutableSet<T> = java.util.Collections.newSetFromMap(java.util.IdentityHashMap())

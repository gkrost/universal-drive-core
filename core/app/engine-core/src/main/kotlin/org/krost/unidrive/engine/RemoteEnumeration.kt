package org.krost.unidrive.engine

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.http.AttemptOutcome
import org.krost.unidrive.CloudItem
import org.krost.unidrive.ProviderException
import org.krost.unidrive.engine.RemoteGather.Companion.applyReverseTop
import org.krost.unidrive.engine.RemoteGather.RemoteMerge
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.EnumerationStatus
import org.krost.unidrive.sync.EnumerationTracker
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.model.replaysAsEdit
import org.krost.unidrive.sync.setSyncStateIfChanged
import org.slf4j.Logger
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

/**
 * One-way remote -> state.db refresh for mount views: single-flight, progress tracking on [tracker],
 * failure streak backoff, and reap guards (deletions flip rows only on a complete enumeration;
 * bulk disappearances require corroboration; paths holding unsynced cache edits are never reaped).
 */
class RemoteEnumeration(
    private val gather: RemoteGather,
    private val db: StateDatabase,
    val tracker: EnumerationTracker,
    val reapGuards: ReapGuards,
    private val log: Logger,
    // How many remote rows one merge transaction upserts.
    private val mergeChunkRows: Int = MERGE_CHUNK_ROWS,
    // Profile key `bulk_reap_guard`; false reaps bulk disappearances immediately.
    private val bulkReapGuard: Boolean = true,
) {
    /** Late-bound hydration hooks consulted before the reap evicts a cache file. */
    class ReapGuards(
        val uploadInFlight: (path: String) -> Boolean = { false },
        val cachePathOf: (path: String) -> Path,
    ) {
        @Volatile
        var onCacheCopyDropped: (path: String) -> Unit = {}

        /** Runs the move of a copy or tree after its row; `move` returns false when the copy stays put. */
        @Volatile
        var aroundCopyMove: (from: String, to: String, move: () -> Boolean) -> Unit = { _, _, move -> move() }

        @Volatile
        var openPaths: () -> Set<String> = { emptySet() }

        @Volatile
        var setOpenCopyAside: (row: SyncEntry) -> OpenCopy = { OpenCopy.NOT_OPEN }

        /** Receives paths changed in state.db once per enumeration that changed any. */
        @Volatile
        var onPathsChanged: (paths: Set<String>) -> Unit = {}

        /**
         * True when [path] may hold the only copy of an edit the cloud has not seen (upload queued/in flight,
         * pending upload row, edit base set, cache newer than lastSynced, or recovery-replayable edit).
         */
        fun holdsUnsyncedEdit(
            path: String,
            row: SyncEntry?,
        ): Boolean {
            if (uploadInFlight(path)) return true
            if (row == null) return false
            if (row.isPendingUpload) return true
            // Folders have no bytes of their own and their directory mtime moves with children.
            if (row.isFolder) return false
            return runCatching {
                val cachePath = cachePathOf(path)
                Files.exists(cachePath) &&
                    (row.editBase != null || Files.getLastModifiedTime(cachePath).toMillis().let { copy ->
                        val size = Files.size(cachePath)
                        copy > row.lastSynced.toEpochMilli() ||
                            (copy == row.localMtime && row.localSize != null && size != row.localSize) ||
                            row.replaysAsEdit(copy, size)
                    })
            }.getOrDefault(false)
        }

        /** True when the cache copy of [row] has no unsent edit and matches baseline mtime and size. */
        fun cacheIsPlainCopy(row: SyncEntry): Boolean {
            if (holdsUnsyncedEdit(row.path, row)) return false
            val baselineMtime = row.localMtime ?: return false
            val baselineSize = row.localSize ?: return false
            return runCatching {
                val cachePath = cachePathOf(row.path)
                Files.getLastModifiedTime(cachePath).toMillis() == baselineMtime && Files.size(cachePath) == baselineSize
            }.getOrDefault(false)
        }
    }

    // Single-flight guard across all callers so concurrent passes cannot race cursor promotion or deferredMissing.
    internal val enumerateInFlight = java.util.concurrent.atomic.AtomicBoolean(false)

    private val passes = PassGate(enumerateInFlight)

    // In-memory: paths deferred by the bulk-disappearance guard until a second consecutive complete enumeration misses them.
    private var deferredMissing: Set<String> = emptySet()

    private val deferredReapWarned: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

    val goneFolders: GoneFolderTombstone = GoneFolderTombstone(gather, db, reapGuards, enumerateInFlight, log)


    /**
     * One-way remote -> state.db refresh (never scans sync_root or sends deletes).
     * With [joinWaitMs] set, callers losing the single-flight race wait for the active pass instead of returning `skipped`.
     */
    suspend fun enumerate(
        reset: Boolean,
        joinWaitMs: Long? = null,
    ): EnumerateResult {
        return when (val claim = passes.claim()) {
            is PassGate.Claim.Won -> passes.runClaimed(claim.pass) { enumerateRemoteIntoStateLocked(reset) }
            is PassGate.Claim.Lost -> if (joinWaitMs == null) EnumerateResult(ok = true, skipped = true) else passes.join(claim, joinWaitMs)
        }
    }

    private fun isCredentialRejection(e: Throwable): Boolean = e is AuthenticationException

    // Maps failure to `last_error_code`: `auth_rejected`, `http_<status>`, transport class, `decode`, or `internal`.
    private fun errorCodeOf(e: Exception): String {
        if (e is AuthenticationException) return "auth_rejected"
        if (e is ProviderException && e.httpStatus != null) return "http_" + e.httpStatus
        val transport = AttemptOutcome.ofFailure(e)
        if (transport != AttemptOutcome.IO) return transport.wire
        val chain = generateSequence<Throwable>(e) { it.cause?.takeIf { cause -> cause !== it } }.take(CAUSE_DEPTH).toList()
        val responseStatus = chain.asSequence().drop(1).filterIsInstance<ProviderException>().mapNotNull { it.httpStatus }.firstOrNull()
        return when {
            chain.any { it is java.io.IOException } -> transport.wire
            chain.any { it.isDecodeFailure() } -> "decode"
            responseStatus != null -> "http_$responseStatus"
            else -> "internal"
        }
    }

    // kotlinx.serialization is not on this module's classpath; detect SerializationException by class name.
    private fun Throwable.isDecodeFailure(): Boolean = generateSequence<Class<*>>(javaClass) { it.superclass }.any { it.simpleName == "SerializationException" }

    private fun recordEnumerateFailureStreak() {
        val streak = (db.getSyncState(FAILURE_STREAK_KEY)?.toIntOrNull() ?: 0) + 1
        db.setSyncState(FAILURE_STREAK_KEY, streak.toString())
    }

    private suspend fun enumerateRemoteIntoStateLocked(reset: Boolean): EnumerateResult {
        tracker.begin()
        try {
            val result = SpilledChanges.nextTo(db, log).also(onSpillOpened).use { runEnumeration(reset, it) }
            // Settle before leaving RUNNING so immediate follow-up callers see the updated status.
            if (result.ok) {
                settleStatus()
                tracker.succeeded()
            }
            return result
        } catch (e: CancellationException) {
            settleStatus()
            throw e
        } catch (e: Exception) {
            recordEnumerateFailureStreak()
            settleStatus()
            tracker.failed(e.message ?: e.javaClass.simpleName, authRejected = isCredentialRejection(e), code = errorCodeOf(e))
            throw e
        } finally {
            tracker.aborted()
        }
    }

    private class SettledStatus(
        val first: Boolean,
        val lastScanComplete: Boolean?,
        val unreachableItems: Int?,
        val outsideRootItems: Int?,
        val outsideRootFolders: Int?,
        val droppedItems: Int?,
        val duplicateNames: Int?,
        val skippedPaths: List<String>?,
        val lastFullScanMs: Long?,
    )

    // Cached sync_state fields refreshed when each attempt ends, so status() never waits on SQLite locks.
    private val settledStatus = AtomicReference<SettledStatus?>(null)

    internal var onSpillOpened: (SpilledChanges) -> Unit = {}

    internal var settledStatusRead: () -> Unit = {}

    private fun readSettledStatus() =
        SettledStatus(
            first = gather.cursorState.deltaCursor.isNullOrEmpty(),
            lastScanComplete = gather.cursorState.pendingComplete.strict,
            unreachableItems = db.getSyncState(RemoteGather.UNREACHABLE_ITEMS_KEY)?.toIntOrNull()?.takeIf { it > 0 },
            outsideRootItems = db.getSyncState(OutsideRoot.ITEMS_KEY)?.toIntOrNull()?.takeIf { it > 0 },
            outsideRootFolders = db.getSyncState(OutsideRoot.FOLDERS_KEY)?.toIntOrNull()?.takeIf { it > 0 },
            droppedItems = db.getSyncState(RemoteGather.DROPPED_ITEMS_KEY)?.toIntOrNull()?.takeIf { it > 0 },
            duplicateNames = DuplicateNames.decoratedTwins(db.rowsWithRemotePath()).size.takeIf { it > 0 },
            skippedPaths = gather.cursorState.skippedPaths
                ?.split('\n')
                ?.filter { it.isNotEmpty() }
                ?.takeIf { it.isNotEmpty() }
                ?.take(RemoteGather.SKIPPED_PATHS_KEPT),
            lastFullScanMs = gather.cursorState.lastFullScan?.let { runCatching { Instant.parse(it).toEpochMilli() }.getOrNull() },
        ).also { settledStatusRead() }

    /** Refreshes the in-memory [status] fields from state.db after a pass run outside [enumerate]. */
    fun settleStatus() {
        runCatching { readSettledStatus() }.onSuccess(settledStatus::set)
    }

    /** Returns enumeration status from memory without blocking on SQLite write locks. */
    fun status(): EnumerationStatus {
        val status = tracker.snapshot()
        if (status.state == EnumerationStatus.State.RUNNING) return status
        val settled =
            settledStatus.get()
                ?: runCatching { readSettledStatus() }.getOrNull()?.let { read ->
                    if (settledStatus.compareAndSet(null, read)) read else settledStatus.get()
                }
                ?: return status
        return status.copy(
            first = settled.first,
            lastScanComplete = settled.lastScanComplete,
            unreachableItems = settled.unreachableItems,
            outsideRootItems = settled.outsideRootItems,
            outsideRootFolders = settled.outsideRootFolders,
            droppedItems = settled.droppedItems,
            duplicateNames = settled.duplicateNames,
            skippedPaths = settled.skippedPaths,
            lastSuccessAtMs = status.lastSuccessAtMs ?: settled.lastFullScanMs,
        )
    }

    private fun previousFullEnumeration(): EnumerationTracker.Expected? {
        val items = db.getSyncState(FULL_ENUMERATION_ITEMS_KEY)?.toIntOrNull() ?: return null
        return EnumerationTracker.Expected(
            items = items,
            folders = db.getSyncState(FULL_ENUMERATION_FOLDERS_KEY)?.toIntOrNull(),
            durationMs = db.getSyncState(FULL_ENUMERATION_MS_KEY)?.toLongOrNull(),
        )
    }

    private fun recordFullEnumeration(
        remoteChanges: Map<String, CloudItem>,
        listingMs: Long,
    ) {
        var items = 0
        var folders = 0
        for (item in remoteChanges.values) {
            if (item.deleted) continue
            items++
            if (item.isFolder) folders++
        }
        db.setSyncState(FULL_ENUMERATION_ITEMS_KEY, items.toString())
        db.setSyncState(FULL_ENUMERATION_FOLDERS_KEY, folders.toString())
        db.setSyncState(FULL_ENUMERATION_MS_KEY, listingMs.toString())
    }

    @Suppress("CyclomaticComplexMethod", "LongMethod", "NestedBlockDepth") // Ordered transaction flow for enumeration phases and recovery guards.
    private suspend fun runEnumeration(reset: Boolean, spill: SpilledChanges): EnumerateResult {
        // Clear only delta_cursor (not db.resetAll) so a failed gather never leaves an empty view.
        gather.applyScopeTransition()
        if (reset) gather.cursorState.setDeltaCursor("")
        val cursorEmpty = gather.cursorState.deltaCursor.isNullOrEmpty()
        val recoveryPass = db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        tracker.baseline(
            first = cursorEmpty,
            expected = if (cursorEmpty || gather.deltaIsFullListing) previousFullEnumeration() else null,
            recovery = recoveryPass,
        )
        val gatherStartedAt = Instant.now()
        val preGatherTrackedRows = db.getEntryCount()
        val remoteChanges: Map<String, CloudItem> =
            try {
                spill.also { gather.gather(progress = tracker, changes = it); it.keys.removeAll { key -> !gather.isTracked(key) }; gather.expandDeletedFolders(it) }
            } catch (e: ProviderException) {
                recordEnumerateFailureStreak()
                settleStatus()
                tracker.failed(e.message ?: e.javaClass.simpleName, authRejected = isCredentialRejection(e), code = errorCodeOf(e))
                return EnumerateResult(ok = false, error = e.message)
            }
        val stillDeferredPending = gather.rereadDeferredPending(spill)
        val listingMs = tracker.saving(remoteChanges.count { !it.value.deleted })
        db.setSyncStateIfChanged(FAILURE_STREAK_KEY, "0")
        val complete = gather.cursorState.pendingComplete.ignoringCase ?: true
        val canonicalToLocalTop = gather.canonicalToLocalTop(remoteChanges)
        val trackedRows = db.getEntryCount()
        val bulkThreshold = maxOf(BULK_REAP_ABSOLUTE, (trackedRows * BULK_REAP_FRACTION).toInt())
        var reaped = 0
        val reapedViewPaths = mutableSetOf<String>()
        var nextDeferred = emptySet<String>()
        var reapsDeferred = false
        // Evict cache files after commit to keep SQLite write locks short.
        val cacheEvictions = mutableListOf<CacheEviction>()
        var upsertedViewPaths: Set<String> = emptySet()
        var movedView: List<RemoteMerge.Move> = emptyList()
        // Merge in chunked transactions so mount readers wait at most one chunk; folder renames move subtrees first.
        val open = OpenFiles(db, reapGuards)
        val folderMoves = gather.moveRenamedFolders(remoteChanges, canonicalToLocalTop)
        val merges =
            spill.sortedChunks(mergeChunkRows).map { chunkMap ->
                db.batch { gather.updateRemoteEntries(chunkMap, canonicalToLocalTop, remoteChanges, keepPendingUploads = true, cacheIsPlainCopy = reapGuards::cacheIsPlainCopy) }
            }.toList()
        val newlyDeferredPending = merges.flatMapTo(java.util.LinkedHashSet()) { it.deferredPendingPaths }
        gather.saveDeferredPendingPaths(
            if (complete && gather.cursorState.lastGatherFull.strict == true) {
                newlyDeferredPending
            } else {
                stillDeferredPending + newlyDeferredPending
            },
        )
        upsertedViewPaths =
            buildSet {
                folderMoves.forEach { add(it.from); add(it.to) }
                merges.forEach { addAll(it.changedPaths) }
            }
        val allMoves = folderMoves + merges.flatMap { it.moved }
        // The renames the cloud made, read from the merged rows before anything else moves them.
        val renames = RemoteRenames.of(allMoves, db)
        movedView =
            allMoves.map {
                RemoteMerge.Move(applyReverseTop(it.from, canonicalToLocalTop), applyReverseTop(it.to, canonicalToLocalTop))
            }
        // Carry cache copies across moves so they don't become orphaned.
        open.setAsideAfterMerge()
        for (move in allMoves) carryCacheCopy(move.from, move.to, reapGuards, log)
        for (old in merges.flatMap { it.replaced }) dropReplacedCacheCopy(old, reapGuards, log)
        if (complete) {
            val missingNow = reapableTombstones(db, remoteChanges, log)
            val bulk = bulkReapGuard && missingNow.size > bulkThreshold
            val corroborated = if (bulk) missingNow.intersect(deferredMissing) else missingNow
            val rows = mutableListOf<Pair<String, SyncEntry>>()
            val snapshots = mutableMapOf<String, CacheEviction>()
            for (path in corroborated) {
                val row = pairedRow(db, path, remoteChanges.getValue(path)).row ?: continue
                val opened = reapGuards.setOpenCopyAside(row)
                if (opened == OpenCopy.SET_ASIDE) {
                    deferredReapWarned.remove(path)
                    reapedViewPaths.add(applyReverseTop(row.path, canonicalToLocalTop))
                    reaped++
                    continue
                }
                val snapshot = cacheEvictionSnapshot(row.path, reapGuards, log)
                if (opened == OpenCopy.HELD || reapGuards.holdsUnsyncedEdit(row.path, row)) {
                    // Warn once per path rather than every poll interval.
                    val msg = "enumerate: deferring reap of {} — its hydration cache may hold the only copy of an un-uploaded edit"
                    log.debug(msg, path)
                    if (deferredReapWarned.add(path)) log.warn(msg, LogPath.of(path))
                    continue
                }
                deferredReapWarned.remove(path)
                rows += path to row
                if (snapshot != null) snapshots[row.path] = snapshot
            }
            val reapedPaths = db.markDeletedChunked(
                rows.map { it.second.path }, expectedRows = rows.associate { it.second.path to it.second },
            ).toHashSet()
            for ((_, row) in rows) {
                if (row.path !in reapedPaths) continue
                snapshots[row.path]?.let(cacheEvictions::add)
                reapedViewPaths.add(applyReverseTop(row.path, canonicalToLocalTop))
                reaped++
            }
            if (bulk) {
                val deferred = missingNow - corroborated
                nextDeferred = missingNow
                if (deferred.isNotEmpty()) {
                    reapsDeferred = true
                    log.warn(
                        "enumerate: bulk disappearance ({} paths > threshold {}); deferring {} uncorroborated path(s) to the next complete enumeration",
                        missingNow.size,
                        bulkThreshold,
                        deferred.size,
                    )
                }
            }
        }
        evictCacheCopies(cacheEvictions, reapGuards)
        // Only consecutive complete enumerations corroborate a bulk disappearance.
        deferredMissing = if (complete) nextDeferred else emptySet()
        gather.refreshTrash()
        gather.promotePendingCursor()
        // Settle latch last so a crash beforehand forces another full listing.
        settleRecoveryLatch(remoteChanges, preGatherTrackedRows, reapsDeferred)
        gather.boundIncompleteRecovery(remoteChanges, gatherStartedAt)
        if (complete && gather.cursorState.lastGatherFull.strict == true) recordFullEnumeration(remoteChanges, listingMs)
        val upserted = upsertedViewPaths.size
        if (upserted > 0 || reaped > 0) {
            val changedPaths: Set<String> = (upsertedViewPaths + reapedViewPaths).also { reapGuards.onPathsChanged(it) }
            logRemoteChanges(changedPaths, reapedViewPaths, renames, log)
            gather.invalidateView(changedPaths, false, movedView)
        }
        val recoveryPending = db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        return EnumerateResult(ok = true, upserted = upserted, reaped = reaped, complete = complete, recoveryPending = recoveryPending)
    }

    // Settles INCOMPLETE_ENUMERATION_KEY and re-arms it when a bulk reap was deferred on an incremental provider.
    private fun settleRecoveryLatch(
        remoteChanges: Map<String, CloudItem>,
        preGatherTrackedRows: Int,
        reapsDeferred: Boolean,
    ) {
        val fullListing = gather.cursorState.lastGatherFull.strict == true
        val observedAlive = remoteChanges.values.count { !it.deleted }
        val shrinkBaseline = gather.outsideRoot.baseline(preGatherTrackedRows)
        val shrinkWarning = if (fullListing) RemoteGather.remoteShrinkWarningOrNull(observedAlive, shrinkBaseline) else null
        if (shrinkWarning != null && db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true) {
            log.warn(
                "enumerate: the full listing observed only {} live item(s) against {} tracked rows; keeping the recovery latch",
                observedAlive,
                shrinkBaseline,
            )
        }
        gather.settleRecoveryLatch(scoped = false, shrinkWarning = shrinkWarning, reapsDeferred = reapsDeferred)
        if (reapsDeferred && !gather.deltaIsFullListing && db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) != true) {
            db.setSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY, "true")
            log.info("enumerate: the deletions the bulk guard held back need a second full listing; the next pass lists the whole drive to corroborate them")
        }
    }

    companion object {
        private const val CAUSE_DEPTH = 8

        const val JOIN_MAX_WAIT_MS: Long = 600_000
        const val FAILURE_STREAK_KEY: String = "enumerate_failure_streak"

        const val BULK_REAP_ABSOLUTE: Int = 50
        const val BULK_REAP_FRACTION: Double = 0.20

        // Rows per merge transaction to bound reader lock waits.
        const val MERGE_CHUNK_ROWS: Int = 1_000

        const val FULL_ENUMERATION_ITEMS_KEY: String = "last_full_enumeration_items"
        const val FULL_ENUMERATION_FOLDERS_KEY: String = "last_full_enumeration_folders"
        const val FULL_ENUMERATION_MS_KEY: String = "last_full_enumeration_ms"
    }
}

internal data class CacheEviction(val path: String, val cache: Path, val stamp: CacheStamp)
internal data class CacheStamp(val mtime: FileTime, val size: Long, val key: Any?)

private fun cacheStamp(path: Path): CacheStamp? = runCatching {
    val attrs = Files.readAttributes(path, BasicFileAttributes::class.java)
    CacheStamp(attrs.lastModifiedTime(), attrs.size(), attrs.fileKey())
}.getOrNull()

// Snapshot before safety check so a later write cannot become the eviction baseline.
internal fun cacheEvictionSnapshot(
    path: String,
    guards: RemoteEnumeration.ReapGuards,
    log: Logger,
): CacheEviction? = CachePaths.forRow(path, log, guards.cachePathOf)?.let { cache ->
    cacheStamp(cache)?.let { CacheEviction(path, cache, it) }
}

// Deletes cache copies only if no upload is queued and mtime/size/fileKey match the pre-commit snapshot.
internal fun evictCacheCopies(
    cacheEvictions: List<CacheEviction>,
    reapGuards: RemoteEnumeration.ReapGuards,
) {
    for ((path, cachePath, stamp) in cacheEvictions) {
        runCatching {
            if (reapGuards.uploadInFlight(path)) return@runCatching
            val unchanged = cacheStamp(cachePath) == stamp
            if (unchanged) {
                Files.deleteIfExists(cachePath)
                if (!Files.exists(cachePath)) reapGuards.onCacheCopyDropped(path)
            }
        }
    }
}

// Drops [old]'s cache copy when replaced by an item of the other kind, preserving unsent file edits.
private fun dropReplacedCacheCopy(
    old: SyncEntry,
    reapGuards: RemoteEnumeration.ReapGuards,
    log: Logger,
) {
    val cache = CachePaths.forRow(old.path, log, reapGuards.cachePathOf) ?: return
    if (!old.isFolder && reapGuards.holdsUnsyncedEdit(old.path, old)) {
        log.warn("enumerate: the cache copy of {} may hold the only copy of an edit and stands where the cloud now has a folder", LogPath.of(old.path))
        log.debug("enumerate: the cache copy of {} may hold the only copy of an edit and stands where the cloud now has a folder", old.path)
        return
    }
    runCatching { Files.deleteIfExists(cache) }
    if (!Files.exists(cache)) runCatching { reapGuards.onCacheCopyDropped(old.path) }
}

internal fun rowOfTombstone(
    db: StateDatabase,
    path: String,
): SyncEntry? = db.getEntry(path) ?: db.getEntryByRemotePath(path)

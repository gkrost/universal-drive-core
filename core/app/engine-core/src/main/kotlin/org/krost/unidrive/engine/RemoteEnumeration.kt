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
 * The one-way remote -> state.db refresh a mount serves its view from: one attempt at a time, its progress and status on
 * [tracker], the failure streak the daemon's poller backs off from, and the reap rules: a remote deletion flips a row
 * only on a complete enumeration, a bulk disappearance waits for a second complete one, and a path whose hydration cache
 * may hold the only copy of an edit is never reaped.
 *
 * The gather, the cursor and the state commit belong to [gather]; the hydration layer's view of its own uploads comes in
 * through [reapGuards].
 */
class RemoteEnumeration(
    private val gather: RemoteGather,
    private val db: StateDatabase,
    // What a client may ask about the enumeration (see status). The daemon's poller records on the same tracker when it
    // tries again after a failure.
    val tracker: EnumerationTracker,
    val reapGuards: ReapGuards,
    // The engine's logger, so the log lines keep their logger name.
    private val log: Logger,
    // How many remote rows one merge transaction upserts; tests drive chunk boundaries with a few items.
    private val mergeChunkRows: Int = MERGE_CHUNK_ROWS,
    // The bulk-disappearance corroboration guard; false reaps a bulk disappearance at once. The daemon passes the
    // profile key `bulk_reap_guard` (default off).
    private val bulkReapGuard: Boolean = true,
) {
    /**
     * What the reap asks the hydration layer before it evicts a cache file. Both are
     * late-bound in the CLI wiring (the hydration layer is built after the engine).
     */
    class ReapGuards(
        // Whether a hydration upload of the path is queued or in flight (an open_write returned Ok but its upload has not
        // landed): a queued edit's only copy is never deleted under its upload.
        val uploadInFlight: (path: String) -> Boolean = { false },
        // The hydration-cache file of a logical path.
        val cachePathOf: (path: String) -> Path,
    ) {
        /**
         * Told when the reap has removed a path's cache copy from the disk. Late-bound by the hydration layer, as the
         * next two; a no-op until then.
         */
        @Volatile
        var onCacheCopyDropped: (path: String) -> Unit = {}

        /** Runs the move of a copy or a tree of them after its row; `move` answers false when the copy stays put. */
        @Volatile
        var aroundCopyMove: (from: String, to: String, move: () -> Boolean) -> Unit = { _, _, move -> move() }

        @Volatile
        var openPaths: () -> Set<String> = { emptySet() }

        /** Asked with a row whose file is gone from the cloud, before the row or its copy is judged. */
        @Volatile
        var setOpenCopyAside: (row: SyncEntry) -> OpenCopy = { OpenCopy.NOT_OPEN }

        /**
         * Told the paths a listing's merge or reap changed in state.db (the set the view is invalidated with), once per
         * enumeration that changed any. An alive folder among them was just seen by the listing.
         */
        @Volatile
        var onPathsChanged: (paths: Set<String>) -> Unit = {}

        /**
         * Whether the row at [path] ([row] is its alive row, if any) may hold the only copy of an edit the cloud has not
         * seen, so that nothing may drop the row or its cache copy:
         * - an upload of the path is queued or in flight ([uploadInFlight]);
         * - the row never reached the cloud (`SyncEntry.isPendingUpload`);
         * - the hydration cache holds a copy of an edit the mount noted as unseen (`SyncEntry.editBase`), or one newer
         *   than the row's last-synced stamp (a failed upload), or one the co-daemon's recovery scanner replays as an
         *   edit ([replaysAsEdit]).
         * A cache path that cannot be resolved or read counts as no copy. The enumeration's reap, `refresh.run`'s reset
         * and a recursive `hydration.rmdir` all ask here.
         */
        fun holdsUnsyncedEdit(
            path: String,
            row: SyncEntry?,
        ): Boolean {
            if (uploadInFlight(path)) return true
            if (row == null) return false
            if (row.isPendingUpload) return true
            // A folder has no bytes to lose (its files are guarded by their own rows), and its cache directory's time
            // moves with its content: read as an edit it would hold the folder's reap for good, an emptied trash's root
            // included.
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

        /**
         * Whether the cache copy of [row] is exactly the recorded bytes: no unsent edit by [holdsUnsyncedEdit]'s rules,
         * and mtime and size still the row's baseline. Only such a copy may be given up for a newer cloud version.
         */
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

    // Single-flight guard across ALL callers (the --poll-interval poller, sync.enumerate, mount-routed refresh.run, which
    // calls the engine directly): per-handler guards would let two passes race delta_cursor promotion and the
    // deferredMissing corroboration. A caller that loses the CAS is a no-op (skipped=true).
    internal val enumerateInFlight = java.util.concurrent.atomic.AtomicBoolean(false)

    // The flag together with the pass that holds it, for a caller that meets the pass and waits for it.
    private val passes = PassGate(enumerateInFlight)

    // Paths a prior COMPLETE enumeration flagged missing but deferred under the bulk-disappearance guard
    // (mount-view-refresh-design.md §3.2): reaped only once a second consecutive complete enumeration still misses them.
    // In memory: a restart re-defers.
    private var deferredMissing: Set<String> = emptySet()

    // Paths whose reap was deferred and already warned about (see the reap).
    private val deferredReapWarned: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

    /**
     * The tombstone of a tracked folder the provider confirmed gone by its id, under this enumeration's single-flight
     * guard (see [GoneFolderTombstone]).
     */
    val goneFolders: GoneFolderTombstone = GoneFolderTombstone(gather, db, reapGuards, enumerateInFlight, log)


    /**
     * One-way remote -> state.db refresh for view consumers (the FUSE mount). Reuses the remote gather and state.db
     * upsert, but NEVER scans sync_root, NEVER plans or executes a local-to-remote delete and NEVER evaluates the
     * empty-sync_root or max_delete_* guards. Remote deletions flip rows only on a COMPLETE enumeration. See
     * docs/dev/specs/mount-view-refresh-design.md.
     *
     * With [joinWaitMs] set, a caller that loses the single-flight flag to a running pass waits for that pass and answers
     * its outcome (a failure included), not `skipped`, so the view the caller promises is the one the pass wrote. The
     * pass is claimed in the same step as the flag, so one that ends before the wait starts still answers. The wait ends
     * after [joinWaitMs] with a failure (the pass goes on). A flag held by something that is no pass (the gone-folder
     * tombstone) answers `skipped`.
     */
    suspend fun enumerate(
        reset: Boolean,
        joinWaitMs: Long? = null,
    ): EnumerateResult {
        // A caller that loses the CAS returns at once, so it never runs a concurrent pass against the same state.
        return when (val claim = passes.claim()) {
            is PassGate.Claim.Won -> passes.runClaimed(claim.pass) { enumerateRemoteIntoStateLocked(reset) }
            is PassGate.Claim.Lost -> if (joinWaitMs == null) EnumerateResult(ok = true, skipped = true) else passes.join(claim, joinWaitMs)
        }
    }

    // The provider refused the credentials (raised only after its own token refresh failed).
    private fun isCredentialRejection(e: Throwable): Boolean = e is AuthenticationException

    /**
     * The machine-readable cause of a failed attempt for `last_error_code`: `http_408` for an API error with a status,
     * `auth_rejected`, a transport failure's class (`timeout`, `dns`, `tls`, `connect`, `reset`, `io`), `decode` for an
     * unreadable answer, else `internal`. So `io` only means transport I/O.
     */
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

    // kotlinx.serialization is not on this module's classpath: its SerializationException (and the JSON
    // decoder's subclasses of it) are recognised by name along the superclass chain.
    private fun Throwable.isDecodeFailure(): Boolean = generateSequence<Class<*>>(javaClass) { it.superclass }.any { it.simpleName == "SerializationException" }

    private fun recordEnumerateFailureStreak() {
        val streak = (db.getSyncState(FAILURE_STREAK_KEY)?.toIntOrNull() ?: 0) + 1
        db.setSyncState(FAILURE_STREAK_KEY, streak.toString())
    }

    private suspend fun enumerateRemoteIntoStateLocked(reset: Boolean): EnumerateResult {
        tracker.begin()
        try {
            // The pass's change set lives in a scratch file, not on the heap; it goes with the pass.
            val result = SpilledChanges.nextTo(db, log).also(onSpillOpened).use { runEnumeration(reset, it) }
            // The tracker's terminal state is the last thing an attempt does around state.db: a client that sees it may
            // ask for the next enumeration at once, and is bounced as busy while this one holds the in-flight guards.
            if (result.ok) {
                settleStatus()
                tracker.succeeded()
            }
            return result
        } catch (e: CancellationException) {
            // A cancelled attempt wrote some of the keys as well; the tracker leaves RUNNING in aborted() below.
            settleStatus()
            throw e
        } catch (e: Exception) {
            // Any failure counts towards the streak, not only a ProviderException, or the poller after a restart would
            // not back off for it.
            recordEnumerateFailureStreak()
            settleStatus()
            tracker.failed(e.message ?: e.javaClass.simpleName, authRejected = isCredentialRejection(e), code = errorCodeOf(e))
            throw e
        } finally {
            // A no-op once the attempt succeeded or failed; a cancelled one is neither.
            tracker.aborted()
        }
    }

    // The sync_state values status() tells besides the tracker's snapshot (see settledStatus).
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

    // What the last attempt left in those keys, read when the attempt ended (settleStatus) before the tracker leaves
    // RUNNING, so a status request that finds it idle already finds these. Only a gather writes the keys: this class's
    // attempts and the mirror's sync pass, which settles after it; a profile has one process (ProcessLock). A request
    // before any attempt has ended reads them once and keeps the result only if no attempt settled meanwhile (its read
    // may hold older values).
    private val settledStatus = AtomicReference<SettledStatus?>(null)

    // Test seam: each pass's change set as it is opened.
    internal var onSpillOpened: (SpilledChanges) -> Unit = {}

    // Tests hold a read here, after it has read the keys and before it returns them.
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

    /**
     * Takes the values [status] tells from state.db, for a pass that wrote them outside [enumerate]. A database that
     * cannot be read leaves the earlier values in place.
     */
    fun settleStatus() {
        runCatching { readSettledStatus() }.onSuccess(settledStatus::set)
    }

    /**
     * What a client may be told about the enumeration right now, answered from memory: state.db is held by the batch
     * that saves a result, the pass over a large listing and the upload-snapshot readers, and a status request must not
     * wait for them. The cursor decides whether the view is still incomplete; the last completed scan, when this process
     * ran none, comes from state.db, both as the last attempt left them ([settledStatus]).
     */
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

    // What the last complete full enumeration found, as the next full one's estimate.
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

    @Suppress("CyclomaticComplexMethod", "LongMethod", "NestedBlockDepth") // The enumeration phases and their recovery guards run in one ordered transaction flow.
    private suspend fun runEnumeration(reset: Boolean, spill: SpilledChanges): EnumerateResult {
        // reset clears only delta_cursor (NOT db.resetAll), so a gather that then fails never leaves the mount serving an
        // empty view: the forced full enumeration's complete reap sweeps stale rows (mark-and-sweep).
        gather.applyScopeTransition()
        if (reset) gather.cursorState.setDeltaCursor("")
        // Only a full listing is measured against a previous one; a delta must not inherit the whole drive's total.
        val cursorEmpty = gather.cursorState.deltaCursor.isNullOrEmpty()
        // The recovery latch as the pass starts: while set, this pass lists the whole drive (the last scan was incomplete,
        // or a held-back bulk deletion needs a second full listing).
        val recoveryPass = db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        tracker.baseline(
            first = cursorEmpty,
            expected = if (cursorEmpty || gather.deltaIsFullListing) previousFullEnumeration() else null,
            recovery = recoveryPass,
        )
        val gatherStartedAt = Instant.now()
        // What a full listing is measured against for the recovery latch (below).
        val preGatherTrackedRows = db.getEntryCount()
        val remoteChanges: Map<String, CloudItem> =
            try {
                spill.also { gather.gather(progress = tracker, changes = it); it.keys.removeAll { key -> !gather.isTracked(key) }; gather.expandDeletedFolders(it) }
            } catch (e: ProviderException) {
                // The streak and settled status first: the failed state is what a client waits for.
                recordEnumerateFailureStreak()
                settleStatus()
                tracker.failed(e.message ?: e.javaClass.simpleName, authRejected = isCredentialRejection(e), code = errorCodeOf(e))
                return EnumerateResult(ok = false, error = e.message)
            }
        val stillDeferredPending = gather.rereadDeferredPending(spill)
        val listingMs = tracker.saving(remoteChanges.count { !it.value.deleted })
        db.setSyncStateIfChanged(FAILURE_STREAK_KEY, "0")
        // Completeness is recorded in sync_state by the gather, not on its return value.
        val complete = gather.cursorState.pendingComplete.ignoringCase ?: true
        val canonicalToLocalTop = gather.canonicalToLocalTop(remoteChanges)
        // Bulk-disappearance guard (spec §3.2): a complete enumeration that would delete more than max(50, 20% of tracked
        // rows) is suspicious (a lagging listing), so only paths a PRIOR complete enumeration also missed are reaped.
        val trackedRows = db.getEntryCount()
        val bulkThreshold = maxOf(BULK_REAP_ABSOLUTE, (trackedRows * BULK_REAP_FRACTION).toInt())
        var reaped = 0
        val reapedViewPaths = mutableSetOf<String>()
        var nextDeferred = emptySet<String>()
        // Whether the corroboration guard held back a reap this pass (see the recovery latch below).
        var reapsDeferred = false
        // Cache files are evicted AFTER the batch commits: a filesystem delete is not transactional and must not lengthen
        // the SQLite lock window.
        val cacheEvictions = mutableListOf<CacheEviction>()
        // Only the rows the merge changed invalidate the view (a delta may re-deliver unchanged items every poll), and
        // renames are reported so the old path does not stay in the view. The merge's paths are engine-local; they are
        // mapped through the alias reverse map like the reap paths.
        var upsertedViewPaths: Set<String> = emptySet()
        var movedView: List<RemoteMerge.Move> = emptyList()
        // The merge runs in chunks of separate transactions so a reader waits at most one chunk's commit. The gather has
        // already persisted the cursor, but a chunk boundary adds no crash exposure: untouched rows keep their previous
        // truth and the next enumeration re-derives them. Entries sort ancestors-first, so the parent guard's DB
        // fallback reads a parent row this pass already updated; the alias map comes from the full change set. A folder
        // the cloud renamed takes its subtree's rows along first, outside the chunks' transactions.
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
        // A row that moved takes its cache copy along (the copy is found by path: left behind it is an orphan, and an
        // edit in it belongs to no row). A folder's copy is its directory.
        open.setAsideAfterMerge()
        for (move in allMoves) carryCacheCopy(move.from, move.to, reapGuards, log)
        for (old in merges.flatMap { it.replaced }) dropReplacedCacheCopy(old, reapGuards, log)
        // The reap needs the merge committed and runs as its own transaction; a crash in between leaves it to the next
        // enumeration.
        if (complete) {
            // Reap ONLY on a complete enumeration (spec §3.1). The deletions are already in remoteChanges (the absence
            // sweep of a full gather, provider tombstones of an incremental one); updateRemoteEntries skips them, so
            // state.db is flipped here, never via provider.delete.
            val missingNow = reapableTombstones(db, remoteChanges, log)
            val bulk = bulkReapGuard && missingNow.size > bulkThreshold
            val corroborated = if (bulk) missingNow.intersect(deferredMissing) else missingNow
            // The key is the REMOTE path (the row may live elsewhere). A tombstone of another item than the row it meets
            // says nothing about that row: it is neither counted nor carried as corroboration. The row lookups and file
            // stats run BEFORE any write transaction, and the flips are chunked.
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
                // Refuse to reap a path whose hydration cache may hold the only copy of user bytes (holdsUnsyncedEdit);
                // the row stays for the next complete enumeration. A path that does not resolve inside the cache has no
                // copy to protect: it is reaped.
                if (opened == OpenCopy.HELD || reapGuards.holdsUnsyncedEdit(row.path, row)) {
                    // The daemon enumerates every poll interval: warn once per path, not once per poll.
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
        // A bulk disappearance must be corroborated by CONSECUTIVE complete enumerations: an incomplete pass resets the
        // deferred set, so a later complete pass re-defers instead of reaping against stale state.
        deferredMissing = if (complete) nextDeferred else emptySet()
        // The reap may have removed the trash root's row (the trash is empty).
        gather.refreshTrash()
        gather.promotePendingCursor()
        // Last, after merge, reap and cursor: a crash before this leaves the latch set and the next pass lists again.
        settleRecoveryLatch(remoteChanges, preGatherTrackedRows, reapsDeferred)
        // Two incomplete full listings with the same tracked items missing: accept them.
        gather.boundIncompleteRecovery(remoteChanges, gatherStartedAt)
        // A complete full listing becomes the next one's estimate.
        if (complete && gather.cursorState.lastGatherFull.strict == true) recordFullEnumeration(remoteChanges, listingMs)
        // Invalidate the view once, with all paths changed in state.db, and only when something changed. The sink is a
        // plain lambda because app:hydration depends on app:sync, not vice versa.
        val upserted = upsertedViewPaths.size
        if (upserted > 0 || reaped > 0) {
            val changedPaths: Set<String> = (upsertedViewPaths + reapedViewPaths).also { reapGuards.onPathsChanged(it) }
            logRemoteChanges(changedPaths, reapedViewPaths, renames, log)
            gather.invalidateView(changedPaths, false, movedView)
        }
        val recoveryPending = db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        return EnumerateResult(ok = true, upserted = upserted, reaped = reaped, complete = complete, recoveryPending = recoveryPending)
    }

    // The recovery latch (RemoteGather.INCOMPLETE_ENUMERATION_KEY): a gather that ends incomplete sets it, and while set
    // every gather lists the whole drive from zero. The enumeration settles it like the sync pass does, as a mount daemon
    // never runs that pass. A standing scope is the tracked scope, so a complete listing of it is the complete inventory.
    //
    // A deferred bulk reap keeps the latch (reapsDeferred) and, unless the provider lists everything on every poll, sets
    // it: corroboration needs a SECOND complete FULL listing, and an incremental pass would not report those paths again.
    // A provider whose every poll is a full listing (deltaIsFullListing) needs no latch. The latch cannot stay up for
    // ever: the corroborating listing settles it, and repeated incomplete listings are bounded by
    // boundIncompleteRecovery. A reap deferred for a hydration-cache edit does not keep it: that waits for an upload,
    // not for the remote's inventory.
    private fun settleRecoveryLatch(
        remoteChanges: Map<String, CloudItem>,
        preGatherTrackedRows: Int,
        reapsDeferred: Boolean,
    ) {
        val fullListing = gather.cursorState.lastGatherFull.strict == true
        val observedAlive = remoteChanges.values.count { !it.deleted }
        // The held rows of a tree outside the drive root are not judged: the listing returned them.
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
        // Held-back deletions came out of a delta consumed with the cursor, or the next poll is incremental: no later
        // delta repeats them. Ask for the second full listing that reaps what both passes saw.
        if (reapsDeferred && !gather.deltaIsFullListing && db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) != true) {
            db.setSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY, "true")
            log.info("enumerate: the deletions the bulk guard held back need a second full listing; the next pass lists the whole drive to corroborate them")
        }
    }

    companion object {
        private const val CAUSE_DEPTH = 8

        // How long a refresh that met a running pass waits for it (see enumerateOrJoin).
        const val JOIN_MAX_WAIT_MS: Long = 600_000
        // sync_state key counting consecutive enumerations that ended in a provider failure. The daemon's enumerate poller
        // seeds its backoff from it at start, so a restart into a known-bad remote does not run at full cadence. Reset to
        // "0" by any gather that comes back.
        const val FAILURE_STREAK_KEY: String = "enumerate_failure_streak"

        // Bulk-disappearance guard (mount-view-refresh-design.md §3.2): a complete enumeration deleting more than
        // max(absolute, fraction x tracked rows) defers the reap until a second one corroborates.
        const val BULK_REAP_ABSOLUTE: Int = 50
        const val BULK_REAP_FRACTION: Double = 0.20

        // Rows per merge transaction, so a mount read waits at most one chunk's commit: on a 372,000-item drive 5,000 rows
        // held the monitor about 3.7 s, 1,000 rows about 0.75 s for one more commit per thousand.
        const val MERGE_CHUNK_ROWS: Int = 1_000

        // sync_state keys: what the last complete full enumeration found and how long its listing took, the estimate for
        // the next one's ETA. Not the last_scan_*_remote hints: a sync pass writes those for deltas too.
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

// Take the snapshot before the safety check: a later write must not become the baseline for eviction.
internal fun cacheEvictionSnapshot(
    path: String,
    guards: RemoteEnumeration.ReapGuards,
    log: Logger,
): CacheEviction? = CachePaths.forRow(path, log, guards.cachePathOf)?.let { cache ->
    cacheStamp(cache)?.let { CacheEviction(path, cache, it) }
}

// The cache copies of reaped rows go after the batch commits, so the SQLite lock window stays short; errors are
// swallowed (the row flip is the truth, the copy only takes disk space). A hydration write may have recreated the path
// since, so a copy is kept when an upload is queued for it or its stamp (mtime, size, file key) is not the one the reap
// decided on.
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

// An item of the other kind took the path of [old]. A file's cache copy stands in the way of the folder's children, so it
// goes unless it holds an edit the cloud never got. A folder's cache directory goes when empty; copies below it stay.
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

// The alive row a tombstone keyed at [path] is about. A synthesized tombstone's key is the row's effective remote path,
// or the decorated local path of a duplicate's row: the local path finds that one, the remote path an aliased row or one
// under a server name.
internal fun rowOfTombstone(
    db: StateDatabase,
    path: String,
): SyncEntry? = db.getEntry(path) ?: db.getEntryByRemotePath(path)

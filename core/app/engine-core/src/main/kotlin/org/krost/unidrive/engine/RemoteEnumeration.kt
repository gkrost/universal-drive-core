package org.krost.unidrive.engine

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.http.AttemptOutcome
import org.krost.unidrive.CloudItem
import org.krost.unidrive.ProviderException
import org.krost.unidrive.engine.RemoteGather.Companion.applyReverseTop
import org.krost.unidrive.engine.RemoteGather.RemoteMerge
import org.krost.unidrive.io.LinkedEntries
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
 * The one-way remote -> state.db refresh a mount serves its view from (archive#560 U2b), moved
 * from `SyncEngine.enumerateRemoteIntoState` unchanged: one attempt at a time, its
 * progress and status on [tracker], the failure streak the daemon's poller backs off
 * from, and the reap rules — a remote deletion flips a row only on a complete
 * enumeration, a bulk disappearance waits for a second complete one, and a path whose
 * hydration cache may hold the only copy of an edit is never reaped.
 *
 * The gather itself, the cursor and the state commit belong to [gather]; the hydration
 * layer's view of its own uploads comes in through [reapGuards].
 */
class RemoteEnumeration(
    private val gather: RemoteGather,
    private val db: StateDatabase,
    // What a client may ask about the enumeration (see status). The daemon's poller
    // records on the same tracker when it tries again after a failure.
    val tracker: EnumerationTracker,
    val reapGuards: ReapGuards,
    // The engine's logger, so the moved log lines keep their logger name.
    private val log: Logger,
    // archive#147: how many remote rows one merge transaction upserts. Tests drive chunk
    // boundaries with a handful of items; production uses the companion default.
    private val mergeChunkRows: Int = MERGE_CHUNK_ROWS,
    // The bulk-disappearance corroboration guard (below). False reaps a bulk disappearance at once. The constructor
    // default is on; the profile key `bulk_reap_guard` (default off) is what the daemon passes in.
    private val bulkReapGuard: Boolean = true,
) {
    /**
     * What the reap asks the hydration layer before it evicts a cache file. Both are
     * late-bound in the CLI wiring (the hydration layer is built after the engine).
     */
    class ReapGuards(
        // archive#301: whether a background hydration upload of the path is queued or in
        // flight (an open_write returned Ok but its upload has not landed yet). A
        // queued edit's only copy is never deleted out from under its upload.
        val uploadInFlight: (path: String) -> Boolean = { false },
        // The hydration-cache file of a logical path.
        val cachePathOf: (path: String) -> Path,
    ) {
        /**
         * gkrost/unidrive-cli#391: told with the logical path when the reap (a delete seen in the cloud, a gone folder, a
         * file replaced by a folder) has removed that path's cache copy from the disk, so the hydration layer's running
         * cache total follows at once instead of at the next walk. Late-bound by the hydration layer; a no-op until then.
         */
        @Volatile
        var onCacheCopyDropped: (path: String) -> Unit = {}

        /**
         * gkrost/unidrive-cli#951: told the paths a listing's merge or reap changed in state.db (the set the view is invalidated
         * with), once per enumeration that changed any. A folder among them that is alive is a folder the listing has just seen
         * (new, or different from the row). Late-bound by the hydration layer; a no-op until then.
         */
        @Volatile
        var onPathsChanged: (paths: Set<String>) -> Unit = {}

        /**
         * Whether the row at [path] ([row] is its alive row, if any) may hold the only copy of an edit that has
         * not reached the cloud, so that nothing may drop the row or its cache copy (archive#301):
         * - an upload of the path is queued or in flight ([uploadInFlight]);
         * - the row never reached the cloud (`SyncEntry.isPendingUpload`);
         * - the hydration cache holds a copy of an edit the mount noted as not seen by the cloud
         *   (`SyncEntry.editBase`, archive#1070), or a copy newer than the row's last-synced stamp (a failed upload), or
         *   one the co-daemon's recovery scanner replays as an edit ([replaysAsEdit]).
         * A cache path that cannot be resolved or read counts as no copy. The enumeration's reap and
         * `refresh.run`'s reset and a recursive `hydration.rmdir` (archive#1035) ask the same question here.
         */
        fun holdsUnsyncedEdit(
            path: String,
            row: SyncEntry?,
        ): Boolean {
            if (uploadInFlight(path)) return true
            if (row == null) return false
            if (row.isPendingUpload) return true
            // A folder has no bytes to lose: its cache entry is a directory whose time moves with whatever is put into it
            // or taken out of it (the cache copy of a row that moved, say), and those files are guarded by rows of their
            // own. Read as an edit it would hold the reap of a folder for good, the trash root of an emptied trash included.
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
         * archive#1040 M6: whether the cache copy of [row] is the bytes the row recorded and nothing else: no unsent edit by
         * any of [holdsUnsyncedEdit]'s rules, and mtime and size still the row's baseline. Only such a copy may be given up
         * for a newer version of the cloud item.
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

    // Single-flight guard across ALL callers: the --poll-interval poller, the
    // sync.enumerate verb (EnumerateRpcHandler), and mount-routed refresh.run
    // (RefreshRpcHandler calls the engine directly). Per-handler guards don't
    // serialize across handlers, so two passes could otherwise race delta_cursor
    // promotion and deferredMissing corroboration state. A caller that loses the
    // CAS is a no-op (skipped=true).
    internal val enumerateInFlight = java.util.concurrent.atomic.AtomicBoolean(false)

    // gkrost/unidrive-cli#442: the flag together with the pass that holds it, for a caller that meets the pass and waits for it.
    private val passes = PassGate(enumerateInFlight)

    // Paths a prior COMPLETE enumeration flagged missing-but-deferred under the
    // bulk-disappearance corroboration guard (mount-view-refresh-design.md §3.2).
    // Carried in-memory across enumerations on a long-lived daemon engine; a path
    // is reaped only once a second consecutive complete enumeration still shows it
    // missing. Resets on restart (conservative: re-defers).
    private var deferredMissing: Set<String> = emptySet()

    // archive#301: paths whose reap was deferred and already warned about (see the reap).
    private val deferredReapWarned: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

    /**
     * archive#580: the tombstone of a tracked folder the provider confirmed gone by its id, under this enumeration's
     * single-flight guard (see [GoneFolderTombstone]).
     */
    val goneFolders: GoneFolderTombstone = GoneFolderTombstone(gather, db, reapGuards, enumerateInFlight, log)


    /**
     * One-way remote→state.db refresh for view consumers (the FUSE mount). Reuses the remote
     * gather + state.db upsert, but NEVER scans sync_root, NEVER plans/executes a local→remote
     * delete, and NEVER evaluates the empty-sync_root / max_delete_* guards. Remote-observed
     * deletions flip state.db rows only on a COMPLETE enumeration (see reaping below). See
     * docs/dev/specs/mount-view-refresh-design.md.
     *
     * gkrost/unidrive-cli#442: with [joinWaitMs] set, a caller that loses the single-flight flag to a running pass waits for
     * that pass and answers its outcome (a failure included), not `skipped`: the view the caller promises is then the one
     * the pass wrote, not the one it was still writing. The pass is the one the caller lost to, taken in the same step as the
     * flag, so one that ends (or fails) before the wait starts still answers its own result. The wait ends after [joinWaitMs]
     * with a failure (the pass goes on), so it does not hold what the caller holds for a pass that never ends. A flag held by
     * something that is no pass (the gone-folder tombstone) answers `skipped` either way.
     */
    suspend fun enumerate(
        reset: Boolean,
        joinWaitMs: Long? = null,
    ): EnumerateResult {
        // Single-flight: a caller that loses the CAS returns immediately as a no-op so
        // it can never run a concurrent pass against the same engine/DB state (cursor
        // promotion, corroboration). The winning pass is already refreshing the view.
        return when (val claim = passes.claim()) {
            is PassGate.Claim.Won -> passes.runClaimed(claim.pass) { enumerateRemoteIntoStateLocked(reset) }
            is PassGate.Claim.Lost -> if (joinWaitMs == null) EnumerateResult(ok = true, skipped = true) else passes.join(claim, joinWaitMs)
        }
    }

    // Records the attempt for enumerationStatus: its start, its end, and a failure that escapes. The
    // provider failures that end as an EnumerateResult are recorded where they are caught.
    //
    // archive#517 R3: the failure side of FAILURE_STREAK_KEY — one write per
    // failed gather, read by the daemon's enumerate poller at start.
    // archive#586: the provider refused the credentials (raised only after its own token refresh failed).
    private fun isCredentialRejection(e: Throwable): Boolean = e is AuthenticationException

    /**
     * archive#878/#900: the machine-readable cause of a failed attempt for `last_error_code`. An API error carries its
     * HTTP status (`http_408`), a rejected authentication is `auth_rejected`, a transport failure names its
     * class (`timeout`, `dns`, `tls`, `connect`, `reset`, `io`) through the attempt classifier, an answer that
     * arrived but cannot be read is `decode`, and anything else is `internal`. So `io` only means transport I/O.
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
            // gkrost/unidrive-cli#976: the pass's change set lives in a scratch file, not on the heap; it goes with the pass.
            val result = SpilledChanges.nextTo(db, log).also(onSpillOpened).use { runEnumeration(reset, it) }
            // The tracker's terminal state is the last thing an attempt does with state.db around it: a client that
            // sees it may ask for the next enumeration at once, and is bounced as busy while this one still holds
            // the in-flight guards. So whatever reads or writes the database comes before it.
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
            // Client-side review: a failure that is not a ProviderException (a client bug surfacing as an
            // IllegalStateException, a decode error thrown outside the provider wrapper) used to skip the failure
            // streak, and the poller after a restart did not back off for it. It counts like any other failure.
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

    // What the last attempt left in those keys, read when the attempt ended (settleStatus), before the tracker
    // leaves RUNNING, so a status request that finds the tracker idle already finds these. Only a gather writes
    // the keys: this class's attempts, and the mirror's sync pass (SyncEngine.syncOnce), which settles after it.
    // A profile has one process (ProcessLock), so no other writer exists. A request that comes before any attempt
    // has ended reads them once, and keeps what it read only if no attempt has settled in the meantime: its read
    // began before that one and may hold older values.
    private val settledStatus = AtomicReference<SettledStatus?>(null)

    // Test seam (gkrost/unidrive-cli#976): each pass's change set as it is opened.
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
     * Takes the values [status] tells from state.db, for a pass that wrote them outside [enumerate]. A database
     * that cannot be read leaves the earlier values in place: status then tells what it knew.
     */
    fun settleStatus() {
        runCatching { readSettledStatus() }.onSuccess(settledStatus::set)
    }

    /**
     * What a client may be told about the enumeration right now. It is answered from memory: state.db is
     * held by the batch that saves a result, by the pass over a large listing and by the readers of the
     * upload snapshot, and a status request must not wait for any of them (a recording of the daemon showed
     * 593 requests queued on the monitor, 141 s together). The cursor decides whether the view is still
     * incomplete, and the last completed scan, when this process has not run one, comes from state.db: both
     * as the last attempt left them ([settledStatus]).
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
        // reset clears only delta_cursor (NOT db.resetAll) so a gather that then fails never
        // leaves the mount serving an empty view. A reset forces a full re-enumeration whose
        // complete-reap below sweeps stale rows (mark-and-sweep), with no empty-view window.
        gather.applyScopeTransition()
        if (reset) gather.cursorState.setDeltaCursor("")
        // Only a full listing is measured against a previous one; a delta of a few items must not
        // inherit the total of the whole drive.
        val cursorEmpty = gather.cursorState.deltaCursor.isNullOrEmpty()
        // The recovery latch as the pass starts: while it is set, this pass lists the whole drive because the last scan was incomplete or held back a bulk deletion that needs a second full listing.
        val recoveryPass = db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        tracker.baseline(
            first = cursorEmpty,
            expected = if (cursorEmpty || gather.deltaIsFullListing) previousFullEnumeration() else null,
            recovery = recoveryPass,
        )
        val gatherStartedAt = Instant.now()
        // The tracked rows before the gather: what a full listing is measured against for the recovery latch (see below).
        val preGatherTrackedRows = db.getEntryCount()
        val remoteChanges: Map<String, CloudItem> =
            try {
                spill.also { gather.gather(progress = tracker, changes = it); it.keys.removeAll { key -> !gather.isTracked(key) }; gather.expandDeletedFolders(it) }
            } catch (e: ProviderException) {
                // The streak and the settled status first: the failed state is what a client waits for (see the end of
                // enumerateRemoteIntoStateLocked).
                recordEnumerateFailureStreak()
                settleStatus()
                tracker.failed(e.message ?: e.javaClass.simpleName, authRejected = isCredentialRejection(e), code = errorCodeOf(e))
                return EnumerateResult(ok = false, error = e.message)
            }
        val listingMs = tracker.saving(remoteChanges.count { !it.value.deleted })
        db.setSyncStateIfChanged(FAILURE_STREAK_KEY, "0")
        // Completeness is recorded in sync_state by the gather, not on its return value.
        val complete = gather.cursorState.pendingComplete.ignoringCase ?: true
        val canonicalToLocalTop = gather.canonicalToLocalTop(remoteChanges)
        // Bulk-disappearance corroboration guard (spec §3.2). A complete enumeration that
        // would flip more than max(50, 20% of tracked rows) to deleted is suspicious (e.g.
        // Internxt /files lag); reap only paths a PRIOR complete enumeration also saw
        // missing, defer the rest, and carry the candidate set to the next enumeration.
        val trackedRows = db.getEntryCount()
        val bulkThreshold = maxOf(BULK_REAP_ABSOLUTE, (trackedRows * BULK_REAP_FRACTION).toInt())
        var reaped = 0
        val reapedViewPaths = mutableSetOf<String>()
        var nextDeferred = emptySet<String>()
        // Whether the corroboration guard held back a reap this pass (see the recovery latch below).
        var reapsDeferred = false
        // archive#149: cache files are evicted AFTER the batch commits — a filesystem
        // delete is a non-transactional side effect and must not lengthen the
        // SQLite lock window.
        val cacheEvictions = mutableListOf<CacheEviction>()
        // archive#595: only the rows the merge actually changed (new, or a different remote id,
        // hash, size or modified time) invalidate the view — the Internxt delta rewinds
        // its cursor on purpose and re-delivers the same items every poll, which used to
        // re-invalidate unchanged paths forever. The merge also reports renames (an item
        // re-delivered under a new path used to replace its own row silently, leaving
        // the old path in the view unannounced). The merge's paths are engine-local;
        // map them through the alias reverse map like the reap paths.
        var upsertedViewPaths: Set<String> = emptySet()
        var movedView: List<RemoteMerge.Move> = emptyList()
        // archive#147: the merge runs in chunks of separate transactions. One batch over a full
        // enumeration held StateDatabase's monitor for the whole merge — a reset over
        // hundreds of thousands of rows stalled every concurrent mount read for the
        // run's length. Each chunk's commit releases the monitor, so a reader waits at
        // most one chunk. The merge is row-at-a-time and the gather has already
        // persisted the cursor before this point, so a chunk boundary adds no new crash
        // exposure: untouched rows keep their previous truth and the next enumeration
        // re-derives them. Entries sort ancestors-first so the archive#601 parent guard's DB
        // fallback reads a parent row this pass already updated, and the alias map
        // derives once from the full change set (see the RemoteGather overload) — a
        // chunk on its own may not contain the top-level folder an aliased path needs.
        // A folder the cloud renamed takes its subtree's rows along first, outside the chunks' transactions: a delta
        // names the folder alone, and the merge moves only the rows it carries.
        val folderMoves = gather.moveRenamedFolders(remoteChanges, canonicalToLocalTop)
        val merges =
            spill.sortedChunks(mergeChunkRows).map { chunkMap ->
                db.batch { gather.updateRemoteEntries(chunkMap, canonicalToLocalTop, remoteChanges, keepPendingUploads = true, cacheIsPlainCopy = reapGuards::cacheIsPlainCopy) }
            }.toList()
        upsertedViewPaths =
            buildSet {
                folderMoves.forEach { add(it.from); add(it.to) }
                merges.forEach { addAll(it.changedPaths) }
            }
        val allMoves = folderMoves + merges.flatMap { it.moved }
        // gkrost/unidrive-cli#630: the renames the cloud made, read from the merged rows before anything else moves them.
        val renames = RemoteRenames.of(allMoves, db)
        movedView =
            allMoves.map {
                RemoteMerge.Move(applyReverseTop(it.from, canonicalToLocalTop), applyReverseTop(it.to, canonicalToLocalTop))
            }
        // A row that moved takes its cache copy along. The row keeps its hydration state at the new path, and the copy
        // is found by path: left behind it would be an orphan, and an edit in it (a file moved into the trash
        // namespace while it held unsent changes) would no longer belong to any row. A folder's copy is its directory,
        // with the copies of the rows below it.
        for (move in allMoves) carryCacheCopy(move.from, move.to)
        for (old in merges.flatMap { it.replaced }) dropReplacedCacheCopy(old, reapGuards, log)
        // The reap needs the merge committed and runs as its own transaction; a crash
        // between the chunks and this batch leaves the reap to the next enumeration.
        if (complete) {
            // Reap ONLY on a complete enumeration (spec §3.1). The deleted items are
            // already present in remoteChanges: RemoteGather.gather runs
            // detectMissingAfterFullSync on a full (cursor-null) gather, injecting
            // deleted=true CloudItems for DB rows absent from the live set; incremental
            // gathers carry provider tombstones the same way. updateRemoteEntries skips
            // them, so we flip state.db here directly — never via provider.delete.
            val missingNow = reapableTombstones(db, remoteChanges, log)
            val bulk = bulkReapGuard && missingNow.size > bulkThreshold
            val corroborated = if (bulk) missingNow.intersect(deferredMissing) else missingNow
            // archive#1033: the key is the REMOTE path (its row may live elsewhere). 745 f10: a tombstone of another item than
            // the row it meets says nothing about that row: it is not missing now (no count) and not corroboration (not carried).
            // Client-side review: the per-row lookups and the file-stat guards run BEFORE any write transaction, and
            // the flips go through markDeletedChunked — a large reap no longer holds the monitor and every writer
            // behind it for one unbounded transaction (the merge was chunked for the same reason, archive#147).
            val rows = mutableListOf<Pair<String, SyncEntry>>()
            val snapshots = mutableMapOf<String, CacheEviction>()
            for (path in corroborated) {
                val row = pairedRow(db, path, remoteChanges.getValue(path)).row ?: continue
                val snapshot = cacheEvictionSnapshot(row.path, reapGuards, log)
                // archive#301: refuse to reap a path whose hydration cache may hold the
                // only copy of user bytes. A queued or in-flight upload means an
                // edit written through the mount has not landed yet; a cache file
                // the recovery scanner would replay means the same for an edit whose
                // upload crashed or failed (see holdsUnsyncedEdit). Deleting the cache in
                // that window destroyed the bytes everywhere — the upload then hit a
                // missing cache path, and the remote copy (if any) was stale.
                // Defer the whole reap: the row stays alive and the next complete
                // enumeration re-evaluates once the upload has landed (or failed).
                // A row whose path does not resolve inside the cache has no cache copy to
                // protect or evict: its cache side is skipped (logged once), the row is reaped.
                if (reapGuards.holdsUnsyncedEdit(row.path, row)) {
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
        // A bulk disappearance must be corroborated by CONSECUTIVE complete enumerations.
        // On a complete pass, carry this pass's candidate set forward. On an INCOMPLETE
        // pass, RESET the deferred set: an incomplete pass means we had no clean run, so
        // a later complete pass must re-defer rather than reap against stale corroboration
        // state (conservative — favors not reaping, since reaping evicts cache + marks
        // deleted).
        deferredMissing = if (complete) nextDeferred else emptySet()
        // The reap may have removed the trash root's row (nothing is in the trash any more).
        gather.refreshTrash()
        gather.promotePendingCursor()
        // Last, after the merge, the reap and the cursor: a crash before this point leaves the latch set, and the next
        // pass lists the drive again.
        settleRecoveryLatch(remoteChanges, preGatherTrackedRows, reapsDeferred)
        // Two full listings in a row that end incomplete with the same tracked items missing: accept them, do not list again.
        gather.boundIncompleteRecovery(remoteChanges, gatherStartedAt)
        // A complete full listing becomes the estimate for the next one (the gather recorded whether it was full).
        if (complete && gather.cursorState.lastGatherFull.strict == true) recordFullEnumeration(remoteChanges, listingMs)
        // Notify the view-invalidation sink once, with all paths that changed in state.db
        // during this pass. Only fires when something actually changed so quiescent polls
        // do not produce spurious cache-invalidation traffic (archive#595: a re-delivering delta
        // no longer counts as "something"). The sink is a plain lambda so
        // app:hydration can wire HydrationEvent.ViewInvalidated without creating a circular
        // import (app:hydration depends on app:sync, not vice versa).
        val upserted = upsertedViewPaths.size
        if (upserted > 0 || reaped > 0) {
            val changedPaths: Set<String> = (upsertedViewPaths + reapedViewPaths).also { reapGuards.onPathsChanged(it) }
            logRemoteChanges(changedPaths, reapedViewPaths, renames, log)
            gather.invalidateView(changedPaths, false, movedView)
        }
        val recoveryPending = db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        return EnumerateResult(ok = true, upserted = upserted, reaped = reaped, complete = complete, recoveryPending = recoveryPending)
    }

    // The recovery latch (RemoteGather.INCOMPLETE_ENUMERATION_KEY). A gather that ends incomplete sets it, and while it is
    // set every gather lists the whole drive from zero. Only the sync pass cleared it, and a mount daemon never runs that
    // pass, so one incomplete scan made every later poll a full relisting for ever, complete or not. The enumeration now
    // asks the same question as the sync pass (RemoteGather.settleRecoveryLatch): a complete, full, unscoped listing that
    // the remote-shrink guard accepts ends the recovery.
    //
    // Scope: the enumeration has no scope of its own per run. A standing scope is the tracked scope, and a complete
    // listing of it is the complete inventory of everything the profile tracks, which is what the sweep judged.
    //
    // A deferred reap keeps the latch (reapsDeferred) and, unless the provider lists everything on every poll, sets it. The
    // bulk-disappearance guard held back deletions it could not corroborate, so this pass is no trusted inventory yet,
    // and the corroboration is a SECOND complete FULL listing. An incremental pass would not report those paths missing
    // again and the candidates would be forgotten, whether the deferring pass was a delta or itself a full listing (a
    // first scan, a reset). A provider whose every poll is a full listing (deltaIsFullListing: S3, local folder) needs no
    // latch: the next ordinary poll corroborates, and the latch would only back the poller off. The latch cannot stay up
    // for ever: the corroborating listing reaps and settles it, and a listing that keeps ending incomplete is bounded by
    // RemoteGather.boundIncompleteRecovery. A reap deferred for a hydration-cache edit (holdsUnsyncedEdit) does not keep
    // it: that waits for a local upload, not for the remote's inventory, and holding the latch for it would relist the
    // drive for as long as the upload is stuck.
    private fun settleRecoveryLatch(
        remoteChanges: Map<String, CloudItem>,
        preGatherTrackedRows: Int,
        reapsDeferred: Boolean,
    ) {
        val fullListing = gather.cursorState.lastGatherFull.strict == true
        val observedAlive = remoteChanges.values.count { !it.deleted }
        // The held rows of a tree outside the drive root are not judged: the listing returned them (gkrost/unidrive-cli#862).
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
        // archive#1032: a bulk disappearance held back is corroborated only by a SECOND full listing. After an incremental
        // pass its tombstones came out of a delta that is consumed with the cursor; after a full listing the next poll is
        // incremental when the latch is unset. Either way no later delta repeats the paths, and the held rows would stay
        // alive until some full listing found them missing. Ask for that listing: the next pass lists the drive again,
        // finds the same paths missing, and reaps what both passes saw.
        if (reapsDeferred && !gather.deltaIsFullListing && db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) != true) {
            db.setSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY, "true")
            log.info("enumerate: the deletions the bulk guard held back need a second full listing; the next pass lists the whole drive to corroborate them")
        }
    }

    // The cache copy of the row that moved from [from] to [to]. A copy already at the destination is never replaced, a
    // move that fails is logged and leaves the copy where it is: neither loses bytes.
    private fun carryCacheCopy(
        from: String,
        to: String,
    ) {
        val source = CachePaths.forRow(from, log, reapGuards.cachePathOf) ?: return
        val target = CachePaths.forRow(to, log, reapGuards.cachePathOf) ?: return
        try {
            if (!Files.exists(source)) return
            // A folder whose new place already has a cache directory (left by an earlier move of the same folder): its
            // copies go in one by one, and a copy already at the new path is never replaced.
            if (Files.isDirectory(source) && Files.isDirectory(target)) return moveCacheCopiesInto(source, target)
            if (Files.exists(target)) return
            Files.createDirectories(target.parent)
            Files.move(source, target)
        } catch (e: java.io.IOException) {
            log.warn("enumerate: the cache copy of {} could not follow the row to {}: {}", LogPath.of(from), LogPath.of(to), e.javaClass.simpleName)
            log.debug("enumerate: the cache copy of {} could not follow the row to {}: {}", from, to, e.message)
        }
    }

    companion object {
        private const val CAUSE_DEPTH = 8

        // gkrost/unidrive-cli#442: how long a refresh that met a running pass waits for it (see enumerateOrJoin).
        const val JOIN_MAX_WAIT_MS: Long = 600_000
        // archive#517 R3: sync_state key counting consecutive enumerations that ended in a
        // provider failure. The daemon's enumerate poller seeds its backoff from it
        // at start, so a restart into a known-bad remote doesn't re-run the doomed
        // cycle at full cadence. Reset to "0" by any gather that comes back.
        const val FAILURE_STREAK_KEY: String = "enumerate_failure_streak"

        // Bulk-disappearance corroboration guard (mount-view-refresh-design.md §3.2):
        // a complete enumeration flipping more than max(absolute, fraction × tracked
        // rows) to deleted defers reaping until a second complete enumeration corroborates.
        const val BULK_REAP_ABSOLUTE: Int = 50
        const val BULK_REAP_FRACTION: Double = 0.20

        // archive#147: rows per merge transaction. Bounded so a concurrent mount read waits at
        // most one chunk's commit rather than a whole-enumeration batch. A recording of the
        // first scan of a 372,000-item drive put a chunk of 5,000 rows at about 3.7 s under the
        // monitor (readers waited 3 to 6 s, 149 s in all); 1,000 rows hold it for about 0.75 s
        // and cost one more commit per thousand rows.
        const val MERGE_CHUNK_ROWS: Int = 1_000

        // sync_state keys: what the last complete full enumeration found (live items, live folders)
        // and how long its listing took, the estimate behind the next one's ETA. Not the
        // last_scan_*_remote hints: a sync pass writes those for deltas too, so they are no total.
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

// archive#149: the cache copies of reaped rows go after the batch commits — a filesystem delete is a non-transactional side effect
// and must not lengthen the SQLite lock window (errors swallowed: the row flip is the truth and the cache copy is a
// disk-space concern). The lock window is gone, so a hydration write may have recreated the path in between (archive#301 class):
// a copy is kept when an upload is queued for it or the file is no longer the one the reap decided on. Each entry: the
// row's path, its cache copy, and the copy's mtime at the reap.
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

// An item of the other kind took the path of [old] (archive#1030). The cache copy of a file is of the old file and stands in the
// way of the folder's children, so it goes, unless it holds an edit that never reached the cloud. A folder's cache
// directory goes when it is empty; copies below it stay.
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

// The alive row a tombstone keyed at [path] is about (archive#1033). The key of a synthesized tombstone is the row's effective
// remote path, or the decorated local path of a duplicate's row (archive#403): the local path finds the one, the remote path
// the row of an aliased item or of one the drive holds under a server name.
internal fun rowOfTombstone(
    db: StateDatabase,
    path: String,
): SyncEntry? = db.getEntry(path) ?: db.getEntryByRemotePath(path)

// The cache copies below [source] go to the same place below [target], one by one; a copy already there is never replaced.
private fun moveCacheCopiesInto(
    source: Path,
    target: Path,
) {
    // Only files inside [source]: a junction or link below it is not entered, so nothing it leads to is moved.
    val copies = mutableListOf<Path>()
    LinkedEntries.forEachEntry(source) { entry, attrs -> if (attrs.isRegularFile) copies.add(entry) }
    for (copy in copies) {
        val dest = target.resolve(source.relativize(copy).toString())
        if (Files.exists(dest)) continue
        Files.createDirectories(dest.parent)
        Files.move(copy, dest)
    }
}

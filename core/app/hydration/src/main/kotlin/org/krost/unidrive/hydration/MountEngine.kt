package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ContentProof
import org.krost.unidrive.DownloadReceipt
import org.krost.unidrive.FolderState
import org.krost.unidrive.ItemRemoteState
import org.krost.unidrive.NameRefusedException
import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.PermanentUploadFailureException
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.RemoteIncompleteDownloadException
import org.krost.unidrive.currentTransferMeter
import org.krost.unidrive.engine.AuditSink
import org.krost.unidrive.engine.CachePaths
import org.krost.unidrive.engine.EnumerationEntryPoint
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.engine.MountWiring
import org.krost.unidrive.engine.RemoteEnumeration
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.engine.RemoteOperationGuard
import org.krost.unidrive.engine.TransferPause
import org.krost.unidrive.engine.Transfers
import org.krost.unidrive.engine.FileEvents
import org.krost.unidrive.engine.FileEventTally
import org.krost.unidrive.engine.ViewCache
import org.krost.unidrive.engine.ViewDirectory
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.EnumerationStatus
import org.krost.unidrive.sync.EnumerationTracker
import org.krost.unidrive.sync.HashVerifier
import org.krost.unidrive.sync.PacedDirection
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.PendingUploads
import org.krost.unidrive.sync.RowHashProof
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.createRefused
import org.krost.unidrive.sync.markCreateRefused
import org.krost.unidrive.sync.model.EntryStatus
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.pendingRowId
import org.krost.unidrive.telemetry.TransferHandle
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * Mount front-end over [MountWiring] for cloud and `state.db` operations (no `:app:sync` dependency per
 * `checkModuleEdges`). Shares [RemoteOperationGuard]'s transfer semaphore with mirror sync; each op writes rows only
 * after the provider call succeeds. Cancelled hydrations drop staging files; cancelled uploads stay pending. Cold
 * [ensureHydrated] respects [pause] while warm serves do not. Shutdown drains [HydrationImpl.shutdownUploads] first.
 */
@Suppress("LargeClass") // the mount verbs share one set of per-path locks and the row/provider rules; see the notes above
class MountEngine private constructor(
    internal val wiring: MountWiring,
) : EnumerationEntryPoint {
    private val provider: CloudProvider = wiring.provider
    private val db: StateDatabase = wiring.db
    internal val guard: RemoteOperationGuard = wiring.guard
    private val options: MountWiring.Options = wiring.options

    // The host's audit log of mutations, or null.
    private val auditLog: AuditSink? = wiring.auditLog

    private val gather: RemoteGather = wiring.gather
    private val transferBudget: Semaphore get() = guard.transferBudget

    /** Transfers this profile runs at once (the provider's `maxConcurrentTransfers`). */
    val transferBudgetSize: Int get() = guard.maxConcurrentTransfers

    /**
     * The hydration downloads' budget; its `recommended` is `daemon.status`'s `transfer_budget`, fed the provider's
     * throttles by the daemon.
     */
    val downloadBudget: org.krost.unidrive.engine.DownloadBudget get() = guard.downloadBudget
    private val uploadInFlight: (path: String) -> Boolean = wiring.uploadInFlight
    private val syncPaths: List<String> = options.syncPaths

    // The host's logger, so these lines keep its name.
    private val log: Logger = wiring.log

    /**
     * Test seam: runs in [uploadFromCache] between reading and writing the row it rebaselines.
     */
    internal var rowWriteWindow: () -> Unit = {}

    /**
     * Epoch ms of the last completed download or upload (never a warm serve or local write), reported as
     * `provider_health.last_contact_ms`, so an outage keeps the last real contact.
     */
    @Volatile
    var lastProviderContactAtMs: Long? = null
        private set

    private fun recordProviderContact() {
        lastProviderContactAtMs = System.currentTimeMillis()
    }

    @Volatile
    private var transferAuthRejectedAtMs: Long? = null

    /**
     * Epoch ms of the latest refusal of the profile's credentials ([AuthenticationException], raised only after the
     * provider's own refresh failed), or null. One newer than the last contact shows in `daemon.status` as expired.
     */
    val authRejectedAtMs: Long?
        get() = listOfNotNull(transferAuthRejectedAtMs, wiring.enumeration.tracker.authRejectedAtMs).maxOrNull()

    private fun noteAuthRejection(e: Throwable) {
        if (e is AuthenticationException) transferAuthRejectedAtMs = System.currentTimeMillis()
    }

    private inline fun <T> watchingCredentials(block: () -> T): T {
        try {
            return block()
        } catch (e: AuthenticationException) {
            noteAuthRejection(e)
            throw e
        }
    }

    /**
     * A download starts only while it is clear, and the upload queue consults it too.
     */
    val pause: PauseGate = PauseGate()

    init {
        // Downloads of cloud-only rule files ask it too; a folder held back for it is probed again once it ends.
        guard.attachPause(
            object : TransferPause {
                override val isPaused: Boolean get() = pause.isPaused

                override suspend fun track(
                    path: String,
                    block: suspend () -> Unit,
                ) = pause.track(path) { block() }
            },
        )
        pause.onResume(guard::pauseEnded)
    }

    /** A view path is never out of scope: a write there must be refused as read-only, not `outside_scope`. */
    fun isOutOfScope(path: String): Boolean = guard.isOutOfScope(path) && !guard.views.contains(path)

    /** See [RemoteOperationGuard.isReadOnlyPath]. */
    fun isReadOnlyPath(path: String): Boolean = guard.isReadOnlyPath(path)

    /** The profile's local root, or null; see [MountWiring.localRoot]. */
    fun localRoot(): Path? = options.localRoot

    /** See [RemoteOperationGuard.keepsLocal]. */
    fun keepsLocal(path: String): Boolean = guard.keepsLocal(path)

    /**
     * Whether a pending row's file is gone ([PendingUploads.localCopyCheck]), except that a rule file kept local is
     * never gone with its cache copy: its row keeps its rules in force, so a wiped cache must not drop it.
     */
    fun pendingLocalCopyCheck(verdicts: PendingUploads.LocalCopyVerdicts): ((path: String) -> Boolean)? {
        val check = PendingUploads.localCopyCheck(hydrationCacheDir(), localRoot(), verdicts) ?: return null
        return { path -> check(path) || (guard.isIgnoreRuleFile(path) && guard.keepsLocal(path)) }
    }

    /** The views of the profile: which virtual folders exist and where (see [RemoteOperationGuard.views]). */
    val viewNamespaces: ViewNamespaces get() = guard.views

    @Volatile
    private var viewDirectory: ViewDirectory? = null

    /**
     * Null until the host calls [attachViews] (the cache needs the daemon's scope, which exists after the engine) and
     * for a profile without views.
     */
    val views: ViewDirectory? get() = viewDirectory

    /** Hands the mount the references of the views; see [views]. */
    fun attachViews(cache: ViewCache) {
        viewDirectory = ViewDirectory(guard, db, cache)
    }

    /** True when [path] is the root folder of the trash namespace itself. */
    fun isTrashRoot(path: String): Boolean = guard.trash.isRoot(path)

    /** True when [path] is the root folder of the backups namespace itself. */
    fun isBackupsRoot(path: String): Boolean = guard.backups.isRoot(path)

    /** See [RemoteOperationGuard.isExcludedPath]. */
    fun isExcludedPath(
        path: String,
        isDir: Boolean = false,
    ): Boolean = guard.isExcludedPath(path, isDir)

    /** See [RemoteOperationGuard.matchingExcludePattern]. */
    fun matchingExcludePattern(path: String): String? = guard.matchingExcludePattern(path)

    /** See [RemoteOperationGuard.ignoreRuleFileWritten]. */
    fun ignoreRuleFileWritten(path: String) {
        if (guard.isIgnoreRuleFile(path)) guard.ignoreRuleFileWritten(path)
    }

    /** An upload names its cache copy, whose size is reserved on the byte-rate cap first. */
    suspend fun <T> withTransferPermit(upload: Path? = null, block: suspend () -> T): T =
        guard.paced(upload?.let { runCatching { Files.size(it) }.getOrDefault(0L) } ?: 0L, PacedDirection.UPLOAD) { guard.withTransferPermit(block) }

    /** The cache file of a logical [path]; one that would leave the cache folder throws [SecurityException]. */
    fun resolveCachePath(path: String): Path = wiring.cachePathOf(path)

    // For the passes over rows: the cache file of [path], or null (logged once) when it does not resolve inside the cache.
    private fun rowCachePath(path: String): Path? = CachePaths.forRow(path, log, wiring.cachePathOf)

    /**
     * One-way remote to state.db refresh for the mount: no local scan, no local-to-remote delete, no empty-root or
     * max_delete guard. Remote deletions flip rows only on a COMPLETE enumeration. Single-flight: an overlapping call
     * returns `skipped`. See docs/dev/specs/mount-view-refresh-design.md.
     */
    override suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult =
        wiring.enumeration.enumerate(reset).also { result ->
            // After a successful listing, a scope root only the local side has is created.
            if (result.ok && !result.skipped) scopeRoots.createMissing()
        }

    // See ScopeRootCreator.
    private val scopeRoots =
        ScopeRootCreator(
            object : ScopeRootCreator.Ops {
                override fun creatableRoots() = gather.creatableScopeRoots()

                override fun hasRemoteRow(path: String) = !db.getEntry(path)?.remoteId.isNullOrEmpty()

                override fun isNameBlocked(path: String) = this@MountEngine.isNameBlocked(path)

                override suspend fun listChildren(path: String) =
                    listFromProvider(remotePathOf(path))

                override suspend fun createFolder(path: String) =
                    watchingCredentials { createRemoteFolder(path) }.also { recordProviderContact() }

                override suspend fun adoptExisting(path: String) = existingFolderAt(path)

                override fun recordRefused(
                    path: String,
                    reason: String,
                    sibling: String?,
                ) = recordBlockedFolder(path, reason, sibling)

                override fun folderChanged(parent: String) = gather.invalidateView(setOf(parent), false)
            },
            log,
        )

    /** What became of each `sync_path` root that only the local side had, in this run. */
    internal fun scopeRootOutcomes(): Map<String, ScopeRootCreator.Outcome> = scopeRoots.outcomes()

    override suspend fun enumerateOrJoin(reset: Boolean): EnumerateResult = wiring.enumeration.enumerate(reset, RemoteEnumeration.JOIN_MAX_WAIT_MS)

    /**
     * A running attempt is answered from memory: the batch that saves the result holds state.db.
     */
    fun enumerationStatus(): EnumerationStatus = wiring.enumeration.status()

    // Folders listed from the provider while the first scan is not complete.
    private val liveFolders =
        LiveFolderList(
            db = db,
            gather = gather,
            guard = guard,
            remotePathOf = { path, row -> remotePathOf(path, row) },
            listRemote = { remotePath -> listFromProvider(remotePath) },
            log = log,
        )

    suspend fun listFolderLive(folder: String): List<SyncEntry>? = liveFolders.rowsOrNull(folder)

    /** `hydration.list`'s `complete`; see [LiveFolderList.coverage]. */
    fun listingCoverage(folder: String): ListingCoverage = liveFolders.coverage(folder, enumerationStatus())

    // Its own logger name, so its lines can be told apart.
    private val contentIdLog: Logger = LoggerFactory.getLogger(ContentIdBackfill::class.java)

    // Content ids of rows written before the column, filled once per profile.
    private val contentIds =
        ContentIdBackfill(
            db = db,
            reportsContentIds = provider.reportsContentIds,
            mount =
                object : ContentIdBackfill.Mount {
                    private val reapGuards = RemoteEnumeration.ReapGuards(uploadInFlight, wiring.cachePathOf)

                    override fun isReadOnlyPath(path: String) = guard.isReadOnlyPath(path)

                    override fun holdsUnsyncedEdit(row: SyncEntry) = reapGuards.holdsUnsyncedEdit(row.path, row)

                    override fun remotePathOf(
                        path: String,
                        row: SyncEntry?,
                    ) = this@MountEngine.remotePathOf(path, row)

                    override suspend fun listRemote(remotePath: String) = listFromProvider(remotePath)

                    override fun providerReachable() = wiring.enumeration.tracker.snapshot().state != EnumerationStatus.State.FAILED

                    override suspend fun beforeFolder() = pause.awaitResumed()

                    // Named as the gather names a changed folder, so a client lists it again.
                    override fun folderFilled(folder: String) = gather.invalidateView(setOf(folder.ifEmpty { "/" }), false)
                },
            log = contentIdLog,
        )

    /**
     * [listener] gets the path of every cache copy the enumeration's reap removes.
     */
    fun onReapedCacheCopy(listener: (path: String) -> Unit) {
        wiring.enumeration.reapGuards.onCacheCopyDropped = listener
    }
    fun onMovingCacheCopy(around: (from: String, to: String, move: () -> Boolean) -> Unit) { wiring.enumeration.reapGuards.aroundCopyMove = around }

    // Told the remote path of every folder the provider listed successfully.
    @Volatile
    private var folderListed: (remotePath: String) -> Unit = {}

    fun onFolderListed(listener: (remotePath: String) -> Unit) {
        folderListed = listener
    }

    // A successful listing shows the folder exists.
    private suspend fun listFromProvider(remotePath: String): List<CloudItem> =
        watchingCredentials { provider.listChildren(remotePath) }.also {
            recordProviderContact()
            folderListed(remotePath)
        }

    /** See [RemoteEnumeration.ReapGuards.onPathsChanged]. */
    fun onEnumeratedPaths(listener: (paths: Set<String>) -> Unit) {
        wiring.enumeration.reapGuards.onPathsChanged = listener
    }

    /** One pass of the content-id backfill; see [ContentIdBackfill]. */
    internal suspend fun backfillContentIdsOnce(): ContentIdBackfill.Outcome = contentIds.pass()

    /**
     * Fills the content id of older rows from one listing per folder, once per profile. The first pass waits
     * [startDelayMs]; a stopped or failed pass, or one before an enumeration has completed, is retried after [retryMs].
     * Returns at once for a provider that names no content.
     */
    @Suppress("TooGenericExceptionCaught") // a background pass must not end the daemon's serve scope
    suspend fun backfillContentIds(
        startDelayMs: Long = ContentIdBackfill.START_DELAY_MS,
        retryMs: Long = ContentIdBackfill.RETRY_MS,
    ) {
        if (!provider.reportsContentIds) return
        delay(startDelayMs)
        while (true) {
            val outcome =
                try {
                    contentIds.pass()
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(contentIdLog, "content ids: a pass failed ({}); trying again later", e.javaClass.simpleName, LogPath.atDebug(e))
                    null
                }
            if (outcome != null && outcome !is ContentIdBackfill.Outcome.AwaitingFirstScan && outcome !is ContentIdBackfill.Outcome.Stopped) return
            delay(retryMs)
        }
    }

    /**
     * The provider's walk found [folderPath] (a remote path) gone. The tracked folder is asked for by id, and only a
     * confirmed TRASHED or NOT_FOUND tombstones its subtree, keeping [keep] and every row that may hold an unsent edit.
     * A live folder (a trash undone in the lag window), an unknown answer or a failed lookup change nothing. Returns
     * the rows marked deleted.
     */
    suspend fun tombstoneFolderIfGone(
        folderPath: String,
        keep: Set<String> = emptySet(),
    ): Int {
        val folder = (db.getEntryByRemotePath(folderPath) ?: db.getEntry(folderPath))?.takeIf { it.isFolder } ?: return 0
        val id = folder.remoteId ?: return 0
        val state =
            try {
                watchingCredentials { provider.folderStateById(id) }.also { recordProviderContact() }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                LogPath.info(log, "#580: the state of {} by its id is unknown ({}: {}); its rows stay", LogPath.hashed(folderPath), e.javaClass.simpleName, LogPath.atDebug(e.message))
                return 0
            }
        if (state != FolderState.TRASHED && state != FolderState.NOT_FOUND) {
            LogPath.info(log, "#580: the provider reports {} as {} by its id; its rows stay", LogPath.hashed(folderPath), state)
            return 0
        }
        return wiring.enumeration.goneFolders.tombstone(folder, keep)
    }

    /**
     * The walk did not find [goneFolder], above the upload of [path]; before that stands, the tracked folder is asked
     * for by id:
     *
     * - Trashed or not found: the folders down to the file's own are created again, each that has a row (a level
     *   without one stops it), and the rows take the new ids.
     * - Live (a listing that lags a create): looked up by path once more; only the same id is retried.
     * - Unknown or a failed lookup: nothing.
     *
     * True when the bytes should be sent once more.
     */
    suspend fun recoverGoneParent(
        path: String,
        goneFolder: String,
    ): Boolean {
        val levels = parentLevelsFrom(path, goneFolder) ?: return false
        val first = levels.first()
        val firstId = first.row.remoteId ?: return false
        return try {
            val state = watchingCredentials { provider.folderStateById(firstId) }.also { recordProviderContact() }
            when (state) {
                FolderState.TRASHED, FolderState.NOT_FOUND -> recreateFolders(levels, state, path)
                FolderState.LIVE -> adoptLiveFolder(first, path)
                FolderState.UNKNOWN -> false
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            LogPath.info(log, "#134: the folder {} for the upload of {} was not put back: {}: {}", LogPath.hashed(goneFolder), LogPath.hashed(path), e.javaClass.simpleName, LogPath.atDebug(e.message))
            false
        }
    }

    // Topmost first; false when the provider put one under another name, which the rows below would not follow.
    private suspend fun recreateFolders(
        levels: List<ParentLevel>,
        was: FolderState,
        path: String,
    ): Boolean {
        val expected = levels.toMutableList()
        for (index in expected.indices) {
            val level = expected[index]
            if (!db.batch { expected.all(::folderStillTracked) }) return false
            val item = provider.createFolder(level.remotePath)
            recordProviderContact()
            if (item.nameOverridden || item.deleted) {
                LogPath.info(log, "#134: the folder {} did not come back under the requested name", LogPath.hashed(level.remotePath))
                return false
            }
            if (!item.isFolder || item.id.isEmpty()) return false
            val updated = db.batch {
                if (!expected.all(::folderStillTracked) || idBelongsElsewhere(item.id, level.row.path)) return@batch null
                val current = db.getEntry(level.row.path) ?: return@batch null
                val row = current.copy(
                    remoteId = item.id,
                    remoteModified = item.modified ?: Instant.now(),
                    parentUuid = item.parentId ?: current.parentUuid,
                    lastErrorAt = null,
                    lastSynced = Instant.now(),
                ).stampedLocal() // the engine created it again
                db.upsertEntry(row, keepMarks = true)
                row
            } ?: return false
            expected[index] = ParentLevel(level.remotePath, updated)
            LogPath.info(log, "#134: the folder {} was {} in the cloud and was created again for the upload of {}", LogPath.hashed(level.remotePath), was, LogPath.hashed(path))
        }
        return true
    }

    // Retry only if the path resolves to the same folder, not a replacement.
    private suspend fun adoptLiveFolder(
        level: ParentLevel,
        path: String,
    ): Boolean {
        val live = watchingCredentials { provider.getMetadata(level.remotePath) }.also { recordProviderContact() }
        if (!live.isFolder || live.deleted || live.id != level.row.remoteId) return false
        if (!db.batch { folderStillTracked(level) }) return false
        LogPath.info(log, "#134: the folder {} is live in the cloud; the upload of {} is tried again", LogPath.hashed(level.remotePath), LogPath.hashed(path))
        return true
    }

    // The provider calls suspend, so a rename, delete or enumeration may have changed the row: recheck in the
    // transaction and keep its other fields.
    private fun folderStillTracked(level: ParentLevel): Boolean =
        db.getEntry(level.row.path)?.let {
            it.isFolder && it.remoteId == level.row.remoteId && it.remotePath == level.row.remotePath
        } == true

    private fun idBelongsElsewhere(id: String, path: String): Boolean =
        db.recovery.getEntryByRemoteIdAnyStatus(id)?.let { it.path != path || it.status != EntryStatus.EXISTS } == true

    // One level from [goneFolder] down to the file's folder.
    private class ParentLevel(
        val remotePath: String,
        val row: SyncEntry,
    )

    // Topmost first; null when [goneFolder] is not above the file or a level has no folder row.
    private fun parentLevelsFrom(
        path: String,
        goneFolder: String,
    ): List<ParentLevel>? {
        val remoteSegments = remotePathOf(path).split('/').filter { it.isNotEmpty() }
        val localSegments = path.split('/').filter { it.isNotEmpty() }
        val goneDepth = goneFolder.split('/').count { it.isNotEmpty() }
        if (remoteSegments.size != localSegments.size || goneDepth == 0 || goneDepth >= remoteSegments.size) return null
        if (remoteSegments.take(goneDepth) != goneFolder.split('/').filter { it.isNotEmpty() }) return null
        return (goneDepth until remoteSegments.size).map { depth ->
            val row =
                db.getEntry("/" + localSegments.take(depth).joinToString("/"))?.takeIf { it.isFolder && !it.remoteId.isNullOrEmpty() }
                    ?: return null
            ParentLevel("/" + remoteSegments.take(depth).joinToString("/"), row)
        }
    }

    /** The daemon's poller records its next attempt on it. */
    val enumerationTracker: EnumerationTracker get() = wiring.enumeration.tracker

    // Per-path lock around ensureHydrated's warm check and download: otherwise a second open re-downloads with
    // TRUNCATE_EXISTING into a file a first handle is reading, and two cold opens download twice.
    private val hydrateLocks = PathLocks()

    // A staged write's publication takes this lock against the END of a download of the same path: the one that comes second sees the first.
    @PublishedApi
    internal val cacheSwapLocks = PathLocks()

    /** Runs [block] holding the swap lock of [path] (its NFC form). */
    internal suspend inline fun <T> withCacheSwapLock(
        path: String,
        block: () -> T,
    ): T = cacheSwapLocks.withLock(PathNormalizer.nfc(path), block)

    internal fun writeStagingRoot(): Path = wiring.writeStagingRoot

    private val publications = ConcurrentHashMap<String, Long>()

    internal fun notePublication(path: String) {
        publications.computeIfPresent(PathNormalizer.nfc(path)) { _, n -> n + 1 }
    }

    /** Test seam: paths the hydrate and swap locks hold. */
    internal val heldPathLocks: Int get() = hydrateLocks.size + cacheSwapLocks.size

    // Running downloads, at most one per path (the hydrate lock).
    private val running = RunningDownloads()

    /** Bytes done and expected of a running download. */
    data class DownloadProgress(
        val bytesDone: Long,
        val bytesTotal: Long,
    )

    /**
     * Progress of the running download of [path], measured on its staging file; null when none runs.
     * [DownloadProgress.bytesTotal] 0 means unknown.
     */
    fun downloadProgress(path: String): DownloadProgress? = running.progress(path)

    /** The staging of the running download, for a streamed read. */
    internal fun stagingOf(path: String): StagedDownload? = running.staging(path)

    /**
     * No-progress limit of cold downloads, set by the daemon from `download_stall_timeout` before the mount serves.
     */
    val downloadStall: DownloadStallWatchdog = DownloadStallWatchdog()

    // Objects found truncated or refused, so a repeated read is refused without asking or downloading again.
    internal val remoteIncomplete = RemoteIncompleteMemory()

    private fun refuseIfRemembered(
        path: String,
        entry: SyncEntry,
    ) {
        val remembered = remoteIncomplete.recall(entry) ?: return
        log.debug("download of {} refused from memory: {}", path, remembered.message)
        throw remembered
    }

    // Remembers a truncation or integrity refusal (WARN once per object and run) and rethrows it.
    private suspend fun <T> rememberingRemoteIncomplete(
        path: String,
        entry: SyncEntry,
        download: suspend () -> T,
    ): T =
        try {
            download()
        } catch (e: RemoteIncompleteDownloadException) {
            throw remembered(path, entry, e)
        } catch (e: RemoteContentRefusedDownloadException) {
            throw remembered(path, entry, e)
        }

    internal fun remembered(
        path: String,
        entry: SyncEntry,
        refusal: PermanentDownloadFailureException,
        untilVersionChanges: Boolean = false,
    ): PermanentDownloadFailureException {
        if (remoteIncomplete.remember(entry, refusal, untilVersionChanges)) {
            log.warn("download of {} refused: {}", LogPath.of(path), refusal.javaClass.simpleName)
            log.debug("download of {} refused: {}", path, refusal.message)
        } else {
            log.debug("download of {} refused again: {}", path, refusal.message)
        }
        return refusal
    }

    /** `daemon.status.remote_incomplete.count`. */
    fun remoteIncompleteCount(): Int = remoteIncomplete.count

    /**
     * Brings [path] into the hydration cache; a complete copy is returned without a download. Throws on unrecoverable
     * errors. An integrity failure throws rather than warns, since the mount reads the cache directly.
     *
     * Check and download run under a per-path lock. [history] is started only when a cold download begins; the caller
     * finishes it.
     */
    suspend fun ensureHydrated(
        path: String,
        history: TransferHandle? = null,
    ): Path = ensureHydratedReporting(path, history).path

    /** [ensureHydrated] that also says whether the provider was asked ([HydratedCache.fetched]). */
    suspend fun ensureHydratedReporting(
        path: String,
        history: TransferHandle? = null,
    ): HydratedCache {
        val tally = FileEventTally()
        val started = System.nanoTime()
        try {
            val result = hydrateLocks.withLock(path) { ensureHydratedLocked(path, history, tally) }
            FileEvents.event(FileEvents.Phase.HYDRATE_SERVED, path, bytes = runCatching { Files.size(result.path) }.getOrNull(),
                ms = (System.nanoTime() - started) / 1_000_000, tally = tally, extra = listOf("cache_hit" to !result.fetched))
            return result
        } catch (e: Exception) {
            FileEvents.event(FileEvents.Phase.HYDRATE_FAILED, path, ms = (System.nanoTime() - started) / 1_000_000,
                tally = tally, extra = listOf("error" to e.javaClass.simpleName))
            throw e
        } finally {
            FileEvents.summary("mount-hydrate", tally)
        }
    }

    /**
     * The cache file and whether it took a download. [contentId] and [etag] name the version of the bytes (those the
     * download read, or of the row a warm copy was served by); null for an unsynced edit or a provider that names none.
     */
    data class HydratedCache(val path: Path, val fetched: Boolean, val contentId: String? = null, val etag: String? = null)

    /**
     * True when a read needs no download ([ensureHydrated] returns the cache in exactly this case): the row has no
     * remote, or it is hydrated with a cache file of the remote's size, or the cache holds an edit the cloud has not
     * seen ([SyncEntry.editBase] or [editedBehindTheRow]), which a download would destroy.
     */
    fun servesFromLocalCopy(
        entry: SyncEntry,
        cachePath: Path = resolveCachePath(entry.path),
    ): Boolean {
        if (entry.editBase != null) return Files.exists(cachePath)
        if (editedBehindTheRow(entry, cachePath)) return true
        val warmCacheUsable =
            entry.remoteId == null ||
                runCatching { Files.size(cachePath) }.getOrDefault(-1L) == entry.remoteSize
        return entry.isHydrated && Files.exists(cachePath) && warmCacheUsable
    }

    /**
     * A hydrated cloud-backed copy whose mtime and size left the row's baseline: an edit of a stopped or killed daemon,
     * which left no [SyncEntry.editBase]. The startup replay finds it the same way, so a read ahead of the replay must
     * not download over it.
     */
    internal fun editedBehindTheRow(
        entry: SyncEntry,
        cachePath: Path,
    ): Boolean {
        if (entry.isFolder || entry.remoteId == null || !entry.isHydrated) return false
        val baselineMtime = entry.localMtime ?: return false
        val baselineSize = entry.localSize ?: return false
        return runCatching { Files.getLastModifiedTime(cachePath).toMillis() != baselineMtime || Files.size(cachePath) != baselineSize }
            .getOrDefault(false)
    }

    private suspend fun ensureHydratedLocked(
        path: String,
        history: TransferHandle?,
        tally: FileEventTally,
    ): HydratedCache {
        val entry = db.getEntry(path) ?: throw IllegalArgumentException("Unknown remote path: $path")
        val cachePath = resolveCachePath(path)
        // An edit nothing noted is noted now, so later reads, dehydrate and replay treat it as one.
        if (entry.editBase == null && editedBehindTheRow(entry, cachePath)) {
            log.warn("{} was changed while the daemon was not watching it; its cache copy is kept as an unsynced edit", LogPath.of(path))
            log.debug("{} was changed while the daemon was not watching it; its cache copy is kept as an unsynced edit", path)
            db.markEdited(path, entry.writeToken.orEmpty())
            return HydratedCache(cachePath, fetched = false)
        }
        // The isHydrated flag plus existence is not enough for a remote-backed file (a crash or an external clear leaves
        // a short copy, served as empty or short reads): the size must match. A row without a remoteId has nothing to
        // compare with or download from, so its copy is trusted.
        if (servesFromLocalCopy(entry, cachePath)) return servedWarm(entry, cachePath)
        // Same version already found truncated or refused: refuse again without asking the provider.
        refuseIfRemembered(path, entry)
        // Routed by id, or by path when there is no remoteId.
        val remoteItem = CloudItem(
            id = entry.remoteId ?: "",
            name = path.substringAfterLast("/"),
            path = path,
            size = entry.remoteSize,
            isFolder = false,
            modified = entry.remoteModified ?: Instant.now(),
            created = entry.remoteModified ?: Instant.now(),
            hash = entry.remoteHash,
            mimeType = null,
            version = entry.remoteVersion,
            // Seeds the provider's download hint: after a restart no listing precedes this read.
            storedObject = entry.downloadHint,
        )
        org.krost.unidrive.io.ensureDirectory(cachePath.parent)
        // Download to a temp sibling and swap it in, so a handle reading the old copy keeps its inode. A long cache name
        // stages short, but short enough that the provider's own staging name keeps it.
        val staged = cachePath.resolveSibling(HydrationStaging.stagingName(cachePath.fileName.toString()))
        val download = StagedDownload(staged) // one measure for the pacer, the meter and the watchdog; charges every attempt
        val begun = PathNormalizer.nfc(path)
        publications[begun] = 0L
        try {
            // A download starts only while not paused, and with a budget permit sized by the row (after the byte-rate cap).
            val fetched =
                guard.pacedDownload(entry.remoteSize, bytesStaged = download::bytesMoved) {
                    rememberingRemoteIncomplete(path, entry) {
                        pause.track(path) { transfer ->
                            transfer.begin()
                            // A warm serve or a pause refusal never gets here.
                            history?.started()
                            transfer.measuredBy(entry.remoteSize, download::bytes)
                            // An attempt without byte progress for the stall limit is abandoned and restarted.
                            running.track(path, transfer, download) {
                                downloadStall.run(path, download::bytes, download::attemptAbandoned) { watchingCredentials { downloadByIdOrLiveItem(path, entry, remoteItem, staged, tally) } }
                            }
                        }
                    }
                }
            val downloadedSize = confirmedDownloadSize(path, entry, fetched).also { refuseUnlessUploadedBytes(path, entry, remoteItem, fetched, provider.hashAlgorithm()) }
            remoteIncomplete.forget(entry)
            if (options.verifyIntegrity) {
                // Bytes read from a live item are checked against that item's hash.
                val expectedHash = if (fetched.liveItem != null) fetched.liveItem.hash else entry.remoteHash
                val verified = HashVerifier.verify(staged, expectedHash, algorithm = provider.hashAlgorithm())
                if (!verified) {
                    // The old copy may be corrupt but right-sized: removed, so the next open downloads cleanly. Under the
                    // swap lock, and never over an edit begun or committed meanwhile ([supplanted]) or another row's bytes.
                    withCacheSwapLock(path) {
                        if (supplanted(path, entry)) {
                            LogPath.info(log, "integrity failure of {} leaves the cache copy: an edit began while the download ran", LogPath.hashed(path))
                        } else {
                            Files.deleteIfExists(cachePath)
                        }
                    }
                    // Remembered until the row names another version, so previews do not download it again.
                    throw remembered(
                        path,
                        entry,
                        RemoteContentRefusedDownloadException(
                            "Integrity check failed for hydration cache: $path",
                            reason = RemoteIncompleteMemory.HASH_MISMATCH_REASON,
                        ),
                        untilVersionChanges = true,
                    )
                }
            }
            // Hashed before the swap lock: a save waits for that lock, and hashing a large file under it held it up.
            val prehashed = stagedHashIfOwed(staged, entry, fetched)
            // One step against a truncate: seen below if before, empties the new copy if after.
            val written = withCacheSwapLock(path) {
                // An edit begun or committed meanwhile owns the copy: the download is dropped and that copy is what is read.
                if (supplanted(path, entry)) {
                    LogPath.info(log, "download of {} dropped: an edit began or was committed while it ran; the cache copy is kept", LogPath.hashed(path))
                    if (!Files.exists(cachePath)) noReadableCopy(path)
                    return HydratedCache(cachePath, fetched = true)
                }
                try {
                    Files.move(staged, cachePath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
                } catch (_: AtomicMoveNotSupportedException) {
                    Files.move(staged, cachePath, StandardCopyOption.REPLACE_EXISTING)
                }
                // The downloaded size becomes remoteSize (the provider validated it), or the openForRead size guard would
                // fail a valid re-download after a remote size change. The copy's stats become the baseline, so a later
                // external write reads as a dirty overwrite.
                val current = db.getEntry(path) ?: entry
                val rebaselined = current.copy(
                    isHydrated = true,
                    remoteSize = downloadedSize,
                    localMtime = Files.getLastModifiedTime(cachePath).toMillis(),
                    localSize = Files.size(cachePath),
                    lastSynced = landingWatermark(Instant.now(), Files.getLastModifiedTime(cachePath).toMillis()),
                    cacheBacked = true,
                    // The copy is the cloud's now, so a mark left by a vanished edit copy ends.
                    editBase = null,
                ).endingDownloadQuarantine().adopting(fetched.liveItem).recordingVersionRead(fetched.receipt).stampedRemoteIfVersionMovedFrom(current) // the cloud moved on since the listing
                // The hash must describe these bytes: the old one with a new mtime would absorb a later touch as unchanged.
                withDownloadedHash(
                    rebaselined,
                    cachePath,
                    rebaselined.localMtime!! to rebaselined.localSize!!,
                    fetched.receipt,
                    tally,
                    prehashed,
                ).also { db.upsertEntry(it) }
            }
            recordProviderContact()
            // A rule file is readable now; its folder is no longer held back.
            ignoreRuleFileWritten(path)
            FileEvents.event(FileEvents.Phase.CACHE_STORE, path, bytes = downloadedSize, tally = tally)
            // The token of the version that came down.
            return HydratedCache(cachePath, fetched = true, contentId = fetched.contentId, etag = written.copyEtag())
        } finally {
            publications.remove(begun)
            runCatching { Files.deleteIfExists(staged) }
        }
    }

    private fun noReadableCopy(path: String): Nothing = throw PermanentDownloadFailureException("$path has no readable copy: its edit's copy is gone")

    // Whether a download of [entry] gives way at its end: a write was installed at the path while it ran, or the row was noted as edited since.
    private fun supplanted(
        path: String,
        entry: SyncEntry,
    ): Boolean {
        val rowNow = requireRowUnchanged(path, entry)
        return publications[PathNormalizer.nfc(path)] != 0L || (rowNow.editBase != null && entry.editBase == null)
    }

    // unlink and rename do not take the hydrate lock. If the row went or moved during the download, writing it back
    // (an upsert by remote id) would resurrect a deleted or renamed path: the read fails as gone.
    private fun requireRowUnchanged(
        path: String,
        entry: SyncEntry,
    ): SyncEntry {
        val rowNow = db.getEntry(path)
        if (rowNow == null || rowNow.remoteId != entry.remoteId) {
            throw PermanentDownloadFailureException("$path was deleted or moved while it was being downloaded")
        }
        return rowNow
    }

    /**
     * The size of a finished download. A provider without `Content-Length` can return short without throwing, and a
     * short count as `remote_size` would switch off the read's size check; a count below the known size is accepted only
     * when the provider confirms it. A short body is a transient failure; a longer one is a file that grew.
     */
    private suspend fun confirmedDownloadSize(
        path: String,
        entry: SyncEntry,
        fetched: Fetched,
    ): Long {
        val expected = fetched.liveItem?.size ?: entry.remoteSize
        if (expected <= 0 || fetched.bytes >= expected) return fetched.bytes
        val live =
            try {
                provider.getMetadata(remotePathOf(path, entry))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.debug("#80: cannot confirm the size of {} after a download of {} bytes: {}", path, fetched.bytes, e.javaClass.simpleName)
                null
            }
        val confirmed = live != null && live.size == fetched.bytes && !(live.isFolder || live.deleted)
        if (confirmed) return fetched.bytes
        throw java.io.IOException("download of $path ended after ${fetched.bytes} of $expected bytes")
    }

    /**
     * The provider's [receipt], and the live item read when the row's own id did not resolve.
     */
    internal data class Fetched(val receipt: DownloadReceipt, val liveItem: CloudItem?) {
        val bytes: Long get() = receipt.bytesWritten
        val contentId: String? get() = receipt.contentId
    }

    // The row records the version the download read, as it does the size, even one older than a refresh brought in: an
    // edit of the copy then goes up based on it (a newer cloud version refuses it), and the next refresh replaces the
    // outlived copy. A provider naming no version leaves the row's token and time.
    private fun SyncEntry.recordingVersionRead(receipt: DownloadReceipt): SyncEntry {
        val named = copy(remoteContentId = receipt.contentId)
        if (receipt.itemHash == null && receipt.itemVersion == null) return named
        return named.copy(remoteHash = receipt.itemHash, remoteVersion = receipt.itemVersion, remoteModified = receipt.itemModified ?: remoteModified)
    }

    /**
     * Downloads by the row's id; if that item is gone, once the file at the row's path ([fileStandingInFor]): a listing
     * resolves by path, a read by id, and they can disagree. That file is read only under an id no other row holds, and
     * the row takes it. An unhealed row is marked `download_quarantined` and answered `not_found` (nothing at the path)
     * or `unresolvable_row`. The provider is only read.
     */
    private suspend fun downloadByIdOrLiveItem(
        path: String,
        entry: SyncEntry,
        item: CloudItem,
        staged: Path,
        tally: FileEventTally,
    ): Fetched {
        val remotePath = remotePathOf(path, entry)
        try {
            return Fetched(Transfers.downloadByIdOrPathWithHash(provider, item, remotePath, staged, tally = tally, retryHistory = downloadEventRetries), liveItem = null)
        } catch (e: Exception) {
            // Trash rows are never asked for by path.
            if (item.id.isEmpty() || !DownloadFailures.isNotFound(e) || isReadOnlyPath(path)) throw e
            val atPath = provider.fileStandingInFor(remotePath, item.id, db, path, log)
            if (atPath !is AtPath.Replacement) throw db.unresolvedRow(path, item.id, e, (atPath as? AtPath.Unusable)?.reason, log)
            val live = atPath.item
            log.warn("#796: {} is not found by the remote id its row keeps; reading the file the provider shows at its path, whose id the row takes", LogPath.of(path))
            log.debug("#796: {} is not found by the remote id its row keeps; reading the file the provider shows at its path, whose id the row takes", path)
            // Another id, so the stale id's stored object is dropped. Its refusal is remembered for the TTL only.
            return Fetched(refusedForTtlOnly { Transfers.downloadByIdOrPathWithHash(provider, item.copy(id = live.id, size = live.size, storedObject = null), remotePath, staged, tally = tally, retryHistory = downloadEventRetries) }, live)
        }
    }

    // The row with [live]'s cloud identity. The download hint follows the id.
    private fun SyncEntry.adopting(live: CloudItem?): SyncEntry =
        live?.let { copy(remoteId = it.id, remoteHash = it.hash, remoteVersion = it.version, remoteModified = it.modified ?: remoteModified, remoteContentId = it.contentId, storedObject = it.storedObject) } ?: this

    /**
     * The profile's cache directory, what the cache budget measures and evicts.
     */
    fun hydrationCacheDir(): Path = resolveCachePath("/")

    /**
     * May the cache copy be deleted without loss? Answered from the bytes, not timestamps (enumeration refreshes
     * `last_synced`). PROTECTED: no row, a folder, never uploaded, marked failed, modified since recorded, or matching
     * no version the row knows. The open-handle and queued-upload checks are the caller's.
     */
    fun cacheDisposition(path: String): CacheDisposition = dispositionOf(path, db.getEntry(path))

    /**
     * [cacheDisposition] for a row loaded in a batch. [entry] may be stale: [evictCacheCopy] classifies again under the
     * hydration lock. With [proveBytes] false a copy only its content hash can vouch for counts as disposable, so it is
     * hashed once, in the locked re-check.
     */
    fun cacheDisposition(
        path: String,
        entry: SyncEntry?,
        proveBytes: Boolean = true,
    ): CacheDisposition = dispositionOf(path, entry, proveBytes)

    private fun dispositionOf(
        path: String,
        entry: SyncEntry?,
        proveBytes: Boolean = true,
    ): CacheDisposition {
        if (entry == null) return CacheDisposition.PROTECTED
        if (entry.isFolder || entry.remoteId == null || entry.lastErrorAt != null) {
            return CacheDisposition.PROTECTED
        }
        // An evicted rule file would have to be downloaded again to read the ignore rules.
        if (guard.isIgnoreRuleFile(path)) return CacheDisposition.PROTECTED
        val cache = rowCachePath(path) ?: return CacheDisposition.PROTECTED
        return try {
            if (!Files.isRegularFile(cache)) return CacheDisposition.PROTECTED
            val size = Files.size(cache)
            val mtime = Files.getLastModifiedTime(cache).toMillis()
            val cacheIsBaseline = entry.localMtime == mtime && entry.localSize == size
            if (entry.cacheBacked == true || (entry.cacheBacked == null && cacheIsBaseline)) {
                // The cache copy is the local file: clean only while exactly as recorded.
                return if (cacheIsBaseline) CacheDisposition.DISPOSABLE else CacheDisposition.PROTECTED
            }
            if (!proveBytes || cacheMatchesRecordedVersion(entry, cache, size)) CacheDisposition.DISPOSABLE else CacheDisposition.PROTECTED
        } catch (e: java.io.IOException) {
            CacheDisposition.PROTECTED
        }
    }

    /**
     * Whether the plain file [local] holds the bytes of the cloud copy of [path], without downloading it. Proofs,
     * cheapest first: size; the row's content hash; for a hashless provider the SHA-256 recorded for these bytes (equal
     * proves it, unequal decides nothing); the provider's stored-object proof. [MatchesLocalResult.Unknown] is never
     * evidence of a difference. [local] must not be a cloud placeholder, which the read would recall.
     */
    suspend fun contentMatchesLocal(
        path: String,
        local: Path,
    ): MatchesLocalResult {
        // Never read relative to the daemon's working directory.
        if (!local.isAbsolute) return MatchesLocalResult.Failed(HydrationError.InvalidLocalPath)
        val entry = db.getEntry(path) ?: return MatchesLocalResult.Unknown("unknown_path")
        val remoteId = entry.remoteId
        if (entry.isFolder || remoteId.isNullOrEmpty() || entry.status != EntryStatus.EXISTS) return MatchesLocalResult.Unknown("no_cloud_copy")
        val localSize =
            try {
                withContext(Dispatchers.IO) { if (Files.isRegularFile(local)) Files.size(local) else null }
            } catch (_: java.io.IOException) {
                null
            } ?: return MatchesLocalResult.Failed(HydrationError.LocalFileUnreadable)

        // A size of 0 on a row with an id can mean "size unknown".
        if (entry.remoteSize > 0L && localSize != entry.remoteSize) return MatchesLocalResult.Differs(METHOD_SIZE)

        try {
            val algorithm = provider.hashAlgorithm()
            if (algorithm != null) {
                withContext(Dispatchers.IO) { RowHashProof.prove(local, entry.remoteHash, algorithm) }?.let { return it.asResult() }
            } else if (recordedBytesProof(entry, local)) {
                return MatchesLocalResult.Same(METHOD_RECORDED_SHA256)
            }
            // This proof asks the provider; a paused daemon starts nothing.
            if (pause.isPaused) return MatchesLocalResult.Unknown("paused")
            return provider.contentMatchesLocal(remoteId, remotePathOf(path, entry), local)?.asResult() ?: MatchesLocalResult.Unknown("no_proof")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            // No proof, no verdict. Class name only: a message may carry a URL or an id.
            log.debug("matches_local of {} could not be decided: {}", path, e.javaClass.simpleName)
            return MatchesLocalResult.Unknown("proof_failed")
        }
    }

    // Hashless providers: a hydrated, unedited row with the cloud's size whose recorded SHA-256 is the file's.
    private suspend fun recordedBytesProof(
        entry: SyncEntry,
        local: Path,
    ): Boolean {
        val recorded = entry.localHash
        if (recorded.isNullOrEmpty() || !entry.isHydrated) return false
        if (entry.editBase != null || entry.downloadQuarantined) return false
        if (entry.localSize == null || entry.localSize != entry.remoteSize) return false
        return withContext(Dispatchers.IO) { HashVerifier.computeSha256Hex(local) }.equals(recorded, ignoreCase = true)
    }

    private fun ContentProof.asResult(): MatchesLocalResult = if (same) MatchesLocalResult.Same(method) else MatchesLocalResult.Differs(method)

    // The bytes are a version the row knows: the content hash, or the recorded baseline hash.
    private fun cacheMatchesRecordedVersion(
        entry: SyncEntry,
        cache: Path,
        size: Long,
    ): Boolean {
        val algorithm = provider.hashAlgorithm()
        return if (algorithm != null && !entry.remoteHash.isNullOrEmpty()) {
            size == entry.remoteSize && HashVerifier.verify(cache, entry.remoteHash, algorithm)
        } else {
            entry.localHash != null && HashVerifier.computeSha256Hex(cache) == entry.localHash
        }
    }

    /**
     * Deletes the cache copy if [cacheDisposition] still allows it, under the lock of [ensureHydrated]. Returns the
     * freed bytes or null. A row whose local file was the copy is marked not hydrated and reported to [onUnhydrated].
     * [stillUnused] is asked again under the lock.
     */
    suspend fun evictCacheCopy(
        path: String,
        stillUnused: () -> Boolean = { true },
        onUnhydrated: suspend (String) -> Unit = {},
    ): Long? = deleteCacheCopyLocked(path, true, "budget", "mount-evict", onUnhydrated, stillUnused = stillUnused)

    /**
     * The delete of an explicit `dehydrate`: the caller has vetted the row, so no evictability gate. A copy that no
     * longer matches [observed] (a write between vetting and lock) is left alone. Null when nothing was deleted.
     */
    suspend fun forceEvictCacheCopy(
        path: String,
        observed: Pair<Long, Long>?,
        observedKey: Any? = null,
    ): Long? = deleteCacheCopyLocked(path, false, "dehydrate", "mount-dehydrate", vetted = CacheCopyIdentity(observed, observedKey))

    // The one cache-copy delete, under the hydration lock. [disposableOnly] (budget pass) asks [cacheDisposition] first;
    // a dehydrate refuses only a copy that is not the [vetted] one.
    private suspend fun deleteCacheCopyLocked(
        path: String,
        disposableOnly: Boolean,
        reason: String,
        summary: String,
        onUnhydrated: suspend (String) -> Unit = {},
        vetted: CacheCopyIdentity? = null,
        stillUnused: () -> Boolean = { true },
    ): Long? =
        hydrateLocks.withLock(path) {
            if (!stillUnused()) return@withLock null
            // Also under the swap lock, so no edit starts between the check and the delete.
            val deleted = withCacheSwapLock(path) { deleteVettedCopy(path, disposableOnly, reason, summary, vetted) }
            val (size, unhydrated) = deleted ?: return@withLock null
            if (unhydrated) onUnhydrated(path)
            size
        }

    // Under both locks: the freed bytes and whether the row was marked not hydrated, or null.
    private fun deleteVettedCopy(
        path: String,
        disposableOnly: Boolean,
        reason: String,
        summary: String,
        vetted: CacheCopyIdentity?,
    ): Pair<Long, Boolean>? {
        // One row read decides classification and baseline.
        val entry = db.getEntry(path) ?: return null
        // A row holding an edit owns its copy.
        if (entry.editBase != null) return null
        if (disposableOnly && (entry.isPinned || dispositionOf(path, entry) == CacheDisposition.PROTECTED)) return null // this row decides
        val cache = rowCachePath(path) ?: return null
        val size = runCatching { Files.size(cache) }.getOrNull() ?: return null
        val mtime = runCatching { Files.getLastModifiedTime(cache).toMillis() }.getOrNull() ?: return null
        if (!disposableOnly && (mtime to size) != vetted?.stat) return null
        if (!disposableOnly && vetted?.key != null && fileKeyOf(cache) != vetted.key) return null // another file, same stat
        // The same test cacheDisposition used: the cache copy is the row's local file.
        val cacheWasLocalFile =
            entry.cacheBacked == true || (entry.cacheBacked == null && entry.localMtime == mtime && entry.localSize == size)
        val evictionStarted = System.nanoTime()
        try {
            Files.delete(cache)
        } catch (e: java.io.IOException) {
            log.debug("#450: cannot evict the cache copy of {}: {}", path, e.message)
            return null
        }
        val tally = FileEventTally()
        FileEvents.event(FileEvents.Phase.CACHE_EVICT, path, bytes = size,
            ms = (System.nanoTime() - evictionStarted) / 1_000_000, tally = tally, extra = listOf("reason" to reason))
        FileEvents.summary(summary, tally)
        if (cacheWasLocalFile) {
            db.markUnhydrated(path)
        } else if (entry.cacheBacked == null) {
            db.upsertEntry(entry.copy(cacheBacked = false))
        }
        return size to cacheWasLocalFile
    }

    /**
     * The path the cloud knows [path] by: the row's remote path (a server name or locale alias), else that of the nearest
     * folder above with one, extended, else [path]. Every provider call about a mount path goes through it.
     */
    internal fun remotePathOf(
        path: String,
        entry: SyncEntry? = db.getEntry(path),
    ): String {
        entry?.remotePath?.let { return it }
        val nfc = PathNormalizer.nfc(path)
        val (ancestor, ancestorRemote) = db.remoteAncestor(nfc) ?: return path
        return ancestorRemote + nfc.substring(ancestor.length)
    }

    /** The nearest folder above [path] that the drive refused by name. */
    private fun blockedAncestorOf(path: String): String? = db.blockedAncestor(path)

    private fun requireNotBlockedByParent(path: String) {
        blockedAncestorOf(path)?.let { throw BlockedByParentException(it) }
    }

    private fun isNameBlocked(path: String): Boolean = db.nameBlock(path) != null || blockedAncestorOf(path) != null

    // The keep-local branch of [uploadFromCache]: an excluded or ignored path is never uploaded.
    private fun keepLocal(
        path: String,
        cachePath: Path,
    ): UploadOutcome {
        LogPath.info(log, "Skipping upload of excluded path (keep-local): {}", LogPath.hashed(path))
        val inCloud = db.getEntry(path)
        if (inCloud?.remoteId != null) {
            // The cloud holds an earlier version, which stays the row's baseline: the edit stays owed, is uploaded once
            // the path is no longer excluded, and its copy is never evicted.
            return UploadOutcome(sent = false, size = Files.size(cachePath), oldHash = null, newHash = null)
        }
        // Never uploaded, but the watermark must advance, or the co-daemon's recovery scanner replays excluded files at
        // every restart.
        val mtime = Files.getLastModifiedTime(cachePath).toMillis()
        val size = Files.size(cachePath)
        // The upsert ends the row's "never submitted" record; it is written back only if the row had it, since this
        // branch cannot vouch for a history it did not witness.
        val vouched = db.neverSubmitted(path)
        db.upsertEntry(
            inCloud?.copy(
                localMtime = mtime,
                localSize = size,
                isHydrated = true,
                // A recorded hash of the old bytes is stale.
                localHash = null,
                cacheBacked = true,
            ) ?: SyncEntry(
                path = path,
                remoteId = null,
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = null,
                localMtime = mtime,
                localSize = size,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.now(),
                cacheBacked = true,
            ),
        )
        if (vouched) db.markNeverSubmitted(path)
        return UploadOutcome(sent = false, size = size, oldHash = null, newHash = null)
    }

    // A "never submitted" record ends durably before the first provider call: after a crash the row must be probed on
    // delete, never claim nothing was sent.
    private fun endNeverSubmittedRecord(
        path: String,
        existingRemoteId: String?,
        willSend: Boolean,
    ) {
        if (willSend && existingRemoteId == null) db.clearNeverSubmitted(path)
    }

    suspend fun uploadFromCache(
        path: String,
        cachePath: Path,
        ifMatchETag: String? = null,
        // (transferred, total), for `uploading` events.
        onProgress: ((Long, Long) -> Unit)? = null,
    ): UploadOutcome {
        val tally = FileEventTally()
        FileEvents.event(FileEvents.Phase.PICKUP, path, tally = tally, extra = listOf("source" to "mount"))
        try {
            // A paced upload is charged the bytes it reports, or its size once sent.
            val meter = currentTransferMeter()
            val metered: ((Long, Long) -> Unit)? = meter?.let { m -> { done, total -> m.movedTotal(done); onProgress?.invoke(done, total) } } ?: onProgress
            return uploadFromCacheMeasured(path, cachePath, ifMatchETag, metered, tally).also { if (it.sent) meter?.movedTotal(it.size ?: 0L) }
        } finally {
            FileEvents.summary("mount-upload", tally)
        }
    }

    private val uploadEventRetries = FileEventTally()
    private val downloadEventRetries = FileEventTally()

    private suspend fun uploadFromCacheMeasured(
        path: String,
        cachePath: Path,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
        tally: FileEventTally,
    ): UploadOutcome {
        require(Files.exists(cachePath)) { "Cache path missing: $cachePath" }
        // A view path never gets a row: nothing is sent or recorded.
        if (guard.views.contains(path)) return UploadOutcome(sent = false, size = Files.size(cachePath), oldHash = null, newHash = null)
        // Excluded and read-only (trash) paths keep their edits and never send them.
        if (isExcludedPath(path) || isReadOnlyPath(path)) return keepLocal(path, cachePath)
        val existingEntry = db.getEntry(path)
            // No row: renamed away, unlinked or reaped while queued. A fresh row would resurrect the old path, so refuse;
            // the bytes stay in the cache for the recovery scanner.
            ?: throw IllegalStateException(
                "uploadFromCache: row for $path vanished while the upload was queued; refusing to recreate it",
            )
        // Below a folder refused by name nothing can reach the drive: refused without a request per file.
        requireNotBlockedByParent(path)
        val prevHash = existingEntry.remoteHash
        val existingRemoteId = existingEntry.remoteId
        // A locale-aliased or server-named row uploads to its remote path (remotePathOf), not the alias.
        val remotePath = remotePathOf(path, existingEntry)
        val sizeForLog = Files.size(cachePath)
        val sent = statBeforeUpload(cachePath)
        // Bytes identical to the recorded version, which the cloud still holds: nothing to send, adopt as if uploaded.
        val unchanged = unchangedCloudVersionOrNull(existingEntry, remotePath, cachePath, sizeForLog)
        if (unchanged != null) {
            LogPath.info(log, "uploadFromCache: {} has the bytes the cloud already holds ({} bytes); upload skipped", LogPath.hashed(path), sizeForLog)
            FileEvents.event(FileEvents.Phase.UPLOAD_SKIPPED, path, bytes = sizeForLog, tally = tally)
        }
        val uploadStarted = System.nanoTime()
        val traceProgress = FileEvents.progress(FileEvents.Phase.UPLOAD_PROGRESS, path, sizeForLog)
        val isCreate = existingRemoteId == null && ifMatchETag == null
        val pendingRow =
            if (unchanged == null) {
                FileEvents.event(FileEvents.Phase.UPLOAD_START, path, bytes = sizeForLog,
                    retries = uploadEventRetries.attemptsFailed(path), tally = tally)
                if (existingRemoteId == null) db.pendingRowId(path) else null
            } else {
                null
            }
        endNeverSubmittedRecord(path, existingRemoteId, willSend = unchanged == null)
        // False for a skipped transfer.
        var wasSent = unchanged == null
        val result =
            unchanged
                ?: try {
                    provider.upload(cachePath, remotePath, existingRemoteId = existingRemoteId, ifMatchETag = ifMatchETag) { transferred, total ->
                        wiring.onTransferProgress(path, transferred, total)
                        onProgress?.invoke(transferred, total)
                        traceProgress?.invoke(transferred)
                    }
                } catch (e: RemoteConflictException) {
                    // A create refused as name-taken by an item with these bytes is the row's own earlier upload.
                    wasSent = false
                    adoptedOrFailed(e, create = isCreate, pendingRow, sent, path, cachePath, sizeForLog, uploadStarted, prevHash, tally)
                } catch (e: Exception) {
                    failUpload(e, path, sizeForLog, uploadStarted, prevHash, tally)
                }
        if (wasSent) {
            FileEvents.event(FileEvents.Phase.UPLOAD_DONE, path, bytes = sizeForLog, ms = (System.nanoTime() - uploadStarted) / 1_000_000,
                retries = uploadEventRetries.attemptsFailed(path), tally = tally)
            uploadEventRetries.noteSuccess(path)
        }
        // The cloud kept its newer version (or another device's item on a create collision): the bytes are a new item, not this row's.
        if (wasSent && result.keptBoth) {
            return settleKeptBoth(path, cachePath, remotePath, result, sent, prevHash, create = existingRemoteId == null)
        }
        // A provider that had to use another name says so, and the row remembers it.
        val landedRemote = if (result.nameOverridden) result.path else remotePath
        val auditResult = uploadAuditResult(sent = wasSent, unchanged = unchanged != null)
        // A skipped upload is no provider round trip.
        if (wasSent) recordProviderContact()
        // Keeps the absence sweep from deleting it while the delta feed catches up; keyed by the remote path.
        if (wasSent) markRecentlyUploaded(landedRemote)
        // The row records the copy's stats from BEFORE the transfer: a mid-upload write keeps a newer mtime and is never
        // absorbed into this baseline.
        val afterUpload = statBeforeUpload(cachePath)
        val changedMidUpload = afterUpload != null && sent != null && afterUpload != sent
        if (changedMidUpload) {
            log.debug(
                "uploadFromCache: {} changed while it was being uploaded; keeping the pre-upload watermark",
                path,
            )
        }
        val mtime = sent?.first ?: afterUpload?.first ?: Files.getLastModifiedTime(cachePath).toMillis()
        val size = sent?.second ?: afterUpload?.second ?: Files.size(cachePath)
        val existing = db.getEntry(path)
        if (existing == null) {
            // The row vanished in flight: writing one would resurrect a deleted path. The next enumeration decides.
            log.warn("uploadFromCache: row for {} vanished mid-upload; remote copy is current, skipping row write", LogPath.of(path))
            log.debug("uploadFromCache: row for {} vanished mid-upload; remote copy is current, skipping row write", path)
            return landedWithoutRow(path, size, prevHash, result, auditResult, wasSent, LandedWithoutRow(result, landedRemote, sent))
        }
        // Rebaseline the existing row; the cache copy is its local file.
        val uploaded = existing.copy(
            remotePath = landedRemote.takeIf { it != path },
            remoteId = result.id,
            remoteHash = result.hash,
            // The token of the version written, so the next edit's base matches. A skipped upload keeps the cloud's.
            remoteVersion = result.version,
            remoteContentId = result.contentId,
            // One of the two answers the download hint comes from.
            storedObject = result.storedObject,
            remoteSize = result.size,
            remoteModified = result.modified,
            localMtime = mtime,
            localSize = size,
            isHydrated = true,
            lastSynced = Instant.now(),
            lastErrorAt = existing.lastErrorAtAfterUpload(),
            cacheBacked = true,
            // A write that landed mid-upload is a new edit based on the version just stored.
            editBase = if (changedMidUpload) (result.version ?: result.hash).orEmpty() else null,
        ).stampedLocalIf(unchanged == null) // an upload that sent nothing changed nothing
        // These are the bytes sent: hash the copy (guarded against a concurrent write) so a later touch is absorbed. Only
        // bytes this call sent become the upload digest.
        val rebaselined = withSentHash(uploaded, cachePath, sent, result.sentSha256, tally, sentBytes = wasSent)
        rowWriteWindow()
        if (!writeIfRowStays(path, existing, rebaselined)) {
            log.warn("uploadFromCache: row for {} moved while the upload was ending; the item landed at {} and is not written back", LogPath.of(path), LogPath.of(landedRemote))
            log.debug("uploadFromCache: row for {} moved while the upload was ending; the item landed at {} and is not written back", path, landedRemote)
            return landedWithoutRow(path, size, prevHash, result, auditResult, wasSent, LandedWithoutRow(result, landedRemote, sent))
        }
        FileEvents.event(FileEvents.Phase.UPLOAD_CONFIRMED, path, bytes = size, tally = tally, extra = listOf("sent" to wasSent))
        auditLog?.emit(
            action = "Upload",
            path = path,
            size = size,
            oldHash = prevHash,
            newHash = result.hash,
            result = auditResult,
        )
        return UploadOutcome(
            sent = wasSent,
            size = size,
            oldHash = prevHash,
            newHash = result.hash,
            landedEtag = result.versionToken(),
            landedContentId = result.namedContentId(),
        )
    }

    // The audit line of an upload that finished: a transfer, or a skipped one (the row's own version, or an item at the name that held the bytes).
    private fun uploadAuditResult(
        sent: Boolean,
        unchanged: Boolean,
    ): String = if (sent) "success" else if (unchanged) "skipped:unchanged" else "skipped:identical-at-target"

    /** Records the failed upload, then throws [e] again. */
    @Suppress("LongParameterList") // the facts uploadFromCache already holds; a record for them would only move the list
    private fun failUpload(
        e: Exception,
        path: String,
        size: Long,
        startedNanos: Long,
        prevHash: String?,
        tally: FileEventTally,
    ): Nothing {
        uploadEventRetries.noteFailure(path)
        FileEvents.event(FileEvents.Phase.UPLOAD_FAILED, path, ms = (System.nanoTime() - startedNanos) / 1_000_000,
            retries = uploadEventRetries.attemptsFailed(path), tally = tally, extra = listOf("error" to e.javaClass.simpleName))
        noteAuthRejection(e)
        auditLog?.emit(
            action = "Upload",
            path = path,
            size = size,
            oldHash = prevHash,
            result = "failed:${e.javaClass.simpleName}: ${e.message}",
        )
        throw e
    }

    @Suppress("LongParameterList") // the facts uploadFromCache already holds; a record for them would only move the list
    private suspend fun adoptedOrFailed(
        e: RemoteConflictException,
        create: Boolean,
        pendingRow: String?,
        sent: Pair<Long, Long>?,
        path: String,
        cachePath: Path,
        size: Long,
        startedNanos: Long,
        prevHash: String?,
        tally: FileEventTally,
    ): CloudItem {
        var answered = true
        val landed = if (create) identicalItemAtOrNull(path, cachePath) { answered = false } else null
        if (landed == null) {
            // By the row's id: a rename may have moved the row. Without an answer the replay asks again: no stamp.
            pendingRow?.let { db.markCreateRefused(it, path, sent?.takeIf { answered }?.let { (mtime, size) -> "$mtime|$size" }) }
            failUpload(e, path, size, startedNanos, prevHash, tally)
        }
        LogPath.info(log, "uploadFromCache: {} was refused as taken, by an item that holds these bytes ({} bytes); adopted, nothing sent", LogPath.hashed(path), size)
        FileEvents.event(FileEvents.Phase.UPLOAD_SKIPPED, path, bytes = size, tally = tally)
        return landed
    }

    @Suppress("TooGenericExceptionCaught") // whatever the probe throws, the refusal stands
    private suspend fun identicalItemAtOrNull(
        path: String,
        cachePath: Path,
        onUnanswered: () -> Unit,
    ): CloudItem? =
        try {
            // The replay after a kill meets its own file as a name taken. Adopting other or incomparable bytes would drop
            // the user's file, hence strict.
            remoteItemOrNull(path)?.takeIf {
                !it.isFolder && !it.deleted && GhostMatch.holdsCacheBytes(provider, it, cachePath, remotePathOf(path), log, strict = true)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.debug("uploadFromCache: the item at {} could not be compared after the create was refused: {}", path, e.javaClass.simpleName)
            onUnanswered()
            null
        }

    /**
     * A rename can land between reading the row and writing it. Decided under the database monitor, as a rename's repath
     * is: a row that moved is not written back to its old path (its pending successor would upload the file twice).
     * False: the caller reports the item as landed without a row ([adoptLandedAfterRename]).
     */
    private fun writeIfRowStays(
        path: String,
        read: SyncEntry,
        row: SyncEntry,
    ): Boolean =
        db.batch {
            val now = db.getEntry(path)
            (now != null && now.remoteId == read.remoteId).also { if (it) db.upsertEntry(row) }
        }

    // The item landed but the row is not the one it was for.
    @Suppress("LongParameterList") // the facts uploadFromCache already holds; a record for them would only move the list
    private fun landedWithoutRow(
        path: String,
        size: Long,
        prevHash: String?,
        result: CloudItem,
        auditResult: String,
        sent: Boolean,
        landed: LandedWithoutRow,
    ): UploadOutcome {
        auditLog?.emit(action = "Upload", path = path, size = size, oldHash = prevHash, newHash = result.hash, result = auditResult)
        return UploadOutcome(sent = sent, size = size, oldHash = prevHash, newHash = result.hash, landedWithoutRow = landed)
    }

    /**
     * The cloud item the cache copy is already identical to, or null. Needs both: the bytes equal the recorded version,
     * AND the cloud still holds it (same item, size, time, and token where both have one). Anything else uploads, so a
     * changed cloud copy still meets the conflict handling.
     */
    private suspend fun unchangedCloudVersionOrNull(
        entry: SyncEntry,
        remotePath: String,
        cachePath: Path,
        size: Long,
    ): CloudItem? {
        val remoteId = entry.remoteId ?: return null
        if (entry.isFolder) return null
        if (size != entry.remoteSize) return null
        if (!cacheMatchesRecordedVersion(entry, cachePath, size)) return null
        val current =
            try {
                provider.getMetadata(remotePath)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.debug("uploadFromCache: cloud lookup for {} failed ({}); not skipping", remotePath, e.message)
                return null
            }
        if (current.isFolder || current.id != remoteId || current.size != entry.remoteSize) return null
        val recordedModified = entry.remoteModified
        if (recordedModified != null && current.modified != recordedModified) return null
        val recordedToken = entry.remoteHash
        if (!recordedToken.isNullOrEmpty() && !current.hash.isNullOrEmpty() && current.hash != recordedToken) return null
        // A version the row does not know is not skipped.
        val recordedVersion = entry.remoteVersion
        if (recordedVersion != null && current.version != null && current.version != recordedVersion) return null
        return current
    }

    /**
     * The If-Match is read from the row when the transfer starts, not frozen at the submission: [SyncEntry.editBase]
     * (the version the copy is noted from), else the row's own token, else [baseToken]; sent only where the provider
     * takes it ([SyncEntry.ifMatchFor]).
     */
    suspend fun uploadMountWriteFromCache(
        path: String,
        cachePath: Path,
        baseToken: String?,
        onProgress: ((Long, Long) -> Unit)? = null,
    ): UploadOutcome =
        uploadFromCache(
            path = path,
            cachePath = cachePath,
            ifMatchETag = db.getEntry(path)?.let { row -> (row.editBase?.ifEmpty { null } ?: row.writeToken ?: baseToken)?.let { row.ifMatchFor(it, provider.reportsItemVersions) } },
            onProgress = onProgress,
        )

    // The provider kept both: the row at [path] stays the cloud item's, at its current version, without a cache copy.
    // The copy moves to the new item [copy] with a row of its own, unless that path is taken.
    @Suppress("LongParameterList") // the facts uploadFromCache already holds; a record for them would only move the list
    private suspend fun settleKeptBoth(
        path: String,
        cachePath: Path,
        remotePath: String,
        copy: CloudItem,
        sent: Pair<Long, Long>?,
        prevHash: String?,
        create: Boolean,
    ): UploadOutcome {
        recordProviderContact()
        markRecentlyUploaded(copy.path)
        if (create && db.getEntry(path)?.isPendingUpload != true) {
            // A rename moved the new file's row on: the copy goes there, as any item that landed meanwhile.
            return landedWithoutRow(path, sent?.second ?: copy.size, prevHash, copy, "success", sent = true, LandedWithoutRow(copy, copy.path, sent))
        }
        val copyPath = path.substringBeforeLast('/') + "/" + copy.name
        log.warn("uploadFromCache: {} changed in the cloud after the edit began; the cloud version is kept and the edit landed as '{}'", LogPath.of(path), LogPath.of(copyPath))
        log.debug("uploadFromCache: {} changed in the cloud after the edit began; the cloud version is kept and the edit landed as '{}'", path, copyPath)
        val size = sent?.second ?: Files.size(cachePath)
        val savedAgain = create && statBeforeUpload(cachePath) != sent
        val adopted = !savedAgain && copyPath != path && db.getEntry(copyPath) == null && adoptKeptBothCopy(copyPath, cachePath, copy, sent)
        // A write that landed mid-upload exists only here: the copy is kept and the row keeps it as an edit based on the
        // winner's version.
        val changedMidUpload = !adopted && sent != null && statBeforeUpload(cachePath)?.let { it != sent } == true
        if (!adopted && !changedMidUpload) Files.deleteIfExists(cachePath)
        rebaseRowToCloud(path, remotePath, keepEdit = changedMidUpload)
        if (changedMidUpload) {
            log.warn("uploadFromCache: {} was written while it was being uploaded; the bytes the kept copy does not hold stay in the cache as an unsynced edit", LogPath.of(path))
            log.debug("uploadFromCache: {} was written while it was being uploaded; the bytes the kept copy does not hold stay in the cache as an unsynced edit", path)
        }
        auditLog?.emit(
            action = "Upload",
            path = path,
            size = size,
            oldHash = prevHash,
            newHash = copy.hash,
            result = "conflict:kept-both:$copyPath",
        )
        return UploadOutcome(sent = true, size = size, oldHash = prevHash, newHash = copy.hash, keptBothAs = copyPath, copyAdopted = adopted)
    }

    // A lost edit goes to a conflict copy ([moveAway], between lookup and row write); [path] takes the cloud's.
    suspend fun rebaseToCloudAfterConflict(path: String, moveAway: () -> Unit) = rebaseRowToCloud(path, remotePathOf(path), false, moveAway)

    private suspend fun rebaseRowToCloud(
        path: String,
        remotePath: String,
        keepEdit: Boolean, // bytes written mid-upload stay as an edit
        beforeWrite: () -> Unit = {},
    ) {
        db.getEntry(path)?.let { row ->
            val current = currentCloudItemOrNull(remotePath)?.takeIf { !it.isFolder && (row.remoteId == null || it.id == row.remoteId) }.also { beforeWrite() }
            if (row.remoteId == null) {
                // Later bytes stay a new file, and an item renamed onto the name keeps its row until a poll moves it.
                if (keepEdit) return
                if (current == null || db.getEntryByRemoteId(current.id) != null) return db.deleteEntry(path)
            }
            db.upsertEntry(
                row.copy(
                    remoteId = current?.id ?: row.remoteId,
                    remoteHash = current?.hash ?: row.remoteHash,
                    // A version known to be stale is no base for a write.
                    remoteVersion = current?.version,
                    remoteContentId = if (current != null) current.contentId else row.remoteContentId,
                    // The same item, so its stored object moves onto the row.
                    storedObject = current?.storedObject ?: row.storedObject,
                    remoteSize = current?.size ?: row.remoteSize,
                    remoteModified = current?.modified ?: row.remoteModified,
                    isHydrated = false,
                    localMtime = null,
                    localSize = null,
                    localHash = null,
                    cacheBacked = null,
                    editBase = if (keepEdit) (current?.version ?: row.remoteVersion).orEmpty() else null,
                ).let { if (current != null) it.stampedRemote() else it.copy(changedBy = null, changedAtMs = null) }, // with no version read, no stamp vouches for it
                keepMarks = true,
            )
        }
    }

    // The kept copy's row. False when the move fails; the next delivery then brings the item.
    private fun adoptKeptBothCopy(
        copyPath: String,
        cachePath: Path,
        copy: CloudItem,
        sent: Pair<Long, Long>?,
    ): Boolean {
        val target = resolveCachePath(copyPath)
        try {
            org.krost.unidrive.io.ensureDirectory(target.parent)
            Files.move(cachePath, target)
        } catch (e: java.io.IOException) {
            log.warn("uploadFromCache: the cache copy of the kept copy '{}' could not be moved there ({})", LogPath.of(copyPath), e.javaClass.simpleName)
            log.debug("uploadFromCache: the cache copy of the kept copy '{}' could not be moved there ({})", copyPath, e.message)
            return false
        }
        val mtime = sent?.first ?: Files.getLastModifiedTime(target).toMillis()
        val size = sent?.second ?: Files.size(target)
        val row =
            SyncEntry(
                path = copyPath,
                remotePath = copy.path.takeIf { it != copyPath },
                remoteId = copy.id,
                remoteHash = copy.hash,
                remoteVersion = copy.version,
                remoteSize = copy.size,
                remoteModified = copy.modified,
                localMtime = mtime,
                localSize = size,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.now(),
                parentUuid = copy.parentId,
                cacheBacked = true,
                remoteContentId = copy.contentId,
                storedObject = copy.storedObject,
            ).stampedLocal() // the engine's own upload
        db.upsertEntry(withSentHash(row, target, sent))
        return true
    }

    // Null when the lookup fails; the next delivery brings it.
    private suspend fun currentCloudItemOrNull(remotePath: String): CloudItem? =
        try {
            provider.getMetadata(remotePath)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.debug("uploadFromCache: cloud lookup for {} failed ({})", remotePath, e.message)
            null
        }

    // A landed upload clears last_error_at; a download quarantine shares the column and keeps its stamp.
    private fun SyncEntry.lastErrorAtAfterUpload(): Instant? = if (downloadQuarantined) lastErrorAt else null

    /**
     * Creates the folder in the cloud (FUSE mkdir); state.db is updated only after the provider succeeds.
     * Throws ProviderException.
     */
    suspend fun createRemoteFolder(path: String): CloudItem {
        requireNotBlockedByParent(path)
        val remote = remotePathOf(path)
        val item = provider.createFolder(remote)
        // A folder placed under another name keeps its local name; the rows beneath follow.
        val landed = if (item.nameOverridden) item.path else remote
        val existing = db.getEntry(path)
        if (existing == null) {
            db.insertFolder(path = path, remoteId = item.id, mtime = item.modified ?: Instant.now(), remotePath = landed.takeIf { it != path }, changedBy = "local")
        } else if (existing.remoteId == null) {
            // A folder refused by name that lived only here; the upsert clears its block.
            db.upsertEntry(
                existing.copy(
                    remotePath = landed.takeIf { it != path },
                    remoteId = item.id,
                    remoteModified = item.modified ?: Instant.now(),
                    lastErrorAt = null,
                    lastSynced = Instant.now(),
                ).stampedLocal(),
            )
            if (landed != path) db.assignRemotePaths(path, landed)
        }
        return item
    }

    /**
     * The drive refuses the folder by name: it exists only here so the client can fill it, and everything beneath is
     * blocked ([BLOCKED_BY_PARENT]) until [retryBlockedFolders] succeeds.
     */
    fun recordBlockedFolder(
        path: String,
        reason: String,
        sibling: String?,
    ) {
        recordLocalOnlyFolder(path)
        if (reason == BLOCKED_BY_PARENT) db.markUploadFailed(path, Instant.now()) else db.markNameBlocked(path, reason, sibling)
    }

    /**
     * The row of a folder without a remote id (refused by name, or excluded). An existing row is kept.
     */
    fun recordLocalOnlyFolder(path: String) {
        if (db.getEntry(path) != null) return
        db.upsertEntry(
            SyncEntry(
                path = path,
                remoteId = null,
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = null,
                localMtime = null,
                localSize = null,
                isFolder = true,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
    }

    /**
     * Asks again for every folder refused by name, then creates the local-only folders beneath each accepted one
     * (their files follow through the replay). Returns the number created.
     */
    suspend fun retryBlockedFolders(): Int {
        var created = 0
        for (blocked in db.blockedRows().filter { it.isFolder }) {
            if (!retryFolder(blocked.path)) continue
            created++
            // An excluded folder below stays local-only.
            val below =
                db.getEntriesByPrefix(blocked.path.trimEnd('/') + "/")
                    .filter { it.isFolder && it.remoteId == null && !isExcludedPath(it.path, isDir = true) }
                    .sortedBy { it.path }
            for (folder in below) if (retryFolder(folder.path)) created++
        }
        return created
    }

    private suspend fun retryFolder(path: String): Boolean =
        try {
            createRemoteFolder(path)
            true
        } catch (e: CancellationException) {
            throw e
        } catch (e: NameRefusedException) {
            db.markNameBlocked(path, e.reason, e.sibling)
            false
        } catch (_: BlockedByParentException) {
            false
        } catch (e: Exception) {
            log.warn("retry of the blocked folder {} failed: {}", LogPath.of(path), e.javaClass.simpleName)
            log.debug("retry of the blocked folder {} failed: {}", path, e.message)
            false
        }

    /** Delete a path on the remote provider and update state.db; see [MountDelete.deleteRemote]. */
    suspend fun deleteRemote(
        path: String,
        permanent: Boolean = false,
        keepBelow: ((SyncEntry) -> Boolean)? = null,
    ): Set<String> = deletes.deleteRemote(path, permanent, keepBelow)

    internal suspend fun deleteRemoteFile(path: String, permanent: Boolean, onDeleted: suspend () -> Unit) {
        deletes.deleteRemote(path, permanent, onFileDeleted = onDeleted)
    }

    // The listing of [path], or null when [root] itself is already gone in the cloud; see [MountDelete.snapshotListing].
    internal suspend fun snapshotListing(path: String, root: String): List<CloudItem>? = deletes.snapshotListing(path, root)

    internal val deletes =
        MountDelete(
            provider = provider,
            db = db,
            log = log,
            remotePathOf = { path, row -> remotePathOf(path, row) },
            neverOnDrive = { path -> isNameBlocked(path) || isExcludedPath(path, isDir = true) },
            folders = liveFolders,
        )

    /**
     * Discards the staged upload of a deleted never-uploaded file: otherwise its ciphertext stays until the resume TTL.
     * A provider without staged uploads ignores it.
     */
    suspend fun discardStagedUpload(logicalPath: String) {
        provider.discardStagedUpload(resolveCachePath(logicalPath).toAbsolutePath().toString())
    }

    suspend fun abandonNewUpload(path: String) = provider.abandonNewUpload(remotePathOf(path)) // see CloudProvider.abandonNewUpload

    /**
     * Moves the item in the cloud, then updates state.db (with the rows below a folder). The pre-flight checks are
     * [HydrationImpl]'s. Throws ProviderException (RemoteConflictException: the source is no longer the row's version).
     */
    suspend fun renameRemote(oldPath: String, newPath: String) {
        // The old end by the row's server name, the new one by the destination folder's.
        val oldEntry = db.getEntry(oldPath)
        val oldRemote = remotePathOf(oldPath, oldEntry)
        val newRemote = remotePathOf(newPath, entry = null)
        // Moved by cloud id where the row has one.
        val remoteId = oldEntry?.remoteId
        val heldBefore = MoveRecord.versionHeldBefore(provider, oldEntry, oldRemote, log)
        val moved = if (remoteId != null) provider.moveById(remoteId, oldRemote, newRemote, oldEntry.moveToken) else provider.move(oldRemote, newRemote)
        followRemoteMove(oldPath, newPath, moved, oldEntry, heldBefore)
    }

    /**
     * The state.db side of [renameRemote], also used to roll forward a rename done in the cloud when the daemon stopped.
     * The row takes what [MoveRecord] says from [moved]; [heldBefore]: the version the cloud held before the move, where
     * it was the row's.
     */
    fun followRemoteMove(
        oldPath: String,
        newPath: String,
        moved: CloudItem,
        oldEntry: SyncEntry? = db.getEntry(oldPath),
        heldBefore: CloudItem? = null,
    ) {
        val oldRemote = remotePathOf(oldPath, oldEntry)
        val newRemote = remotePathOf(newPath, entry = null)
        db.batch {
            db.renamePrefix(oldPath, newPath)
            db.rebaseRemotePaths(oldRemote, newRemote)
            if (newRemote != newPath) db.assignRemotePaths(newPath, newRemote)
            MoveRecord.follow(db, oldEntry, newPath, moved, heldBefore, gather.localMoves)
        }
    }

    /**
     * The upload of a never-uploaded file landed [landed] while a rename (local only, the item did not exist yet) moved
     * its row to [newPath]: the item is moved there by id and the row adopts it, keeping a later write as an edit. False
     * when no pending row waits there (the next enumeration decides). Throws when the move fails; the row stays pending.
     * For an edit of a cloud-backed file the row already holds the item's id: nothing moves, only the rebaseline.
     */
    suspend fun adoptLandedAfterRename(
        landed: LandedWithoutRow,
        newPath: String,
    ): Boolean {
        val row = db.getEntry(newPath) ?: return false
        val sameItem = row.remoteId == landed.item.id
        if (row.isFolder || (!sameItem && row.remoteId != null)) return false
        val newRemote = remotePathOf(newPath, row)
        val moved =
            if (sameItem) {
                provider.currentIfSameBytes(landed.item, newRemote) // the move's newer token
            } else if (landed.remotePath == newRemote) {
                landed.item
            } else {
                provider.moveById(landed.item.id, landed.remotePath, newRemote, landed.item.version)
            }
        recordProviderContact()
        markRecentlyUploaded(newRemote)
        val cachePath = resolveCachePath(newPath)
        val now = statBeforeUpload(cachePath)
        val changedSince = now != null && landed.sent != null && now != landed.sent
        val mtime = landed.sent?.first ?: now?.first ?: row.localMtime
        val size = landed.sent?.second ?: now?.second ?: row.localSize
        val adopted = row.copy(
            remotePath = newRemote.takeIf { it != newPath },
            remoteId = moved.id,
            remoteHash = moved.hash ?: landed.item.hash,
            // The move gave the item a new write token.
            remoteVersion = moved.version,
            remoteContentId = moved.contentId ?: landed.item.contentId,
            storedObject = moved.storedObject ?: landed.item.storedObject,
            remoteSize = moved.size,
            remoteModified = moved.modified,
            localMtime = mtime,
            localSize = size,
            isHydrated = true,
            lastSynced = Instant.now(),
            lastErrorAt = row.lastErrorAtAfterUpload(),
            cacheBacked = true,
            editBase = if (changedSince) (moved.version ?: moved.hash).orEmpty() else null,
        ).stampedLocal() // the upload and the move by id are the engine's own change
        db.upsertEntry(withSentHash(adopted, cachePath, landed.sent))
        LogPath.info(log, "upload of {} landed at {} while a rename moved it; moved the item to {} by its id", LogPath.hashed(newPath), LogPath.hashed(landed.remotePath), LogPath.hashed(newRemote))
        return true
    }

    /**
     * An upload wrote the row of its item between the rename reading it as pending and repathing it: the item is moved
     * to the new name by id. False when the row is still pending or the item is not under the old name (a server name).
     * Throws when the move fails.
     */
    suspend fun moveItemOfRepathedRow(
        oldPath: String,
        newPath: String,
    ): Boolean {
        val row = db.getEntry(newPath) ?: return false
        val id = row.remoteId ?: return false
        if (row.isFolder || row.remotePath != null) return false
        val oldRemote = remotePathOf(oldPath, entry = null)
        val newRemote = remotePathOf(newPath, entry = null)
        if (oldRemote == newRemote) return false
        val moved = provider.moveById(id, oldRemote, newRemote, row.moveToken)
        recordProviderContact()
        markRecentlyUploaded(newRemote)
        MoveRecord.follow(db, row, newPath, moved, heldBefore = null, moves = gather.localMoves)
        LogPath.info(log, "rename of {} to {} met the upload that landed it; moved the item to {} by its id", LogPath.hashed(oldPath), LogPath.hashed(newPath), LogPath.hashed(newRemote))
        return true
    }

    /**
     * Trashes (never purges) the item this upload itself landed at the old spelling ([landedId]). An item of unknown
     * origin stays even with equal bytes, and so does the row's own item. Throws when the probe or delete fails.
     */
    suspend fun trashStaleSpelling(
        stalePath: String,
        keepPath: String,
        landedId: String?,
    ): Boolean {
        if (landedId == null) return false
        val keep = db.getEntry(keepPath) ?: return false
        val keepId = keep.remoteId ?: return false
        if (keep.isFolder) return false
        val stale = remoteItemOrNull(stalePath) ?: return false
        if (stale.isFolder || stale.id != landedId || stale.id == keepId) return false
        val staleRow = db.getEntry(stalePath)
        if (staleRow != null && staleRow.remoteId == stale.id) {
            deleteRemote(stalePath)
        } else {
            provider.deleteById(stale.id, remotePathOf(stalePath, entry = null))
            recordProviderContact()
        }
        return true
    }

    // The item at [path], or null only when the provider proves it ABSENT (RemoteErrors.isNotFound). Transient failures
    // propagate: read as absence, a "ghost" (an upload that landed but lost its response) would be handled locally,
    // orphaning or duplicating the cloud copy.
    suspend fun remoteItemOrNull(path: String): CloudItem? =
        try {
            // A name-blocked entry cannot be there, and a lookup could reach a similar sibling.
            if (isNameBlocked(path)) null else provider.getMetadata(remotePathOf(path))
        } catch (e: Exception) {
            if (org.krost.unidrive.engine.RemoteErrors.isNotFound(e)) {
                null
            } else {
                throw e
            }
        }

    /**
     * What the cloud holds after a folder create got a 409: a folder is adopted into its row and returned, a file is
     * [ExistingFolder.HeldByFile]; absent again, deleted or a failed probe is [ExistingFolder.Unknown].
     */
    suspend fun existingFolderAt(path: String): ExistingFolder {
        val item =
            try {
                remoteItemOrNull(path)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                LogPath.info(log, "the item at {} could not be probed after the create was refused with 409: {}: {}", LogPath.hashed(path), e.javaClass.simpleName, LogPath.atDebug(e.message))
                return ExistingFolder.Unknown
            } ?: return ExistingFolder.Unknown
        if (item.deleted) return ExistingFolder.Unknown
        if (!item.isFolder) return ExistingFolder.HeldByFile
        val existing = db.getEntry(path)
        if (existing == null) {
            val landed = if (item.nameOverridden) item.path else path
            db.insertFolder(path = path, remoteId = item.id, mtime = item.modified ?: Instant.now(), remotePath = landed.takeIf { it != path }, changedBy = "remote") // the folder was the cloud's already
        } else if (existing.remoteId == null) {
            // The upsert also clears the block of a folder that lived only here.
            val landed = if (item.nameOverridden) item.path else path
            db.upsertEntry(
                existing.copy(
                    remotePath = landed.takeIf { it != path },
                    remoteId = item.id,
                    remoteModified = item.modified ?: Instant.now(),
                    lastErrorAt = null,
                    lastSynced = Instant.now(),
                ).stampedRemote(),
            )
            if (landed != path) db.assignRemotePaths(path, landed)
        }
        LogPath.info(log, "the folder {} the create was refused for is already in the cloud; its row takes the item", LogPath.hashed(path))
        return ExistingFolder.Adopted(item)
    }

    /**
     * The item at the never-uploaded row's path when it is that row's own upload (a "ghost"), else null: it must hold
     * the cache copy's bytes ([GhostMatch]), by proof once the row's create was refused. Any other item is another
     * device's file and stays. A folder is returned as found. Throws what [remoteItemOrNull] and the read of the copy throw.
     */
    suspend fun ghostItemOrNull(path: String): CloudItem? {
        val item = remoteItemOrNull(path) ?: return null
        if (item.isFolder || GhostMatch.holdsCacheBytes(provider, item, resolveCachePath(path), remotePathOf(path), log, strict = db.createRefused(path))) return item
        LogPath.info(log, "an item at {} is not the upload of its never-uploaded row (other size or content, or no proof after a refused create): kept as another file", LogPath.hashed(path))
        return null
    }

    private fun statBeforeUpload(local: Path): Pair<Long, Long>? = Transfers.statBeforeUpload(local)

    // Only the bytes sent are hashed; [sentBytes] false keeps the row's upload digest.
    private fun withSentHash(
        entry: SyncEntry,
        local: Path,
        sent: Pair<Long, Long>?,
        sentSha256: String? = null,
        tally: FileEventTally? = null,
        sentBytes: Boolean = true,
    ): SyncEntry = Transfers.withSentHash(entry, local, sent, provider.hashAlgorithm(), log, sentSha256) { fromProvider, ms ->
        FileEvents.event(FileEvents.Phase.HASH_DONE, entry.path, bytes = sent?.second, ms = ms, tally = tally, extra = listOf("via" to if (fromProvider) "provider" else "file"))
    }.let { if (sentBytes) it else it.copy(uploadDigest = entry.uploadDigest) }

    private fun isTracked(remotePath: String): Boolean = guard.isTracked(remotePath)

    // OS file-name rules.
    internal fun localNameIssue(path: String): String? = org.krost.unidrive.engine.localNameIssue(path)

    // The provider's own name rules.
    internal fun providerNameIssue(path: String): String? = provider.newNameIssue(path)

    // For the locate verb.
    internal suspend fun itemStateById(remoteId: String): ItemRemoteState = provider.itemStateById(remoteId)

    /** Writes the provider refused and cloud items the gather quarantined, one count for `daemon.status`. */
    fun strictNameBlockedCount(): Int = db.countNameBlocked(org.krost.unidrive.NameRefusedException.NAME_INCOMPATIBLE)

    // See the gather's markRecentlyUploaded.
    private fun markRecentlyUploaded(path: String) = gather.markRecentlyUploaded(path)

    // A receipt's hash of the plaintext written to the staged file stands in for reading the copy again, only while the
    // copy has the staged file's size AND mtime (a same-size write keeps the size).
    internal fun withDownloadedHash(
        entry: SyncEntry,
        local: Path,
        stats: Pair<Long, Long>,
        receipt: DownloadReceipt,
        tally: FileEventTally,
        prehashed: StagedHash? = null,
    ): SyncEntry {
        val (mtime, size) = stats
        val streamed =
            receipt.plaintextSha256?.takeIf {
                receipt.stagedSize == size && receipt.stagedMtimeMillis != null && receipt.stagedMtimeMillis == mtime
            }
        // Counts only while the placed copy has the stats the staged file had.
        val staged = if (streamed == null) prehashed?.takeIf { it.mtime == mtime && it.size == size } else null
        return Transfers.withLocalHash(entry, local, stats, provider.hashAlgorithm(), log, streamed ?: staged?.sha256) { fromProvider, ms ->
            val via = if (staged != null) "file" else if (fromProvider) "provider" else "file"
            FileEvents.event(FileEvents.Phase.HASH_DONE, entry.path, bytes = size, ms = staged?.readMs ?: ms, tally = tally,
                extra = listOf("via" to via))
        }
    }

    // SHA-256 of the staged bytes with their stats.
    internal class StagedHash(
        val sha256: String,
        val mtime: Long,
        val size: Long,
        val readMs: Long,
    )

    // The hash the row will owe for this download, or null when it owes none or the file cannot be read.
    private fun stagedHashIfOwed(
        staged: Path,
        entry: SyncEntry,
        fetched: Fetched,
    ): StagedHash? {
        if (provider.hashAlgorithm() != null && !(fetched.liveItem?.hash ?: entry.remoteHash).isNullOrEmpty()) return null
        return try {
            val mtime = Files.getLastModifiedTime(staged).toMillis()
            val size = Files.size(staged)
            val receipt = fetched.receipt
            if (receipt.plaintextSha256 != null && receipt.stagedSize == size && receipt.stagedMtimeMillis == mtime) return null
            val startedNs = System.nanoTime()
            val sha = HashVerifier.computeSha256Hex(staged)
            val readMs = (System.nanoTime() - startedNs) / 1_000_000
            // Changed while read: no hash.
            if (Files.getLastModifiedTime(staged).toMillis() != mtime || Files.size(staged) != size) null else StagedHash(sha, mtime, size, readMs)
        } catch (e: java.io.IOException) {
            log.debug("staged bytes of {} not hashed before the swap: {}", entry.path, e.message)
            null
        }
    }

    companion object {
        /** The mount front-end of [host]: one per host, built on the first call. */
        fun over(host: MountHost): MountEngine = host.mountWiring.frontEnd { MountEngine(it) }

        // Shared with the client.
        const val METHOD_SIZE = "size"
        const val METHOD_RECORDED_SHA256 = "recorded-sha256"
    }
}

/**
 * What [MountEngine.cacheDisposition] says: [PROTECTED] must never be deleted; [DISPOSABLE] holds only bytes the row
 * already knows.
 */
enum class CacheDisposition { PROTECTED, DISPOSABLE }

/**
 * What [MountEngine.uploadFromCache] did, for the transfer history: [sent] is false when no byte left the machine;
 * a value the upload did not learn is null.
 */
data class UploadOutcome(
    val sent: Boolean,
    val size: Long?,
    val oldHash: String?,
    val newHash: String?,
    // The provider kept both: the new item's mount path. The row is the cloud version's, without a cache copy.
    val keptBothAs: String? = null,
    // The cache copy moved there with its own row.
    val copyAdopted: Boolean = false,
    // The row vanished in flight; only the caller knows whether a rename moved it ([MountEngine.adoptLandedAfterRename]).
    val landedWithoutRow: LandedWithoutRow? = null,
    val landedEtag: String? = null,
    val landedContentId: String? = null,
)

/**
 * A folder above was refused by name, so the drive cannot take anything below. No request is made; permanent.
 */
class BlockedByParentException(
    val parent: String,
) : PermanentUploadFailureException("blocked by the folder $parent, which the drive refuses by name")

/** Reason of an entry waiting for a blocked folder above; the folder's own is [NameRefusedException.SIMILAR_NAME]. */
const val BLOCKED_BY_PARENT = "blocked_by_parent"

private fun org.krost.unidrive.CloudItem.versionToken(): String? = version?.ifEmpty { null } ?: hash?.ifEmpty { null }

private fun org.krost.unidrive.CloudItem.namedContentId(): String? = contentId?.ifEmpty { null }

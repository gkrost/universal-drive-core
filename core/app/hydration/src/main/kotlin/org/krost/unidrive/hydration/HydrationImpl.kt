package org.krost.unidrive.hydration

import org.krost.unidrive.engine.FileEvents
import org.krost.unidrive.engine.FileEventTally

import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.coroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.krost.unidrive.FolderNotEmptyException
import org.krost.unidrive.ItemRemoteState
import org.krost.unidrive.NameRefusedException
import org.krost.unidrive.ProviderException
import org.krost.unidrive.http.HttpRetryBudget
import org.krost.unidrive.engine.CachePaths
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.engine.RemoteEnumeration
import org.krost.unidrive.engine.RemoteErrors
import org.krost.unidrive.engine.Transfers
import org.krost.unidrive.io.LinkedEntries
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.engineKey
import org.krost.unidrive.io.moveFile
import org.krost.unidrive.sync.HydrationStatsSummary
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.PendingUploads
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.changeStamp
import org.krost.unidrive.sync.directChildrenPage
import org.krost.unidrive.sync.model.RenameIntent
import org.krost.unidrive.sync.model.ReplaceIntent
import org.krost.unidrive.sync.model.replayWatermark
import org.krost.unidrive.sync.recordPendingWriteSize
import org.krost.unidrive.telemetry.TransferDirection
import org.krost.unidrive.telemetry.TransferHandle
import org.krost.unidrive.telemetry.TransferHistory
import org.krost.unidrive.telemetry.TransferResult
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

// Owns the upload queue, the open set, the cache budget and the health view of the mount; accepted as a LargeClass.
@Suppress("LargeClass", "LongParameterList") // one parameter per tuning knob; see the baseline entries this replaces
class HydrationImpl(
    // The mount operations (hydrate, upload, remote create/delete/rename) run here.
    internal val mount: MountEngine, // the retry admission resolves the cache path through it
    internal val stateDb: StateDatabase, // the retry admission reads the row it re-queues
    internal val recoveryUploadScope: CoroutineScope = defaultRecoveryUploadScope(), // retry rounds and submissions launch here
    internal val statsFlushMs: Long = 0, // hydration_stats access flush; 0 = off (tests drive the flush)
    // The queue depth bounds uploads submitted but not yet running; a burst beyond it suspends the open_write callers.
    // Retry i+1 waits uploadRetryDelaysMs[i], without holding a transfer permit.
    val uploadQueueDepth: Int = DEFAULT_UPLOAD_QUEUE_DEPTH,
    val maxUploadAttempts: Int = DEFAULT_MAX_UPLOAD_ATTEMPTS,
    val uploadRetryDelaysMs: List<Long> = DEFAULT_UPLOAD_RETRY_DELAYS_MS,
    // An attempt without byte progress for this long is cancelled and takes the failed-attempt path, so the path's slot
    // is freed. 0 or less disables the watchdog.
    val uploadStallTimeoutMs: Long = DEFAULT_UPLOAD_STALL_TIMEOUT_MS,
    // Minimum gap between `uploading` events of one attempt; 0 emits every callback (tests).
    val uploadProgressMinIntervalMs: Long = DEFAULT_UPLOAD_PROGRESS_MIN_INTERVAL_MS,
    // Byte budget of the hydration cache: 0 = unlimited, below 0 = no content cache (every read fetches, and a clean
    // copy leaves with its last read handle).
    private val cacheMaxBytes: Long = DEFAULT_CACHE_MAX_BYTES,
    // A cache file used within this window is never evicted: a served read is in the open set only once its handle is
    // registered, and a client about to open it would be handed a path that vanishes.
    private val cacheAccessGraceMs: Long = CACHE_ACCESS_GRACE_MS,
    // Eviction runs this long after a close or a finished upload, one pass for any number of triggers. 0 = immediately.
    private val evictionDelayMs: Long = EVICTION_DELAY_MS,
    // At most one triggered walk per interval; 0 = every due trigger walks.
    private val evictionMinIntervalMs: Long = EVICTION_MIN_INTERVAL_MS,
    // At start, a row whose last upload failed is replayed this much later, so other work goes first. 0 = at once.
    private val failedReplayDelayMs: Long = DEFAULT_FAILED_REPLAY_DELAY_MS,
    // Rounds for an upload that used all its attempts: round i starts exhaustedRetryDelaysMs[i-1] after the previous
    // one gave up; the list's length is the cap. Empty = only the next daemon start replays the row.
    val exhaustedRetryDelaysMs: List<Long> = DEFAULT_EXHAUSTED_RETRY_DELAYS_MS,
    // Finished transfers are recorded here; null = no history. The history never fails or slows a transfer.
    internal val history: TransferHistory? = null, // also records a retry's outcome
) : Hydration {

    /** Test seam: holds a startup cache scan in flight. */
    internal var cacheScanCheckpoint: () -> Unit = {}

    /** Test seam: runs between a slot's last pending decrement and the removal of its map entries. */
    internal var slotReleaseWindow: () -> Unit = {}

    /** Test seam: runs after a rename's re-key found the moved slot's count at zero, before the new entry is removed. */
    internal var slotRekeyWindow: () -> Unit = {}

    /** Test seam: once for every row whose cache copy the replay's containment pass asks for. */
    internal var replayProbeCheckpoint: () -> Unit = {}

    internal var clock: () -> Long = System::currentTimeMillis // a test runs the grace and the walk interval on virtual time

    /** Test seam: full walks of the cache directory. */
    internal val cacheWalkCount = AtomicInteger(0)

    /** Test seam: the size of each row batch an eviction pass asks the database about. */
    internal var onDispositionBatch: (Int) -> Unit = {}

    /**
     * Stops the background work before the state DB closes. No new upload attempt starts: queued uploads, retries and
     * replays stay pending rows for the next start. Attempts transferring now get [drainMs] to finish, then the scope is
     * cancelled and joined. Nothing else (a download, a cache pass, a queued or backing-off upload) holds the stop.
     * A cancelled upload keeps what the provider stored for a resume (a OneDrive upload session); other providers
     * send the file from byte 0.
     */
    suspend fun shutdownUploads(drainMs: Long = UPLOAD_DRAIN_MS) {
        stopping = true
        val draining = transferringWorkers.toList()
        try {
            if (draining.isNotEmpty() && drainMs > 0) {
                log.info("daemon stop: draining {} upload(s), up to {} s", draining.size, drainMs / 1000)
                withTimeoutOrNull(drainMs) { draining.joinAll() }
                val cancelled = draining.count { !it.isCompleted }
                log.info(
                    "daemon stop: upload drain ended, {} finished, {} cancelled (resumed at next start)",
                    draining.size - cancelled,
                    cancelled,
                )
            }
        } finally {
            // Also when the caller itself is cancelled during the drain: the scope never outlives the stop.
            recoveryUploadScope.coroutineContext[Job]?.cancelAndJoin()
        }
    }

    // Set when a stop begins; no transfer attempt starts after it.
    @Volatile private var stopping = false

    // What a stop waits for: workers whose attempt is transferring, or has landed and is writing its outcome.
    private val transferringWorkers: MutableSet<Job> = ConcurrentHashMap.newKeySet()

    // Lets the transfer attempt find its worker from inside its own coroutines.
    private class UploadWorker(val handleId: String) : AbstractCoroutineContextElement(UploadWorker) {
        companion object Key : CoroutineContext.Key<UploadWorker>

        @Volatile var job: Job? = null
    }

    /**
     * One transfer attempt, entered once it holds its permit. The worker goes on record before the stop flag is read, so
     * either the stop sees it or it sees the stop. After a returning provider call it stays on record while the outcome
     * is written; a throw takes it off here, [backOff] before the retry wait.
     */
    private suspend fun <T> drainableTransfer(block: suspend () -> T): T {
        if (!recordForDrain()) {
            throw CancellationException("the daemon is stopping: the upload stays queued for the next start")
        }
        var landed = false
        try {
            return block().also { landed = true }
        } finally {
            if (!landed) leaveDrain()
        }
    }

    /**
     * On record, then the flag is read. A stopping daemon takes the worker off again and answers false.
     */
    private suspend fun recordForDrain(): Boolean {
        val worker = currentCoroutineContext()[UploadWorker]?.job
        worker?.let { transferringWorkers.add(it) }
        if (!stopping) return true
        worker?.let { transferringWorkers.remove(it) }
        return false
    }

    // A retry wait is not a transfer, and neither is an attempt that already failed.
    private suspend fun leaveDrain() {
        currentCoroutineContext()[UploadWorker]?.job?.let { transferringWorkers.remove(it) }
    }

    // The move is the attempt: on record before the stop flag is read, the same way a transfer is.
    private suspend fun recordMoveRetryOrStop(retryingMove: Boolean) {
        if (retryingMove && !recordForDrain()) {
            throw CancellationException("the daemon is stopping: the retry is left to the next start")
        }
    }

    /**
     * Hydration over the mount front-end of [syncEngine], for callers built on a `SyncEngine` (`unidrive sync`, tests).
     */
    @Suppress("LongParameterList")
    constructor(
        syncEngine: MountHost,
        stateDb: StateDatabase,
        recoveryUploadScope: CoroutineScope = defaultRecoveryUploadScope(),
        uploadQueueDepth: Int = DEFAULT_UPLOAD_QUEUE_DEPTH,
        maxUploadAttempts: Int = DEFAULT_MAX_UPLOAD_ATTEMPTS,
        uploadRetryDelaysMs: List<Long> = DEFAULT_UPLOAD_RETRY_DELAYS_MS,
        uploadStallTimeoutMs: Long = DEFAULT_UPLOAD_STALL_TIMEOUT_MS,
        uploadProgressMinIntervalMs: Long = DEFAULT_UPLOAD_PROGRESS_MIN_INTERVAL_MS,
        cacheMaxBytes: Long = DEFAULT_CACHE_MAX_BYTES,
        cacheAccessGraceMs: Long = CACHE_ACCESS_GRACE_MS,
        evictionDelayMs: Long = EVICTION_DELAY_MS,
        evictionMinIntervalMs: Long = EVICTION_MIN_INTERVAL_MS,
        failedReplayDelayMs: Long = DEFAULT_FAILED_REPLAY_DELAY_MS,
        exhaustedRetryDelaysMs: List<Long> = DEFAULT_EXHAUSTED_RETRY_DELAYS_MS,
        history: TransferHistory? = null,
    ) : this(
        MountEngine.over(syncEngine),
        stateDb,
        recoveryUploadScope,
        0, // statsFlushMs: the callers of this constructor (the tests) drive the flush themselves
            uploadQueueDepth,
            maxUploadAttempts,
            uploadRetryDelaysMs,
            uploadStallTimeoutMs,
            uploadProgressMinIntervalMs,
        cacheMaxBytes,
        cacheAccessGraceMs,
        evictionDelayMs,
        evictionMinIntervalMs,
        failedReplayDelayMs,
        exhaustedRetryDelaysMs,
        history,
    )

    internal val log = LoggerFactory.getLogger(HydrationImpl::class.java) // internal: the collaborators beside this file log through it

    init {
        // These limits are fixed values, not profile settings; the log says which run.
        log.info(
            "hydration limits: transfer budget {}, download budget {} small / {} large (below / from {} bytes) / {} " +
                "throttled, upload queue depth {}, upload attempts {}, cache access grace {} s",
            mount.transferBudgetSize,
            mount.downloadBudget.smallPermits,
            mount.downloadBudget.largePermits,
            mount.downloadBudget.smallThresholdBytes,
            mount.downloadBudget.throttledPermits,
            uploadQueueDepth,
            maxUploadAttempts,
            cacheAccessGraceMs / 1000,
        )
    }

    // Read-only views (Recents, ...) and the real item behind a view path.
    private val views = HydrationViews(mount)

    // Shared with the downloads of the mount front-end.
    internal val pause: PauseGate = mount.pause

    internal val stampingEvents = StampingEvents() // internal: the collaborators beside this file emit through it
    override val events: Flow<HydrationEvent> = stampingEvents.flow.asSharedFlow()
    override suspend fun emitInOrder(event: HydrationEvent): Boolean = true.also { stampingEvents.emit(event) }

    internal val handles = ConnectionHandles()
    internal val openSets = handles.paths
    internal val deletedOpen = DeletedWhileOpen(this)
    internal val stagedWrites = StagedWrites(this)

    override fun hasRegisteredWriteHandle(connectionId: String, handleId: String, path: String): Boolean =
        handles.hasWrite(connectionId, handleId, path)

    // Path check, cache file and upsert are one step, or two callers would truncate one cache file and both answer Ok.
    internal val createLocks = PathLocks()

    // Uploads of one path are serialised: an older one finishing after a newer one would leave stale bytes in the cloud
    // and mark the row synced. The count is incremented in compute() and re-read under the same bin lock on removal
    // (removeDyingSlot).
    private data class UploadSlot(
        val mutex: Mutex,
        val pending: AtomicInteger,
        // Live workers, for cancelUpload.
        val jobs: ConcurrentLinkedQueue<Job> = ConcurrentLinkedQueue(),
        // When the first outstanding upload was submitted: a dirty overwrite has no never-uploaded row to carry it.
        val enqueuedAtMs: Long = System.currentTimeMillis(),
    ) {
        // When the next attempt starts while the upload is in retry backoff, else null. Set before `failed` goes out.
        @Volatile var retryAtMs: Long? = null

        // The path the running attempt uploads to (a rename re-keys the slot, not this); null between attempts.
        @Volatile var attemptPath: String? = null

        suspend fun <T> attempting(path: String, attempt: suspend () -> T): T {
            attemptPath = path
            try {
                return attempt()
            } finally {
                attemptPath = null
            }
        }
    }
    private val uploadSlots = ConcurrentHashMap<String, UploadSlot>()
    internal fun isUploading(path: String): Boolean = uploadSlots.containsKey(path)

    // Old spelling of each never-uploaded file renamed by case only, keyed by the new NFC spelling: a stale cloud item
    // of the file is looked for under it once its upload ends ([settleStaleSpelling]).
    private val caseRenamedFrom = ConcurrentHashMap<String, String>()
    private val abandons = UploadAbandons { mount.abandonNewUpload(it) }

    // One running download per path, stopped when its last waiter is cancelled. [SharedRead.tx] is the history handle
    // of the caller that started it.
    private data class SharedRead(
        val cache: MountEngine.HydratedCache,
        val tx: TransferHandle?,
        val path: String,
    )

    // A download whose last caller left as it finished has no caller to end its history row.
    private val downloads =
        SharedDownloads<SharedRead>(
            recoveryUploadScope.coroutineContext[Job],
            onUnclaimed = { it.tx.endDownloadFailed(CancellationException("the last caller stopped waiting")).also { _ -> releasedCopies.release(it.path) } },
        )

    /**
     * Gap between two `downloading` events of one waiting request; 0 or less sends none (test seam).
     */
    @Volatile internal var downloadProgressIntervalMs: Long = DEFAULT_DOWNLOAD_PROGRESS_INTERVAL_MS

    /**
     * Delays before the 2nd and 3rd attempt of a mount folder create on a transient provider failure.
     */
    @Volatile internal var mkdirRetryDelaysMs: List<Long> = DEFAULT_MKDIR_RETRY_DELAYS_MS

    /** Test seam: how many reads and hydrates wait for the download of [path]. */
    internal fun downloadWaiterCount(path: String): Int = downloads.waiterCount(path)

    // Attempts holding a transfer permit now; other slots wait for their path, the budget or a backoff.
    private val uploadsInFlight = AtomicInteger(0)

    // The same attempts by path, for `daemon.status.uploads.running`. Paths leave this object only through the
    // authenticated local IPC reply.
    private class RunningUpload(val startedAtMs: Long) {
        @Volatile var done: Long = 0L

        @Volatile var total: Long = 0L
    }
    private val runningUploads = ConcurrentHashMap<String, RunningUpload>()

    // False until a cache walk has been reconciled into [cacheBytes]; before that the total says nothing.
    @Volatile private var cacheSeeded = false
    private val cacheMeasuring = AtomicBoolean(false)

    // Acquired by the submitter and released only when the job gets a transfer permit, so the bound covers uploads
    // waiting for their path or for the budget.
    private val queueSlots = Semaphore(uploadQueueDepth)
    internal fun uploadQueueHasRoom(): Boolean = queueSlots.availablePermits > 0

    // Last open, create or write per path, for the LRU order. After a restart the file's own times stand in.
    private val lastAccess = ConcurrentHashMap<String, Long>()
    internal val stats = statsFlushMs.takeIf { it > 0 }?.let { HydrationStats(stateDb, recoveryUploadScope, it) } // null while off
    private val evictionMutex = Mutex()
    private val evictionRequested = AtomicBoolean(false)

    // The cache size as the changing sites account it, so a trigger can tell cheaply whether a walk is worth it.
    // Approximate: every walk corrects it, and [EVICTION_RECONCILE_INTERVAL_MS] bounds a drift.
    private val accountedBytes = ConcurrentHashMap<String, Long>()
    private val cacheBytes = AtomicLong(0)

    // A positive budget evicts over budget, a disabled cache reclaims every clean copy, 0 keeps everything.
    private val cacheReclaims: Boolean = cacheMaxBytes != 0L

    init {
        // A cache copy the reap removes leaves the running total at once.
        mount.onReapedCacheCopy { path -> forgetCacheFile(path) }
        mount.onMovingCacheCopy { from, to, move -> if (handles.following(from, to, move)) moveCacheAccounting(from, to) }
        mount.onEnumeratedPaths { parentBackOffers.onEnumerated(it) } // evidence that a gone folder exists again
        mount.onFolderListed { parentBackOffers.onFolderListed(it) }
        pause.onResume { recoveryUploadScope.launch { offerFailedPendingUploadsAgain() } }
    }

    // Last walk of the cache directory (0 = none). A trigger inside [evictionMinIntervalMs] is dropped, not queued.
    private val lastWalkAtMs = AtomicLong(0L)

    companion object {
        // A refused upload of unchanged bytes is offered again after this: the provider-side state may have expired.
        private const val UPLOAD_REFUSAL_RETRY_AFTER_MS = 6L * 60 * 60 * 1000

        private const val STAGED_BYTES_KEY = "\u0000staged"

        /**
         * How long a stop waits for uploads that are transferring. The daemon's stop deadline is this plus its cleanup.
         */
        const val UPLOAD_DRAIN_MS: Long = 10_000

        // Payment Required: the status of a plan's refusal ([planLimitOf]).
        private const val HTTP_PAYMENT_REQUIRED = 402

        // The name a replaced file has while the source takes its name ([parkingPathFor]).
        private const val REPLACE_PARKING_SUFFIX = org.krost.unidrive.FrozenNames.REPLACE_PARKING_SUFFIX
        private const val REPLACE_PARKING_ATTEMPTS = 100
        private const val HTTP_CONFLICT = 409
        private const val PROVIDER_CAUSE_DEPTH = 5
        private const val CASE_RENAME_MEMORY = 1024

        /** See [uploadQueueDepth]. */
        const val DEFAULT_UPLOAD_QUEUE_DEPTH = 256

        /** See [maxUploadAttempts]. */
        const val DEFAULT_MAX_UPLOAD_ATTEMPTS = 3

        /** See [uploadRetryDelaysMs]. */
        val DEFAULT_UPLOAD_RETRY_DELAYS_MS = listOf(2_000L, 10_000L)

        /**
         * See [mkdirRetryDelaysMs]; its length is the retry count. A provider may run its own ladder inside each of
         * the 3 attempts (Internxt does).
         */
        val DEFAULT_MKDIR_RETRY_DELAYS_MS = listOf(250L, 1_000L)

        // Provider statuses a mount folder create retries ([isTransientFolderCreateFailure]).
        private val RETRYABLE_FOLDER_CREATE_STATUSES = setOf(500, 502, 503, 504)

        /**
         * See [uploadStallTimeoutMs]. Shorter than the client's 15-minute settle timeout, so the failed-attempt path
         * and its `completed` reach a live client in time.
         */
        const val DEFAULT_UPLOAD_STALL_TIMEOUT_MS: Long = 10L * 60 * 1000

        /** See [uploadProgressMinIntervalMs]. */
        const val DEFAULT_UPLOAD_PROGRESS_MIN_INTERVAL_MS = 400L

        /** See [downloadProgressIntervalMs]. */
        const val DEFAULT_DOWNLOAD_PROGRESS_INTERVAL_MS = 500L

        /**
         * Unlimited. The product default is the config's (SyncConfig.DEFAULT_HYDRATION_CACHE_MAX_BYTES, in :app:sync,
         * which this module does not depend on): a profile without `hydration_cache_max_bytes` keeps no content cache.
         */
        const val DEFAULT_CACHE_MAX_BYTES: Long = 0L

        /** A budget below 0 keeps no content cache; 0 is unlimited. */
        const val CACHE_DISABLED_BYTES: Long = -1L

        const val CACHE_ACCESS_GRACE_MS: Long = 60_000
        const val EVICTION_DELAY_MS: Long = 5_000

        /** A walk stats every cache file. */
        const val EVICTION_MIN_INTERVAL_MS: Long = 60_000

        /**
         * The longest a drift of the byte counter, or a copy no caller announced, survives before a triggered pass walks
         * anyway (a copy deleted outside this layer, a crash between a delete and its accounting).
         */
        const val EVICTION_RECONCILE_INTERVAL_MS: Long = 10L * 60_000

        /** Cache files one `alive_entries` query classifies. */
        const val EVICTION_DISPOSITION_BATCH: Int = 128

        /** Cap of the blocked entries `daemon.status` lists; the rest are counted. The collision paths cap at 50 too. */
        const val BLOCKED_ITEMS_CAP: Int = 50

        /** Cap of the running uploads `daemon.status` names; the rest are counted. */
        const val RUNNING_ITEMS_CAP: Int = 20

        /** How long a status request waits for the first reading; it has nothing to serve before. */
        const val UPLOAD_SNAPSHOT_WAIT_MS: Long = 1_000

        /**
         * See [exhaustedRetryDelaysMs]: after the last round only a daemon start replays the row.
         */
        val DEFAULT_EXHAUSTED_RETRY_DELAYS_MS = listOf(5L, 15L, 30L, 60L, 60L).map { it * 60_000 }

        /** See [failedReplayDelayMs]. */
        const val DEFAULT_FAILED_REPLAY_DELAY_MS: Long = 10L * 60 * 1000

        // Staged download temps (`<name>.hydrating-<uuid>`) that a crash leaves behind.
        private const val STALE_TEMP_AGE_MS = 60L * 60 * 1000
        private val STAGING_DOWNLOAD_SUFFIX =
            Regex("""\.hydrating-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(?:\.(?:part|resume|resume-new)""" + Regex.escape(org.krost.unidrive.FrozenNames.STAGING_SUFFIX) + """)?$""")
    }

    private fun touch(path: String) {
        lastAccess[path] = clock()
        stats?.access(path) // batched: never a write per read
    }

    internal val lastAccessPaths: Set<String> get() = lastAccess.keys.toSet()

    // False for a path whose cache file would leave the cache folder: a verb touching it answers invalid_path first.
    // A name the platform cannot hold at all is left to the verb.
    private fun resolvesInsideCache(path: String): Boolean =
        try {
            mount.resolveCachePath(path)
            true
        } catch (_: SecurityException) {
            false
        } catch (_: java.nio.file.InvalidPathException) {
            true
        }

    // A name the host's file system cannot hold, or whose cache file would leave the cache folder.
    private fun refusedNewName(path: String): Boolean = mount.localNameIssue(path) != null || !resolvesInsideCache(path)

    // The provider's own name rules (Internxt `internxt_strict_names`), asked before the host's so the answer is the
    // same on every platform.
    private fun providerRefusal(path: String): HydrationError? = mount.providerNameIssue(path)?.let { HydrationError.NameRefused(it, null) }

    override suspend fun openForRead(connectionId: String, handleId: String, path: String): OpenResult =
        handles.admit(connectionId, handleId, { OpenResult.Failed(it) }) {
            when (val target = views.readTarget(path)) {
                is HydrationViews.ReadTarget.Real -> stateDb.strictNameRefusal(target.path)?.let { OpenResult.Failed(it) } ?: openForReadAt(connectionId, handleId, target.path)
                HydrationViews.ReadTarget.Missing -> OpenResult.Failed(HydrationError.UnknownPath)
            }
        }

    // The read of a real path; see [HydrationViews] for view entries.
    private suspend fun openForReadAt(connectionId: String, handleId: String, path: String): OpenResult {
        if (!resolvesInsideCache(path)) return OpenResult.Failed(HydrationError.InvalidPath)
        // A read would download over an edit whose cache copy has not followed its rename yet.
        if (renames.blocks(path)) return OpenResult.Failed(HydrationError.Busy)
        val entry = stateDb.getEntry(path)
            ?: return OpenResult.Failed(HydrationError.UnknownPath)
        // Excluded is kept local: a copy already here is served, the cloud content is never downloaded for a read.
        if (mount.isExcludedPath(path, entry.isFolder) && !mount.servesFromLocalCopy(entry)) {
            val error = HydrationError.Excluded
            stampingEvents.emit(HydrationEvent.Skipped(path))
            stampingEvents.emit(
                HydrationEvent.Completed(
                    path = path,
                    handleId = handleId,
                    direction = HydrationEvent.Completed.Direction.DOWNLOAD,
                    ok = false,
                    error = error,
                ),
            )
            return OpenResult.Failed(error)
        }
        touch(path)
        // A warm read is answered here, without the shared download's machinery or a history row. ensureHydrated
        // re-checks under the lock; a name the platform cannot hold falls through to the full path.
        if (runCatching { mount.servesFromLocalCopy(entry) }.getOrDefault(false)) {
            try {
                val cachePath = mount.resolveCachePath(path)
                val bytes = java.nio.file.Files.size(cachePath)
                stampingEvents.emit(HydrationEvent.Hydrating(path))
                accountCacheFile(path, bytes)
                stampingEvents.emit(HydrationEvent.Hydrated(path, bytes, fetched = false))
                stampingEvents.emit(
                    HydrationEvent.Completed(
                        path = path,
                        handleId = handleId,
                        direction = HydrationEvent.Completed.Direction.DOWNLOAD,
                        ok = true,
                    ),
                )
                handles.register(connectionId, handleId, path, read = true)
                return mount.readReply(path, mount.servedWarm(entry, cachePath))
            } catch (_: java.io.IOException) {
                // The copy vanished between the check and the serve: the full path answers.
            }
        }
        // Only a cold read is a download in the history.
        val tx = history?.begin(TransferDirection.DOWNLOAD, path, bytesTotal = entry.remoteSize.takeIf { it > 0 })
        // The history handle of the download whose bytes this read got (another read's when it joined one); null until then.
        var served: TransferHandle? = null

        val copy = try {
            // Hydrating and Hydrated are emitted even for a warm cache: subscribers see one stream regardless.
            stampingEvents.emit(HydrationEvent.Hydrating(path))
            val hydrated =
                when (val outcome = awaitDownload(path, SharedDownloads.Waiter(connectionId, handleId), tx)) {
                    is SharedDownloads.Outcome.Done -> outcome.value.also { served = it.tx }.cache.also { coroutineContext[StreamedRead]?.checkUnchanged(path) } // a drop no poll saw fails a streamed read
                    SharedDownloads.Outcome.Cancelled -> return cancelledRead(path, handleId)
                }
            val p = hydrated.path
            val bytes = java.nio.file.Files.size(p)
            accountCacheFile(path, bytes)
            // Re-read: the download persists the new size as remoteSize, so the earlier snapshot would trip the size
            // guard after a remote size change.
            val current = stateDb.getEntry(path) ?: entry
            // A short cache of a known-sized file would be read as a truncated file and copied as one: fail (EIO,
            // retryable). An unsynced edit is served as it is: its size is its own.
            val remoteExpectsFullFile = current.remoteId != null && !current.isFolder && current.remoteSize > 0 && current.editBase == null
            if (remoteExpectsFullFile && bytes != current.remoteSize) {
                throw IllegalStateException(
                    "incomplete hydration for $path: cached $bytes of ${current.remoteSize} bytes",
                )
            }
            served.endDownload(bytes)
            stampingEvents.emit(HydrationEvent.Hydrated(path, bytes, fetched = hydrated.fetched)); if (hydrated.fetched) stats?.placement(path, HydrationStats.PLACED_BY_READ)
            stampingEvents.emit(
                HydrationEvent.Completed(
                    path = path,
                    handleId = handleId,
                    direction = HydrationEvent.Completed.Direction.DOWNLOAD,
                    ok = true,
                ),
            )
            // The reply names the bytes served (contentId, etag) from what was bound to the copy, never from a row read
            // afterwards, which a refresh may have moved on. None for an unsynced edit or an excluded copy.
            hydrated
        } catch (e: CancellationException) {
            // A stop or a cancelled request is not a failed download.
            served.endDownloadFailed(e)
            throw e
        } catch (e: Exception) {
            // Typed tokens: not_found maps to ENOENT in the mount; a stored object of another size is not a gone file
            // and carries its numbers; anything else is Generic (EIO).
            val err: HydrationError = downloadFailureOf(e, fallback = "download failed")
            served.endDownloadFailed(e)
            stampingEvents.emit(HydrationEvent.Failed(path, err))
            stampingEvents.emit(
                HydrationEvent.Completed(
                    path = path,
                    handleId = handleId,
                    direction = HydrationEvent.Completed.Direction.DOWNLOAD,
                    ok = false,
                    error = err,
                ),
            )
            return OpenResult.Failed(err)
        }

        handles.register(connectionId, handleId, path, read = true)
        touch(path)
        return mount.readReply(path, copy)
    }

    override suspend fun openForWrite(
        connectionId: String,
        handleId: String,
        path: String,
        cachePath: Path,
        baseEtag: String?,
        mtimeMillis: Long?,
    ): OpenResult =
        handles.admit(connectionId, handleId, { OpenResult.Failed(it) }) {
            deletedOpen.writing(connectionId, handleId, path, cachePath, baseEtag) { at, copy, base, returned -> openForWriteAdmitted(connectionId, handleId, at, copy, base, mtimeMillis, returned) }
    }

    private suspend fun openForWriteAdmitted(
        connectionId: String,
        handleId: String,
        path: String,
        cachePath: Path,
        baseEtag: String?,
        mtimeMillis: Long?,
        returned: Boolean = false,
    ): OpenResult {
        if (!resolvesInsideCache(path)) return OpenResult.Failed(HydrationError.InvalidPath)
        if (renames.blocks(path)) return OpenResult.Failed(HydrationError.Busy) // see openForReadAt
        // Read-only namespace: nothing is queued and the client's copy is left alone.
        if (mount.isReadOnlyPath(path)) return OpenResult.Failed(HydrationError.ReadOnly)
        val entry = stateDb.getEntry(path)
            ?: return OpenResult.Failed(HydrationError.UnknownPath)
        val commit =
            when (val committed = commitHandover(connectionId, handleId, path, cachePath, stagedWrites.handover(path, entry, cachePath, returned), returned, baseEtag, mtimeMillis)) {
                is Commit.Answered -> return committed.result
                is Commit.Live -> committed
            }
        val live = commit.path
        touch(path)
        exhaustedRounds.remove(path) // new bytes get the full retry rounds again
        // A rule file takes effect for the next decision, this file's own included.
        mount.ignoreRuleFileWritten(path)

        if (mount.isExcludedPath(path)) return excludedWrite(path, live, handleId)

        // A direct write whose base etag no longer matches the row's token is refused `conflict` before any upload, so a
        // stale client keeps both copies (isBasedOn accepts an older content hash of the same bytes; a row without a
        // token cannot be guarded). The upload passes the base on as If-Match where the provider takes it. A staged
        // write met the check at its publication, a re-hand-over continues on the version its own upload landed.
        if (!commit.staged) {
            val clientBase = baseEtag?.takeIf { commit.direct }
            if (clientBase != null && entry.writeToken != null && !entry.isBasedOn(clientBase)) {
                mount.withCacheSwapLock(path) { stagedWrites.detachRefused(path, entry, clientBase) }
                return OpenResult.Failed(HydrationError.Conflict)
            }
            // From here the cache copy holds an edit the cloud has not seen, and the upload may fail or be cut by a stop:
            // the row keeps the version the edit started from, so the replay sends it from that base and nothing
            // downloads over it.
            if (entry.remoteId != null) stateDb.markEdited(path, clientBase ?: entry.writeToken.orEmpty())
        }
        // A never-uploaded file takes its copy's size now, so `status` counts the bytes as pending.
        if (entry.remoteId == null) runCatching { Files.size(live) }.getOrNull()?.let { stateDb.recordPendingWriteSize(path, it) }
        val precondition = baseEtag?.takeIf { commit.direct } ?: stateDb.getEntry(path)?.editBase?.ifEmpty { null } // never unconditional

        // Recovery replay: the co-daemon sends open_write "recovery-<n>" for unsynced cache files BEFORE the mount goes
        // live, so a synchronous upload would keep the mountpoint from appearing. The upload runs in the background;
        // the handle is registered so the paired close_handle cleans it up.
        if (handleId.startsWith("recovery-")) {
            handles.register(connectionId, handleId, path)
            launchSerializedUpload(path, live, handleId, precondition)
            return OpenResult.Ok(live)
        }

        // A normal dirty close arrives after close() already returned to the user; uploading synchronously would block
        // the FUSE release for the whole upload. Return once the upload holds its place in the waiting queue
        // (ipc-write-protocol.md section 6). Crash durability is the co-daemon's recovery replay.
        handles.register(connectionId, handleId, path)
        rememberClientHandle(path, handleId)
        launchSerializedUpload(path, live, handleId, precondition)
        return OpenResult.Ok(live)
    }

    private sealed class Commit {
        class Answered(val result: OpenResult) : Commit()

        class Live(
            val path: Path,
            val staged: Boolean,
            val direct: Boolean,
        ) : Commit()
    }

    private suspend fun commitHandover(
        connectionId: String,
        handleId: String,
        path: String,
        cachePath: Path,
        handover: StagedWrites.Handover,
        returned: Boolean,
        baseEtag: String?,
        mtimeMillis: Long?,
    ): Commit =
        when (handover) {
            is StagedWrites.Handover.Refused -> Commit.Answered(OpenResult.Failed(handover.error))
            StagedWrites.Handover.Direct -> {
                // Only a file inside the profile's cache folder is uploaded (compared on real paths, so a link cannot lead out);
                // anything else is refused before any state is touched.
                if (!isInsideCacheFolder(mount.hydrationCacheDir(), cachePath)) return Commit.Answered(refusedOutsideCache(path, cachePath, log))
                // The client's set time is stamped on the copy before any upload is queued.
                mtimeMillis?.let { carryClientSetTime(path, cachePath, it, log) }
                Commit.Live(cachePath, staged = false, direct = true)
            }
            is StagedWrites.Handover.Live ->
                if (handover.sameBytes || !handover.sameFile) {
                    handles.register(connectionId, handleId, path)
                    rememberClientHandle(path, handleId)
                    Commit.Answered(OpenResult.Ok(handover.path, excluded = mount.isExcludedPath(path)))
                } else {
                    mtimeMillis?.let { carryClientSetTime(path, handover.path, it, log) }
                    Commit.Live(handover.path, staged = false, direct = false)
                }
            is StagedWrites.Handover.Staged -> {
                val attempt = if (returned && handover.attempt.remoteId != null) handover.attempt.copy(remoteId = null, base = null) else handover.attempt
                when (val landing = mount.withCacheSwapLock(path) { stagedWrites.publish(attempt, baseEtag?.takeIf { attempt.remoteId != null } ?: attempt.base, mtimeMillis) }) {
                    is StagedWrites.Landing.Done -> Commit.Live(landing.path.also { accountCacheFileOnDisk(path) }, staged = true, direct = false)
                    is StagedWrites.Landing.Refused -> Commit.Answered(OpenResult.Failed(landing.error))
                    StagedWrites.Landing.Failed -> Commit.Answered(OpenResult.Failed(HydrationError.Generic("the staged write could not be published")))
                }
            }
        }

    // Excluded paths are keep-local: the write is accepted (editors create scratch files through the mount) but
    // nothing is uploaded. Skipped plus a Completed with `excluded` keep the client from marking it in sync.
    private suspend fun excludedWrite(
        path: String,
        live: Path,
        handleId: String,
    ): OpenResult {
        // Uploads nothing but advances the row's last_synced; without it the co-daemon's recovery scanner replays
        // this open_write on every mount.
        runCatching { mount.uploadFromCache(path, live) }
            .onFailure { e ->
                if (e is CancellationException) throw e
                log.warn("keep-local watermark update failed for {}: {}", LogPath.of(path), e.javaClass.simpleName)
                log.debug("keep-local watermark update failed for {}: {}", path, e.message)
            }
        stampingEvents.emit(HydrationEvent.Skipped(path))
        stampingEvents.emit(
            HydrationEvent.Completed(
                path = path,
                handleId = handleId,
                direction = HydrationEvent.Completed.Direction.UPLOAD,
                ok = false,
                error = HydrationError.Excluded,
            ),
        )
        return OpenResult.Ok(live, excluded = true)
    }

    // Kept across a daemon stop so the replay reports, and handle_status answers, under the client's handle.
    private fun rememberClientHandle(
        path: String,
        handleId: String,
    ) {
        try {
            stateDb.recordUploadHandle(path, handleId)
        } catch (e: Exception) {
            log.debug("handle {} of the upload of {} not recorded: {}", handleId, path, e.message)
        }
    }

    // The upload ended: no replay reports under its handle again.
    private fun forgetClientHandle(
        path: String,
        handleId: String,
    ) {
        try {
            stateDb.forgetUploadHandle(path, handleId)
        } catch (e: Exception) {
            log.debug("record of handle {} of {} not removed: {}", handleId, path, e.message)
        }
    }

    // The id a replay of [path] reports under: the recorded client handle, else [fallback].
    private fun replayHandleOf(
        path: String,
        fallback: String,
    ): String = recordedHandleOf(path) ?: fallback

    private fun recordedHandleOf(path: String): String? =
        try {
            stateDb.uploadHandleOf(path)
        } catch (e: Exception) {
            log.debug("recorded handle of {} not read: {}", path, e.message)
            null
        }

    // A delayed replay keeps the handle recorded when it was scheduled ([snapshot]); if a resubmission replaced the
    // record meanwhile, the replay is a miss.
    private fun lateReplayHandleOf(
        path: String,
        snapshot: String?,
        fallback: String,
    ): String = if (snapshot != null && recordedHandleOf(path) == snapshot) snapshot else fallback

    // Submits a background upload. Same-path uploads run FIFO (the slot's fair mutex); different paths share the
    // per-provider transfer budget with the sync engine. While [uploadQueueDepth] uploads wait, the caller suspends.
    // Retries release the permit while waiting; every failed attempt stamps the row and emits `failed` with
    // retry_scheduled. The state.db row is the durable queue ([replayPendingUploads]). A slot is never removed while
    // another submitter holds a count on it.

    // The history row begins before the wait for a waiting place (queue time); history.retry begins it at admission.
    private fun beginUploadRow(path: String, cachePath: Path): TransferHandle? =
        history?.begin(TransferDirection.UPLOAD, path, bytesTotal = runCatching { Files.size(cachePath) }.getOrNull(), maxAttempts = maxUploadAttempts)

    internal suspend fun launchSerializedUpload(
        path: String,
        cachePath: Path,
        handleId: String,
        baseEtag: String?,
        presetTx: TransferHandle? = null,
    ) {
        // Nothing is written to the history until the upload gets a permit or ends; a submission that drops before
        // queueing leaves [presetTx]'s row unwritten.
        val tx = presetTx ?: beginUploadRow(path, cachePath)
        stampingEvents.emit(HydrationEvent.Queued(path, handleId))
        // compute() holds the bin lock, so no finally block can remove the slot between reuse and increment. The slot
        // exists before the wait for a waiting place, so a rename during that wait re-keys it.
        val slot = uploadSlots.compute(path) { _, s ->
            (s ?: UploadSlot(Mutex(), AtomicInteger(0))).also { it.pending.incrementAndGet() }
        }!!
        // The wait is a child job registered with the slot: cancelUpload ends the wait, not the caller's request, while
        // a cancel of the caller still reaches it.
        val waiting = CoroutineScope(currentCoroutineContext()).async { queueSlots.acquire() }
        slot.jobs.add(waiting)
        try {
            waiting.await()
        } catch (e: CancellationException) {
            // No worker will release this submission's count, and a place won in the same instant goes back.
            if (waiting.isCompleted && !waiting.isCancelled) queueSlots.release()
            releaseSlot(slot)
            if (!currentCoroutineContext().isActive) throw e
            // cancelUpload ended the wait: ends like a cancelled queued worker.
            tx?.finish(TransferResult.INTERRUPTED, errorClass = "cancelled", attempted = tx.hasStarted)
            if (!stopping) forgetClientHandle(path, handleId)
            stampingEvents.emit(
                HydrationEvent.Completed(
                    path = path,
                    handleId = handleId,
                    direction = HydrationEvent.Completed.Direction.UPLOAD,
                    ok = false,
                    error = HydrationError.Cancelled,
                ),
            )
            return
        }
        // ATOMIC: a plain launch cancelled before first dispatch never runs its body, so the finally blocks would be
        // skipped (slot stuck busy, permit lost, no Completed). ensureActive() below handles a pending cancel.
        val workerTag = UploadWorker(handleId)
        @OptIn(DelicateCoroutinesApi::class)
        val worker = recoveryUploadScope.launch(workerTag, start = CoroutineStart.ATOMIC) {
            workerTag.job = coroutineContext[Job]
            // Emitted only after the slot is released: a client that re-lists on Completed must see pending_upload settled.
            var completed: HydrationEvent.Completed? = null
            // Released exactly once: by the transfer-permit block, or below if the job never got there.
            var waitingSlotHeld = true
            // At most one `uploading` per interval per attempt; tryEmit, so progress never suspends the transfer.
            var lastProgressEmitNanos = 0L
            val minIntervalNanos = uploadProgressMinIntervalMs.coerceAtLeast(0) * 1_000_000
            val onProgress: (Long, Long) -> Unit = { done, total ->
                val now = System.nanoTime()
                if (minIntervalNanos == 0L || now - lastProgressEmitNanos >= minIntervalNanos) {
                    lastProgressEmitNanos = now
                    stampingEvents.tryEmit(HydrationEvent.Uploading(path, handleId, done, total))
                }
            }
            try {
                try {
                    slot.mutex.withLock {
                        try {
                            ensureActive()
                            completed = runUploadWithRetries(path, cachePath, handleId, baseEtag, onProgress, tx, slot) {
                                if (waitingSlotHeld) {
                                    queueSlots.release()
                                    waitingSlotHeld = false
                                }
                            }
                        } finally {
                            if (waitingSlotHeld) {
                                queueSlots.release()
                                waitingSlotHeld = false
                            }
                        }
                    }
                } catch (e: CancellationException) {
                    // cancelUpload or a stop: the handle must end with a cause. The history row, if started, is interrupted.
                    tx?.finish(TransferResult.INTERRUPTED, errorClass = "cancelled", attempted = tx.hasStarted)
                    // A client cancel ends the handle; after a stop the upload is still owed and the replay reports under it.
                    if (!stopping) forgetClientHandle(path, handleId)
                    // This completed is promised to every cancelled submission, so no tryEmit (a full buffer would lose
                    // it): emit waits for room, under NonCancellable since the coroutine is already cancelled.
                    withContext(NonCancellable) {
                        stampingEvents.emit(
                            HydrationEvent.Completed(
                                path = path,
                                handleId = handleId,
                                direction = HydrationEvent.Completed.Direction.UPLOAD,
                                ok = false,
                                error = HydrationError.Cancelled,
                            ),
                        )
                    }
                    throw e
                }
            } finally {
                // A cancel in Mutex.lock never enters the lock: only this outermost finally returns the waiting slot.
                if (waitingSlotHeld) queueSlots.release()
                coroutineContext[Job]?.let { transferringWorkers.remove(it) }
                // Release the CAPTURED slot by identity, not by path: a rename may have re-keyed it. The last release
                // removes every entry still pointing at it.
                releaseSlot(slot)
            }
            // The path is no longer pinned by its upload; the budget may have been waiting for that.
            requestEviction()
            completed?.let {
                forgetClientHandle(path, handleId)
                stampingEvents.emit(withLandedRow(it))
            }
        }
        slot.jobs.add(worker)
    }

    // The committed row, read after the slot is released (pending_upload settled), so the client need not list it. A row
    // that cannot be read leaves the event without it.
    private fun withLandedRow(c: HydrationEvent.Completed): HydrationEvent.Completed {
        if (!c.wantsEntry) return c
        val entry =
            try {
                stateDb.getEntry(c.path)?.let { statEntryOf(it) }
            } catch (e: Exception) {
                log.debug("completed event of {} sent without its row: {}", c.path, e.message)
                null
            }
        return c.copy(entry = entry, wantsEntry = false)
    }

    // Gives back one count on [slot]; the last removes every map entry still pointing at it.
    private fun releaseSlot(slot: UploadSlot) {
        if (slot.pending.decrementAndGet() == 0) {
            slotReleaseWindow()
            removeDyingSlot(slot)
        }
    }

    // The count is re-read under the map's bin lock: a submit whose compute lands between the decrement and the removal
    // raises it again, and removing the entry then would let a second slot upload the same path at once, unseen by the
    // busy guard, cancel and rekey.
    private fun removeDyingSlot(slot: UploadSlot) {
        for (key in uploadSlots.keys.toList()) removeDyingSlotAt(key, slot)
    }

    private fun removeDyingSlotAt(key: String, slot: UploadSlot) {
        val left = uploadSlots.computeIfPresent(key) { _, s ->
            if (s === slot && s.pending.get() == 0) null else s
        }
        if (left == null) releasedCopies.release(key) // under the name a rename gave it, not the one it was submitted for
    }

    /**
     * The provider kept both versions ([UploadOutcome.keptBothAs]): the edit is in the cloud beside the newer version,
     * so the upload completed (answering conflict would make the client keep both again). The path loses its cache copy
     * and both views are invalidated; the history records a conflict.
     */
    private suspend fun completeKeptBoth(
        path: String,
        handleId: String,
        outcome: UploadOutcome,
        tx: TransferHandle?,
    ): HydrationEvent.Completed {
        val copyPath = outcome.keptBothAs ?: path
        forgetCacheFile(path)
        if (outcome.copyAdopted) accountCacheFileOnDisk(copyPath).also { releasedCopies.release(copyPath) }
        tx?.finish(
            TransferResult.CONFLICT,
            bytesDone = outcome.size,
            message = "a newer version is in the cloud; it stays, and the edit landed as $copyPath",
            oldHash = outcome.oldHash,
            newHash = outcome.newHash,
        )
        log.warn("upload of {} met a newer cloud version: both are kept, the edit as {}", LogPath.of(path), LogPath.of(copyPath))
        log.debug("upload of {} met a newer cloud version: both are kept, the edit as {}", path, copyPath)
        stampingEvents.emit(HydrationEvent.Dehydrated(path))
        stampingEvents.emit(HydrationEvent.ViewInvalidated(paths = listOf(path, copyPath)))
        return HydrationEvent.Completed(path = path, handleId = handleId, direction = HydrationEvent.Completed.Direction.UPLOAD, ok = true)
    }

    // Runs one queued upload: up to [maxUploadAttempts] attempts, each under the permit and the stall watchdog.
    // [baseEtag] guards the upload against convergence. [onPermitAcquired] hands over the waiting slot when the
    // transfer starts. A target that no longer resolves ends the handle without stamping a row.
    @Suppress("LongParameterList") // one parameter per fact of the submission and its slot; a record for them would only move the list
    private suspend fun runUploadWithRetries(
        submittedPath: String,
        submittedCachePath: Path,
        handleId: String,
        baseEtag: String?,
        onProgress: (Long, Long) -> Unit,
        tx: TransferHandle?,
        slot: UploadSlot,
        onPermitAcquired: () -> Unit,
    ): HydrationEvent.Completed {
        // A cancel between the record and the wait can leave a backoff on record.
        slot.retryAtMs = null
        var path = submittedPath
        var cachePath = submittedCachePath
        val followsRenames: Boolean
        try {
            followsRenames = followsRenames(slot, submittedPath, baseEtag)
            val first = followed(slot, submittedPath, submittedCachePath, followsRenames)
            path = first.first
            cachePath = first.second
            refusals.refusalTerminal(path, cachePath, handleId, tx)?.let { return it }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            return failedUploadCompletion(path, handleId, e, tx)
        }
        // A never-uploaded row takes its size before the first attempt: replays and retry rounds come without open_write.
        runCatching { stateDb.recordPendingWriteSize(path, Files.size(cachePath)) }
        var lastFailure: Exception? = null
        // An attempt that landed while a rename moved the row, and whose move failed: the next attempt retries the move
        // instead of uploading again.
        var strayed: UploadOutcome? = null
        // A parent_gone refusal gets one look at the folder before it stands.
        val parentLook = OneLookAtTheParent(mount, ::remakeFolderOfKeptRow)
        var attempt = 0
        while (attempt < maxUploadAttempts) {
            val target = runCatching { followed(slot, path, cachePath, followsRenames) }.getOrElse {
                return failedUploadCompletion(path, handleId, it, tx)
            }
            path = target.first
            cachePath = target.second
            val retryingMove = strayed != null
            attempt++
            try {
                recordMoveRetryOrStop(retryingMove)
                val outcome = strayed ?: slot.attempting(path) { runWatchedTransferAttempt(path, cachePath, baseEtag, onProgress, tx, onPermitAcquired) }
                if (outcome.keptBothAs != null) return completeKeptBoth(path, handleId, outcome, tx)
                // Kept while the move runs, so a failed move is retried.
                strayed = outcome.takeIf { followsRenames }
                val adopted = adoptLandedPath(slot, path, cachePath, strayed, outcome, retryingMove)
                strayed = null
                path = adopted.first
                cachePath = adopted.second
                val bytes = Files.size(cachePath)
                exhaustedRounds.remove(path)
                // Bytes the cloud already holds are a skipped transfer, with no byte count.
                tx?.finish(
                    if (outcome.sent) TransferResult.SUCCESS else TransferResult.SKIPPED,
                    bytesDone = if (outcome.sent) outcome.size ?: bytes else null,
                    oldHash = outcome.oldHash,
                    newHash = outcome.newHash,
                )
                stampingEvents.emit(HydrationEvent.Hydrated(path, bytes, fetched = true))
                settleStaleSpelling(path, outcome.landedWithoutRow?.item?.id)
                return uploadCompleted(path, handleId, outcome)
            } catch (e: CancellationException) {
                throw e
            } catch (e: org.krost.unidrive.RemoteConflictException) {
                return completeConflict(path, handleId, e, tx)
            } catch (e: org.krost.unidrive.NameRefusedException) {
                return completeNameRefused(path, handleId, cachePath, e)
            } catch (e: BlockedByParentException) {
                return completeBlockedByParent(path, handleId, e)
            } catch (e: org.krost.unidrive.ParentGoneException) {
                // A folder the provider's walk missed gets one look before the refusal stands; not an attempt.
                if (parentLook.putBack(path, e.parent)) {
                    LogPath.info(log, "upload of {}: the folder {} is back in the cloud, trying once more", LogPath.hashed(path), LogPath.hashed(e.parent))
                    attempt--
                    continue
                }
                return completeRefused(path, handleId, cachePath, e, tx)
            } catch (e: org.krost.unidrive.PermanentUploadFailureException) {
                return completeRefused(path, handleId, cachePath, e, tx)
            } catch (e: Exception) {
                val moved = runCatching { followed(slot, path, cachePath, followsRenames) }.getOrElse {
                    return failedUploadCompletion(path, handleId, it, tx, attempted = !retryingMove)
                }
                path = moved.first
                cachePath = moved.second
                runCatching { stateDb.markUploadFailed(path, java.time.Instant.now()) }
                // A vanished row or cache copy cannot be retried and must release its slot.
                val gone = !hasUploadTarget(path, cachePath)
                lastFailure = e
                val retryScheduled = !gone && attempt < maxUploadAttempts
                // The backoff deadline is published before `failed` announces the retry.
                val backoffMs = retryDelayMs(attempt)
                val nextTryAtMs = if (retryScheduled) System.currentTimeMillis() + backoffMs else null
                slot.retryAtMs = nextTryAtMs
                // The failed attempt is counted on the transfer's row, not a row of its own.
                if (retryScheduled) tx?.attemptFailed(e.javaClass.simpleName, e.message, nextTryAtMs)
                stampingEvents.emit(HydrationEvent.Failed(path, HydrationError.Generic(e.message ?: "upload failed"), retryScheduled = retryScheduled))
                if (retryScheduled) {
                    throwIfStoppingBeforeRetry()
                    LogPath.info(log,
                        "upload attempt {}/{} failed for {}: {}: {}; retrying",
                        attempt, maxUploadAttempts, LogPath.hashed(path), e.javaClass.simpleName, LogPath.atDebug(e.message),
                    )
                    backOff(slot, tx, backoffMs)
                } else if (gone) {
                    log.warn("upload of {} abandoned: its row or cache copy is gone ({}), not retrying", LogPath.of(path), e.javaClass.simpleName)
                    log.debug("upload of {} abandoned: its row or cache copy is gone ({}), not retrying", path, e.message)
                    break
                } else {
                    log.warn("upload failed for {} after {} attempts, leaving the row failed (offered again in this process, or by a daemon restart): {}", LogPath.of(path), maxUploadAttempts, e.javaClass.simpleName)
                    log.debug("upload failed for {} after {} attempts, leaving the row failed (offered again in this process, or by a daemon restart): {}", path, maxUploadAttempts, e.message ?: "upload failed")
                    offerExhaustedUploadAgain(path)
                }
            }
        }
        tx?.finish(
            TransferResult.FAILED,
            errorClass = lastFailure?.javaClass?.simpleName ?: "upload_failed",
            message = lastFailure?.message,
        )
        return HydrationEvent.Completed(
            path = path,
            handleId = handleId,
            direction = HydrationEvent.Completed.Direction.UPLOAD,
            ok = false,
            error = HydrationError.Generic(lastFailure?.message ?: "upload failed"),
        )
    }

    private fun hasUploadTarget(path: String, cachePath: Path): Boolean =
        runCatching { stateDb.getEntry(path) }.getOrNull() != null && Files.exists(cachePath)

    private fun throwIfStoppingBeforeRetry() {
        // A stopping daemon starts no further attempt; the row is the queue.
        if (stopping) {
            throw CancellationException("the daemon is stopping: the retry is left to the next start")
        }
    }

    // The cloud copy changed between the row's token and the transfer: a retry would collide again.
    private suspend fun completeConflict(
        path: String,
        handleId: String,
        e: org.krost.unidrive.RemoteConflictException,
        tx: TransferHandle?,
    ): HydrationEvent.Completed {
        // The edit is kept as a conflict copy and the path takes the cloud's version ([ConflictCopies]).
        val copy = conflictCopies.keepEditAside(this, path, ::forgetCacheFile)
        if (copy == null) runCatching { stateDb.markUploadFailed(path, java.time.Instant.now()) }
        stampingEvents.emit(HydrationEvent.Failed(path, HydrationError.Conflict, retryScheduled = false))
        copy?.let { stampingEvents.emit(HydrationEvent.ViewInvalidated(paths = listOf(path, it))) }
        log.warn("upload of {} hit a remote conflict, not retrying ({}): {}", LogPath.of(path), if (copy == null) "the edit stays" else "the edit is kept as a conflict copy", e.javaClass.simpleName)
        log.debug("upload of {} hit a remote conflict, not retrying ({}): {}", path, copy?.let { "the edit is kept as $it" } ?: "the edit stays", e.message ?: "conflict")
        tx?.finish(TransferResult.CONFLICT, errorClass = e.javaClass.simpleName, message = copy?.let { "the edit is kept as $it" } ?: e.message)
        return HydrationEvent.Completed(
            path = path,
            handleId = handleId,
            direction = HydrationEvent.Completed.Direction.UPLOAD,
            ok = false,
            error = HydrationError.Conflict,
        )
    }

    // The drive refuses this name whatever the content. A new row is blocked; an edit of a row the cloud holds is refused
    // like any other refused upload. The file stays.
    private suspend fun completeNameRefused(
        path: String,
        handleId: String,
        cachePath: Path,
        e: org.krost.unidrive.NameRefusedException,
    ): HydrationEvent.Completed {
        val existingRemoteId = runCatching { stateDb.getEntry(path)?.remoteId }.getOrNull()
        val blocked = existingRemoteId == null || existingRemoteId.startsWith("local:")
        val err = HydrationError.NameRefused(e.reason, e.sibling)
        if (blocked) {
            runCatching { stateDb.markNameBlocked(path, e.reason, e.sibling, requireNoRemoteId = true) }
        } else {
            runCatching { stateDb.markUploadFailed(path, java.time.Instant.now()) }
            refusalStamp(cachePath)?.let { stamp ->
                runCatching { stateDb.markUploadRefused(path, "$stamp|${System.currentTimeMillis() + UPLOAD_REFUSAL_RETRY_AFTER_MS}|${err.message}", keepCloudBaseline = true) }
            }
            LogPath.warn(log, "upload of {} refused by name ({}) but its row has a remote id; not blocked: recorded as a refused upload, the same bytes are not sent again before the retry time", LogPath.hashed(path), e.reason)
        }
        stampingEvents.emit(HydrationEvent.Failed(path, err, retryScheduled = false))
        val state = if (blocked) ", blocked" else ", refused"
        log.warn("upload of {} refused by the drive by its name$state ({}): {}", LogPath.of(path), err.javaClass.simpleName, e.javaClass.simpleName)
        log.debug("upload of {} refused by the drive by its name$state ({}): {}", path, err.message, e.message ?: "name refused")
        return HydrationEvent.Completed(path = path, handleId = handleId, direction = HydrationEvent.Completed.Direction.UPLOAD, ok = false, error = err)
    }

    // A folder above was refused by name and does not exist on the drive.
    private suspend fun completeBlockedByParent(
        path: String,
        handleId: String,
        e: BlockedByParentException,
    ): HydrationEvent.Completed {
        runCatching { stateDb.markUploadFailed(path, java.time.Instant.now()) }
        val err = HydrationError.BlockedByParent(e.parent)
        stampingEvents.emit(HydrationEvent.Failed(path, err, retryScheduled = false))
        LogPath.info(log, "upload of {} not attempted: {}: {}", LogPath.hashed(path), BLOCKED_BY_PARENT, LogPath.hashed(e.parent))
        return HydrationEvent.Completed(path = path, handleId = handleId, direction = HydrationEvent.Completed.Direction.UPLOAD, ok = false, error = err)
    }

    /** The provider refused the request itself: the row remembers it with the content's stamp; nothing is retried. */
    private suspend fun completeRefused(
        path: String,
        handleId: String,
        cachePath: Path,
        e: org.krost.unidrive.PermanentUploadFailureException,
        tx: TransferHandle?,
    ): HydrationEvent.Completed {
        // The same bytes and call would be refused again; a retry ladder would only hold a transfer slot.
        if (e !is UploadDeferredForSpaceException) runCatching { stateDb.markUploadFailed(path, java.time.Instant.now()) } // a deferral is no failure
        // Persisted with stamp and retry deadline: replays and resubmissions of the same bytes skip the provider until
        // then. A folder proven gone is remembered as its own token.
        val err = refusalError(e)
        val reason = if (err is HydrationError.Generic) e.message ?: "refused" else err.message
        refusalStamp(cachePath)?.let { stamp ->
            val retryAt = if (err is HydrationError.ParentGone || err is HydrationError.SharedItemReadOnly) Long.MAX_VALUE else System.currentTimeMillis() + UPLOAD_REFUSAL_RETRY_AFTER_MS
            runCatching { stateDb.markUploadRefused(path, "$stamp|$retryAt|$reason", keepCloudBaseline = true) }
        }
        stampingEvents.emit(HydrationEvent.Failed(path, err, retryScheduled = false))
        log.warn("upload of {} refused by the provider, not retrying ({}): {}", LogPath.of(path), err.javaClass.simpleName, e.javaClass.simpleName)
        log.debug("upload of {} refused by the provider, not retrying ({}): {}", path, err.message, e.message ?: "upload refused")
        tombstoneIfGone(err, path)
        tx?.finishRefused(reason, errorClass = e.javaClass.simpleName, message = e.message, spaceReason = (err as? HydrationError.SpaceDeferred)?.message)
        return HydrationEvent.Completed(
            path = path,
            handleId = handleId,
            direction = HydrationEvent.Completed.Direction.UPLOAD,
            ok = false,
            error = err,
        )
    }

    // The wait between attempts, visible in the status and the history row while it lasts.
    private suspend fun backOff(
        slot: UploadSlot,
        tx: TransferHandle?,
        delayMs: Long,
    ) {
        // Returned calls stay on record for the drain; the wait after them is not a transfer.
        leaveDrain()
        try {
            delay(delayMs)
        } finally {
            slot.retryAtMs = null
        }
        tx?.backoffEnded()
    }

    /**
     * One attempt, held back by a pause: it waits for the resume outside the stall watchdog and without the queue's
     * waiting slot, as does a running attempt the pause aborts ([PauseGate.abortSlowTransfers]). Neither counts as a
     * failure.
     */
    private suspend fun runWatchedTransferAttempt(
        path: String,
        cachePath: Path,
        baseEtag: String?,
        onProgress: (Long, Long) -> Unit,
        tx: TransferHandle?,
        onPermitAcquired: () -> Unit,
    ): UploadOutcome {
        rmdirWindow.awaitDeletesAbove(path) // never into a folder whose delete is in flight
        while (true) {
            if (pause.isPaused) {
                // Handed over now, or a long pause would hold open_write callers at the queue depth.
                onPermitAcquired()
                pause.awaitResumed()
            }
            try {
                return pause.track(path) { transfer ->
                    runTrackedTransferAttempt(path, cachePath, baseEtag, onProgress, tx, onPermitAcquired, transfer)
                }
            } catch (_: TransferPausedException) {
                // Back in the queue: waiting, not failed.
                stampingEvents.emit(HydrationEvent.Queued(path, currentCoroutineContext()[UploadWorker]?.handleId))
            } catch (e: org.krost.unidrive.ProviderException) {
                throw planLimitOf(e) // a 402 reaches the ladder as a permanent refusal
            }
        }
    }

    /**
     * One attempt under the stall watchdog: the provider's pre-transfer work and the transfer suspend with no timeout of
     * their own, and a lost wakeup once held a slot for the daemon's lifetime. The clock starts once the permit is held;
     * without byte progress for [uploadStallTimeoutMs] the attempt fails with [UploadStalledException] and takes the
     * normal retry path. 0 or less runs it unwrapped (tests).
     */
    private suspend fun runTrackedTransferAttempt(
        path: String,
        cachePath: Path,
        baseEtag: String?,
        progress: (Long, Long) -> Unit,
        tx: TransferHandle?,
        onPermitAcquired: () -> Unit,
        transfer: PauseGate.Transfer,
    ): UploadOutcome {
        // The pause's in-flight rule reads the reported bytes.
        val onProgress: (Long, Long) -> Unit = { done, total ->
            runningUploads[path]?.let {
                it.done = done
                it.total = total
            }
            transfer.report(done, total)
            progress(done, total)
        }
        if (uploadStallTimeoutMs <= 0) {
            return mount.withTransferPermit(cachePath) {
                drainableTransfer {
                    onPermitAcquired()
                    transfer.begin()
                    tx?.started()
                    holdingPermit(path, cachePath) {
                        stampingEvents.emit(HydrationEvent.Hydrating(path))
                        mount.uploadMountWriteFromCache(path, cachePath, baseEtag, onProgress)
                    }
                }
            }
        }
        // Conflated, so a kick landing between the watcher's receives is not lost.
        val kicks = Channel<Unit>(Channel.CONFLATED)
        val kicked: (Long, Long) -> Unit = { done, total ->
            kicks.trySend(Unit)
            onProgress(done, total)
        }
        return coroutineScope {
            // Lazy: the clock starts once the permit is held, so waiting for one never burns a retry.
            val watcher = launch(start = CoroutineStart.LAZY) {
                while (true) {
                    try {
                        withTimeout(uploadStallTimeoutMs) { kicks.receive() }
                    } catch (e: TimeoutCancellationException) {
                        throw UploadStalledException(
                            "no provider request and no byte progress for ${uploadStallTimeoutMs / 1000} s (stall watchdog)",
                        )
                    }
                }
            }
            try {
                mount.withTransferPermit(cachePath) {
                    drainableTransfer {
                        onPermitAcquired()
                        watcher.start()
                        transfer.begin()
                        tx?.started()
                        holdingPermit(path, cachePath) {
                            stampingEvents.emit(HydrationEvent.Hydrating(path))
                            mount.uploadMountWriteFromCache(path, cachePath, baseEtag, kicked)
                        }
                    }
                }
            } finally {
                watcher.cancel()
            }
        }
    }

    // Counts as one upload in flight while [block] holds the permit.
    private suspend fun <T> holdingPermit(path: String, cachePath: Path, block: suspend () -> T): T {
        announceUploadStart(stampingEvents, path, currentCoroutineContext()[UploadWorker]?.handleId, cachePath)
        val entry = RunningUpload(System.currentTimeMillis())
        runningUploads[path] = entry
        uploadsInFlight.incrementAndGet()
        try {
            return block()
        } finally {
            uploadsInFlight.decrementAndGet()
            runningUploads.remove(path, entry)
        }
    }

    // Not a CancellationException: it must fail the attempt, not cancel the worker.
    private class UploadStalledException(message: String) : RuntimeException(message)

    private fun retryDelayMs(afterAttempt: Int): Long =
        uploadRetryDelaysMs.getOrNull(afterAttempt - 1)
            ?: uploadRetryDelaysMs.lastOrNull()
            ?: 0L

    /**
     * Re-enqueues, once at daemon start, every hydrated row whose content never reached the cloud, through the same
     * per-path order and budget as client uploads. Excluded, out-of-scope and cache-less rows are skipped. Returns the
     * number enqueued at once.
     *
     * A row whose last attempt failed is replayed [failedReplayDelayMs] later (failing uploads held both slots after
     * every start), and then only if still pending, replayable and not already uploading.
     */
    fun settleStagedWrites() = stagedWrites.atStart()

    override fun writeAttempts(): WriteAttemptReport = stagedWrites.report()

    override suspend fun dropWriteAttempt(
        attemptId: String,
        rev: Int?,
    ): DropAttemptResult = stagedWrites.drop(attemptId, rev)

    suspend fun replayPendingUploads(): Int {
        var queued = 0
        var deferred = 0
        var refused = 0
        // The writes a stopped daemon left half committed go first: what they installed is what the replay sends.
        settleStagedWrites()
        // One containment pass for the whole replay: shared ancestors and missing copies are not walked again.
        val pass = CachePaths.Pass(mount.hydrationCacheDir())
        // Owed cache-copy moves first: the replay looks for a copy at its row's path and drops a pending row without one.
        renames.settleAll()
        // Then half-done replace-renames, before a parked file could upload under its parking name. A record that stays
        // unsettled reserves all three paths.
        val reservedByReplace = settleReplaces().flatMap { listOf(it.sourcePath, it.destPath, it.parkingPath) }.toHashSet()
        // Folders refused by name are asked again first; an accepted one unblocks the files below it.
        try {
            mount.retryBlockedFolders()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            LogPath.warn(log, "retry of the blocked folders failed: {}: {}", e.javaClass.simpleName, LogPath.atDebug(e.message))
        }
        deletedOpen.recover() // before the rows whose file is gone leave state.db, which the walk below no longer sees
        dropGonePendingRows()
        // Client handles whose row went while no daemon ran.
        try {
            stateDb.pruneUploadHandles()
        } catch (e: Exception) {
            log.debug("records of client handles not pruned: {}", e.message)
        }
        for (path in stateDb.pendingUploadPaths()) {
            // Blocking file-system work with no suspension point: a stop needs this check.
            coroutineContext.ensureActive()
            val cachePath = cacheCopy(pass, path) ?: continue
            if (path in reservedByReplace) continue // a replace still owes this name
            if (refusedForTwin(path)) continue // one spelling's bytes under the name both share
            if (refusedEarlier(path, cachePath) != null) { refused++; continue } // not replayed at every start
            if (failedReplayDelayMs > 0 && stateDb.getEntry(path)?.lastErrorAt != null) {
                deferred++
                val fallbackId = "engine-replay-late-$deferred"
                val snapshot = recordedHandleOf(path)
                recoveryUploadScope.launch {
                    delay(failedReplayDelayMs)
                    val entry = stateDb.getEntry(path)
                    if (entry == null || entry.remoteId != null || !entry.isHydrated) return@launch // gone or uploaded
                    if (uploadSlots.containsKey(path) || !replayable(path)) return@launch
                    if (replaceReserves(path)) return@launch // a replace still owes this name
                    if (refusedEarlier(path, mount.resolveCachePath(path)) != null) return@launch // refused meanwhile
                    launchSerializedUpload(path, mount.resolveCachePath(path), lateReplayHandleOf(path, snapshot, fallbackId), baseEtag = null)
                }
                continue
            }
            launchSerializedUpload(path, cachePath, replayHandleOf(path, "engine-replay-${queued + 1}"), baseEtag = null)
            queued++
        }
        // Dirty overwrites: a row that reached the cloud and whose cache copy no longer matches the baseline. In a mount
        // profile the copy is the only local file, so nothing else would send the edit. Failed and refused rows follow
        // the rules of the pending loop. The candidates come from one walk of the cache, not from the rows: probing a
        // path per uploaded row took minutes per start on a large profile.
        var dirty = 0
        var dirtyDeferred = 0
        for (file in cacheFileCandidates()) {
            coroutineContext.ensureActive() // as in the pending loop
            // A case-only drift of the file's spelling still finds its row on a case-insensitive volume.
            val entry = stateDb.getEntry(file.path) ?: stateDb.getEntryCaseInsensitive(file.path) ?: continue
            val path = entry.path
            // Alive file rows with a remote id, hydrated or carrying editBase. A `local:` row reads as a null id and is
            // the pending loop's.
            if (!isDirtyReplayCandidate(entry)) continue
            if (uploadSlots.containsKey(path)) continue
            if (path in reservedByReplace) continue // a replace still owes this name
            val cachePath = cacheCopy(pass, path) ?: continue
            val stamp = refusalStamp(cachePath) ?: continue
            if (entry.editBase == null) {
                val baselineMtime = entry.localMtime ?: continue
                val baselineSize = entry.localSize ?: continue
                if (stamp == "$baselineMtime|$baselineSize") continue // clean: the cache copy is the baseline
            }
            if (refusedEarlier(path, cachePath) != null) { refused++; continue }
            if (failedReplayDelayMs > 0 && entry.lastErrorAt != null) {
                dirtyDeferred++
                val fallbackId = "engine-dirty-late-$dirtyDeferred"
                val snapshot = recordedHandleOf(path)
                recoveryUploadScope.launch {
                    delay(failedReplayDelayMs)
                    val now = stateDb.getEntry(path) ?: return@launch
                    if (!isDirtyReplayCandidate(now)) return@launch
                    if (uploadSlots.containsKey(path) || !replayable(path)) return@launch
                    if (replaceReserves(path)) return@launch // a replace still owes this name
                    val cp = mount.resolveCachePath(path)
                    if (refusedEarlier(path, cp) != null) return@launch
                    launchDirtyReplay(now, cp, lateReplayHandleOf(path, snapshot, fallbackId))
                }
                continue
            }
            if (launchDirtyReplay(entry, cachePath, replayHandleOf(path, "engine-dirty-${dirty + 1}"))) dirty++
        }
        if (deferred > 0) {
            log.info(
                "replay of {} upload(s) whose last attempt failed deferred by {} s (#493)",
                deferred,
                failedReplayDelayMs / 1000,
            )
        }
        if (refused > 0) log.info("not replaying {} upload(s) the provider refused for their current content (#493)", refused)
        if (dirty > 0) log.info("replayed {} dirty overwrite(s) the daemon missed before it stopped (#605)", dirty)
        if (dirtyDeferred > 0) log.info("replay of {} dirty overwrite(s) whose last attempt failed deferred by {} s (#493)", dirtyDeferred, failedReplayDelayMs / 1000)
        return queued + dirty
    }

    // See the loop above for what qualifies.
    internal fun isDirtyReplayCandidate(entry: org.krost.unidrive.sync.model.SyncEntry): Boolean =
        !entry.isFolder && entry.remoteId != null && (entry.isHydrated || entry.editBase != null)

    /**
     * Queues the replay of a dirty overwrite from [SyncEntry.editBase], the version the edit started from. The row's
     * current token is no substitute: a poll moves it to another device's write, which the edit would then overwrite;
     * only a row without editBase offers it. If the cloud has moved on, nothing is sent: the cache keeps the marked
     * edit (no read downloads over it, no reap drops it) and the conflict is reported. Returns whether an upload was
     * queued.
     */
    internal suspend fun launchDirtyReplay(
        entry: org.krost.unidrive.sync.model.SyncEntry,
        cachePath: Path,
        handleId: String,
        presetTx: TransferHandle? = null,
    ): Boolean {
        val path = entry.path
        val base = entry.editBase
        val current = entry.writeToken
        if (!base.isNullOrEmpty() && current != null && !entry.isBasedOn(base)) {
            runCatching { stateDb.markUploadFailed(path, java.time.Instant.now()) }
            forgetClientHandle(path, handleId)
            stampingEvents.emit(HydrationEvent.Failed(path, HydrationError.Conflict, retryScheduled = false))
            stampingEvents.emit(
                HydrationEvent.Completed(
                    path = path,
                    handleId = handleId,
                    direction = HydrationEvent.Completed.Direction.UPLOAD,
                    ok = false,
                    error = HydrationError.Conflict,
                ),
            )
            log.warn("replay of {} not sent: the cloud copy changed after the edit began; the edit stays in the cache", LogPath.of(path))
            log.debug("replay of {} not sent: the cloud copy changed after the edit began; the edit stays in the cache", path)
            presetTx?.finish(TransferResult.FAILED, errorClass = "conflict", attempted = false)
            return false
        }
        launchSerializedUpload(path, cachePath, handleId, baseEtag = if (base == null) current else base.ifEmpty { null }, presetTx = presetTx)
        return true
    }

    /**
     * The candidates of the dirty-overwrite scan: the cache's files, ordered by path so the replay and its handles are
     * deterministic.
     */
    private suspend fun cacheFileCandidates(): List<CacheFile> {
        val job = coroutineContext[Job]
        return listCacheFiles { job?.ensureActive() }.sortedBy { it.path }
    }

    // Keep-local names, the read-only trash and paths outside the scope.
    private fun skipsReplay(path: String): Boolean = mount.keepsLocal(path)

    // The rows awaiting upload, split by [PendingUploads.split], the one definition behind `uploads.pending`, the
    // `auth.logout` gate and the drop of dead rows. A row is gone only while the cache folder itself exists, so a moved
    // or wiped cache never reads as "every file is gone".
    private val localCopyVerdicts = PendingUploads.LocalCopyVerdicts() // kept across snapshots: the queue is long and mostly unchanged

    fun pendingUploadSplit(): PendingUploads.Split {
        val hasCopy = mount.pendingLocalCopyCheck(localCopyVerdicts)
        return stateDb.pendingUploadSplit(::skipsReplay, hasCopy)
    }

    // A `local:` row whose cache file is gone can never upload, so it is dropped; never a row with a remote id. A path
    // being uploaded is left to that upload.
    private fun dropGonePendingRows() {
        // A row a still-owed rename names is not gone: its copy may sit at the other end.
        val gone = pendingUploadSplit().gone.filter { row ->
            !uploadSlots.containsKey(row.path) && renames.owedByOldPath.values.none { intent -> intent.names(row.path) }
        }
        if (gone.isEmpty()) return
        val dropped = gone.filter { stateDb.deleteLocalPendingRow(it.path) }
        if (dropped.isEmpty()) return
        LogPath.info(log,
            "dropped {} pending upload row(s) whose file is gone, e.g. {}",
            dropped.size,
            LogPath.hashedList(dropped.take(PendingUploads.DETAIL_PATHS_CAP).map { it.path }),
        )
    }

    /**
     * The cache copy of [path] through [pass], or null when the replay skips the row: keep-local, out of scope, a name
     * the platform rejects (warned) or no copy.
     */
    private fun cacheCopy(pass: CachePaths.Pass, path: String): Path? {
        if (skipsReplay(path)) return null
        replayProbeCheckpoint()
        val cachePath =
            try {
                pass.resolveInside(path)
            } catch (_: SecurityException) {
                log.warn("#526: not replaying pending upload with an invalid local name: {}", LogPath.of(path))
                log.debug("#526: not replaying pending upload with an invalid local name: {}", path)
                return null
            } catch (_: InvalidPathException) {
                log.warn("#526: not replaying pending upload with an invalid local name: {}", LogPath.of(path))
                log.debug("#526: not replaying pending upload with an invalid local name: {}", path)
                return null
            }
        return if (Files.exists(cachePath)) cachePath else null
    }

    // For deferred replays, which run after the pass.
    internal fun replayable(path: String): Boolean =
        cacheCopy(CachePaths.Pass(mount.hydrationCacheDir()), path) != null

    // Retry rounds per path since its last success or client submission.
    internal val exhaustedRounds = ConcurrentHashMap<String, Int>()

    // The round timers and the `history.retry` admission.
    internal val historyRetries = HistoryRetryRounds(this)
    internal val parentBackOffers = ParentBackOffers(this)

    /**
     * Offers an upload that used all [maxUploadAttempts] again after the next of [exhaustedRetryDelaysMs], so a long
     * outage does not cost a restart per file. A round is a new submission, made only if the row still waits, nothing
     * else uploads the path, the copy exists and these bytes were not refused; a dirty overwrite passes the replay's
     * cloud-version check.
     */
    private fun offerExhaustedUploadAgain(failedPath: String) {
        val round = exhaustedRounds.merge(failedPath, 1, Int::plus) ?: return
        val waitMs = exhaustedRetryDelaysMs.getOrNull(round - 1)
        if (waitMs == null) {
            if (exhaustedRetryDelaysMs.isNotEmpty()) {
                log.warn("upload of {} failed in {} rounds; only a daemon restart offers it again", LogPath.of(failedPath), round - 1)
                log.debug("upload of {} failed in {} rounds; only a daemon restart offers it again", failedPath, round - 1)
            }
            return
        }
        LogPath.info(log, "upload of {} is offered again in {} s (round {} of {})", LogPath.hashed(failedPath), waitMs / 1000, round, exhaustedRetryDelaysMs.size)
        historyRetries.scheduleRound(failedPath, waitMs, round)
    }

    // A resume offers again every never-uploaded file whose last upload failed (a ladder that ran out while paused);
    // refused bytes stay held back.
    private suspend fun offerFailedPendingUploadsAgain() {
        for (row in pendingUploadSplit().waiting) {
            if (row.lastErrorAt == null || uploadSlots.containsKey(row.path) || !replayable(row.path)) continue
            val cachePath = mount.resolveCachePath(row.path)
            if (refusedEarlier(row.path, cachePath) == null) launchSerializedUpload(row.path, cachePath, "engine-resume-retry", baseEtag = null)
        }
    }

    // See [HistoryRetryRounds].
    override fun retryUpload(path: String, payloadOperationId: String, requestId: String) = historyRetries.retryUpload(path, payloadOperationId, requestId)

    // See [UploadRefusals].
    private fun refusalError(e: org.krost.unidrive.PermanentUploadFailureException): HydrationError = refusals.errorOf(e)

    // HTTP 402 from any provider is the plan's refusal: the same bytes are refused until the plan changes. A typed
    // space refusal is deferred under its own token ([spaceDeferralOf]).
    private fun planLimitOf(e: org.krost.unidrive.ProviderException): Exception =
        spaceDeferralOf(e) ?: if (e.httpStatus == HTTP_PAYMENT_REQUIRED && e !is org.krost.unidrive.PermanentUploadFailureException) {
            org.krost.unidrive.PlanLimitException(e.message ?: "upload refused by the plan (402)", cause = e, requestId = e.requestId)
        } else {
            e
        }

    // After a parent_gone refusal the mount confirms by id that the folder is gone and only then tombstones its subtree,
    // keeping the refused row and unsent edits. In the background: the refusal must not wait for it.
    private fun tombstoneIfGone(refusal: HydrationError, refusedPath: String) {
        val folder = (refusal as? HydrationError.ParentGone)?.parent ?: return
        recoveryUploadScope.launch {
            try {
                mount.tombstoneFolderIfGone(folder, keep = setOf(refusedPath))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.warn("#580: the folder {} gone in the cloud was not reconciled: {}", LogPath.of(folder), e.javaClass.simpleName)
                log.debug("#580: the folder {} gone in the cloud was not reconciled: {}", folder, e.message ?: e.javaClass.simpleName)
            }
        }
    }

    private fun refusalStamp(cachePath: Path): String? = refusals.stampOf(cachePath)

    internal fun refusedEarlier(path: String, cachePath: Path, userRetry: Boolean = false): String? =
        refusals.earlier(path, cachePath, userRetry) ?: if (userRetry) null else refusals.createRefused(path, cachePath)

    override suspend fun cancelUpload(path: String): Boolean {
        val slot = uploadSlots[path] ?: return false
        // So a finished worker cannot make the reply claim an abort.
        slot.jobs.removeIf { it.isCompleted }
        var aborted = false
        for (job in slot.jobs) {
            if (!job.isCompleted) {
                job.cancel()
                aborted = true
            }
        }
        return aborted
    }

    override suspend fun closeHandle(connectionId: String, handleId: String) {
        afterClose(handles.close(connectionId, handleId, ownReadOnly = false))
    }

    override suspend fun closeReadHandle(connectionId: String, handleId: String) {
        afterClose(handles.close(connectionId, handleId, ownReadOnly = true))
    }

    private suspend fun afterClose(path: String?) {
        path?.let {
            accountCacheFileOnDisk(it)
            if (!handles.isOpen(it)) stagedWrites.forgetPublished(it)
            if (cacheReclaims) reclaimOnLastClose(it)
            releasedCopies.release(it)
            deletedOpen.closed(it)
        }
        requestEviction()
    }

    /**
     * Without a budget pass, drops a clean copy when its last handle closes and this layer reclaims. Kept: a copy that
     * is [inUse], pinned or dirty ([MountEngine.cacheDisposition]); the engine re-classifies under the hydration lock.
     */
    private suspend fun reclaimOnLastClose(path: String) {
        if (inUse(path)) return
        val row = stateDb.getEntry(path)?.takeUnless { it.isPinned } ?: return // no row is protected, and so is a pinned one
        // No content hash here; the locked re-check proves the bytes, once.
        if (mount.cacheDisposition(path, row, proveBytes = false) != CacheDisposition.DISPOSABLE) return
        // emit, not tryEmit: a full buffer would drop the event.
        val bytes = mount.evictCacheCopy(path, { !inUse(path) }) { stampingEvents.emit(HydrationEvent.Dehydrated(it)) }
        if (bytes == null) return
        forgetCacheFile(path)
        if (cacheMaxBytes < 0) cloudOnlyEpoch.incrementAndGet()
    }

    private val releasedCopies =
        ReleasedCopies(cacheMaxBytes < 0, evictionDelayMs, recoveryUploadScope, evictionMutex, log, { clock() }, ::graceEndsAt, ::reclaimOnLastClose)

    // ── cache budget ───────────────────────────────────────────────────────────────────────

    /** What one [evictCache] pass found and did. */
    data class CacheEvictionReport(
        val budgetBytes: Long,
        val bytesBefore: Long,
        val bytesAfter: Long,
        val evictedFiles: Int,
    )

    // One pass per burst of triggers, [evictionDelayMs] after the first.
    private fun requestEviction() {
        if (!cacheReclaims) return
        if (!evictionRequested.compareAndSet(false, true)) return
        recoveryUploadScope.launch {
            try {
                if (evictionDelayMs > 0) delay(evictionDelayMs)
                // Re-armed before the walk, so a trigger during it schedules another pass.
                evictionRequested.set(false)
                evictCacheIfDue()
            } catch (_: Exception) {
                // A failed pass leaves the cache over budget until the next trigger.
            } finally {
                evictionRequested.set(false)
            }
        }
    }

    /**
     * The triggered pass: at most one per [evictionMinIntervalMs] (a trigger inside it is dropped), and only when the
     * accounted cache is over a budget or the last walk is older than [EVICTION_RECONCILE_INTERVAL_MS] (without a
     * content cache the only reason). [evictCache] always walks.
     */
    private suspend fun evictCacheIfDue(): CacheEvictionReport? =
        evictionMutex.withLock {
            val sinceLastWalk = msSinceLastWalk()
            if (sinceLastWalk < evictionMinIntervalMs) return@withLock null
            if ((cacheMaxBytes < 0 || cacheBytes.get() <= cacheMaxBytes) && sinceLastWalk < EVICTION_RECONCILE_INTERVAL_MS) return@withLock null
            walkAndEvictLocked()
        }

    // Long.MAX_VALUE before the first walk: the accounting cannot be trusted, so the first trigger walks.
    private fun msSinceLastWalk(): Long {
        val last = lastWalkAtMs.get()
        return if (last == 0L) Long.MAX_VALUE else clock() - last
    }

    /**
     * Daemon start: removes staging temps older than an hour and brings the cache under its budget.
     */
    suspend fun sweepCache(): CacheEvictionReport {
        val job = coroutineContext[Job]
        val dir = mount.hydrationCacheDir()
        if (Files.isDirectory(dir)) {
            org.krost.unidrive.engine.StalePartialSweep.sweep(dir) { stateDb.getEntryByRemoteId(it) != null }
            val cutoff = System.currentTimeMillis() - STALE_TEMP_AGE_MS
            try {
                Files.walk(dir).use { stream ->
                    val paths = stream.iterator()
                    while (paths.hasNext()) {
                        job?.ensureActive()
                        val path = paths.next()
                        cacheScanCheckpoint()
                        if (!Files.isRegularFile(path) || !isStagingTemp(path.fileName.toString())) continue
                        val stale = runCatching { Files.getLastModifiedTime(path).toMillis() < cutoff }.getOrDefault(false)
                        if (stale && !namedByRow(dir, path)) runCatching { Files.deleteIfExists(path) }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                // Best effort.
            }
        }
        return evictCache()
    }

    // Only the exact staging shape (`<name>.hydrating-<uuid>` or `.ud-<hex>.hydrating-<uuid>`): a user's
    // `report.hydrating-v2.docx` is not one.
    private fun isStagingTemp(name: String): Boolean =
        STAGING_DOWNLOAD_SUFFIX.containsMatchIn(name) || (name.startsWith(".ud-serve-") && name.endsWith(".tmp"))

    // A file a row names as its cache copy may be the only copy, whatever its name; a failed lookup counts as named.
    private fun namedByRow(cacheDir: Path, file: Path): Boolean {
        val logical = engineKey(cacheDir.relativize(file))
        return runCatching { stateDb.getEntry(logical) ?: stateDb.getEntryCaseInsensitive(logical) }.map { it != null }.getOrDefault(true)
    }

    /** Bytes of every regular file in the cache directory. */
    fun cacheSizeBytes(): Long = listCacheFiles().sumOf { it.size } + stagedWrites.stagedBytes()

    private class CacheFile(val path: String, val file: Path, val size: Long, val lastUsed: Long)

    private fun listCacheFiles(checkCancelled: () -> Unit = {}): List<CacheFile> {
        cacheWalkCount.incrementAndGet()
        val dir = mount.hydrationCacheDir()
        if (!Files.isDirectory(dir)) return emptyList()
        val result = mutableListOf<CacheFile>()
        try {
            Files.walk(dir).use { stream ->
                val paths = stream.iterator()
                while (paths.hasNext()) {
                    checkCancelled()
                    val f = paths.next()
                    try {
                        // One stat per entry answers type, size and both timestamps.
                        val attrs = Files.readAttributes(f, java.nio.file.attribute.BasicFileAttributes::class.java)
                        if (!attrs.isRegularFile) continue
                        val path = engineKey(dir.relativize(f))
                        val fileTime = maxOf(attrs.lastModifiedTime().toMillis(), attrs.lastAccessTime().toMillis())
                        result += CacheFile(path, f, attrs.size(), lastAccess[path] ?: fileTime)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: Exception) {
                        // A disappearing or unreadable file is skipped.
                    }
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            // Best-effort accounting when the directory cannot be read.
        }
        return result
    }

    // Keyed by path, so accounting a file twice does not count it twice.
    private fun accountCacheFile(path: String, size: Long) {
        accountedBytes.compute(path) { _, previous ->
            if (previous == null || previous != size) cacheBytes.addAndGet(size - (previous ?: 0L))
            size
        }
    }

    internal fun forgetCacheFile(path: String) {
        lastAccess.remove(path)
        accountedBytes.compute(path) { _, previous ->
            if (previous != null) cacheBytes.addAndGet(-previous)
            null
        }
    }

    // Accounts the file as it is on disk; a missing one is left to the delete site and the next walk.
    private fun accountCacheFileOnDisk(path: String) {
        val size = runCatching { Files.size(mount.resolveCachePath(path)) }.getOrNull() ?: return
        accountCacheFile(path, size)
    }

    // The whole cached tree goes with a folder.
    private fun forgetCachePrefix(path: String) {
        val prefix = if (path.isEmpty() || path == "/") "/" else "$path/"
        for (key in accountedBytes.keys) {
            if (key == path || key.startsWith(prefix)) forgetCacheFile(key)
        }
        lastAccess.keys.removeIf { it == path || it.startsWith(prefix) }
    }

    // A rename moves the same bytes.
    private fun moveCacheAccounting(oldPath: String, newPath: String) {
        lastAccess.remove(oldPath)?.let { lastAccess[newPath] = it }
        releasedCopies.move(oldPath, newPath)
        val bytes = accountedBytes.remove(oldPath) ?: return
        cacheBytes.addAndGet(-bytes)
        accountCacheFile(newPath, bytes)
    }

    private fun graceEndsAt(path: String): Long = lastAccess[path]?.plus(cacheAccessGraceMs) ?: Long.MIN_VALUE

    // The checks only this layer can make: an open handle, an upload, a download someone waits for, the access grace.
    private fun inUse(path: String): Boolean =
        handles.isOpen(path) ||
            uploadSlots.containsKey(path) ||
            downloads.waiterCount(path) > 0 ||
            graceEndsAt(path) > clock()

    /**
     * Brings the cache under [cacheMaxBytes], LRU first (a negative value drops every disposable copy). Evicts only
     * copies [MountEngine.cacheDisposition] clears and that are not [inUse]; pinned, dirty, failed, and unrowed files
     * stay, so the cache can remain over budget.
     */
    suspend fun evictCache(): CacheEvictionReport = evictionMutex.withLock { walkAndEvictLocked() }

    private suspend fun walkAndEvictLocked(): CacheEvictionReport = walkAndEvictPass().also { cloudOnlyEpoch.incrementAndGet() }

    private suspend fun walkAndEvictPass(): CacheEvictionReport {
        val job = coroutineContext[Job]
        val files = listCacheFiles { job?.ensureActive() }
        val before = files.sumOf { it.size } + stagedWrites.stagedBytes()
        var total = before
        val evicted = HashSet<String>()
        if (cacheReclaims && before > cacheMaxBytes) {
            val candidates = files.sortedBy { it.lastUsed }
            var index = 0
            while (total > cacheMaxBytes && index < candidates.size) {
                coroutineContext.ensureActive()
                val upTo = minOf(index + EVICTION_DISPOSITION_BATCH, candidates.size)
                val batch = candidates.subList(index, upTo).filterNot { inUse(it.path) }
                index = upTo
                if (batch.isEmpty()) continue
                val batchPaths = batch.map { it.path }
                onDispositionBatch(batchPaths.size)
                val rows = stateDb.getEntriesByPaths(batchPaths)
                total -= evictDisposable(batch, rows, total - cacheMaxBytes, evicted)
            }
        }
        lastWalkAtMs.set(clock())
        reconcileAccounting(files, evicted)
        cacheSeeded = true // only now does the running total vouch for the cache
        return CacheEvictionReport(cacheMaxBytes, before, total, evicted.size)
    }

    // Evicts one batch until [needed] bytes are freed. The batch's rows may be stale: [MountEngine.evictCacheCopy]
    // re-classifies under the path's hydration lock before deleting.
    private suspend fun evictDisposable(
        batch: List<CacheFile>,
        rows: Map<String, org.krost.unidrive.sync.model.SyncEntry>,
        needed: Long,
        evicted: MutableSet<String>,
    ): Long {
        var freed = 0L
        for (f in batch) {
            coroutineContext.ensureActive()
            if (freed >= needed) break
            // Checked again: a client may have opened or edited the copy during the pass.
            if (inUse(f.path)) continue
            if (rows[f.path]?.isPinned == true) continue // a pinned row's copy is never dropped
            if (mount.cacheDisposition(f.path, rows[f.path], proveBytes = false) != CacheDisposition.DISPOSABLE) continue
            // emit, not tryEmit, as in reclaimOnLastClose.
            val bytes = mount.evictCacheCopy(f.path, { !inUse(f.path) }) { stampingEvents.emit(HydrationEvent.Dehydrated(it)) }
            if (bytes == null) continue
            freed += bytes
            evicted += f.path
        }
        return freed
    }

    // The accounting becomes what the walk saw minus the evictions; a path it did not see is decided by the file itself
    // (the reap and users delete copies outside this layer).
    private fun reconcileAccounting(
        walked: List<CacheFile>,
        evicted: Set<String>,
    ) {
        val seen = HashSet<String>(walked.size * 2)
        for (f in walked) {
            seen += f.path
            if (f.path in evicted) forgetCacheFile(f.path) else accountCacheFile(f.path, f.size)
        }
        for (path in accountedBytes.keys) {
            if (path in seen || path == STAGED_BYTES_KEY) continue
            val stillThere = runCatching { Files.exists(mount.resolveCachePath(path)) }.getOrDefault(false)
            if (!stillThere) forgetCacheFile(path)
        }
        // A path with no copy leaves the access map once its grace window has passed.
        val now = clock()
        lastAccess.entries.removeIf { (path, at) -> path !in seen && now - at >= cacheAccessGraceMs }
        accountCacheFile(STAGED_BYTES_KEY, stagedWrites.stagedBytes()) // never evicted, but the budget counts them
    }

    // ── health numbers for daemon.status ───────────────────────────────────────────────────

    /**
     * Upload queue snapshot for `daemon.status.uploads`. [pending]: `local:` rows plus active dirty-overwrite slots
     * (excluding keep-local and out-of-scope). [inFlight]: subset holding a permit. [failed]: pending `local:` rows
     * with a failed attempt. [retrying]: subset in backoff (not [inFlight]); [nextTryAtMs] is null when 0.
     */
    data class UploadHealth(
        val pending: Int,
        val inFlight: Int,
        val failed: Int,
        val oldestPendingAgeMs: Long?,
        val blocked: BlockedUploads = BlockedUploads(),
        // When the snapshot was taken (epoch ms): a failing state.db keeps the last counts served, so a front-end needs it to tell fresh from frozen. Null when never read.
        val asOfMs: Long? = null,
        val retrying: Int = 0,
        val nextTryAtMs: Long? = null,
        val deferred: Int = 0, // pending uploads held back for space (local_space, remote_space), not failed
        val conflicts: Int = 0, // conflict copies made since this daemon started (not kept across a restart)
        val cloudOnly: Int = 0, // file rows not hydrated, not pending transfers
        val running: RunningUploads = RunningUploads(), // read live, not from the cached snapshot
        val parentGone: ParentGoneUploads = ParentGoneUploads(), // uploads refused because their cloud folder is gone, by top folder
    )

    /**
     * The uploads under way: [count] all of them, [items] the first [RUNNING_ITEMS_CAP] by start time, [more] the rest.
     * Paths are user data: authenticated local IPC only.
     */
    data class RunningUploads(
        val count: Int = 0,
        val items: List<RunningItem> = emptyList(),
    ) {
        val more: Int get() = count - items.size
    }

    /** [bytesTotal] is null while the provider has not said the size. */
    data class RunningItem(
        val path: String,
        val startedAtMs: Long,
        val bytesDone: Long,
        val bytesTotal: Long?,
    )

    private fun takeRunningUploads(): RunningUploads {
        val all =
            runningUploads.entries
                .map { (p, r) -> RunningItem(p, r.startedAtMs, r.done, r.total.takeIf { it > 0 }) }
                .sortedWith(compareBy({ it.startedAtMs }, { it.path }))
        return RunningUploads(all.size, all.take(RUNNING_ITEMS_CAP))
    }

    /**
     * Entries the drive refuses by name (`similar_name`) and everything below a refused folder (`blocked_by_parent`);
     * files with bytes are also in [UploadHealth.pending] and [UploadHealth.failed]. [count] all, [items] the first
     * [BLOCKED_ITEMS_CAP] by path, [more] the rest.
     */
    data class BlockedUploads(
        val count: Int = 0,
        val items: List<BlockedItem> = emptyList(),
    ) {
        val more: Int get() = count - items.size
    }

    /** [sibling] is set for `similar_name` when known, [parent] for `blocked_by_parent`. */
    data class BlockedItem(
        val path: String,
        val reason: String,
        val sibling: String?,
        val parent: String?,
    )

    private fun takeBlocked(): BlockedUploads = stateDb.blockedUploads(::skipsReplay)

    /** Test seam: reads of the upload queue from state.db into a snapshot. */
    internal val uploadSnapshotRebuilds = java.util.concurrent.atomic.AtomicInteger()

    private fun takeUploadSnapshot(reuseCloudOnly: Int? = null): UploadSnapshot {
        uploadSnapshotRebuilds.incrementAndGet()
        val pendingPaths = HashSet<String>()
        var failed = 0
        var deferred = 0
        var oldestSinceMs: Long? = null

        fun since(atMs: Long) {
            oldestSinceMs = oldestSinceMs?.let { minOf(it, atMs) } ?: atMs
        }
        for (row in pendingUploadSplit().waiting) {
            pendingPaths += PathNormalizer.nfc(row.path)
            if (row.lastErrorAt != null) failed++ else if (row.holdsSpaceDeferral()) deferred++
            since(row.lastSynced.toEpochMilli())
        }
        // Slots without such a row are dirty overwrites. A slot in retry backoff is read from memory.
        val retryAt = HashMap<String, Long>()
        for ((path, slot) in uploadSlots) {
            if (skipsReplay(path)) continue
            val norm = PathNormalizer.nfc(path)
            if (pendingPaths.add(norm)) since(slot.enqueuedAtMs)
            slot.retryAtMs?.let { retryAt.merge(norm, it) { a, b -> minOf(a, b) } }
        }
        return UploadSnapshot(
            pendingPaths.size, uploadsInFlight.get(), failed, oldestSinceMs, System.currentTimeMillis(), takeBlocked(),
            retryAt.size, retryAt.values.minOrNull(), deferred, conflictCopies.count, reuseCloudOnly ?: stateDb.cloudOnlyFiles(), stateDb.parentGoneUploads(skips = ::skipsReplay),
        )
    }

    /**
     * Reads state.db now and blocks while another thread holds it (an enumeration's save); daemon status uses
     * [uploadHealthSnapshot].
     *
     * @param nowMs the clock of the age (test seam).
     */
    fun uploadHealth(nowMs: Long = System.currentTimeMillis()): UploadHealth = takeUploadSnapshot().health(nowMs).copy(running = takeRunningUploads())

    // The reading behind daemon.status ([UploadSnapshotCache]).
    private val uploadSnapshot = UploadSnapshotCache(recoveryUploadScope, log, ::uploadInputs, ::takeUploadSnapshot)

    // Moves when the set of cloud-only files may have changed; the cache count follows it.
    private val cloudOnlyEpoch = java.util.concurrent.atomic.AtomicLong()

    private fun uploadInputs() =
        UploadInputs(
            stateDb.changeStamp(), mount.guard.ignoreGeneration, mount.guard.trackScope.hashCode(),
            cloudOnlyEpoch.get() to mount.enumerationTracker.snapshot().lastSuccessAtMs,
            uploadSlots.entries.sumOf { (p, s) -> java.util.Objects.hash(p, s.enqueuedAtMs, s.retryAtMs).toLong() },
            uploadsInFlight.get(), conflictCopies.count,
        )

    /**
     * The upload queue for `daemon.status`, without stalling behind an enumeration's save: the first reading is waited
     * for up to [waitMs], later ones briefly, then the previous one is served with its age carried to [nowMs]. Null
     * means never read, not "nothing pending".
     */
    suspend fun uploadHealthSnapshot(
        nowMs: Long = System.currentTimeMillis(),
        waitMs: Long = UPLOAD_SNAPSHOT_WAIT_MS,
    ): UploadHealth? = uploadSnapshot.current(waitMs)?.health(nowMs)?.copy(running = takeRunningUploads())

    /** [bytes]: the last walk's size (null until one ran); [budgetBytes]: null without a budget. */
    data class CacheHealth(val bytes: Long?, val budgetBytes: Long?, val stats: HydrationStatsSummary? = null)

    /** Never touches the file system; see [requestCacheMeasurement]. */
    fun cacheHealth(): CacheHealth = CacheHealth(if (cacheSeeded) cacheBytes.get() else null, cacheMaxBytes.takeIf { it > 0 }, stats?.summary)

    /**
     * Seeds the accounting with one off-thread walk, fire and forget, so a large cache never delays a reply.
     */
    fun requestCacheMeasurement() {
        if (cacheSeeded) return
        if (!cacheMeasuring.compareAndSet(false, true)) return
        recoveryUploadScope.launch {
            try {
                evictionMutex.withLock {
                    if (cacheSeeded) return@withLock
                    val files = withContext(Dispatchers.IO) { listCacheFiles() }
                    reconcileAccounting(files, emptySet())
                    lastWalkAtMs.set(clock())
                    cacheSeeded = true
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.debug("cache measurement failed: {}", e.message)
            } finally {
                cacheMeasuring.set(false)
            }
        }
    }

    // The engine's enumerate-reap asks this before evicting a cache file, so a queued edit's only copy is never reaped.
    fun hasUploadSlot(path: String): Boolean = uploadSlots.containsKey(path)

    /** For `daemon.status`; never asks the provider. */
    fun viewStatuses(): List<org.krost.unidrive.engine.ViewStatus> = views.status()

    override suspend fun hydrate(path: String): HydrateResult = hydrateFor(path, connectionId = null)

    override suspend fun hydrate(
        path: String,
        connectionId: String,
    ): HydrateResult = hydrateFor(path, connectionId)

    private suspend fun hydrateFor(
        path: String,
        connectionId: String?,
    ): HydrateResult =
        when (val target = views.readTarget(path)) {
            is HydrationViews.ReadTarget.Real -> stateDb.strictNameRefusal(target.path)?.let { HydrateResult.Failed(it) } ?: hydrateAt(target.path, connectionId)
            HydrationViews.ReadTarget.Missing -> HydrateResult.Failed(HydrationError.UnknownPath)
        }

    private suspend fun hydrateAt(
        path: String,
        connectionId: String?,
    ): HydrateResult {
        if (!resolvesInsideCache(path)) return HydrateResult.Failed(HydrationError.InvalidPath)
        if (renames.blocks(path)) return HydrateResult.Failed(HydrationError.Busy) // see openForReadAt
        touch(path)
        val entry = stateDb.getEntry(path)
        // A warm hydrate is answered here, like a warm read in openForReadAt.
        if (entry != null && runCatching { mount.servesFromLocalCopy(entry) }.getOrDefault(false)) {
            try {
                val bytes = java.nio.file.Files.size(mount.resolveCachePath(path))
                stampingEvents.emit(HydrationEvent.Hydrating(path))
                accountCacheFile(path, bytes)
                stampingEvents.emit(HydrationEvent.Hydrated(path, bytes, fetched = false))
                // A pin brings bytes in without a handle whose close would trigger the budget pass.
                releasedCopies.release(path)
                requestEviction()
                return HydrateResult.Ok
            } catch (_: java.io.IOException) {
                // The copy vanished between check and serve: the full path answers.
            }
        }
        val tx = history?.begin(TransferDirection.DOWNLOAD, path, bytesTotal = entry?.remoteSize?.takeIf { it > 0 })
        var served: TransferHandle? = null // as in openForReadAt
        return try {
            stampingEvents.emit(HydrationEvent.Hydrating(path))
            val hydrated =
                when (val outcome = awaitDownload(path, SharedDownloads.Waiter(connectionId, handleId = null), tx)) {
                    is SharedDownloads.Outcome.Done -> outcome.value.also { served = it.tx }.cache
                    SharedDownloads.Outcome.Cancelled -> {
                        stampingEvents.emit(HydrationEvent.Failed(path, HydrationError.Cancelled))
                        return HydrateResult.Failed(HydrationError.Cancelled)
                    }
                }
            val cachePath = hydrated.path
            val bytes = java.nio.file.Files.size(cachePath)
            served.endDownload(bytes)
            accountCacheFile(path, bytes)
            stampingEvents.emit(HydrationEvent.Hydrated(path, bytes, fetched = hydrated.fetched))
            if (hydrated.fetched) stats?.placement(path, HydrationStats.PLACED_BY_HYDRATE) // the verb's download placed the content
            // As above: a big pin set would run the cache over budget until an unrelated close.
            releasedCopies.release(path)
            requestEviction()
            HydrateResult.Ok
        } catch (e: CancellationException) {
            served.endDownloadFailed(e) // a cancellation, not a failed hydrate
            throw e
        } catch (e: Exception) {
            val err = downloadFailureOf(e, fallback = "hydrate failed")
            served.endDownloadFailed(e)
            stampingEvents.emit(HydrationEvent.Failed(path, err))
            HydrateResult.Failed(err)
        }
    }

    // A view alias waits under the real path, so it is resolved the same way here.
    override suspend fun cancelDownload(
        path: String,
        handleId: String?,
    ): Boolean =
        when (val target = views.readTarget(path)) {
            is HydrationViews.ReadTarget.Real -> downloads.cancel(target.path, handleId)
            HydrationViews.ReadTarget.Missing -> false
        }

    // Joins the running download of [path] or starts one. [tx] is used only when this caller starts it; the download
    // finishes it on failure or cancel, callers finish a success through [SharedRead.tx].
    private suspend fun awaitDownload(
        path: String,
        waiter: SharedDownloads.Waiter,
        tx: TransferHandle?,
    ): SharedDownloads.Outcome<SharedRead> =
        reportingDownloadProgress(mount, stampingEvents, downloadProgressIntervalMs, path, waiter.handleId) {
            downloads.await(path, waiter) {
                try {
                    // The fresh copy counts as used before the reader registers its handle.
                    SharedRead(mount.ensureHydratedReporting(path, tx), tx, path).also { touch(path) }
                } catch (e: Exception) {
                    tx.endDownloadFailed(e)
                    throw e
                }
            }
        }

    // A cancelled wait is not a failed download: no error on the row, and the handle ends with `cancelled`.
    private suspend fun cancelledRead(
        path: String,
        handleId: String,
    ): OpenResult {
        val error = HydrationError.Cancelled
        stampingEvents.emit(HydrationEvent.Failed(path, error))
        stampingEvents.emit(
            HydrationEvent.Completed(
                path = path,
                handleId = handleId,
                direction = HydrationEvent.Completed.Direction.DOWNLOAD,
                ok = false,
                error = error,
            ),
        )
        return OpenResult.Failed(error)
    }
    override suspend fun dehydrate(path: String): DehydrateResult =
        when (val target = views.readTarget(path)) {
            is HydrationViews.ReadTarget.Real -> dehydrateAt(target.path).also { cloudOnlyEpoch.incrementAndGet() }
            HydrationViews.ReadTarget.Missing -> DehydrateResult.Failed(HydrationError.UnknownPath)
        }

    private suspend fun dehydrateAt(path: String): DehydrateResult {
        if (!resolvesInsideCache(path)) return DehydrateResult.Failed(HydrationError.InvalidPath)
        if (renames.blocks(path)) return DehydrateResult.Busy // the copy has not followed its rename yet
        // Stat BEFORE vetting, so a write landing meanwhile no longer matches.
        val observed = runCatching { Transfers.statBeforeUpload(mount.resolveCachePath(path)) }.getOrNull()
        val observedKey = runCatching { fileKeyOf(mount.resolveCachePath(path)) }.getOrNull()
        val entry = stateDb.getEntry(path)
            ?: return DehydrateResult.Failed(HydrationError.UnknownPath)

        if (handles.isOpen(path)) return DehydrateResult.Busy

        // The handle is closed but the bytes may not have landed: deleting the cache then destroyed them everywhere.
        if (uploadSlots.containsKey(path)) return DehydrateResult.Busy

        // A download in flight has no handle yet (openForRead registers after it returns), so the open set does not see
        // it. The delete itself runs under the path's hydration lock.
        if (downloads.waiterCount(path) > 0) return DehydrateResult.Busy

        // A pending upload has no remote copy: the cache is the only one.
        if (entry.isPendingUpload) return DehydrateResult.Busy
        // So is an edit that failed to upload.
        if (entry.editBase != null) return DehydrateResult.Busy
        // So is an edit nothing noted (a copy changed while the daemon was stopped, or written after the last sync):
        // the rule of a recursive rmdir.
        if (holdsUnsyncedBytes(entry)) return DehydrateResult.Busy

        return try {
            val cachePath = mount.resolveCachePath(path)
            // The engine's locked delete: never mid-hydration, never another copy than the one vetted. Null means nothing
            // was deleted; the exists-check tells an already-gone copy (fine) from a refused or failed delete.
            val freed = mount.forceEvictCacheCopy(path, observed = observed, observedKey = observedKey)
            if (freed == null && Files.exists(cachePath)) {
                // The copy stays, so it must stay accounted, or the budget trigger could be skipped.
                val err = HydrationError.Generic("dehydrate failed")
                stampingEvents.emit(HydrationEvent.Failed(path, err))
                DehydrateResult.Failed(err)
            } else {
                // Deleted or already gone: nothing left to account.
                forgetCacheFile(path)
                stateDb.markUnhydrated(path)
                stampingEvents.emit(HydrationEvent.Dehydrated(path))
                DehydrateResult.Ok
            }
        } catch (e: Exception) {
            val err = HydrationError.Generic(e.message ?: "dehydrate failed")
            stampingEvents.emit(HydrationEvent.Failed(path, err))
            DehydrateResult.Failed(err)
        }
    }
    override suspend fun lastSynced(path: String): LastSyncedResult {
        val real =
            when (val target = views.readTarget(path)) {
                is HydrationViews.ReadTarget.Real -> target.path
                HydrationViews.ReadTarget.Missing -> return LastSyncedResult.Unknown("unknown_path")
            }
        val entry = stateDb.getEntry(real) ?: return LastSyncedResult.Unknown("unknown_path")
        return entry.replayWatermark()?.let { LastSyncedResult.Ok(it) } ?: LastSyncedResult.Unknown("no_mtime")
    }

    // A view path is read as the real row it refers to.
    override suspend fun matchesLocal(
        path: String,
        localPath: Path,
    ): MatchesLocalResult {
        val real =
            when (val target = views.readTarget(path)) {
                is HydrationViews.ReadTarget.Real -> target.path
                HydrationViews.ReadTarget.Missing -> return MatchesLocalResult.Unknown("unknown_path")
            }
        return mount.contentMatchesLocal(real, localPath)
    }

    override suspend fun list(prefix: String): ListResult = list(prefix, null)

    override suspend fun list(prefix: String, window: ListWindow?): ListResult {
        // "/" and "" both mean root; a trailing slash is ignored.
        val normalised = prefix.trimEnd('/').let { if (it == "") "" else it }
        return try {
            val entryOf = listEntryMaker()
            // A view path lists the view; the top level lists the views' roots too.
            views.listing(normalised, entryOf)?.let { return ListResult.Ok(it) }
            // A folder the first scan has not brought in is read from the provider.
            val rows =
                mount.listFolderLive(normalised)
                    ?: window?.let { stateDb.directChildrenPage(normalised, it.after, it.atMost) }
                    ?: stateDb.listDirectChildren(normalised)
            // Asked after the live listing.
            val coverage = mount.listingCoverage(normalised)
            ListResult.Ok(
                rows.map(entryOf) + (if (normalised.isEmpty()) views.rootEntries() else emptyList()),
                coverage.complete, coverage.listedAtMs,
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            ListResult.Failed(HydrationError.Generic(e.message ?: "list failed"))
        }
    }

    // The entry `list` answers, from the row alone: a row the first scan has not brought in is unknown_path.
    override suspend fun stat(path: String): StatResult =
        try {
            // A view path answers as the view lists it; the view's root and unlisted names are unknown_path.
            views.stat(path, ::statEntryOf, stateDb::getEntry)?.let { return StatResult.Ok(it) }
            val entry = stateDb.getEntry(path) ?: return StatResult.Unknown(HydrationError.UNKNOWN_PATH_TOKEN)
            StatResult.Ok(statEntryOf(entry))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            StatResult.Failed(HydrationError.Generic(e.message ?: "stat failed"))
        }

    override suspend fun viewPage(
        kind: String,
        offset: Int,
        limit: Int,
    ): ViewPageResult =
        try {
            views.page(kind, offset, limit, listEntryMaker()) ?: ViewPageResult.UnknownView
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            ViewPageResult.Failed(HydrationError.Generic(e.message ?: "view page failed"))
        }

    // One answer per id, in request order; the provider's by-id state decides, the rows only name the path (and decide
    // when the provider cannot answer by id). One provider failure fails the request: a partial answer could release
    // a hold the missing ids never proved.
    override suspend fun locate(remoteIds: List<String>): LocateResult =
        try {
            LocateResult.Ok(
                remoteIds.mapBounded(LOCATE_PARALLELISM) { id ->
                    val row = stateDb.getEntryByRemoteId(id)
                    when (val state = mount.itemStateById(id)) {
                        is ItemRemoteState.Live -> Located(id, LocatedItem.Listed(row?.path, state.isFolder ?: row?.isFolder))
                        is ItemRemoteState.Trashed -> Located(id, LocatedItem.Trashed(state.isFolder ?: row?.isFolder))
                        ItemRemoteState.NotFound, ItemRemoteState.Unknown ->
                            Located(
                                id,
                                if (row != null) LocatedItem.Listed(row.path, row.isFolder) else LocatedItem.Unknown,
                            )
                    }
                },
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            LocateResult.Failed(HydrationError.Generic(e.message ?: "locate failed"))
        }

    // Blocked rows are read once; pending rows' copies are stated through one containment pass.
    private fun listEntryMaker(): (org.krost.unidrive.sync.model.SyncEntry) -> ListResult.Entry {
        val cachePass by lazy(LazyThreadSafetyMode.NONE) { CachePaths.Pass(mount.hydrationCacheDir()) }
        val blockedRows = stateDb.blockedRows()
        val blockedByPath = blockedRows.associate { PathNormalizer.nfc(it.path) to it.block.reason }
        val blockedFolders = blockedRows.filter { it.isFolder }.map { it.path.trimEnd('/') + "/" }
        return { e ->
            entryOf(
                e,
                blockedByPath[PathNormalizer.nfc(e.path)]
                    ?: BLOCKED_BY_PARENT.takeIf { e.remoteId == null && blockedFolders.any { f -> e.path.startsWith(f) } },
                cachePass,
            )
        }
    }

    // Point lookups for this row alone (own name block or nearest blocked ancestor), not the listing's bulk read.
    internal fun statEntryOf(e: org.krost.unidrive.sync.model.SyncEntry): ListResult.Entry =
        entryOf(
            e,
            stateDb.nameBlock(e.path)?.reason
                ?: BLOCKED_BY_PARENT.takeIf { e.remoteId == null && stateDb.blockedAncestor(e.path) != null },
        )

    // The one field mapping of `list` and `stat`.
    private fun entryOf(
        e: org.krost.unidrive.sync.model.SyncEntry,
        blocked: String?,
        pass: CachePaths.Pass? = null,
    ): ListResult.Entry {
        // Never a negative size (an i32 overflow): strict u64 parsers fail the whole directory listing.
        // While an upload is pending the cache file is the only copy and its size is the one that is sent; the row often
        // still records 0, which reads as data loss and invites a delete ([reportedSize]).
        val pendingUpload = e.remoteId == null || uploadSlots.containsKey(e.path)
        val size = reportedSize(e, pendingUpload, pass)
        return ListResult.Entry(
            path = e.path,
            size = size,
            // A clean cloud-backed file lists its cloud mtime, not its cache copy's download time.
            mtimeEpochMillis = e.remoteModified?.takeIf { e.remoteId != null && e.editBase == null && !pendingUpload }?.toEpochMilli()
                ?: e.localMtime ?: e.lastSynced.toEpochMilli(),
            isHydrated = e.isHydrated,
            isFolder = e.isFolder,
            remoteModifiedEpochMillis = e.remoteModified?.toEpochMilli(),
            remoteId = e.remoteId,
            // The client hands it back as the base etag of an edit.
            etag = e.writeToken,
            // A folder has no bytes to name.
            contentId = e.remoteContentId.takeUnless { e.isFolder },
            // A `local:` remote id reads as null (never uploaded). Broader than SyncEntry.isPendingUpload on purpose: an
            // edit of an uploaded file is pending while its upload slot lives. last_error_at marks a failed attempt.
            pendingUpload = pendingUpload,
            hasError = e.lastErrorAt != null,
            excluded = mount.isExcludedPath(e.path, e.isFolder),
            readOnly = mount.isReadOnlyPath(e.path),
            trashRoot = mount.isTrashRoot(e.path),
            backupsRoot = mount.isBackupsRoot(e.path),
            blocked = blocked, changedBy = e.changedBy, changedAtMs = e.changedAtMs, // absent while no change is known
        )
    }

    /**
     * The recorded size, except for a pending upload whose cache file holds the bytes; the recorded one on any stat
     * failure, so one unresolvable name never fails a listing. A failed edit or a truncate leaves the row's size stale,
     * so the copy is always stated; [pass] states a folder's rows through one containment walk.
     */
    private fun reportedSize(
        e: org.krost.unidrive.sync.model.SyncEntry,
        pendingUpload: Boolean,
        pass: CachePaths.Pass?,
    ): Long {
        val recorded = (if (e.isHydrated) (e.localSize ?: e.remoteSize) else e.remoteSize).coerceAtLeast(0L)
        if (!pendingUpload || e.isFolder) return recorded
        return runCatching {
            (if (pass != null) pass.sizeOf(e.path) else Files.size(mount.resolveCachePath(e.path))).coerceAtLeast(0L)
        }.getOrDefault(recorded)
    }

    // One run per path; a second caller waits for the first's answer.
    private val mkdirFlights = java.util.concurrent.ConcurrentHashMap<String, kotlinx.coroutines.CompletableDeferred<MkdirResult>>()

    override suspend fun mkdirParents(path: String): MkdirResult {
        val key = path.trimEnd('/').let { if (it == "") "/" else it }
        if (key == "/") return MkdirResult.Existed
        val mine = kotlinx.coroutines.CompletableDeferred<MkdirResult>()
        mkdirFlights.putIfAbsent(key, mine)?.let { return it.await() }
        try {
            val result = makeFolderChain(key)
            mine.complete(result)
            return result
        } catch (e: CancellationException) {
            // Waiters do not share this caller's cancellation.
            mine.complete(MkdirResult.Failed(HydrationError.Cancelled))
            throw e
        } catch (e: Exception) {
            mine.complete(MkdirResult.Failed(HydrationError.Generic(e.message ?: "mkdir failed")))
            throw e
        } finally {
            mkdirFlights.remove(key, mine)
        }
    }

    // Parents first, each through its own run, then [key].
    private suspend fun makeFolderChain(key: String): MkdirResult {
        val parent = key.substringBeforeLast('/').ifEmpty { "/" }
        when (val above = mkdirParents(parent)) {
            MkdirResult.Ok, MkdirResult.Existed -> Unit
            is MkdirResult.Failed -> return above
            MkdirResult.ParentNotFound -> return above
        }
        val row = stateDb.getEntry(key)
        if (row != null && row.status == org.krost.unidrive.sync.model.EntryStatus.EXISTS) {
            return if (row.isFolder) MkdirResult.Existed else MkdirResult.Failed(HydrationError.PathIsFile)
        }
        return mkdir(key)
    }

    override suspend fun mkdir(path: String): MkdirResult = recordingMkdir(path) { makeFolder(path) }

    private suspend fun makeFolder(path: String): MkdirResult {
        val normalised = path.trimEnd('/').let { if (it == "") "/" else it }
        providerRefusal(normalised)?.let { return MkdirResult.Failed(it) }
        if (refusedNewName(normalised)) return MkdirResult.Failed(HydrationError.InvalidPath)
        // A folder outside sync_path would land in the cloud and never show. Read-only is checked first: the trash lies
        // outside too and must answer read_only.
        if (mount.isReadOnlyPath(normalised)) return MkdirResult.Failed(HydrationError.ReadOnly)
        if (mount.isOutOfScope(normalised)) return MkdirResult.Failed(HydrationError.OutOfScope)
        // An excluded folder is made locally only, never in the cloud.
        if (mount.isExcludedPath(normalised, isDir = true)) {
            mount.recordLocalOnlyFolder(normalised)
            stampingEvents.emit(HydrationEvent.Skipped(normalised))
            return MkdirResult.Ok
        }
        return runCatching {
            stampingEvents.emit(HydrationEvent.Hydrating(normalised))
            createFolderRetryingTransient(normalised)
            stampingEvents.emit(HydrationEvent.Hydrated(normalised, bytes = 0L, fetched = true))
            MkdirResult.Ok
        }.getOrElse { e ->
            // A cancelled caller is not a failed request.
            if (e is CancellationException) throw e
            // A folder refused by name, or below one, is accepted locally and reported blocked so the client can fill it.
            val blockedBy: HydrationError? =
                when (e) {
                    is org.krost.unidrive.NameRefusedException -> HydrationError.NameRefused(e.reason, e.sibling)
                    is BlockedByParentException -> HydrationError.BlockedByParent(e.parent)
                    else -> null
                }
            if (blockedBy != null) {
                mount.recordBlockedFolder(
                    normalised,
                    (e as? org.krost.unidrive.NameRefusedException)?.reason ?: BLOCKED_BY_PARENT,
                    (e as? org.krost.unidrive.NameRefusedException)?.sibling,
                )
                stampingEvents.emit(HydrationEvent.Failed(normalised, blockedBy, retryScheduled = false))
                log.warn("mkdir of {} refused by the drive by its name, kept locally and blocked: {}", LogPath.of(normalised), blockedBy.javaClass.simpleName)
                log.debug("mkdir of {} refused by the drive by its name, kept locally and blocked: {}", normalised, blockedBy.message)
                return@getOrElse MkdirResult.Ok
            }
            val msg = e.message ?: ""
            // The provider's typed answer classifies, not the message text (a OneDrive body quotes names).
            when {
                RemoteErrors.isNotFound(e) -> {
                    stampingEvents.emit(HydrationEvent.Failed(normalised, HydrationError.Generic(msg)))
                    MkdirResult.ParentNotFound
                }
                // 409 is "name taken": the folder exists in the cloud, adopt it. A file holding the name is path_is_file;
                // a probe that cannot prove a folder leaves the provider's answer.
                isProviderConflict(e) -> when (mount.existingFolderAt(normalised)) {
                    is ExistingFolder.Adopted -> {
                        stampingEvents.emit(HydrationEvent.Hydrated(normalised, bytes = 0L, fetched = true))
                        MkdirResult.Existed
                    }
                    ExistingFolder.HeldByFile -> MkdirResult.Failed(HydrationError.PathIsFile)
                    ExistingFolder.Unknown -> {
                        val err = HydrationError.Generic(msg.ifBlank { "mkdir failed" })
                        stampingEvents.emit(HydrationEvent.Failed(normalised, err))
                        MkdirResult.Failed(err)
                    }
                }
                else -> {
                    val err = HydrationError.Generic(msg.ifBlank { "mkdir failed" })
                    stampingEvents.emit(HydrationEvent.Failed(normalised, err))
                    MkdirResult.Failed(err)
                }
            }
        }
    }

    /**
     * The folder create of [mkdir], retried on a transient failure (statuses in [RETRYABLE_FOLDER_CREATE_STATUSES] and
     * [HttpRetryBudget.isRetriableIoException]) with [mkdirRetryDelaysMs]; no Retry-After is available at this seam. A
     * retry is safe even if the lost attempt landed: the conflict path adopts the folder. Refusals and 4xx fail at
     * once. Rename, move and delete are not retried.
     */
    private suspend fun createFolderRetryingTransient(path: String): org.krost.unidrive.CloudItem {
        var attempt = 1
        while (true) {
            try {
                return mount.createRemoteFolder(path)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val waitMs = mkdirRetryDelaysMs.getOrNull(attempt - 1)
                if (waitMs == null || !isTransientFolderCreateFailure(e)) throw e
                log.warn(
                    "mkdir attempt {}/{} failed for {}: {}; retrying in {} ms",
                    attempt,
                    mkdirRetryDelaysMs.size + 1,
                    LogPath.of(path),
                    e.javaClass.simpleName,
                    waitMs,
                )
                log.debug("mkdir attempt {}/{} failed for {}: {}; retrying in {} ms", attempt, mkdirRetryDelaysMs.size + 1, path, e.message, waitMs)
                delay(waitMs)
                attempt++
            }
        }
    }

    /**
     * Whether a failed folder create committed nothing and may be asked again: a retryable server status, or a
     * connection that died before an answer.
     */
    private fun isTransientFolderCreateFailure(e: Throwable): Boolean =
        when {
            e is ProviderException && e.httpStatus in RETRYABLE_FOLDER_CREATE_STATUSES -> true
            e is java.io.IOException && HttpRetryBudget.isRetriableIoException(e) -> true
            else -> false
        }

    override suspend fun unlink(
        path: String,
        permanent: Boolean,
    ): UnlinkResult = recordingUnlink(path) { unlinkRow(path, permanent) }.also { if (it is UnlinkResult.Ok) announceRemoved(path) }

    // A delete may come from the CLI, not the client showing the mount, and a lagging listing never reports it back.
    // Never dropped, and the reply does not wait: emitted at once while the buffer has room, else on the scope.
    private fun announceRemoved(path: String) {
        val event = HydrationEvent.ViewInvalidated(paths = listOf(path.trimEnd('/').ifEmpty { "/" }))
        if (!stampingEvents.tryEmit(event)) recoveryUploadScope.launch { stampingEvents.emit(event) }
    }

    private suspend fun unlinkRow(
        path: String,
        permanent: Boolean,
    ): UnlinkResult {
        val normalised = path.trimEnd('/').let { if (it == "") "/" else it }
        if (mount.isReadOnlyPath(normalised)) return UnlinkResult.Failed(HydrationError.ReadOnly)
        // A delete would evict a cache copy before it followed its rename, or leave it behind.
        if (renames.blocks(normalised)) return UnlinkResult.Busy
        val entry = stateDb.getEntry(normalised)
            ?: return UnlinkResult.Failed(HydrationError.UnknownPath)
        if (entry.isFolder) return UnlinkResult.PathIsFolder

        // Deleting under a queued or running upload would orphan the cloud copy it creates: busy until cancelled.
        if (hasUploadSlot(normalised) && !dropsWaitingUpload(entry)) return UnlinkResult.Busy

        // Never uploaded: nothing to delete cloud-side (the provider would 404). The row is hard-deleted; a tombstone
        // has nothing to reconcile with and editor temp churn would pile them up.
        if (entry.remoteId == null) {
            // The probe and abandon below would take a renamed file's running upload for this row's.
            if (attemptRunsAt(normalised)) return UnlinkResult.Busy
            // A `local:` row whose content did land must be deleted in the cloud too. Only an item with this row's bytes;
            // one of other size or content is another device's file.
            val probeOwed = probeOwedFor(entry, normalised)
            val ghost =
                if (!probeOwed) {
                    null
                } else {
                    try {
                        mount.ghostItemOrNull(normalised)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        // A failed probe fails the unlink rather than orphan such a copy.
                        return UnlinkResult.Failed(HydrationError.Generic(e.message ?: "remote probe failed"))
                    }
                }
            if (ghost != null && !ghost.isFolder) {
                return runCatching {
                    mount.deleteRemote(normalised, permanent)
                    // The delete committed; a cancel must not skip its cleanup.
                    withContext(NonCancellable) { discardStagedUploadBestEffort(normalised); evictCacheFile(normalised) }
                    UnlinkResult.Ok
                }.getOrElse { e ->
                    e.rethrowIfCancellation()
                    permanentRefusalOrNull(e)?.let { refusal -> return UnlinkResult.Failed(refusal) }
                    UnlinkResult.Failed(HydrationError.Generic(e.message ?: "unlink failed"))
                }
            }
            // What the given-up upload left in the cloud is removed before the row goes.
            if (probeOwed) abandons.refusalOf(normalised)?.let { return it }
            return runCatching {
                evictCacheFile(normalised)
                // The staged encrypted copy of a failed upload goes with the deleted file.
                discardStagedUploadBestEffort(normalised)
                stateDb.deleteEntry(normalised)
                UnlinkResult.Ok
            }.getOrElse { e ->
                e.rethrowIfCancellation()
                UnlinkResult.Failed(HydrationError.Generic(e.message ?: "unlink failed"))
            }
        }

        return runCatching {
            mount.deleteRemoteFile(normalised, permanent) {
                withContext(NonCancellable) { discardStagedUploadBestEffort(normalised); evictCacheFile(normalised) }
            }
            UnlinkResult.Ok
        }.getOrElse { e ->
            e.rethrowIfCancellation()
            permanentRefusalOrNull(e)?.let { refusal -> return UnlinkResult.Failed(refusal) }
            UnlinkResult.Failed(HydrationError.Generic(e.message ?: "unlink failed"))
        }
    }

    // While paused a never-uploaded file's upload only waits: cancelled, the file may go. The workers are joined so a
    // session create already on the wire is on record before the provider is asked to abandon.
    private suspend fun dropsWaitingUpload(entry: org.krost.unidrive.sync.model.SyncEntry): Boolean {
        if (entry.remoteId != null || !pause.isPaused) return false
        val workers = uploadSlots[entry.path]?.jobs?.toList().orEmpty()
        if (!cancelUpload(entry.path)) return false
        return withTimeoutOrNull(5_000) { workers.forEach { it.join() } } != null
    }

    // See [UploadSlot.attemptPath].
    private fun attemptRunsAt(path: String): Boolean =
        uploadSlots.values.any { slot -> slot.attemptPath?.let { PathNormalizer.nfc(it) == PathNormalizer.nfc(path) } == true }

    // Never fails a delete that already happened: the resume store's TTL GC is the backstop.
    private suspend fun discardStagedUploadBestEffort(path: String) {
        try {
            mount.discardStagedUpload(path)
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("#87: could not discard the staged upload copy of {}: {}", LogPath.of(path), e.javaClass.simpleName)
            log.debug("#87: could not discard the staged upload copy of {}: {}: {}", path, e.javaClass.simpleName, e.message)
        }
    }

    override suspend fun rmdir(
        path: String,
        recursive: Boolean,
        permanent: Boolean,
    ): RmdirResult = recordingRmdir(path) { rmdirRow(path, recursive, permanent) }.also { if (it is RmdirResult.Ok) announceRemoved(path) }

    override suspend fun rmdirDiscardingLocal(path: String, permanent: Boolean): RmdirResult =
        recordingRmdir(path) { rmdirRow(path, recursive = true, permanent, discardLocal = true) }.also { if (it is RmdirResult.Ok) announceRemoved(path) }

    private suspend fun rmdirRow(
        path: String,
        recursive: Boolean,
        permanent: Boolean,
        discardLocal: Boolean = false,
    ): RmdirResult {
        val normalised = path.trimEnd('/').let { if (it == "") "/" else it }
        if (mount.isReadOnlyPath(normalised)) return RmdirResult.Failed(HydrationError.ReadOnly)
        if (renames.blocks(normalised)) return RmdirResult.Busy // as in unlink
        val entry = stateDb.getEntry(normalised) ?: return rmdirRowless(normalised, recursive, permanent, discardLocal)
        if (!entry.isFolder) return RmdirResult.PathIsFile

        // An upload below would read its copy while it is evicted and land in a trashed folder: busy, as unlink does.
        val below = if (normalised == "/") "/" else "$normalised/"
        if (uploadSlots.keys.any { it.startsWith(below) }) return RmdirResult.Busy

        // Providers delete non-empty folders, so the engine decides before any provider call. Plain rmdir refuses alive
        // rows at any depth (a row may lack its parent folder row). Recursive is still refused while a file below holds
        // bytes only this computer has, unless discardLocal says the user deleted it.
        // A row made below during the provider delete, or one that took unsynced bytes, an upload or a handle meanwhile,
        // keeps its row and copy.
        var vetted: Set<String> = emptySet()
        var vettedClean: Set<String> = emptySet()
        if (!recursive) {
            if (stateDb.hasEntriesBelow(below)) staleRows.strict(normalised, entry)?.let { return it }
        } else {
            val rows = stateDb.getEntriesByPrefix(below)
            val unsynced = rows.filter { holdsUnsyncedBytes(it) }
            if (!discardLocal) {
                unsynced.firstOrNull { !refusedForGood(it) }?.let { return refusedNotEmpty(log, normalised, recursive, "unsynced_bytes", it.path) }
            } else if (unsynced.isNotEmpty()) {
                LogPath.info(log, "rmdir of {}: discard_local, {} file(s) below with bytes only this computer had", LogPath.hashed(normalised), unsynced.size)
            }
            vetted = rows.mapTo(HashSet()) { it.path }
            vettedClean = vetted - unsynced.mapTo(HashSet()) { it.path }
        }
        val keepBelow = { row: org.krost.unidrive.sync.model.SyncEntry ->
            row.path !in vetted ||
                (row.path in vettedClean && (holdsUnsyncedBytes(row) || hasUploadSlot(row.path) || handles.isOpen(row.path)))
        }

        return runCatching {
            val kept = rmdirWindow.deleting(normalised) { mount.deleteRemote(normalised, permanent, keepBelow) }
            evictCacheTree(normalised, kept)
            RmdirResult.Ok
        }.getOrElse { e ->
            // A cancelled caller is not a failed request.
            if (e is CancellationException) throw e
            // The typed FolderNotEmptyException first; the message substring covers providers that do not throw it
            // (pinned by rmdir_detects_provider_not_empty_substring).
            (e as? UnobservedChildException ?: e.cause as? UnobservedChildException)?.let {
                return@getOrElse refusedNotEmpty(log, normalised, recursive, it.reason, it.childPath, it.changedFields, it.diffDetail)
            }
            if (e is FolderNotEmptyException || e.cause is FolderNotEmptyException) {
                return@getOrElse refusedNotEmpty(log, normalised, recursive, "provider_not_empty")
            }
            permanentRefusalOrNull(e)?.let { refusal -> return RmdirResult.Failed(refusal) }
            val msg = e.message ?: ""
            if (msg.contains("not empty", ignoreCase = true) ||
                msg.contains("non-empty", ignoreCase = true)
            ) {
                refusedNotEmpty(log, normalised, recursive, "provider_not_empty")
            } else {
                RmdirResult.Failed(HydrationError.Generic(msg.ifBlank { "rmdir failed" }))
            }
        }
    }

    // `rm -rf` of a folder whose row is gone (an rmdir that kept rows below) clears those rows as unlink does.
    private suspend fun rmdirRowless(folder: String, recursive: Boolean, permanent: Boolean, discardLocal: Boolean): RmdirResult {
        val rows = stateDb.getEntriesByPrefix(if (folder == "/") "/" else "$folder/")
        if (rows.isEmpty()) return RmdirResult.Failed(HydrationError.UnknownPath)
        if (!recursive) return staleRows.rowless(folder)
        if (!discardLocal) rows.firstOrNull { holdsUnsyncedBytes(it) && !refusedForGood(it) }?.let { return refusedNotEmpty(log, folder, recursive, "unsynced_bytes", it.path) }
        for (row in rows.filter { !it.isFolder }) {
            when (val unlinked = unlinkRow(row.path, permanent)) {
                UnlinkResult.Ok -> Unit
                UnlinkResult.Busy -> return RmdirResult.Busy
                is UnlinkResult.Failed -> return RmdirResult.Failed(unlinked.error)
                else -> return RmdirResult.Failed(HydrationError.Generic("rmdir failed"))
            }
        }
        for (row in rows.filter { it.isFolder }.sortedByDescending { it.path }) {
            if (row.remoteId == null) stateDb.deleteEntry(row.path) else mount.deleteRemote(row.path, permanent)
        }
        evictCacheTree(folder)
        return RmdirResult.Ok
    }

    // The reap's question too. An upload in flight is answered separately (rmdir's busy).
    private val unsyncedGuard = RemoteEnumeration.ReapGuards(cachePathOf = { mount.resolveCachePath(it) })

    // A never-uploaded file whose bytes or name the provider refused for good does not hold up a delete.
    private fun refusedForGood(row: org.krost.unidrive.sync.model.SyncEntry): Boolean =
        row.isPendingUpload && (stateDb.nameBlock(row.path) != null ||
            runCatching { refusalStamp(mount.resolveCachePath(row.path)) }.getOrNull()?.let { stateDb.uploadRefusal(row.path)?.startsWith("$it|") } == true)

    /**
     * Whether the file may hold bytes the cloud has not seen, so a recursive rmdir must not evict it: a `local:` row,
     * editBase, a copy newer than last-synced ([RemoteEnumeration.ReapGuards.holdsUnsyncedEdit]), or a copy off the
     * row's baseline (written while the daemon was stopped, as [replayPendingUploads] finds it).
     */
    private fun holdsUnsyncedBytes(entry: org.krost.unidrive.sync.model.SyncEntry): Boolean {
        if (entry.isFolder) return false
        if (!entry.isHydrated && entry.editBase == null) return false
        if (unsyncedGuard.holdsUnsyncedEdit(entry.path, entry)) return true
        val baselineMtime = entry.localMtime ?: return false
        val baselineSize = entry.localSize ?: return false
        val stamp = runCatching { refusalStamp(mount.resolveCachePath(entry.path)) }.getOrNull() ?: return false
        return stamp != "$baselineMtime|$baselineSize"
    }

    override suspend fun deleteStaleSpelling(oldRemotePath: String, previousId: String, path: String): Boolean =
        mount.deletes.deleteStaleSpelling(oldRemotePath, previousId, path)

    override fun holdsUnsyncedBytesAt(path: String): Boolean =
        stateDb.getEntry(path)?.let { !it.isFolder && (it.remoteId == null || holdsUnsyncedBytes(it) || hasUploadSlot(it.path)) } == true

    // See [RenameRollForward].
    private val renames = RenameRollForward(stateDb, mount) { oldNorm, newNorm -> moveCacheFile(oldNorm, newNorm) }

    // A missing cache file (a never-written temp, a placeholder) is tolerated.
    private fun moveCacheFile(oldNorm: String, newNorm: String) {
        val oldCache = mount.resolveCachePath(oldNorm)
        val newCache = mount.resolveCachePath(newNorm)
        handles.following(oldNorm, newNorm) { moveCopy(oldNorm, newNorm, oldCache, newCache).let { true } }
    }

    private fun moveCopy(oldNorm: String, newNorm: String, oldCache: Path, newCache: Path) {
        stagedWrites.repath(oldNorm, newNorm)
        try {
            org.krost.unidrive.io.ensureDirectory(newCache.parent)
            // A case-only rename needs a name in between on a case-insensitive file system.
            moveFile(oldCache, newCache, replaceExisting = true)
            // Same bytes, new path.
            moveCacheAccounting(oldNorm, newNorm)
        } catch (_: NoSuchFileException) {
            // Nothing to move; the state.db repath suffices.
        }
    }

    // Idempotent; IO failures are swallowed, the cloud delete already committed.
    private fun evictCacheFile(path: String) {
        val cachePath = runCatching { mount.resolveCachePath(path) }.getOrNull() ?: return
        runCatching { Files.deleteIfExists(cachePath) }
        if (Files.exists(cachePath)) return
        forgetCacheFile(path)
    }

    // See [RmdirWindow].
    private val rmdirWindow = RmdirWindow()
    // A strict rmdir settles rows below that only lag a folder the cloud already emptied or deleted.
    private val staleRows = RmdirStaleRowSettle(stateDb, mount, log, ::evictCacheFile, { evictCacheTree(it) }) { row ->
        holdsUnsyncedBytes(row) || hasUploadSlot(row.path) || handles.isOpen(row.path)
    }
    internal val conflictCopies = ConflictCopies(stateDb, mount, log) // a lost edit is kept as a conflict copy
    private val refusals = UploadRefusals(this)

    private suspend fun remakeFolderOfKeptRow(gone: String): Boolean =
        rmdirWindow.remakeIfKept(gone, { stateDb.getEntry(it) != null }) { mkdirParents(it).let { r -> r == MkdirResult.Ok || r == MkdirResult.Existed } }

    // Recursive and idempotent like evictCacheFile, children first; the copies of [keep] (rows left alive) stay.
    private fun evictCacheTree(path: String, keep: Set<String> = emptySet()) {
        val keepFiles = keep.mapNotNullTo(HashSet()) { runCatching { mount.resolveCachePath(it).toAbsolutePath().normalize() }.getOrNull() }
        runCatching {
            val root = mount.resolveCachePath(path)
            if (!Files.exists(root)) return
            // A junction or link below goes as the entry itself.
            LinkedEntries.deleteTree(root) { p ->
                if (p.toAbsolutePath().normalize() !in keepFiles) runCatching { Files.deleteIfExists(p) }
            }
        }
        // The subtree leaves the accounting; leftovers of a partial failure are found by the next walk.
        forgetCachePrefix(path)
        keep.forEach { accountCacheFileOnDisk(it) }
    }

    private fun prepareEmptyCache(path: String): java.nio.file.Path {
        val cachePath = mount.resolveCachePath(path)
        // createDirectories on an existing folder throws and catches inside the JDK.
        if (!java.nio.file.Files.isDirectory(cachePath.parent)) java.nio.file.Files.createDirectories(cachePath.parent)
        java.nio.file.Files.newByteChannel(
            cachePath,
            java.util.EnumSet.of(
                java.nio.file.StandardOpenOption.CREATE,
                java.nio.file.StandardOpenOption.WRITE,
                java.nio.file.StandardOpenOption.TRUNCATE_EXISTING,
            ),
        ).close()
        return cachePath
    }

    override suspend fun openWriteBegin(connectionId: String, path: String, handleId: String?): OpenResult =
        handles.admit(connectionId, handleId, { OpenResult.Failed(it) }) { openWriteBeginAdmitted(connectionId, path, handleId) }

    private suspend fun openWriteBeginAdmitted(connectionId: String, path: String, handleId: String?): OpenResult {
        val normalised = path.trimEnd('/').let { if (it == "") "/" else it }
        if (!resolvesInsideCache(normalised)) return OpenResult.Failed(HydrationError.InvalidPath)
        // A begun write would publish onto a copy whose rename is still owed.
        if (renames.blocks(normalised)) return OpenResult.Failed(HydrationError.Busy)
        // Outside sync_path a begun write would touch data the view never shows. Read-only before scope, as for mkdir.
        if (mount.isReadOnlyPath(normalised)) return OpenResult.Failed(HydrationError.ReadOnly)
        if (mount.isOutOfScope(normalised)) return OpenResult.Failed(HydrationError.OutOfScope)
        val entry = stateDb.getEntry(normalised)
            ?: return OpenResult.Failed(HydrationError.UnknownPath)
        if (entry.isFolder) return OpenResult.Failed(HydrationError.PathIsFolder)
        touch(normalised)
        return try {
            val cachePath = stagedWrites.begin(normalised, entry)
            if (handleId != null) {
                handles.register(connectionId, handleId, normalised)
            }
            OpenResult.Ok(cachePath, excluded = mount.isExcludedPath(normalised))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            OpenResult.Failed(HydrationError.Generic(e.message ?: "open_write_begin failed"))
        }
    }

    override suspend fun create(connectionId: String, handleId: String, path: String): CreateResult =
        handles.admit(connectionId, handleId, { CreateResult.Failed(it) }) { createAdmitted(connectionId, handleId, path, creatingParents = false) }

    override suspend fun createCreatingParents(connectionId: String, handleId: String, path: String): CreateResult =
        handles.admit(connectionId, handleId, { CreateResult.Failed(it) }) { createAdmitted(connectionId, handleId, path, creatingParents = true) }

    private suspend fun createAdmitted(connectionId: String, handleId: String, path: String, creatingParents: Boolean): CreateResult {
        val normalised = path.trimEnd('/').let { if (it == "") "/" else it }
        providerRefusal(normalised)?.let { return CreateResult.Failed(it) }
        if (refusedNewName(normalised)) return CreateResult.Failed(HydrationError.InvalidPath)
        // A create at the old name would truncate a copy whose rename is still owed.
        if (renames.blocks(normalised)) return CreateResult.Failed(HydrationError.Busy)
        return createLocks.withLock(normalised) {
            // Outside sync_path the file would upload but never show. Read-only before scope.
            if (mount.isReadOnlyPath(normalised)) return@withLock CreateResult.Failed(HydrationError.ReadOnly)
            if (mount.isOutOfScope(normalised)) return@withLock CreateResult.Failed(HydrationError.OutOfScope)

            if (stateDb.getEntry(normalised) != null) return@withLock CreateResult.PathExists

            // The root is implicit.
            val parent = normalised.substringBeforeLast('/', missingDelimiterValue = "")
            if (parent.isNotEmpty()) {
                // "create_parents":true makes the folders above first, like mkdir -p.
                if (creatingParents) when (val above = makeFoldersAbove(parent)) {
                    ParentsAbove.Ready -> Unit
                    ParentsAbove.Missing -> return@withLock CreateResult.ParentNotFound
                    is ParentsAbove.Refused -> return@withLock CreateResult.Failed(above.error)
                }
                val parentEntry = stateDb.getEntry(parent)
                    ?: return@withLock CreateResult.ParentNotFound
                if (!parentEntry.isFolder) return@withLock CreateResult.ParentNotFound
            }

            // Keep-local names still get a row and cache file; the reply says excluded.
            val excluded = mount.isExcludedPath(normalised)

            try {
                val cachePath = prepareEmptyCache(normalised)
                accountCacheFileOnDisk(normalised)
                val now = java.time.Instant.now()
                stateDb.upsertEntry(
                    org.krost.unidrive.sync.model.SyncEntry(
                        path = normalised,
                        remoteId = null,
                        remoteHash = null,
                        remoteSize = 0L,
                        remoteModified = null,
                        localMtime = now.toEpochMilli(),
                        localSize = 0L,
                        isFolder = false,
                        isPinned = false,
                        isHydrated = true,
                        lastSynced = now,
                    ),
                )
                // A row born excluded never had an upload submitted, so its unlink owes the cloud no probe.
                if (excluded) stateDb.markNeverSubmitted(normalised)
                handles.register(connectionId, handleId, normalised)
                // The bytes that follow are the only copy until the upload lands.
                touch(normalised)
                CreateResult.Ok(cachePath = cachePath, handleId = handleId, excluded = excluded)
            } catch (e: Exception) {
                CreateResult.Failed(HydrationError.Generic(e.message ?: "create failed"))
            }
        }
    }

    // The client uploads neither of two files whose names are one name after NFC; this records it through the drive's
    // name_block, or the file would show in no status. A name without a row gets an unhydrated one, so no pending count,
    // replay or drop touches it. A cloud row is never marked: a blocked row's delete and rename are local-only.
    override suspend fun refuseName(
        path: String,
        sibling: String?,
    ): RefuseNameResult {
        val normalised = path.trimEnd('/').let { if (it == "") "/" else it }
        if (normalised == "/" || !resolvesInsideCache(normalised)) return RefuseNameResult.Failed(HydrationError.InvalidPath)
        return createLocks.withLock(normalised) {
            if (mount.isReadOnlyPath(normalised)) return@withLock RefuseNameResult.Failed(HydrationError.ReadOnly)
            if (mount.isOutOfScope(normalised)) return@withLock RefuseNameResult.Failed(HydrationError.OutOfScope)
            val existing = stateDb.getEntry(normalised)
            when {
                existing?.isFolder == true -> return@withLock RefuseNameResult.PathIsFolder
                existing?.remoteId != null -> return@withLock RefuseNameResult.InCloud
                existing == null -> {
                    val parent = normalised.substringBeforeLast('/', missingDelimiterValue = "")
                    if (parent.isNotEmpty() && stateDb.getEntry(parent)?.isFolder != true) return@withLock RefuseNameResult.ParentNotFound
                    stateDb.upsertEntry(
                        org.krost.unidrive.sync.model.SyncEntry(
                            path = normalised,
                            remoteId = null,
                            remoteHash = null,
                            remoteSize = 0L,
                            remoteModified = null,
                            localMtime = null,
                            localSize = null,
                            isFolder = false,
                            isPinned = false,
                            isHydrated = false,
                            lastSynced = java.time.Instant.now(),
                        ),
                    )
                }
            }
            stateDb.markNameBlocked(normalised, HydrationError.NAME_COLLIDES_TOKEN, sibling)
            LogPath.info(log, "upload of {} refused by the client: another file of its folder is the same name after NFC", LogPath.hashed(normalised, CachePaths.forLog(normalised)))
            RefuseNameResult.Ok
        }
    }

    override suspend fun clearNameRefusal(path: String): Boolean {
        val normalised = path.trimEnd('/').let { if (it == "") "/" else it }
        return createLocks.withLock(normalised) {
            if (stateDb.nameBlock(normalised)?.reason != HydrationError.NAME_COLLIDES_TOKEN) return@withLock false
            // A row that is only the refusal goes; one with cached bytes keeps them.
            stateDb.deleteLocalEmptyRow(normalised) || stateDb.clearNameBlock(normalised)
        }
    }

    // Not pending and never replayed while the refusal stands.
    private fun refusedForTwin(path: String): Boolean = stateDb.nameBlock(path).refusesTwin()

    override suspend fun rename(
        oldPath: String,
        newPath: String,
        replace: Boolean,
    ): RenameResult = recordingRename(oldPath, newPath) { renameAt(oldPath, newPath, replace, creatingParents = false) }

    override suspend fun renameCreatingParents(
        oldPath: String,
        newPath: String,
        replace: Boolean,
    ): RenameResult = recordingRename(oldPath, newPath) { renameAt(oldPath, newPath, replace, creatingParents = true) }

    // Null when the parent is a folder row or the root. With creatingParents the folders above are made first.
    private suspend fun newParentRefusal(
        newParent: String,
        creatingParents: Boolean,
    ): RenameResult? {
        if (newParent.isEmpty()) return null
        if (creatingParents) {
            when (val above = makeFoldersAbove(newParent)) {
                ParentsAbove.Ready -> Unit
                ParentsAbove.Missing -> return RenameResult.NewParentNotFound
                is ParentsAbove.Refused -> return RenameResult.Failed(above.error)
            }
        }
        return RenameResult.NewParentNotFound.takeUnless { stateDb.getEntry(newParent)?.isFolder == true }
    }

    private suspend fun renameAt(
        oldPath: String,
        newPath: String,
        replace: Boolean,
        creatingParents: Boolean,
    ): RenameResult {
        val oldNorm = oldPath.trimEnd('/').let { if (it == "") "/" else it }
        val newNorm = newPath.trimEnd('/').let { if (it == "") "/" else it }

        // Cache containment and the new name are decided before anything moves.
        if (oldNorm != newNorm) providerRefusal(newNorm)?.let { return RenameResult.Failed(it) }
        if (!resolvesInsideCache(oldNorm) || refusedNewName(newNorm)) {
            return RenameResult.Failed(HydrationError.InvalidPath)
        }

        // POSIX: rename onto itself is a no-op. Before the replace step, which would delete the source as destination.
        if (oldNorm == newNorm) return RenameResult.Ok

        // Read-only is asked before scope: the trash lies outside a scoped set and must answer read_only.
        if (mount.isReadOnlyPath(oldNorm) || mount.isReadOnlyPath(newNorm)) {
            return RenameResult.Failed(HydrationError.ReadOnly)
        }

        // Both ends must be in scope: outside it the row would strand in data the mount never shows, or move data the
        // profile does not own.
        if (mount.isOutOfScope(oldNorm) || mount.isOutOfScope(newNorm)) {
            return RenameResult.Failed(HydrationError.OutOfScope)
        }

        // An owed rename naming either path is finished first, else busy.
        if (renames.blocks(oldNorm) || renames.blocks(newNorm)) return RenameResult.Failed(HydrationError.Busy)

        // Pre-flight: source must exist in state.db.
        val sourceEntry = stateDb.getEntry(oldNorm)
            ?: return RenameResult.OldPathNotFound
        if (sourceEntry.isFolder && newNorm.startsWith(oldNorm.trimEnd('/') + "/")) return RenameResult.Failed(HydrationError.InvalidPath)

        // Moving a synced file onto an excluded name would take it out of every sync action for good while its cloud
        // copy ages: refused, nothing touched. A never-uploaded source may be, the move being local. After the source
        // lookup (a missing source answers old_path_not_found), before the destination is deleted.
        if (sourceEntry.remoteId != null && mount.isExcludedPath(newNorm)) {
            return RenameResult.Failed(HydrationError.Excluded)
        }

        // Destination parent must exist (or the root).
        val newParent = newNorm.substringBeforeLast('/', missingDelimiterValue = "")
        newParentRefusal(newParent, creatingParents)?.let { return it }

        // The destination must not exist unless replace was asked (the editors' safe-save). Replace overwrites a FILE
        // only: no provider replaces a folder atomically.
        val destEntry = stateDb.getEntry(newNorm)
        if (destEntry != null) {
            if (!replace) return RenameResult.NewPathExists
            if (destEntry.isFolder || sourceEntry.isFolder) return RenameResult.NewPathExists
            // An upload of source or destination would race the delete and the move, and close-then-rename makes this
            // window the normal case: busy, and the client retries after `completed`. A plain rename deletes nothing.
            if (uploadSlots.containsKey(oldNorm) || uploadSlots.containsKey(newNorm)) {
                return RenameResult.Failed(HydrationError.Busy)
            }
            return reportedRename(log, renames, oldNorm, newNorm, sourceEntry, replace = true) { replaceOver(oldNorm, newNorm, sourceEntry, destEntry) }
        }
        return reportedRename(log, renames, oldNorm, newNorm, sourceEntry, replace = false) { moveEntry(oldNorm, newNorm, sourceEntry) }
    }

    /**
     * The replace-rename of [oldNorm] over the file [destEntry]. The cloud refuses a move onto a taken name, so the
     * destination is first renamed aside ([parkingPathFor]); the source moves; only then is the parked file deleted
     * (to the cloud's trash), and if the move failed it moves back. The replace is recorded in state.db before parking
     * ([ReplaceIntent]), so a stopped daemon finishes or undoes it at its next start ([settleReplaces]).
     */
    private suspend fun replaceOver(
        oldNorm: String,
        newNorm: String,
        sourceEntry: org.krost.unidrive.sync.model.SyncEntry,
        destEntry: org.krost.unidrive.sync.model.SyncEntry,
    ): RenameResult {
        val parking = parkingPathFor(newNorm)
            ?: return RenameResult.Failed(HydrationError.Generic("rename replace failed: no free name to move the destination aside"))
        stateDb.recordReplaceIntent(ReplaceIntent(oldNorm, newNorm, parking, sourceEntry.remoteId, destEntry.remoteId))
        val parked = moveEntry(newNorm, parking, destEntry)
        if (parked != RenameResult.Ok) {
            // Nothing moved aside. A move aside stopped after its cloud move keeps its rename record for the next start.
            if (renames.owedByOldPath[newNorm] == null) stateDb.clearReplaceIntent(parking)
            return parked
        }
        // The destination's copy could not follow it (held open), so the source's would land on it: move it back.
        renames.owedByOldPath[newNorm]?.let { owedPark ->
            if (restoreParked(parking, newNorm, owedPark)) stateDb.clearReplaceIntent(parking)
            return RenameResult.Failed(HydrationError.Busy)
        }
        val moved = moveEntry(oldNorm, newNorm, sourceEntry)
        if (moved != RenameResult.Ok) {
            // A rename stopped after its cloud move stands; the next start finishes it and deletes the parked file.
            if (renames.owedByOldPath[oldNorm] != null) {
                log.warn("replace of {}: the source moved but did not finish; the old file stays at {}", LogPath.of(newNorm), LogPath.of(parking))
                log.debug("replace of {}: the source moved but did not finish; the old file stays at {}", CachePaths.forLog(newNorm), CachePaths.forLog(parking))
            } else if (restoreParked(parking, newNorm, owedPark = null)) {
                stateDb.clearReplaceIntent(parking)
            }
            return moved
        }
        if (dropParked(parking)) stateDb.clearReplaceIntent(parking)
        return RenameResult.Ok
    }

    // A free name beside [path]; it says what it is, since a leftover is visible to the user.
    private fun parkingPathFor(path: String): String? =
        (0 until REPLACE_PARKING_ATTEMPTS)
            .map { n -> if (n == 0) "$path$REPLACE_PARKING_SUFFIX" else "$path$REPLACE_PARKING_SUFFIX.$n" }
            .firstOrNull { stateDb.getEntry(it) == null && !Files.exists(mount.resolveCachePath(it)) }

    // Moves the replaced file back after the source's move failed. [owedPark]: the move-aside record still owing its
    // copy's move. A failed move back deletes nothing: the file stays parked, logged, and recorded for the next start.
    // Returns whether it is back.
    private suspend fun restoreParked(
        parking: String,
        path: String,
        owedPark: RenameIntent?,
    ): Boolean {
        val row = stateDb.getEntry(parking)
        val back = if (row == null) null else moveEntry(parking, path, row)
        if (back != RenameResult.Ok) {
            log.warn("replace of {} failed and the old file could not move back; it stays at {} ({})", LogPath.of(path), LogPath.of(parking), back?.javaClass?.simpleName)
            log.debug("replace of {} failed and the old file could not move back; it stays at {} ({})", CachePaths.forLog(path), CachePaths.forLog(parking), back)
            return false
        }
        owedPark?.let { renames.abandon(it) }
        return true
    }

    // Deletes the replaced file as `unlink` would (cloud trash, or the local row). A failure leaves it, logged and
    // recorded; the rename stands. Returns whether it is gone.
    @Suppress("TooGenericExceptionCaught") // whatever the delete meets, the source's move stands and the old file stays parked
    private suspend fun dropParked(parking: String): Boolean {
        val row = stateDb.getEntry(parking) ?: return true
        try {
            if (row.remoteId != null) {
                mount.deleteRemote(parking)
                evictCacheFile(parking)
            } else {
                evictCacheFile(parking)
                stateDb.deleteEntry(parking)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("replace: the old file could not be deleted and stays at {} ({})", LogPath.of(parking), e.javaClass.simpleName)
            log.debug("replace: the old file could not be deleted and stays at {} ({})", CachePaths.forLog(parking), e.message)
            return false
        }
        return true
    }

    /**
     * Finishes or undoes, at daemon start and after [RenameRollForward.settleAll], every recorded replace-rename. Returns
     * the records that stay, so the replay reserves their paths.
     */
    @Suppress("TooGenericExceptionCaught") // whatever stops one, its record stays and the next start tries again
    private suspend fun settleReplaces(): List<ReplaceIntent> {
        val records =
            try {
                stateDb.replaceIntents()
            } catch (e: Exception) {
                LogPath.warn(log, "the recorded replaces could not be read: {}: {}", e.javaClass.simpleName, LogPath.atDebug(e.message))
                return emptyList()
            }
        val unsettled = mutableListOf<ReplaceIntent>()
        for (record in records) {
            coroutineContext.ensureActive()
            try {
                if (settleReplace(record)) stateDb.clearReplaceIntent(record.parkingPath) else unsettled += record
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.warn("replace of {} could not be settled yet ({}): {}", LogPath.of(record.destPath), e.javaClass.simpleName)
                log.debug("replace of {} could not be settled yet ({}): {}", CachePaths.forLog(record.destPath), e.javaClass.simpleName, e.message)
                unsettled += record
            }
        }
        return unsettled
    }

    // Returns whether the record can go.
    // - nothing, or another file, at the parking name: never parked, or already gone;
    // - source at the destination: finished, the parked file is deleted;
    // - source at its own name, destination free: undone, the parked file moves back;
    // - otherwise (names changed hands): nothing is deleted.
    private suspend fun settleReplace(record: ReplaceIntent): Boolean {
        val paths = listOf(record.sourcePath, record.destPath, record.parkingPath)
        if (paths.any { renames.blocks(it) }) return false // a rename of one of them is still owed: the next start tries again
        val parked = stateDb.getEntry(record.parkingPath)
        if (parked == null || (record.destRemoteId != null && parked.remoteId != record.destRemoteId)) return true
        val atSource = stateDb.getEntry(record.sourcePath)
        val atDest = stateDb.getEntry(record.destPath)
        val sourceMoved = atSource == null && atDest != null && (record.sourceRemoteId == null || atDest.remoteId == record.sourceRemoteId)
        return when {
            sourceMoved -> {
                LogPath.info(log, "replace of {}: the source had moved before the daemon stopped; the old file is deleted", LogPath.hashed(record.destPath, CachePaths.forLog(record.destPath)))
                dropParked(record.parkingPath)
            }
            atSource != null && atDest == null -> undoReplace(record, atSource, parked)
            else -> {
                log.warn("replace of {}: neither finished nor undone; the old file stays at {}", LogPath.of(record.destPath), LogPath.of(record.parkingPath))
                log.debug("replace of {}: neither finished nor undone; the old file stays at {}", CachePaths.forLog(record.destPath), CachePaths.forLog(record.parkingPath))
                true
            }
        }
    }

    // The undo of a replace whose source had not moved; false keeps the record.
    // - a never-uploaded source may have moved its copy before its row (only a state.db from before rename records):
    //   those are its only bytes, so the repath is finished and the replace stands;
    // - a copy at the destination that nothing explains is not overwritten; the parked file stays parked.
    private suspend fun undoReplace(
        record: ReplaceIntent,
        atSource: org.krost.unidrive.sync.model.SyncEntry,
        parked: org.krost.unidrive.sync.model.SyncEntry,
    ): Boolean {
        // The copy went, the row did not follow.
        val sourceCopyMovedOn = record.sourceRemoteId == null && atSource.remoteId == null &&
            !cacheCopyPresent(record.sourcePath) && cacheCopyPresent(record.destPath)
        if (sourceCopyMovedOn) {
            LogPath.info(log,
                "replace of {}: the local source's copy had moved onto the name before the daemon stopped; its row follows and the old file is deleted",
                LogPath.hashed(record.destPath, CachePaths.forLog(record.destPath)),
            )
            rekeyUploadSlot(record.sourcePath, record.destPath)
            stateDb.renamePrefix(record.sourcePath, record.destPath)
            return dropParked(record.parkingPath)
        }
        if (cacheCopyPresent(record.destPath)) {
            log.warn(
                "replace of {}: a copy the record does not explain is at the name; the parked file stays at {} until it is resolved",
                LogPath.of(record.destPath),
                LogPath.of(record.parkingPath),
            )
            log.debug("replace of {}: a copy the record does not explain is at the name; the parked file stays at {} until it is resolved", CachePaths.forLog(record.destPath), CachePaths.forLog(record.parkingPath))
            return false
        }
        LogPath.info(log, "replace of {}: the source had not moved before the daemon stopped; the old file moves back", LogPath.hashed(record.destPath, CachePaths.forLog(record.destPath)))
        return moveEntry(record.parkingPath, record.destPath, parked) == RenameResult.Ok
    }

    // The local half of a move looks where the copy went.
    private fun cacheCopyPresent(path: String): Boolean = java.nio.file.Files.isRegularFile(mount.resolveCachePath(path))

    // Asked when a deferred replay fires, as the records may have changed. An unreadable record reserves nothing.
    private fun replaceReserves(path: String): Boolean =
        try {
            stateDb.replaceIntents().any { it.sourcePath == path || it.destPath == path || it.parkingPath == path }
        } catch (_: Exception) {
            false
        }

    // Moves a file or folder to a free name: cloud (if there), row and cache copy. The caller has checked.
    private suspend fun moveEntry(
        oldNorm: String,
        newNorm: String,
        sourceEntry: org.krost.unidrive.sync.model.SyncEntry,
    ): RenameResult {
        // Never uploaded: provider.move would 404, so the rename is local (copy and row, no tombstone). renamePrefix takes
        // a never-uploaded folder's subtree along; a mixed subtree is treated as local, a rare race with an upload burst.
        if (sourceEntry.remoteId == null) {
            // A "ghost" (an upload that committed but lost its response) also looks never-uploaded, and a local-only
            // rename would leave the cloud copy under the old name and risk a duplicate. Probe: only an item holding this
            // row's bytes is moved and adopted; another is another device's file.
            val ghost =
                if (probeOwedFor(sourceEntry, oldNorm)) try {
                    mount.ghostItemOrNull(oldNorm)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    // A failed probe fails the rename rather than skip a ghost's cloud move.
                    return RenameResult.Failed(HydrationError.Generic(e.message ?: "remote probe failed"))
                } else null
            if (ghost != null && !ghost.isFolder) {
                val intent = renames.begin(oldNorm, newNorm, ghost.id, ghost = true)
                movedInCloud(intent)?.let { return it }
                return runCatching {
                    // The row becomes the moved item's before the copy follows, which may have to wait.
                    stateDb.getEntry(newNorm)?.let { moved ->
                        stateDb.upsertEntry(
                            moved.copy(
                                remoteId = ghost.id,
                                remoteHash = ghost.hash,
                                // The probe's token is from before the move.
                                remoteVersion = null,
                                remoteSize = ghost.size,
                                remoteModified = ghost.modified,
                                // The probe proved these are the row's bytes; a move keeps their name.
                                remoteContentId = ghost.contentId,
                                // The probe's item is the authority for the stored object.
                                storedObject = ghost.storedObject,
                            ).stampedLocal(), // the ghost is the row's own earlier upload, adopted now
                        )
                    }
                    renames.finish(intent)
                    rekeyUploadSlot(oldNorm, newNorm)
                    RenameResult.Ok
                }.getOrElse { e ->
                    // Cloud and row moved: the record stays for the next request or start to finish.
                    interruptedRename(intent, e)
                }
            }
            // Recorded before anything moves ([RenameRollForward]): a stop between copy and row once left the only copy
            // beside a row the next start dropped as gone.
            val intent = renames.begin(oldNorm, newNorm, null, ghost = false)
            if (!sourceEntry.isFolder && oldNorm.equals(newNorm, ignoreCase = true)) rememberCaseRename(oldNorm, newNorm)
            return runCatching {
                moveCacheFile(oldNorm, newNorm)
                rekeyUploadSlot(oldNorm, newNorm)
                stateDb.renamePrefix(oldNorm, newNorm)
                // The running upload may have landed since the row was read as never uploaded: then the item follows the
                // rename in the cloud.
                if (!sourceEntry.isFolder) mount.moveItemOfRepathedRow(oldNorm, newNorm)
                renames.finish(intent)
                RenameResult.Ok
            }.getOrElse { e ->
                // The record stays; the next request or start finishes it.
                interruptedRename(intent, e)
            }
        }

        // Cloud-backed: move on the provider, then copy and upload slot. A queued upload for the old path finds its row
        // gone and does not recreate it; the bytes are in the moved copy for the recovery scanner. The rename is recorded
        // before the cloud move and rolls forward: once cloud and row moved it stands, and a copy that cannot follow yet
        // stays owed.
        val intent = renames.begin(oldNorm, newNorm, sourceEntry.remoteId, ghost = false)
        movedInCloud(intent)?.let { return it }
        renames.finish(intent)
        if (sourceEntry.isFolder) adoptGhostChildren(oldNorm, newNorm)
        rekeyUploadSlot(oldNorm, newNorm)
        return RenameResult.Ok
    }

    // The record stays either way; a cancelled caller is not a failed request.
    private fun interruptedRename(intent: RenameIntent, e: Throwable): RenameResult {
        renames.interrupted(intent)
        if (e is CancellationException) throw e
        return RenameResult.Failed(HydrationError.Generic(e.message ?: "rename failed"))
    }

    /**
     * A child of a renamed folder whose upload failed may be a ghost (landed, answer lost): its retry would create a
     * second file, so the row adopts the item at the new path. Best effort; it never fails the rename.
     */
    private suspend fun adoptGhostChildren(oldFolder: String, newFolder: String) {
        val below = if (oldFolder == "/") "" else "${PathNormalizer.nfc(oldFolder)}/"
        for (key in uploadSlots.keys.toList()) {
            val keyNfc = PathNormalizer.nfc(key)
            if (!keyNfc.startsWith(below)) continue
            val child = PathNormalizer.nfc(newFolder) + if (oldFolder == "/") keyNfc else keyNfc.removePrefix(PathNormalizer.nfc(oldFolder))
            val row = stateDb.getEntry(child) ?: continue
            // Only a failed attempt can have left a ghost.
            if (row.isFolder || row.lastErrorAt == null || row.remoteId != null) continue
            val ghost = try {
                mount.ghostItemOrNull(child)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                LogPath.info(log, "rename of {}: the cloud was not asked about {} ({}: {}); its upload goes on", LogPath.hashed(oldFolder), LogPath.hashed(child), e.javaClass.simpleName, LogPath.atDebug(e.message))
                continue
            }
            if (ghost == null || ghost.isFolder) continue
            stateDb.getEntry(child)?.takeIf { it.remoteId == null }?.let { current ->
                stateDb.upsertEntry(
                    current.copy(
                        remoteId = ghost.id,
                        remoteHash = ghost.hash,
                        remoteVersion = ghost.version,
                        remoteSize = ghost.size,
                        remoteModified = ghost.modified,
                        remoteContentId = ghost.contentId,
                        storedObject = ghost.storedObject,
                    ).stampedLocal(), // only a failed attempt leaves a ghost: the row's own upload
                )
                LogPath.info(log, "rename of {}: {} had landed in the cloud before; its row adopts the item", LogPath.hashed(oldFolder), LogPath.hashed(child))
            }
        }
    }

    // The cloud move of [intent]. Null: cloud and row moved. Else the answer: a refusal drops the record; a move stopped
    // half way keeps it, and the next start asks the cloud where the item is.
    private suspend fun movedInCloud(intent: RenameIntent): RenameResult? =
        try {
            mount.renameRemote(intent.oldPath, intent.newPath)
            null
        } catch (e: CancellationException) {
            renames.interrupted(intent)
            throw e
        } catch (e: Exception) {
            renames.abandon(intent)
            // A provider 409 is "name taken".
            nameRefusal(e) ?: if (isProviderConflict(e)) RenameResult.NewPathExists else RenameResult.Failed(HydrationError.Generic(e.message ?: "rename failed"))
        }

    private fun isProviderConflict(e: Throwable): Boolean =
        generateSequence(e) { it.cause }.take(PROVIDER_CAUSE_DEPTH).any { it is org.krost.unidrive.ProviderException && it.httpStatus == HTTP_CONFLICT }

    // Re-keys a live upload slot across a rename so busy checks and `pendingUpload` follow it. The running upload still
    // holds the old path: it fails on the vanished row and removes the slot by identity, so nothing leaks. A folder
    // rename moves every slot below, so each waiting child's retry finds its row. Keys are NFC, as state.db stores paths.
    private fun rekeyUploadSlot(oldPath: String, newPath: String) {
        if (oldPath == newPath) return
        val oldNfc = PathNormalizer.nfc(oldPath)
        val newNfc = PathNormalizer.nfc(newPath)
        val below = if (oldNfc == "/") "" else "$oldNfc/"
        for (key in uploadSlots.keys.toList()) {
            val keyNfc = PathNormalizer.nfc(key)
            if (keyNfc != oldNfc && !keyNfc.startsWith(below)) continue
            val slot = uploadSlots.remove(key) ?: continue
            val newKey = newNfc + if (oldNfc == "/") keyNfc else keyNfc.removePrefix(oldNfc)
            uploadSlots[newKey] = slot
            // The slot's last upload may have finished between remove and put, leaving a slot nothing owns. Removed again,
            // re-deciding under the bin lock so a submit that joined meanwhile is not stranded.
            if (slot.pending.get() == 0) {
                slotRekeyWindow()
                removeDyingSlotAt(newKey, slot)
            }
        }
    }

    // Bounded; a file whose upload never ends keeps its entry until then.
    private fun rememberCaseRename(oldPath: String, newPath: String) {
        if (caseRenamedFrom.size >= CASE_RENAME_MEMORY) caseRenamedFrom.clear()
        caseRenamedFrom[PathNormalizer.nfc(newPath)] = oldPath
    }

    /**
     * The upload of [path] ended for a file renamed by case only while never uploaded (the user's latest spelling wins).
     * Only the item this upload landed under the old spelling ([landedId]) is trashed; an item of unknown origin stays,
     * even with equal bytes. Best effort.
     */
    @Suppress("TooGenericExceptionCaught") // whatever the probe or the delete meets, the upload that ended stays ended
    private suspend fun settleStaleSpelling(
        path: String,
        landedId: String?,
    ) {
        parentBackOffers.onUploaded(path) // the upload landed, so the folders above it exist
        val stale = caseRenamedFrom.remove(PathNormalizer.nfc(path)) ?: return
        try {
            if (mount.trashStaleSpelling(stale, path, landedId)) {
                log.warn("{} reached the cloud under its old spelling {} as well; the old one went to the trash", LogPath.of(path), LogPath.of(stale))
                log.debug("{} reached the cloud under its old spelling {} as well; the old one went to the trash", CachePaths.forLog(path), CachePaths.forLog(stale))
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("the cloud was not cleared of the old spelling {} of {}: {}", LogPath.of(stale), LogPath.of(path), e.javaClass.simpleName)
            log.debug("the cloud was not cleared of the old spelling {} of {}: {}", CachePaths.forLog(stale), CachePaths.forLog(path), e.message)
        }
    }

    /**
     * Whether an upload for [path] follows a rename of its file: only for a pending row without a base version, whose
     * bytes are the only copy wherever the row lives. An edit of a cloud-backed file does not (it is based on the version
     * at the old path); the dirty replay sends it from the new one.
     */
    private fun followsRenames(
        slot: UploadSlot,
        path: String,
        baseEtag: String?,
    ): Boolean {
        if (baseEtag != null) return false
        // Renamed before this upload's turn: the row is already at the new path.
        val entry = stateDb.getEntry(path) ?: renamedTo(slot, path)?.let { stateDb.getEntry(it) } ?: return false
        return entry.remoteId == null
    }

    /**
     * Where a rename moved [slot]'s file from [path] and its copy there, or null when not renamed or no row lives there.
     * A ghost the rename moved along is then updated in place, never created a second time.
     */
    private fun followRename(
        slot: UploadSlot,
        path: String,
    ): Pair<String, Path>? {
        val current = renamedTo(slot, path) ?: return null
        if (stateDb.getEntry(current) == null) return null
        LogPath.info(log, "upload of {} follows its rename to {} (#610)", LogPath.hashed(path), LogPath.hashed(current))
        return current to mount.resolveCachePath(current)
    }

    // The path and copy for the next step.
    private fun followed(
        slot: UploadSlot,
        path: String,
        cachePath: Path,
        followsRenames: Boolean,
    ): Pair<String, Path> = (if (followsRenames) followRename(slot, path) else null) ?: (path to cachePath)

    // Adopts a landed item at the row's new path if a rename struck mid-attempt; a failed adoption throws and the ladder
    // retries the move. Returns the attempt's final path and copy.
    private suspend fun adoptLandedPath(
        slot: UploadSlot,
        path: String,
        cachePath: Path,
        strayed: UploadOutcome?,
        outcome: UploadOutcome,
        retryingMove: Boolean,
    ): Pair<String, Path> {
        val adoptedAt = adoptedAfterRename(slot, path, strayed ?: outcome, retryingMove)
        return adoptedAt?.let { it to mount.resolveCachePath(it) } ?: (path to cachePath)
    }

    /**
     * The attempt landed after a rename moved the row: the item moves to the new path by its id and the row adopts it,
     * so there is never a second upload or a leftover at the old path. Returns the new path, or null when the slot was not
     * renamed (a delete or reap: the next enumeration decides) or no pending row waits. [retrying]: [path] is already new.
     */
    private suspend fun adoptedAfterRename(
        slot: UploadSlot,
        path: String,
        outcome: UploadOutcome?,
        retrying: Boolean,
    ): String? {
        val landed = outcome?.landedWithoutRow ?: return null
        val current = renamedTo(slot, path) ?: path.takeIf { retrying } ?: return null
        return current.takeIf { mount.adoptLandedAfterRename(landed, it) }
    }

    private fun renamedTo(slot: UploadSlot, path: String): String? =
        uploadSlots.entries.firstOrNull { it.value === slot }?.key?.takeIf { PathNormalizer.nfc(it) != PathNormalizer.nfc(path) }

    override fun holdsHandles(connectionId: String): Boolean = handles.paths[connectionId]?.isNotEmpty() == true

    override fun onConnectionClosed(connectionId: String) {
        downloads.cancelConnection(connectionId)
        val paths = handles.disconnect(connectionId)?.values?.takeIf { it.isNotEmpty() } ?: return
        // Abandoned writes never reach closeHandle; their sizes are taken off the IPC thread.
        recoveryUploadScope.launch {
            for (path in paths.toSet()) {
                ensureActive()
                accountCacheFileOnDisk(path)
                if (!handles.isOpen(path)) stagedWrites.forgetPublished(path)
                releasedCopies.release(path)
                deletedOpen.closed(path)
            }
        }
    }
}

private fun uploadCompleted(path: String, handleId: String, outcome: UploadOutcome) =
    HydrationEvent.Completed(
        path = path,
        handleId = handleId,
        direction = HydrationEvent.Completed.Direction.UPLOAD,
        ok = true,
        skipped = !outcome.sent,
        wantsEntry = true,
        landedEtag = outcome.landedEtag,
        landedContentId = outcome.landedContentId,
    )

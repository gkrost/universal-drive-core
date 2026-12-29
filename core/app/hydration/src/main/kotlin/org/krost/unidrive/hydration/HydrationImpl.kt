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

// One class for the mount hydration front-end: the upload queue, the open set, the cache budget and
// the archive#658 health view. Accepted as a LargeClass in-source rather than split.
@Suppress("LargeClass", "LongParameterList") // one parameter per tuning knob; see the baseline entries this replaces
class HydrationImpl(
    // archive#560 U3: the mount operations (hydrate, upload, remote create/delete/rename) run on the mount
    // front-end; this class owns the upload queue, the open set and the cache budget on top of it.
    internal val mount: MountEngine, // gkrost/unidrive-cli#848: the retry admission resolves the cache path through it
    internal val stateDb: StateDatabase, // gkrost/unidrive-cli#848: the retry admission reads the row it re-queues
    internal val recoveryUploadScope: CoroutineScope = defaultRecoveryUploadScope(), // gkrost/unidrive-cli#848: the rounds and the retry submission launch here
    internal val statsFlushMs: Long = 0, // gkrost/unidrive-cli#606: the hydration_stats access-flush sweep; 0 = off (tests drive the flush)
    // Upload-queue tuning. The waiting depth bounds how many submitted-but-
    // not-yet-running uploads the daemon holds; a burst beyond it suspends
    // the open_write callers (back-pressure towards the client) instead of
    // growing the queue. A failed upload is retried up to [maxUploadAttempts]
    // times, with [uploadRetryDelaysMs][i] preceding retry i+1; the transfer
    // permit is released during the wait so a backing-off path never starves
    // the daemon-wide budget.
    val uploadQueueDepth: Int = DEFAULT_UPLOAD_QUEUE_DEPTH,
    val maxUploadAttempts: Int = DEFAULT_MAX_UPLOAD_ATTEMPTS,
    val uploadRetryDelaysMs: List<Long> = DEFAULT_UPLOAD_RETRY_DELAYS_MS,
    // Stall watchdog (the mount-upload hang, archive#613): one transfer
    // attempt that has made no progress — no byte progress from the provider —
    // for this long is cancelled and runs the normal failed-attempt path (the
    // row is stamped, `failed` with retry_scheduled goes out, the retry ladder
    // runs, a `completed` ends it), so the path's slot is freed and later
    // hand-overs of the same path queue behind a bounded wait, not a lost
    // wakeup. 0 or less disables the watchdog.
    val uploadStallTimeoutMs: Long = DEFAULT_UPLOAD_STALL_TIMEOUT_MS,
    // Minimum wall-clock gap between `uploading` progress events per attempt;
    // coalesces provider progress callbacks to at most a few per second per
    // file. 0 emits every callback (tests).
    val uploadProgressMinIntervalMs: Long = DEFAULT_UPLOAD_PROGRESS_MIN_INTERVAL_MS,
    // archive#450: per-profile budget of the hydration cache in bytes (`hydration_cache_max_bytes`);
    // 0 = unlimited, below 0 = no content cache (#404): every read fetches from the provider and a clean
    // copy leaves with its last read handle. See [evictCache], [reclaimOnLastClose].
    private val cacheMaxBytes: Long = DEFAULT_CACHE_MAX_BYTES,
    // archive#450: a cache file used within this window is never evicted: a read that has just been served
    // is not in the open-set until the handle is registered, and a client that is about to open it
    // would otherwise be handed a path that vanishes.
    private val cacheAccessGraceMs: Long = CACHE_ACCESS_GRACE_MS,
    // archive#450: after a close or an upload completion the eviction pass runs once this much later, one
    // pass for any number of triggers (it walks the whole cache directory). 0 = immediately.
    private val evictionDelayMs: Long = EVICTION_DELAY_MS,
    // archive#728: at most one triggered walk per this interval (see [EVICTION_MIN_INTERVAL_MS]). 0 = a
    // trigger walks whenever the pass is due (tests of the accounting alone).
    private val evictionMinIntervalMs: Long = EVICTION_MIN_INTERVAL_MS,
    // archive#493: a row whose last upload attempt failed is replayed this much after the start instead of at once, so work
    // that can succeed (and the client's fresh writes) goes first. 0 = replay at once, as before.
    private val failedReplayDelayMs: Long = DEFAULT_FAILED_REPLAY_DELAY_MS,
    // gkrost/unidrive-cli#70: an upload that used all its attempts is offered again in this process: round i (1-based) starts
    // exhaustedRetryDelaysMs[i-1] after the previous round gave up, and the list's length is the cap. Empty = never (only
    // the next daemon start replays the row, as before).
    val exhaustedRetryDelaysMs: List<Long> = DEFAULT_EXHAUSTED_RETRY_DELAYS_MS,
    // archive#652: where finished transfers are recorded (the daemon opens it per mount profile); null = no history.
    // The history never fails or slows a transfer: every call on it only hands a snapshot to its writer queue.
    internal val history: TransferHistory? = null, // gkrost/unidrive-cli#848: the retry records its outcome through it
) : Hydration {

    /** Test seam to hold a startup cache scan in flight and verify cancellation between entries. */
    internal var cacheScanCheckpoint: () -> Unit = {}

    /**
     * Test seam for the slot-release window (#210): runs between the last decrement of a slot's pending count and the
     * removal of the slot's map entries, so a test can land a concurrent submit inside that window deterministically.
     * Production runs nothing.
     */
    internal var slotReleaseWindow: () -> Unit = {}

    /**
     * Test seam for the rekey window (#234): runs after a rename's re-key found the moved slot's count at zero and before
     * it removes the slot's new entry, so a test can land a submit for the new path inside that window. Production runs
     * nothing.
     */
    internal var slotRekeyWindow: () -> Unit = {}

    /**
     * Test seam (archive#729): one call for every row the replay asks its containment pass for the cache copy of. A
     * replay that starts from the rows calls it once per uploaded row; one that starts from the cache calls it
     * once per cache file.
     */
    internal var replayProbeCheckpoint: () -> Unit = {}

    /** Test seam (archive#728): how many full walks of the cache directory this instance made. */
    internal val cacheWalkCount = AtomicInteger(0)

    /** Test seam (archive#728): fired with the size of each row batch one eviction pass asks the database about. */
    internal var onDispositionBatch: (Int) -> Unit = {}

    /**
     * Stop all background work owned by this hydration layer before its state DB closes (gkrost/unidrive-cli#72, owner decision
     * 2026-11-02). From now on no upload attempt starts: queued uploads, retries and replays stay pending rows (state.db is the
     * queue; the next start sends them). The attempts that are transferring right now get up to [drainMs] to finish; then the
     * scope is cancelled and joined as before. A download, a cache pass, or an upload that waits for its turn, a transfer permit
     * or the end of a retry backoff does not hold the stop. A cancelled upload keeps what the provider stored for a resume (a
     * OneDrive upload session); a provider without one sends the file again from byte 0 at the next start.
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

    // gkrost/unidrive-cli#72: set when a stop begins; no transfer attempt starts after it.
    @Volatile private var stopping = false

    // gkrost/unidrive-cli#72: the upload workers whose transfer attempt runs right now (they hold a transfer permit), and those
    // whose attempt has just landed and that are writing its outcome down: what a stop waits for. A worker leaves the set when
    // its attempt fails (a retry backoff does not hold a stop) and when it ends.
    private val transferringWorkers: MutableSet<Job> = ConcurrentHashMap.newKeySet()

    // gkrost/unidrive-cli#72: the upload worker a transfer attempt runs for, found from inside the attempt's own coroutines.
    private class UploadWorker(val handleId: String) : AbstractCoroutineContextElement(UploadWorker) {
        companion object Key : CoroutineContext.Key<UploadWorker>

        @Volatile var job: Job? = null
    }

    /**
     * gkrost/unidrive-cli#72: one transfer attempt, entered once it holds its transfer permit. The worker is on record for the
     * drain before the stop flag is read, so a stop either sees the worker or the worker sees the stop; a stopping daemon starts
     * no transfer (the upload stays a pending row). A provider call that returns keeps the worker on record while its outcome is
     * written. A call that throws takes it off here; [backOff] takes it off before the retry wait.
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
     * On record for the drain, then the stop flag is read. A stop that begins between the two either sees the worker or is
     * seen by it. A daemon that is already stopping takes the worker back off and answers false: the attempt does not start.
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
     * archive#560 U3 compatibility adapter: hydration over the mount front-end of [syncEngine] (`MountEngine.over`,
     * the one instance per engine the daemon wiring uses too). It keeps the call sites that build hydration on
     * a `SyncEngine` (`unidrive sync`, the tests) as they were until mount profiles get their own host (U4, U6).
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
        0, // statsFlushMs: the compat ctor's callers (the tests) drive the flush themselves (gkrost/unidrive-cli#606)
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
        // gkrost/unidrive-cli#72: the limits that shape the upload queue are fixed values, not profile settings; the log says which ones run.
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

    // The read-only views (Recents, ...): their listing, and the real item a read verb on a view path is run on.
    private val views = HydrationViews(mount)

    // archive#778: the daemon's pause, shared with the downloads of the mount front-end. Internal so the
    // #1073 hold helpers beside this file (and the retry admission) can read the gate's state.
    internal val pause: PauseGate = mount.pause

    internal val stampingEvents = StampingEvents() // internal: the collaborators beside this file emit through it
    override val events: Flow<HydrationEvent> = stampingEvents.flow.asSharedFlow()
    override suspend fun emitInOrder(event: HydrationEvent): Boolean = true.also { stampingEvents.emit(event) } // #445 item 7

    private val handles = ConnectionHandles()
    internal val openSets = handles.paths

    override fun hasRegisteredWriteHandle(connectionId: String, handleId: String, path: String): Boolean =
        handles.hasWrite(connectionId, handleId, path)

    // Per-path mutex for `create`. Without this, two concurrent
    // `hydration.create(samePath)` callers can both pass the
    // `stateDb.getEntry == null` existence check before either has
    // upserted its row, then both proceed to TRUNCATE_EXISTING the
    // same cache file (clobbering one writer's content) and both
    // return Ok. The mutex serialises the check+materialise+upsert
    // tuple per-path; the second caller wakes after the first's
    // upsert and correctly returns PathExists. gkrost/unidrive-cli#438: a
    // path's entry lives only while somebody holds or waits for it.
    private val createLocks = PathLocks()

    // Per-path serialization for background uploads.
    //
    // When the same file is saved multiple times in quick succession,
    // each dirty close launches a background upload against the same
    // cachePath. Without serialization an older upload can finish after
    // a newer one, overwriting the remote with stale bytes and marking
    // the row synced with the wrong mtime.
    //
    // A single ConcurrentHashMap<String, UploadSlot> replaces the former
    // two-map design (uploadMutexes + uploadPendingCounts). The
    // increment-or-create runs in ConcurrentHashMap.compute(), and the
    // decrement-and-remove re-decides the removal under the same bin lock
    // (removeDyingSlot): a submit that joins a dying slot between its
    // decrementAndGet()→0 and the removal keeps the entry in the map, and its
    // own release removes it at zero. This closes the race in the old design
    // where the decrement and the remove were NOT atomic and the removal did
    // not re-read the count: a concurrent submitter B could bump the count and
    // join the same mutex between A's decrement and A's remove, leaving B holding a
    // mutex that A then deleted, causing a later submitter C to create a fresh
    // mutex — so B and C would run concurrently for the same path.
    private data class UploadSlot(
        val mutex: Mutex,
        val pending: AtomicInteger,
        // Live worker coroutines of this slot, for cancelUpload. Registered on
        // launch; pruned by cancelUpload (completed jobs report false on
        // cancel). Dies with the slot when pending drops to zero.
        val jobs: ConcurrentLinkedQueue<Job> = ConcurrentLinkedQueue(),
        // archive#658: when the slot's first outstanding upload was submitted (epoch ms): how long a dirty
        // overwrite, which has no never-uploaded row to carry the stamp, has been waiting.
        val enqueuedAtMs: Long = System.currentTimeMillis(),
    ) {
        // archive#1095: epoch ms at which the slot's running upload starts its next attempt while it waits in a retry backoff
        // (set before the failed event goes out, cleared when the backoff ends); null otherwise. Read by the status.
        @Volatile var retryAtMs: Long? = null

        // gkrost/universal-drive-core#1385: the path the running attempt uploads to (a rename rekeys the slot, not it); null between.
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
    internal fun isUploading(path: String): Boolean = uploadSlots.containsKey(path) // gkrost/unidrive-cli#848: busy while a slot holds the path

    // gkrost/unidrive-cli#584: the old spelling of each never-uploaded file the user renamed by its case only (keyed by the new
    // spelling, NFC): what a stale cloud item of that file is looked for under once its upload ends ([settleStaleSpelling]).
    private val caseRenamedFrom = ConcurrentHashMap<String, String>()
    private val abandons = UploadAbandons { mount.abandonNewUpload(it) } // gkrost/universal-drive-core#1385

    // gkrost/unidrive-cli#23: the running downloads of open_read and hydrate, one per path, each stopped when the last caller
    // waiting for it is cancelled. [SharedRead.tx] is the history handle of the caller that started it.
    private data class SharedRead(
        val cache: MountEngine.HydratedCache,
        val tx: TransferHandle?,
    )

    // gkrost/unidrive-cli#438: a download whose last caller left as it finished has no caller to end its history row.
    private val downloads =
        SharedDownloads<SharedRead>(
            recoveryUploadScope.coroutineContext[Job],
            onUnclaimed = { it.tx.endDownloadFailed(CancellationException("the last caller stopped waiting")) },
        )

    /**
     * gkrost/unidrive-cli#23: the gap between two `downloading` events of one waiting request (about two a second, the most a
     * client shows); 0 or less sends none. A test seam: the test harness turns it off.
     */
    @Volatile internal var downloadProgressIntervalMs: Long = DEFAULT_DOWNLOAD_PROGRESS_INTERVAL_MS

    /**
     * gkrost/unidrive-cli#1211: delays preceding the 2nd and 3rd attempt of a mount folder create ([mkdir]'s bounded
     * retry of a transient provider failure). A test seam: the tests keep the defaults (virtual time advances them).
     */
    @Volatile internal var mkdirRetryDelaysMs: List<Long> = DEFAULT_MKDIR_RETRY_DELAYS_MS

    /** Test seam (gkrost/unidrive-cli#23): how many reads and hydrates wait for the download of [path] now. */
    internal fun downloadWaiterCount(path: String): Int = downloads.waiterCount(path)

    // archive#658: transfer attempts that hold a transfer permit right now (the rest of the slots wait for
    // their path's turn, the daemon-wide budget, or a retry backoff).
    private val uploadsInFlight = AtomicInteger(0)

    // archive#1200: the same attempts by path (one per path: uploads of a path are serialised), for `daemon.status.uploads.running`.
    // Memory only; the paths leave this object only through the authenticated local IPC reply.
    private class RunningUpload(val startedAtMs: Long) {
        @Volatile var done: Long = 0L

        @Volatile var total: Long = 0L
    }
    private val runningUploads = ConcurrentHashMap<String, RunningUpload>()

    // archive#658: false until a cache walk has been reconciled into [cacheBytes] (the accounting starts empty,
    // so before that its total says nothing). Thereafter the health view reads the running total and
    // walks reconcile it periodically.
    @Volatile private var cacheSeeded = false
    private val cacheMeasuring = AtomicBoolean(false)

    // Waiting-slot budget for the upload queue. Acquired by the submitting
    // caller (open_write / replay) and released only when the job actually
    // acquires a transfer permit — so the bound covers uploads waiting either
    // for their per-path turn or for the daemon-wide budget. A burst beyond
    // [uploadQueueDepth] suspends the submitter: back-pressure towards the
    // client instead of unbounded queue growth.
    private val queueSlots = Semaphore(uploadQueueDepth)
    internal fun uploadQueueHasRoom(): Boolean = queueSlots.availablePermits > 0 // gkrost/unidrive-cli#848: busy when full

    // archive#450: when each path was last opened, created or written through this instance (epoch ms), for
    // the least-recently-used order. After a restart a path has no entry and the file's own access and
    // modification times stand in.
    private val lastAccess = ConcurrentHashMap<String, Long>()
    internal val stats = statsFlushMs.takeIf { it > 0 }?.let { HydrationStats(stateDb, recoveryUploadScope, it) } // gkrost/unidrive-cli#606: the hydration_stats write half, null while off
    private val evictionMutex = Mutex()
    private val evictionRequested = AtomicBoolean(false)

    // archive#728: the size of the hydration cache as the sites that change it account it ([accountCacheFile],
    // [forgetCacheFile]), for the cheap "is a walk even worth it" test a trigger makes. Deliberately
    // approximate: every walk replaces the sizes it observed and drops what it did not find
    // ([reconcileAccounting]), and [EVICTION_RECONCILE_INTERVAL_MS] bounds how long a drift can persist.
    private val accountedBytes = ConcurrentHashMap<String, Long>()
    private val cacheBytes = AtomicLong(0)

    // #404: whether this layer reclaims at all. A positive budget evicts over budget and a disabled cache
    // (below 0) reclaims every clean copy; 0 = unlimited keeps everything, as it always has.
    private val cacheReclaims: Boolean = cacheMaxBytes != 0L

    init {
        // gkrost/unidrive-cli#391: a cache copy the enumeration's reap removes (a delete seen in the cloud, a gone folder) leaves the
        // running total at once; before, it stayed in `cache.bytes` until the next walk, up to EVICTION_RECONCILE_INTERVAL_MS later.
        mount.onReapedCacheCopy { path -> forgetCacheFile(path) }
        mount.onEnumeratedPaths { parentBackOffers.onEnumerated(it) } // gkrost/unidrive-cli#951: evidence that a gone folder exists again
        mount.onFolderListed { parentBackOffers.onFolderListed(it) }
        pause.onResume { recoveryUploadScope.launch { offerFailedPendingUploadsAgain() } } // test drive 2 E3
    }

    // archive#728: epoch ms of the last walk of the cache directory (0 = none yet). One walk per
    // [evictionMinIntervalMs] and never two at once ([evictionMutex]); a trigger inside the interval is
    // dropped, not queued — triggers keep coming while the mount is used.
    private val lastWalkAtMs = AtomicLong(0L)

    companion object {
        // A provider refusal must not hot-loop, but unchanged local bytes get another chance after transient provider-side
        // state can expire.
        private const val UPLOAD_REFUSAL_RETRY_AFTER_MS = 6L * 60 * 60 * 1000

        /**
         * gkrost/unidrive-cli#72 (owner decision 2026-11-02): how long a daemon stop waits for the uploads that are transferring
         * when it begins, before it cancels them. The daemon's stop deadline is this plus its cleanup headroom.
         */
        const val UPLOAD_DRAIN_MS: Long = 10_000

        // gkrost/unidrive-cli#145: the status of a plan's refusal ([planLimitOf]).
        private const val HTTP_PAYMENT_REQUIRED = 402

        // gkrost/unidrive-cli#182: the name a replaced file has while the source takes its name ([parkingPathFor]).
        private const val REPLACE_PARKING_SUFFIX = org.krost.unidrive.FrozenNames.REPLACE_PARKING_SUFFIX
        private const val REPLACE_PARKING_ATTEMPTS = 100
        private const val HTTP_CONFLICT = 409
        private const val PROVIDER_CAUSE_DEPTH = 5
        private const val CASE_RENAME_MEMORY = 1024

        /** Default bound on uploads waiting to run (see [uploadQueueDepth]). */
        const val DEFAULT_UPLOAD_QUEUE_DEPTH = 256

        /** Default attempts per queued upload (see [maxUploadAttempts]). */
        const val DEFAULT_MAX_UPLOAD_ATTEMPTS = 3

        /** Delays preceding retries 2..N of a queued upload (see [uploadRetryDelaysMs]). */
        val DEFAULT_UPLOAD_RETRY_DELAYS_MS = listOf(2_000L, 10_000L)

        /**
         * gkrost/unidrive-cli#1211: delays preceding the 2nd and 3rd attempt of a mount folder create
         * ([mkdirRetryDelaysMs]); the list's length is the retry count, so the default 3 attempts total (3 × 3 = the
         * worst case for a provider that runs its own ladder, Internxt's via #1209).
         */
        val DEFAULT_MKDIR_RETRY_DELAYS_MS = listOf(250L, 1_000L)

        /** gkrost/unidrive-cli#1211: the provider statuses a mount folder create retries (see [isTransientFolderCreateFailure]). */
        private val RETRYABLE_FOLDER_CREATE_STATUSES = setOf(500, 502, 503, 504)

        /**
         * Default idle window of the per-attempt stall watchdog (see [uploadStallTimeoutMs]).
         * Deliberately shorter than the client's 15-minute settle timeout, so the failed-attempt
         * path (and its `completed`) reaches a live client within one settle window.
         */
        const val DEFAULT_UPLOAD_STALL_TIMEOUT_MS: Long = 10L * 60 * 1000

        /** Default coalescing gap for `uploading` progress events (see [uploadProgressMinIntervalMs]). */
        const val DEFAULT_UPLOAD_PROGRESS_MIN_INTERVAL_MS = 400L

        /** gkrost/unidrive-cli#23: default gap between two `downloading` events of one request (see [downloadProgressIntervalMs]). */
        const val DEFAULT_DOWNLOAD_PROGRESS_INTERVAL_MS = 500L

        /**
         * archive#450: the cache budget a host gets when it passes none: unlimited. The product default is the
         * config's (SyncConfig.DEFAULT_HYDRATION_CACHE_MAX_BYTES, :app:sync, which this module no longer depends on,
         * archive#560 U3): a profile without `hydration_cache_max_bytes` keeps no content cache (#404).
         */
        const val DEFAULT_CACHE_MAX_BYTES: Long = 0L

        /** #404: a cache budget below 0 means the profile keeps no content cache; 0 itself stays unlimited. */
        const val CACHE_DISABLED_BYTES: Long = -1L

        const val CACHE_ACCESS_GRACE_MS: Long = 60_000
        const val EVICTION_DELAY_MS: Long = 5_000

        /**
         * archive#728: a triggered pass walks the cache at most once per this interval. The walk stats every
         * cache file (8.6k files and 20 GiB on the live profile, a third of the daemon's filesystem
         * samples), while the triggers — every handle close, every completed upload — used to overlap
         * walk after walk all day. The budget bounds disk usage, not latency, so a minute of overshoot
         * (bounded by one minute of mount writes) buys the difference.
         */
        const val EVICTION_MIN_INTERVAL_MS: Long = 60_000

        /**
         * archive#728: the accounting drift safety net. The running byte counter is maintained by the sites
         * that change the cache, and every walk reconciles it with what it found; this is the longest a
         * drift can survive before a triggered pass walks anyway. Drift comes from a cache copy deleted
         * outside this layer (the enumeration's reap), a crash between a delete and its accounting, or a
         * write the accounting did not observe.
         */
        const val EVICTION_RECONCILE_INTERVAL_MS: Long = 10L * 60_000

        /** archive#728: cache files one `alive_entries` query classifies in an eviction pass. */
        const val EVICTION_DISPOSITION_BATCH: Int = 128

        /** How many blocked entries `daemon.status` lists (the rest are counted): the cap of the collision paths there is 50 as well. */
        const val BLOCKED_ITEMS_CAP: Int = 50

        /** How many running uploads `daemon.status` names (the rest are counted). */
        const val RUNNING_ITEMS_CAP: Int = 20

        /** archive#658: how long a status request waits for the very first reading (it has nothing to serve until then). */
        const val UPLOAD_SNAPSHOT_WAIT_MS: Long = 1_000

        /**
         * gkrost/unidrive-cli#70: default rounds of the in-process retry of an upload that used all its attempts (see
         * [exhaustedRetryDelaysMs]): 5, 15, 30, 60 and 60 minutes, then only a daemon start replays the row.
         */
        val DEFAULT_EXHAUSTED_RETRY_DELAYS_MS = listOf(5L, 15L, 30L, 60L, 60L).map { it * 60_000 }

        /** archive#493: default delay of the replay of rows whose last upload attempt failed (see [failedReplayDelayMs]). */
        const val DEFAULT_FAILED_REPLAY_DELAY_MS: Long = 10L * 60 * 1000

        // Temp files the engine stages beside their destination (`<name>.hydrating-<uuid>` for a
        // download); a crash leaves them behind.
        private const val STALE_TEMP_AGE_MS = 60L * 60 * 1000
        private val STAGING_DOWNLOAD_SUFFIX =
            Regex("""\.hydrating-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(?:\.(?:part|resume|resume-new)""" + Regex.escape(org.krost.unidrive.FrozenNames.STAGING_SUFFIX) + """)?$""")
    }

    private fun touch(path: String) {
        lastAccess[path] = System.currentTimeMillis()
        stats?.access(path) // gkrost/unidrive-cli#606: remembered, flushed in batches (never a write per read)
    }

    internal val lastAccessPaths: Set<String> get() = lastAccess.keys.toSet()

    // Whether the cache file of [path] lies inside the profile's cache folder: the engine's resolution refuses one
    // that would not (SecurityException). A verb that would read, write or delete that file answers invalid_path
    // instead, before anything is touched. A name the platform cannot hold at all (InvalidPathException) is left to
    // the verb, which reports it as before.
    private fun resolvesInsideCache(path: String): Boolean =
        try {
            mount.resolveCachePath(path)
            true
        } catch (_: SecurityException) {
            false
        } catch (_: java.nio.file.InvalidPathException) {
            true
        }

    // A name this engine will not create: one the host's file system cannot hold (the cache keeps a file or folder of
    // that name; on Windows the Win32 rules), or one whose cache file would lie outside the cache folder.
    private fun refusedNewName(path: String): Boolean = mount.localNameIssue(path) != null || !resolvesInsideCache(path)

    // A new name the provider refuses by its own rules before any request (Internxt's `internxt_strict_names`), answered
    // with the provider's typed reason (`name_incompatible: <rule>`). Asked before the host's rules, so the answer is the
    // same on every platform; a provider without such rules answers nothing.
    private fun providerRefusal(path: String): HydrationError? = mount.providerNameIssue(path)?.let { HydrationError.NameRefused(it, null) }

    override suspend fun openForRead(connectionId: String, handleId: String, path: String): OpenResult =
        handles.admit(connectionId, handleId, { OpenResult.Failed(it) }) {
            when (val target = views.readTarget(path)) {
                is HydrationViews.ReadTarget.Real -> stateDb.strictNameRefusal(target.path)?.let { OpenResult.Failed(it) } ?: openForReadAt(connectionId, handleId, target.path)
                HydrationViews.ReadTarget.Missing -> OpenResult.Failed(HydrationError.UnknownPath)
            }
        }

    // The read of a real path; a view entry is read through the real item's path (see [HydrationViews]).
    private suspend fun openForReadAt(connectionId: String, handleId: String, path: String): OpenResult {
        if (!resolvesInsideCache(path)) return OpenResult.Failed(HydrationError.InvalidPath)
        // archive#1040 M4: a read would download over an edit whose cache copy has not followed its rename yet.
        if (renames.blocks(path)) return OpenResult.Failed(HydrationError.Busy)
        val entry = stateDb.getEntry(path)
            ?: return OpenResult.Failed(HydrationError.UnknownPath)
        // An excluded item is kept local: a copy this machine already holds is served, but its cloud content is
        // never downloaded for a read.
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
        // A warm read is a row read and a stat, not a download: it is answered here, so none of the shared download's
        // machinery (a deferred, a waiter, a progress ticker) spins up for it and no history handle starts. The locked
        // re-check inside ensureHydrated still answers the cold path for a caller that raced past this check; a name the
        // platform cannot hold resolves nowhere (runCatching), and the full path answers for it, as before.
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
        // archive#652: a cold read is a download in the history; a warm serve never starts the handle, so it leaves no row.
        val tx = history?.begin(TransferDirection.DOWNLOAD, path, bytesTotal = entry.remoteSize.takeIf { it > 0 })
        // The history handle of the download this read got its bytes from (another read's when it joined that one); null until
        // then: a download that fails or is cancelled finishes its handle itself (see awaitDownload).
        var served: TransferHandle? = null

        val copy = try {
            // Always emit Hydrating + Hydrated, even when MountEngine returns a warm cache
            // without downloading: subscribers should see a consistent event stream
            // regardless of cache state; the cache layer is an implementation detail of
            // MountEngine, not part of the Hydration SPI contract.
            stampingEvents.emit(HydrationEvent.Hydrating(path))
            val hydrated =
                when (val outcome = awaitDownload(path, SharedDownloads.Waiter(connectionId, handleId), tx)) {
                    is SharedDownloads.Outcome.Done -> outcome.value.also { served = it.tx }.cache.also { coroutineContext[StreamedRead]?.checkUnchanged(path) } // #1407: a drop no poll saw fails a streamed read
                    SharedDownloads.Outcome.Cancelled -> return cancelledRead(path, handleId)
                }
            val p = hydrated.path
            val bytes = java.nio.file.Files.size(p)
            accountCacheFile(path, bytes)
            // Re-read the row after hydration: ensureHydrated persists the freshly
            // downloaded size as remoteSize (and a concurrent enumeration may also have
            // refreshed it), so comparing the cache against the pre-hydration snapshot
            // would spuriously trip the size guard when the remote changed size since the
            // last enumeration. Fall back to the snapshot if the row vanished.
            val current = stateDb.getEntry(path) ?: entry
            // Never hand the co-daemon a short/incomplete cache for a known-sized
            // file: a partial hydration would surface to the mount as a silent
            // 0-byte/short read, which a file-manager copy turns into a corrupt
            // 0-byte destination. Fail loudly (→ EIO, retryable) instead of serving
            // truncated content as success.
            // An unsynced edit is served as it is: its size is its own (archive#1070).
            val remoteExpectsFullFile = current.remoteId != null && !current.isFolder && current.remoteSize > 0 && current.editBase == null
            if (remoteExpectsFullFile && bytes != current.remoteSize) {
                throw IllegalStateException(
                    "incomplete hydration for $path: cached $bytes of ${current.remoteSize} bytes",
                )
            }
            served.endDownload(bytes)
            stampingEvents.emit(HydrationEvent.Hydrated(path, bytes, fetched = hydrated.fetched)); if (hydrated.fetched) stats?.placement(path, HydrationStats.PLACED_BY_READ) // gkrost/unidrive-cli#606: the download placed the content
            stampingEvents.emit(
                HydrationEvent.Completed(
                    path = path,
                    handleId = handleId,
                    direction = HydrationEvent.Completed.Direction.DOWNLOAD,
                    ok = true,
                ),
            )
            // gkrost/unidrive-cli#171: the name of the bytes served, so a client knows what its copy holds without a listing: the one
            // the mount bound to the copy as it served it (what the download read, or the row a warm copy was served by), never a
            // row read afterwards, which a refresh may have moved past these bytes. None for a copy with an unsynced edit and for a
            // kept-local (excluded) copy. gkrost/unidrive-cli#707: the etag by the same rule (OpenReadNames.kt).
            hydrated
        } catch (e: CancellationException) {
            // The request or the daemon was stopped: a cancellation, not a failed download (gkrost/unidrive-cli#80).
            served.endDownloadFailed(e)
            throw e
        } catch (e: Exception) {
            // A genuinely-gone read (provider download still not-found after the
            // archive#176 re-resolve) must surface a typed not_found token so the mount
            // maps it to ENOENT, not the catch-all EIO. A stored object of a different
            // size than the drive reports (archive#536) is not a gone file: its own
            // token carries the numbers. Any other failure stays Generic (→ EIO).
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
            openForWriteAdmitted(connectionId, handleId, path, cachePath, baseEtag, mtimeMillis)
        }

    private suspend fun openForWriteAdmitted(
        connectionId: String,
        handleId: String,
        path: String,
        cachePath: Path,
        baseEtag: String?,
        mtimeMillis: Long?,
    ): OpenResult {
        if (!resolvesInsideCache(path)) return OpenResult.Failed(HydrationError.InvalidPath)
        if (renames.blocks(path)) return OpenResult.Failed(HydrationError.Busy) // archive#1040 M4, see openForReadAt
        // The trash namespace is read-only: no upload is queued for a change there. The copy the client holds is
        // untouched (a refusal is not a delete), the client says why from the `read_only` token.
        if (mount.isReadOnlyPath(path)) return OpenResult.Failed(HydrationError.ReadOnly)
        val entry = stateDb.getEntry(path)
            ?: return OpenResult.Failed(HydrationError.UnknownPath)
        // The client hands the cache path back. Only a file inside the profile's cache folder is uploaded: the path
        // create / open_write_begin / open_read handed out, or another spelling of a file there (compared on real
        // paths, so a link cannot lead out). Anything else is refused before any state is touched or upload queued.
        if (!isInsideCacheFolder(mount.hydrationCacheDir(), cachePath)) return refusedOutsideCache(path, cachePath, log)
        // The client's set time rides the write: the copy carries it to the row's watermark and the provider fields
        // (ClientSetTime.kt), stamped before any upload is queued.
        mtimeMillis?.let { carryClientSetTime(path, cachePath, it, log) }
        touch(path)
        exhaustedRounds.remove(path) // gkrost/unidrive-cli#70: new bytes from the client get the full rounds again
        // archive#660: a rule file of the ignore rules takes effect for the next decision, this file's own included.
        mount.ignoreRuleFileWritten(path)

        // Excluded paths (exclude_patterns, ignore rules) are keep-local: the write is
        // accepted — the editor's bytes are real local content — but the
        // upload never runs. Refusing would break the editors and tools that
        // legitimately create *.tmp / ~$ scratch files through the mount;
        // running the upload would hit the engine's keep-local guard anyway
        // and answer hydrated, marking a file in sync that is not in the
        // cloud. The skipped event (not hydrating/hydrated) plus a Completed
        // carrying the excluded token tell the client both facts.
        if (mount.isExcludedPath(path)) {
            // The engine's keep-local branch uploads nothing but advances the row's
            // local watermark (last_synced); without it the co-daemon's recovery
            // scanner replays this file's open_write on every mount, forever.
            runCatching { mount.uploadFromCache(path, cachePath) }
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
            return OpenResult.Ok(cachePath, excluded = true)
        }

        // Optimistic-concurrency guard (archive#434): refuse a write whose base etag no
        // longer matches the row's write token BEFORE any upload runs —
        // the point is to not silently overwrite a newer remote version, so the
        // refusal must happen before the background upload can clobber it. The
        // comparison is against the ENGINE's row: a client holding a stale view
        // (its base etag predates the last enumeration) gets `conflict` and keeps
        // both copies. A row with no token (never uploaded, or a provider that
        // exposes none) cannot be guarded — there is no remote version to lose.
        //
        // The token is SyncEntry.writeToken: the provider's own write token where the row has one (OneDrive: the
        // Graph eTag), else remoteHash (Internxt's version token). A base etag the client got before the row had a
        // version (the content hash) still passes while the content is the same (SyncEntry.isBasedOn). The upload
        // then hands the base to the provider as If-Match when the provider takes it (MountEngine
        // .uploadMountWriteFromCache): the cloud refuses a version that moved on between this check and the
        // transfer, and OneDrive keeps both copies.
        val writeToken = entry.writeToken
        if (baseEtag != null && writeToken != null && !entry.isBasedOn(baseEtag)) {
            return OpenResult.Failed(HydrationError.Conflict)
        }

        // archive#1070/#1069: from here the cache copy holds an edit the cloud has not seen, and the upload below may fail
        // or be cut short by a stop. The row remembers the version the edit started from (the client's, else the
        // row's now), so that the replay at the next start sends it from that base and nothing downloads over it.
        // An edit begun by open_write_begin has been noted since then.
        if (entry.remoteId != null) stateDb.markEdited(path, baseEtag ?: writeToken.orEmpty())
        // gkrost/unidrive-cli#1452: the row of a file the cloud has never seen takes its copy's size here, so `status` counts the
        // bytes as pending while the upload waits or runs; no copy to size (that upload fails) leaves the create-time 0.
        if (entry.remoteId == null) runCatching { Files.size(cachePath) }.getOrNull()?.let { stateDb.recordPendingWriteSize(path, it) }
        val precondition = baseEtag ?: stateDb.getEntry(path)?.editBase?.ifEmpty { null } // live drive F1: never unconditional

        // Crash-recovery replay: the co-daemon's cache_scanner fires open_write with
        // handle_id = "recovery-<n>" for each cache file whose mtime exceeds the
        // last_synced watermark. These calls happen BEFORE the FUSE mount goes live,
        // and a synchronous upload of a large file (e.g. 650 MB) would block the
        // co-daemon indefinitely — the mountpoint would never appear.
        //
        // For recovery handles, launch the upload on recoveryUploadScope and return Ok once it holds
        // its place in the waiting queue, so the co-daemon can proceed to mount(). The upload still runs;
        // on failure, markUploadFailed stamps the row so `unidrive doctor` can surface
        // the gap. The connection is already registered in openSets so closeHandle
        // from the co-daemon's paired close_handle call cleans it up normally.
        if (handleId.startsWith("recovery-")) {
            handles.register(connectionId, handleId, path)
            launchSerializedUpload(path, cachePath, handleId, precondition)
            return OpenResult.Ok(cachePath)
        }

        // Normal dirty close (FUSE release): the co-daemon fires open_write after the
        // user's close() already returned 0. Uploading synchronously here blocks the
        // FUSE release for the entire cloud upload — freezing the file manager (Dolphin,
        // Nautilus) for minutes on large files. Background the upload the same way the
        // recovery- path does: register the handle immediately, return Ok once the upload holds its place in
        // the waiting queue (that wait is the back-pressure of ipc-write-protocol.md section 6: it lasts only
        // while uploadQueueDepth uploads wait), and let the upload run on recoveryUploadScope. Durability across crashes is provided by the
        // co-daemon's cache_scanner replay (which fires recovery- handles on next mount).
        // On failure: stamp the row so `unidrive doctor` can surface the unsynced gap.
        handles.register(connectionId, handleId, path)
        rememberClientHandle(path, handleId)
        launchSerializedUpload(path, cachePath, handleId, precondition)
        return OpenResult.Ok(cachePath)
    }

    // gkrost/unidrive-cli#437: the client's handle of this upload outlives a daemon stop, so the replay at the next start reports
    // under it and `hydration.handle_status` answers the client's own id. A record that cannot be written only costs that.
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

    // gkrost/unidrive-cli#437: the upload of [handleId] ended, so no replay reports under it again.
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

    // gkrost/unidrive-cli#437: the id a replay of [path] reports under: the client's handle the unfinished upload ran for, else the
    // engine's own [fallback].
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

    // gkrost/unidrive-cli#437: a late replay keeps the handle that was on record when it was scheduled ([snapshot]). A record a
    // client's resubmission replaced during the delay belongs to that submission's own upload: the replay is a miss then.
    private fun lateReplayHandleOf(
        path: String,
        snapshot: String?,
        fallback: String,
    ): String = if (snapshot != null && recordedHandleOf(path) == snapshot) snapshot else fallback

    // Submits a background upload for [path] from [cachePath] to the daemon's
    // upload queue. Same-path uploads queue FIFO (the per-path mutex in
    // [uploadSlots] is fair); different-path uploads run up to the daemon-wide
    // per-provider transfer budget shared with the sync engine
    // ([MountEngine.withTransferPermit]) — an Explorer copy burst can never
    // exceed the provider's cap, whatever path the transfers come from.
    //
    // Back-pressure: while [uploadQueueDepth] uploads are waiting (per-path
    // turn or transfer permit), this coroutine suspends in queueSlots.acquire
    // — the open_write caller waits instead of the queue growing unboundedly.
    //
    // Retry: a failed attempt is retried up to [maxUploadAttempts] with the
    // delays in [uploadRetryDelaysMs] between attempts (the permit is released
    // during the wait). Every failed attempt stamps the row's last_error_at
    // and emits failed with retry_scheduled, so the client can distinguish
    // "the daemon will retry" from "this upload is done failing"; the final
    // failure additionally WARN-logs. Durability across daemon restarts is
    // [replayPendingUploads] (the state.db row is the durable queue).
    //
    // Map cleanup: the increment-or-create runs in ConcurrentHashMap.compute()
    // (on launch) and the decrement-and-remove re-decides the removal under the
    // same bin lock (removeDyingSlot, in the finally block) — a slot is never
    // removed while another submitter holds a count on it (#210).

    // archive#652: the logical transfer's row begins here (the wait for a waiting slot is queue time); history.retry
    // (gkrost/unidrive-cli#848) begins it at its admission, so the verb answers the row's id before the submission queues.
    private fun beginUploadRow(path: String, cachePath: Path): TransferHandle? =
        history?.begin(TransferDirection.UPLOAD, path, bytesTotal = runCatching { Files.size(cachePath) }.getOrNull(), maxAttempts = maxUploadAttempts)

    internal suspend fun launchSerializedUpload(
        path: String,
        cachePath: Path,
        handleId: String,
        baseEtag: String?,
        presetTx: TransferHandle? = null,
    ) {
        // archive#652: the logical transfer starts being queued here (the wait for a waiting slot is queue time); nothing is
        // written until it gets a transfer permit or ends. A preset row (history.retry's, begun at its admission) carries the
        // operation id the verb already answered with; the submission that drops before queueing leaves it unwritten.
        val tx = presetTx ?: beginUploadRow(path, cachePath)
        stampingEvents.emit(HydrationEvent.Queued(path, handleId))
        // Atomically create-or-get the slot and bump its pending count. The bin lock
        // held by compute() ensures that no concurrent finally-block can remove the
        // slot between the moment we decide to reuse it and the moment we increment.
        // The slot exists BEFORE the wait for a waiting place: a rename (of the file or of a folder above it)
        // that lands while this submitter waits then re-keys the slot like any other, and the upload follows it.
        val slot = uploadSlots.compute(path) { _, s ->
            (s ?: UploadSlot(Mutex(), AtomicInteger(0))).also { it.pending.incrementAndGet() }
        }!!
        // The wait is its own child job, registered with the slot like a worker: cancelUpload finds it (the slot has no
        // other job yet) and a cancel ends the wait, not the caller's request. A cancel of the CALLER itself cancels
        // the child too (it is the caller's child) and goes on up.
        val waiting = CoroutineScope(currentCoroutineContext()).async { queueSlots.acquire() }
        slot.jobs.add(waiting)
        try {
            waiting.await()
        } catch (e: CancellationException) {
            // Either way no worker will release this submission's count, and a place won in the same instant goes back.
            if (waiting.isCompleted && !waiting.isCancelled) queueSlots.release()
            releaseSlot(slot)
            if (!currentCoroutineContext().isActive) throw e
            // cancelUpload ended the wait: the submission is cancelled like a queued worker would be (same end of the
            // handle's correlation), and the caller's request goes on.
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
        // ATOMIC start: a plain launch cancelled before its first dispatch never runs its
        // body, so the slot/permit bookkeeping in the finally blocks below would be skipped
        // (slot stuck busy, queue permit lost, no Completed for the handle). ATOMIC
        // guarantees the body is entered; the ensureActive() below then turns a pending
        // cancel into the normal cancelled path. ATOMIC is a delicate API; this is the case it exists for.
        val workerTag = UploadWorker(handleId)
        @OptIn(DelicateCoroutinesApi::class)
        val worker = recoveryUploadScope.launch(workerTag, start = CoroutineStart.ATOMIC) {
            workerTag.job = coroutineContext[Job]
            // Emitted only after the slot is released (below): a client that reacts to
            // Completed by re-listing must already see pending_upload settled, not still
            // raised by the slot of the upload it was just told about.
            var completed: HydrationEvent.Completed? = null
            // Exactly-once release of this job's waiting slot: handed over to the
            // transfer-permit block inside runUploadWithRetries, or released here if
            // the job never got that far. A plain Boolean is safe — only this
            // coroutine touches it.
            var waitingSlotHeld = true
            // Coalesced progress: at most one `uploading` event per interval per
            // attempt. tryEmit — a progress callback must never suspend the
            // transfer on the event buffer.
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
                    // cancelUpload (or daemon shutdown) aborted this submission
                    // while queued, mid-transfer, or in a retry backoff: the
                    // handle's correlation must end with a cause, not hang.
                    // archive#652: neither a success nor a failure: the row, if the transfer had started, ends interrupted.
                    tx?.finish(TransferResult.INTERRUPTED, errorClass = "cancelled", attempted = tx.hasStarted)
                    // gkrost/unidrive-cli#437: a cancel by the client ends the handle; a stop leaves the upload owed, and the
                    // next start's replay reports under the handle.
                    if (!stopping) forgetClientHandle(path, handleId)
                    // gkrost/unidrive-cli#452: this completed is terminal — cancelUpload promises it to
                    // every aborted submission — so tryEmit must not run it: with the event buffer full
                    // a tryEmit returns false and the event is lost before any subscriber queue, leaving
                    // the client's handle waiting for good. emit waits for buffer room; the coroutine is
                    // already cancelled, so the wait runs under NonCancellable and ends once the
                    // collector consumes or, on daemon stop, its subscription goes.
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
                // archive#1067: the waiting slot also goes back when the job ends before it got a transfer permit:
                // a wait for the path's turn cancelled in Mutex.lock never enters the lock, so only this
                // outermost finally sees it.
                if (waitingSlotHeld) queueSlots.release()
                coroutineContext[Job]?.let { transferringWorkers.remove(it) }
                // archive#319: decrement the CAPTURED slot — a concurrent rename may have
                // re-keyed it under the destination path (the running coroutine's
                // captured path is stale). Removal is by slot IDENTITY, not by path:
                // when this coroutine's upload was the last pending one, every map
                // entry still pointing at this slot is removed, wherever a rename
                // moved it; if a concurrent submitter re-raised the count (its
                // compute() found this slot before our decrement), the entry stays
                // and that submitter's own finally removes it at zero.
                releaseSlot(slot)
            }
            // The path is no longer pinned by its upload: the budget may have been waiting for that.
            requestEviction()
            completed?.let {
                forgetClientHandle(path, handleId)
                stampingEvents.emit(withLandedRow(it))
            }
        }
        slot.jobs.add(worker)
    }

    // gkrost/unidrive-cli#437: the row an upload committed, read once the slot is released (so pending_upload is settled), and
    // sent with the event: the client otherwise lists the row to learn its etag, time and content id. A row that cannot be
    // read leaves the event as it was before the field existed.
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

    // Gives back one submission's count on [slot]; the last one removes every map entry still pointing at the slot.
    private fun releaseSlot(slot: UploadSlot) {
        if (slot.pending.decrementAndGet() == 0) {
            slotReleaseWindow()
            removeDyingSlot(slot)
        }
    }

    // Removes every entry still mapped to [slot] once nothing waits on it — decided under the map's bin
    // lock by re-reading the count there (#210). The decrement above and this removal are two steps, and a
    // submit whose compute lands between them joins the slot and raises the count again: a plain
    // remove-by-identity would then delete an entry a submitter holds, and the next submit would create a
    // fresh slot — two uploads of one path at once, invisible to the busy guard, the cancel and the rekey.
    // The re-read sees the raised count and keeps the entry; that submitter's own release removes it at zero.
    private fun removeDyingSlot(slot: UploadSlot) {
        for (key in uploadSlots.keys.toList()) removeDyingSlotAt(key, slot)
    }

    private fun removeDyingSlotAt(key: String, slot: UploadSlot) {
        uploadSlots.computeIfPresent(key) { _, s ->
            if (s === slot && s.pending.get() == 0) null else s
        }
    }

    /**
     * The upload met a newer cloud version and the provider kept both ([UploadOutcome.keptBothAs]): the cloud version
     * stays at [path], the edit is the new item beside it. Not a failure and never retried: the edit is in the cloud,
     * so the client is told the upload completed (a conflict answer would make it keep both a second time), the file
     * at [path] lost its cache copy (the cloud's version downloads on the next read), and the view of both paths is
     * invalidated. The transfer history records the conflict.
     */
    private suspend fun completeKeptBoth(
        path: String,
        handleId: String,
        outcome: UploadOutcome,
        tx: TransferHandle?,
    ): HydrationEvent.Completed {
        val copyPath = outcome.keptBothAs ?: path
        forgetCacheFile(path)
        if (outcome.copyAdopted) accountCacheFileOnDisk(copyPath)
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

    // Runs one queued upload to completion: up to [maxUploadAttempts] transfer
    // attempts under the daemon-wide permit, emitting hydrating/hydrated (or
    // failed per attempt) and coalesced uploading progress. [baseEtag] is
    // forwarded to uploadFromCache for the upload-time convergence guard.
    // [onPermitAcquired] fires inside the permit block — the queue's waiting
    // slot is handed over exactly when the transfer actually starts. Each
    // attempt runs under the stall watchdog (runWatchedTransferAttempt): an
    // attempt with no provider progress for [uploadStallTimeoutMs] fails like
    // any transient failure, so even a lost wakeup cannot hold a path's slot
    // past the ladder (archive#613). An unresolved target ends the handle without stamping a row or retrying a stale path.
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
        // A new run of the slot starts with no backoff on record (a cancel that struck between the record and the wait leaves none behind).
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
        // gkrost/unidrive-cli#1452: a row the cloud has never seen takes its copy's size before its first attempt (the statement's own
        // guard leaves a cloud-backed row out). The start's replay, a retry round and a parent's back offer submit it without an open_write.
        runCatching { stateDb.recordPendingWriteSize(path, Files.size(cachePath)) }
        var lastFailure: Exception? = null
        // archive#1217: an attempt that landed its item while a rename moved the row, and whose move to the new path failed:
        // the next attempt retries that move instead of uploading the bytes a second time.
        var strayed: UploadOutcome? = null
        // gkrost/unidrive-cli#134: a parent_gone refusal gets one look at the folder before it stands; see [MountEngine.recoverGoneParent].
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
                // Kept while the move runs: a failed move is retried by the next attempt.
                strayed = outcome.takeIf { followsRenames }
                val adopted = adoptLandedPath(slot, path, cachePath, strayed, outcome, retryingMove)
                strayed = null
                path = adopted.first
                cachePath = adopted.second
                val bytes = Files.size(cachePath)
                exhaustedRounds.remove(path)
                // archive#652: identical bytes the cloud already holds are a skipped transfer; nothing moved, so no byte count.
                tx?.finish(
                    if (outcome.sent) TransferResult.SUCCESS else TransferResult.SKIPPED,
                    bytesDone = if (outcome.sent) outcome.size ?: bytes else null,
                    oldHash = outcome.oldHash,
                    newHash = outcome.newHash,
                )
                stampingEvents.emit(HydrationEvent.Hydrated(path, bytes, fetched = true))
                settleStaleSpelling(path, outcome.landedWithoutRow?.item?.id)
                return HydrationEvent.Completed(
                    path = path,
                    handleId = handleId,
                    direction = HydrationEvent.Completed.Direction.UPLOAD,
                    ok = true,
                    skipped = !outcome.sent,
                    wantsEntry = true,
                )
            } catch (e: CancellationException) {
                throw e
            } catch (e: org.krost.unidrive.RemoteConflictException) {
                return completeConflict(path, handleId, e, tx)
            } catch (e: org.krost.unidrive.NameRefusedException) {
                return completeNameRefused(path, handleId, e)
            } catch (e: BlockedByParentException) {
                return completeBlockedByParent(path, handleId, e)
            } catch (e: org.krost.unidrive.ParentGoneException) {
                // gkrost/unidrive-cli#134: a folder the provider's walk missed gets one look before the refusal stands; see
                // [MountEngine.recoverGoneParent]. The look is not an attempt of the ladder.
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
                // Publish the backoff deadline before the failed event announces the retry.
                val backoffMs = retryDelayMs(attempt)
                val nextTryAtMs = if (retryScheduled) System.currentTimeMillis() + backoffMs else null
                slot.retryAtMs = nextTryAtMs
                // archive#652: one logical transfer; the failed attempt is counted on its row, not a row of its own.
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
        // gkrost/unidrive-cli#72: a stopping daemon starts no further attempt; the row is the queue.
        if (stopping) {
            throw CancellationException("the daemon is stopping: the retry is left to the next start")
        }
    }

    // The cloud copy changed between the row's token and the transfer (upload-time convergence): not transient — a retry would
    // collide again. The client keeps both copies; surface the conflict and stop.
    private suspend fun completeConflict(
        path: String,
        handleId: String,
        e: org.krost.unidrive.RemoteConflictException,
        tx: TransferHandle?,
    ): HydrationEvent.Completed {
        // Test drive 2, owner decision: the edit is kept as a conflict copy and the path takes the cloud's version ([ConflictCopies]).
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

    // The drive refuses this entry by its name, whatever its content: a retry would be refused the same way, and so would a replay
    // until the sibling is gone. The row is marked blocked with the reason, the local file stays where it is, and only the next
    // start asks again.
    private suspend fun completeNameRefused(
        path: String,
        handleId: String,
        e: org.krost.unidrive.NameRefusedException,
    ): HydrationEvent.Completed {
        runCatching { stateDb.markNameBlocked(path, e.reason, e.sibling) }
        val err = HydrationError.NameRefused(e.reason, e.sibling)
        stampingEvents.emit(HydrationEvent.Failed(path, err, retryScheduled = false))
        log.warn("upload of {} refused by the drive by its name, blocked ({}): {}", LogPath.of(path), err.javaClass.simpleName, e.javaClass.simpleName)
        log.debug("upload of {} refused by the drive by its name, blocked ({}): {}", path, err.message, e.message ?: "name refused")
        return HydrationEvent.Completed(path = path, handleId = handleId, direction = HydrationEvent.Completed.Direction.UPLOAD, ok = false, error = err)
    }

    // A folder above was refused by name and does not exist on the drive: nothing was asked, nothing to retry.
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

    /** A refusal of the request itself (archive#493): the row remembers it with the content's stamp, and nothing is retried. */
    private suspend fun completeRefused(
        path: String,
        handleId: String,
        cachePath: Path,
        e: org.krost.unidrive.PermanentUploadFailureException,
        tx: TransferHandle?,
    ): HydrationEvent.Completed {
        // archive#493: the provider refused the request itself; the same bytes and the same call would be refused again,
        // so the retry ladder would only hold a transfer slot through its whole backoff schedule.
        if (e !is UploadDeferredForSpaceException) runCatching { stateDb.markUploadFailed(path, java.time.Instant.now()) } // a deferral is no failure
        // Persisted with the content's stamp and retry deadline: replay and a resubmission of the same bytes skip the
        // provider until the deadline (archive#493). New content, an expired deadline, or any rewrite makes it eligible.
        // archive#580: a folder the provider's walk proved gone is reported (and remembered on the row) as its own token.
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

    // archive#1095: the wait between two attempts. The slot says so to the status while it lasts (a cancel ends it too); the history row
    // stops saying it when it is over.
    private suspend fun backOff(
        slot: UploadSlot,
        tx: TransferHandle?,
        delayMs: Long,
    ) {
        // A provider call that returned stays on record while its outcome is written. The wait after that is not a transfer.
        leaveDrain()
        try {
            delay(delayMs)
        } finally {
            slot.retryAtMs = null
        }
        tx?.backoffEnded()
    }

    /**
     * One transfer attempt of an upload, held back by a pause (archive#778). While the daemon is paused nothing starts:
     * the attempt waits for the resume, outside the stall watchdog and without holding the queue's waiting slot.
     * An attempt that was running when a pause began and needed ten seconds or more is aborted
     * ([PauseGate.abortSlowTransfers]) and waits the same way. Neither is a failure: no row is stamped, no
     * `failed` goes out, and the retry ladder of [runUploadWithRetries] does not count the attempt.
     */
    private suspend fun runWatchedTransferAttempt(
        path: String,
        cachePath: Path,
        baseEtag: String?,
        onProgress: (Long, Long) -> Unit,
        tx: TransferHandle?,
        onPermitAcquired: () -> Unit,
    ): UploadOutcome {
        rmdirWindow.awaitDeletesAbove(path) // live drive E3: never into a folder whose delete is in flight
        while (true) {
            if (pause.isPaused) {
                // Waiting out a pause is not waiting for a transfer: the waiting slot is handed over now, or a long
                // pause would hold the callers of open_write back at the queue depth.
                onPermitAcquired()
                pause.awaitResumed()
            }
            try {
                return pause.track(path) { transfer ->
                    runTrackedTransferAttempt(path, cachePath, baseEtag, onProgress, tx, onPermitAcquired, transfer)
                }
            } catch (_: TransferPausedException) {
                // The upload is back in the queue: waiting, not failed.
                stampingEvents.emit(HydrationEvent.Queued(path, currentCoroutineContext()[UploadWorker]?.handleId))
            } catch (e: org.krost.unidrive.ProviderException) {
                throw planLimitOf(e) // gkrost/unidrive-cli#145: a 402 reaches the retry ladder as the permanent refusal it is
            }
        }
    }

    /**
     * One transfer attempt under the stall watchdog (archive#613): runs the
     * transfer-permit wait and the transfer itself, and cancels both when [uploadStallTimeoutMs]
     * elapses with no byte progress from the provider. The clock starts once the permit is held:
     * a queued upload has not stalled. The provider's
     * pre-transfer work (its identical-bytes check, its resume bookkeeping) and the transfer all
     * suspend with no timeout of their own — a single lost wakeup there held the path's slot for
     * the daemon's lifetime, with no provider request, no failure, no event. Every attempt is now
     * bounded: the watchdog fails the attempt with [UploadStalledException], a plain failure that
     * [runUploadWithRetries]' normal failed-attempt path handles (row stamped, `failed` with
     * retry_scheduled, the retry ladder, a `completed` at the end). Progress is what the provider
     * reports through [onProgress]; a slow transfer that keeps reporting bytes never trips it.
     * [uploadStallTimeoutMs] of 0 or less runs the attempt unwrapped (tests).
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
        // The pause's in-flight rule reads the bytes the provider reports.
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
        // Every provider progress callback kicks the watchdog; conflated so a
        // kick landing while the watcher is between receives is never lost. The
        // caller's own coalescing stays downstream of the kick.
        val kicks = Channel<Unit>(Channel.CONFLATED)
        val kicked: (Long, Long) -> Unit = { done, total ->
            kicks.trySend(Unit)
            onProgress(done, total)
        }
        return coroutineScope {
            // Lazy: the clock starts once the permit is held. An upload queued behind others for a permit has made no
            // request to stall, and must not burn a rung of the retry ladder for waiting its turn.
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

    // archive#658: [block] runs inside a transfer permit; it counts as one upload in flight.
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

    // The failure the stall watchdog raises. Deliberately NOT a CancellationException:
    // it must fail the attempt (and run the failed-attempt path), not cancel the worker.
    private class UploadStalledException(message: String) : RuntimeException(message)

    private fun retryDelayMs(afterAttempt: Int): Long =
        uploadRetryDelaysMs.getOrNull(afterAttempt - 1)
            ?: uploadRetryDelaysMs.lastOrNull()
            ?: 0L

    /**
     * Re-enqueue uploads for every hydrated file row whose content has never
     * reached the cloud (`local:` rows with a live cache copy). Called once at
     * daemon start: the engine-side complement of the co-daemon's recovery-<n>
     * scanner, and the durability net for uploads that were queued or failing
     * when the daemon last stopped — a restart alone drains the backlog even
     * with no client connected. Skips excluded (keep-local) and out-of-scope
     * rows, and rows whose cache copy is gone. Returns the number of uploads
     * enqueued at once; every enqueued upload goes through the same per-path
     * serialization and transfer budget as client-submitted ones.
     *
     * archive#493: a row whose last attempt failed (last_error_at set) is replayed
     * [failedReplayDelayMs] later instead: replayed at once, two uploads that
     * keep failing held both transfer slots for their whole retry ladder
     * (about 10 minutes) after every start, and nothing else uploaded. When its
     * turn comes the row is replayed only if it is still pending, still
     * replayable and no upload of it is under way (a client may have written
     * it meanwhile).
     */
    suspend fun replayPendingUploads(): Int {
        var queued = 0
        var deferred = 0
        var refused = 0
        // archive#729: one containment pass for the whole replay. The folder's real path is taken once and every path
        // it probes is remembered, so the rows that share an ancestor — and the rows whose cache copy is gone —
        // do not pay for the same walk (and its internally thrown Windows probes) again.
        val pass = CachePaths.Pass(mount.hydrationCacheDir())
        // archive#1040 M4: renames that still owe their cache copy's move (or their row's) are finished first: the replay looks
        // for each copy at its row's path, and #86 drops a pending row whose copy it does not find there.
        renames.settleAll()
        // gkrost/unidrive-cli#311: then the replace-renames a stopped daemon left half done, before the replay could upload a
        // parked never-uploaded file under its parking name. The records that stay unsettled reserve their three paths: the
        // parked file is not uploaded under its parking name (nor the names it still owns) until its record is settled or cleared
        // (the review of #313) — settlement failing once, on a start, must not publish the old content under the parking name.
        val reservedByReplace = settleReplaces().flatMap { listOf(it.sourcePath, it.destPath, it.parkingPath) }.toHashSet()
        // Folders the drive refused by name are asked again before their files: one that is accepted now unblocks the
        // files below it, whose uploads are replayed below.
        try {
            mount.retryBlockedFolders()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            LogPath.warn(log, "retry of the blocked folders failed: {}: {}", e.javaClass.simpleName, LogPath.atDebug(e.message))
        }
        // Before the replay walks the rows: the ones whose file is gone leave state.db (#86).
        dropGonePendingRows()
        // gkrost/unidrive-cli#437: client handles of uploads whose row went while no daemon ran have nothing left to report.
        try {
            stateDb.pruneUploadHandles()
        } catch (e: Exception) {
            log.debug("records of client handles not pruned: {}", e.message)
        }
        for (path in stateDb.pendingUploadPaths()) {
            // archive#678: the walk between records is blocking file-system work with no suspension
            // point, so a stop is only honoured if the loop itself checks for it.
            coroutineContext.ensureActive()
            val cachePath = cacheCopy(pass, path) ?: continue
            if (path in reservedByReplace) continue // gkrost/unidrive-cli#311: a replace still owes this name; its file is reserved
            if (refusedForTwin(path)) continue // gkrost/unidrive-cli#24: one spelling's bytes under the name both share
            if (refusedEarlier(path, cachePath) != null) { refused++; continue } // archive#493: not replayed at every start
            if (failedReplayDelayMs > 0 && stateDb.getEntry(path)?.lastErrorAt != null) {
                deferred++
                val fallbackId = "engine-replay-late-$deferred"
                val snapshot = recordedHandleOf(path)
                recoveryUploadScope.launch {
                    delay(failedReplayDelayMs)
                    val entry = stateDb.getEntry(path)
                    if (entry == null || entry.remoteId != null || !entry.isHydrated) return@launch // gone or uploaded
                    if (uploadSlots.containsKey(path) || !replayable(path)) return@launch
                    if (replaceReserves(path)) return@launch // gkrost/unidrive-cli#311: a replace still owes this name
                    if (refusedEarlier(path, mount.resolveCachePath(path)) != null) return@launch // refused meanwhile
                    launchSerializedUpload(path, mount.resolveCachePath(path), lateReplayHandleOf(path, snapshot, fallbackId), baseEtag = null)
                }
                continue
            }
            launchSerializedUpload(path, cachePath, replayHandleOf(path, "engine-replay-${queued + 1}"), baseEtag = null)
            queued++
        }
        // archive#605 (U6 cutover): dirty overwrites. A row whose bytes reached the cloud at least once is
        // replayed when its cache copy no longer matches the row's baseline — a write that never
        // reached its upload before the daemon stopped. A mount profile's cache copy is the row's
        // only local file, so without this the edit would sit in the cache until a mount client's
        // recovery scanner happened to replay it (and never, if none came). The archive#493 rules are the
        // same as for pending rows: a failed row waits, and a refusal for exactly the content the
        // cache holds now is not retried at every start.
        //
        // archive#729: the candidates are the files the cache holds, not the uploaded rows. The row-driven
        // scan named every alive uploaded file row — 137,534 on the live profile — and resolved and
        // probed a cache path for each one, walking it component by component: on Windows every absent
        // component threw internally (341,451 recorded exceptions, 67.7 % of the JFR window, 13–17
        // minutes per start). A row whose cache copy is gone has nothing to replay, so one walk of the
        // cache (~8,600 files) replaces the row walk, and the row behind a file carries the baseline.
        var dirty = 0
        var dirtyDeferred = 0
        for (file in cacheFileCandidates()) {
            coroutineContext.ensureActive() // archive#678: see the pending loop above
            // The row this cache file belongs to. A file whose on-disk spelling drifted from the row's path
            // (a case-only change) still names it on a case-insensitive volume: getEntryCaseInsensitive walks
            // the row index on lower-cased paths, and is reached only when the exact path missed.
            val entry = stateDb.getEntry(file.path) ?: stateDb.getEntryCaseInsensitive(file.path) ?: continue
            val path = entry.path
            // What the row-driven scan selected: alive file rows with a real remote id (toSyncEntry surfaces
            // the `local:` synthetic of a never-uploaded row as a null id, and a row stored without one reads
            // null too). A folder row has no file in the cache — a directory at its path is not a cache copy —
            // and a never-uploaded row is the pending loop's above. archive#1070: a row that carries an unsynced edit
            // (editBase) qualifies hydrated or not; a cloud-only row has no baseline to drift from.
            if (!isDirtyReplayCandidate(entry)) continue
            if (uploadSlots.containsKey(path)) continue
            if (path in reservedByReplace) continue // gkrost/unidrive-cli#311: a replace still owes this name; its file is reserved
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
                    if (replaceReserves(path)) return@launch // gkrost/unidrive-cli#311: a replace still owes this name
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

    // The rows the dirty-overwrite scan takes up: alive file rows with a real remote id, hydrated or carrying a noted
    // unsynced edit (archive#1070; a cloud-only row has no baseline to drift from). A folder row has no file in the cache, and
    // a never-uploaded row is the pending loop's.
    internal fun isDirtyReplayCandidate(entry: org.krost.unidrive.sync.model.SyncEntry): Boolean =
        !entry.isFolder && entry.remoteId != null && (entry.isHydrated || entry.editBase != null)

    /**
     * archive#1069: queues the replay of a dirty overwrite, from the cloud version the edit started from. The row's own
     * token is no substitute: a poll moves it to whatever another device wrote since, and the cloud then accepts the
     * edit as based on that version and overwrites it. [SyncEntry.editBase] is that version; a row that carries none
     * (an edit found by its baseline alone, from before the mark existed) can only offer its current token.
     *
     * When the cloud's version is no longer the one the edit started from, nothing is sent, whatever the provider
     * would accept: both copies must survive. The cache keeps the edit (it stays marked, so no read downloads over it
     * and no reap drops it), the row shows the failure and the conflict is reported, as for an upload that met one.
     * Returns whether an upload was queued.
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
     * archive#729: the candidates of the dirty-overwrite scan — the files the cache holds now, ordered by path so a
     * replay stays deterministic (the handles it hands out follow them). `listCacheFiles` walks the cache once
     * and names each regular file's logical path, so the scan reaches the rows with a cache copy without
     * resolving or probing a path per row. The same walk the cache-budget pass makes.
     */
    private suspend fun cacheFileCandidates(): List<CacheFile> {
        val job = coroutineContext[Job]
        return listCacheFiles { job?.ensureActive() }.sortedBy { it.path }
    }

    // A row the replay and the rescan leave alone: keep-local names, the trash namespace (read-only, never sent) and
    // paths outside the profile's scope.
    private fun skipsReplay(path: String): Boolean = mount.keepsLocal(path)

    /**
     * #86: the rows awaiting upload sorted by [PendingUploads.split] — the one definition behind `uploads.pending`,
     * the `auth.logout` gate and the drop of dead rows. A row is gone when neither the cache nor the profile's local root
     * holds its file; that is only judged while the cache folder itself exists, so a cache that moved or was wiped never
     * reads as "every file is gone" ([PendingUploads.localCopyCheck]).
     */
    private val localCopyVerdicts = PendingUploads.LocalCopyVerdicts() // kept across snapshots: the queue is long and mostly unchanged

    fun pendingUploadSplit(): PendingUploads.Split {
        val hasCopy = mount.pendingLocalCopyCheck(localCopyVerdicts)
        return PendingUploads.split(stateDb.pendingUploadRows(), { skipsReplay(it) || refusedForTwin(it) }, hasCopy)
    }

    // #86: a `local:` row whose file is gone from the cache can never upload (nothing is left to send), so it is
    // dropped — never a row with a real remote id ([StateDatabase.deleteLocalPendingRow] re-checks that). A path with an
    // upload under way is left to that upload. Once per start, at one line.
    private fun dropGonePendingRows() {
        // #452: a row a still-owed rename names is not judged gone — its copy may sit at the rename's other end because
        // the settle could not move it yet, and dropping the row would strand the copy there.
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
     * archive#526/#729: the cache copy of [path] through this replay's containment [pass], or null. Null covers every
     * row the replay skips before any filesystem work: excluded (keep-local) and out-of-scope rows, rows whose
     * local name the platform rejects (warned as before) and rows whose cache copy is gone.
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

    // archive#526: the same check for the deferred rows, which run after the replay pass and resolve on their own.
    internal fun replayable(path: String): Boolean =
        cacheCopy(CachePaths.Pass(mount.hydrationCacheDir()), path) != null

    // gkrost/unidrive-cli#70: the rounds an upload of a path has had since its last success or its last client submission.
    internal val exhaustedRounds = ConcurrentHashMap<String, Int>()

    // gkrost/unidrive-cli#848: the round timers and the `history.retry` admission (HistoryRetry.kt beside this file, which the
    internal val historyRetries = HistoryRetryRounds(this) // ratchet keeps from growing), reading this class's state at call time.
    internal val parentBackOffers = ParentBackOffers(this)

    /**
     * gkrost/unidrive-cli#70: an upload that used all [maxUploadAttempts] is offered again after the next delay of
     * [exhaustedRetryDelaysMs], so a provider outage longer than the ladder does not cost a daemon restart per file. The
     * number of rounds is the length of that list; after it only a daemon start replays the row ([replayPendingUploads]).
     * A round is a new submission (its own queue place, slot and history row; the failed ladder before it stays on record
     * as failed), and it is made only if the row is still waiting for an upload, nothing else is uploading the path, the
     * cache copy is still there and the provider has not refused these exact bytes. A dirty overwrite of a file that is
     * in the cloud goes through the same check of its cloud version as the start-up replay does.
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

    // Test drive 2, E3: a resume offers again every never-uploaded file whose last upload failed and that nothing uploads now
    // (a ladder that ran out while the daemon was paused); the provider's refusal of these exact bytes still holds them back
    // (refusedEarlier), a parent_gone one included.
    private suspend fun offerFailedPendingUploadsAgain() {
        for (row in pendingUploadSplit().waiting) {
            if (row.lastErrorAt == null || uploadSlots.containsKey(row.path) || !replayable(row.path)) continue
            val cachePath = mount.resolveCachePath(row.path)
            if (refusedEarlier(row.path, cachePath) == null) launchSerializedUpload(row.path, cachePath, "engine-resume-retry", baseEtag = null)
        }
    }

    // gkrost/unidrive-cli#848: `history.retry`'s admission and the round in the pending one's place — the checks, the outcome
    // record and the scheduling live in [HistoryRetryRounds], beside this file.
    override fun retryUpload(path: String, payloadOperationId: String, requestId: String) = historyRetries.retryUpload(path, payloadOperationId, requestId)

    // The refusal checks live in [UploadRefusals], beside this file.
    private fun refusalError(e: org.krost.unidrive.PermanentUploadFailureException): HydrationError = refusals.errorOf(e)

    // gkrost/unidrive-cli#145: HTTP 402 Payment Required from an upload is the plan's refusal, whichever provider answered it and
    // whether or not it typed it: the same bytes are refused again until the plan changes. Anything else is returned unchanged.
    // A typed space refusal is deferred under its own token ([spaceDeferralOf]).
    private fun planLimitOf(e: org.krost.unidrive.ProviderException): Exception =
        spaceDeferralOf(e) ?: if (e.httpStatus == HTTP_PAYMENT_REQUIRED && e !is org.krost.unidrive.PermanentUploadFailureException) {
            org.krost.unidrive.PlanLimitException(e.message ?: "upload refused by the plan (402)", cause = e, requestId = e.requestId)
        } else {
            e
        }

    // archive#580: after a parent_gone refusal ([refusal]) of [refusedPath], the mount asks the provider for the folder by its id
    // and tombstones its subtree only when the answer confirms it gone, keeping the refused row and every unsent edit
    // ([MountEngine.tombstoneFolderIfGone]). In the background, so the refusal reaches the client without waiting for the
    // lookup or for an enumeration in flight; a failure there changes nothing and is only logged. Any other refusal: nothing.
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

    internal fun refusedEarlier(path: String, cachePath: Path, userRetry: Boolean = false): String? = refusals.earlier(path, cachePath, userRetry)

    override suspend fun cancelUpload(path: String): Boolean {
        val slot = uploadSlots[path] ?: return false
        // Prune finished workers first so a stale entry can never make the
        // reply claim an abort that already completed on its own.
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
            if (cacheReclaims) reclaimOnLastClose(it)
        }
        requestEviction()
    }

    /**
     * #404: the last handle of [path] has just closed and this layer reclaims (a positive budget, or a disabled
     * cache): a clean, unpinned copy is dropped — file and bytes — at once, beside the existing unpin/delete/budget
     * paths, without waiting for a budget pass. Never dropped: a copy with an open handle on any connection, one
     * under a queued or in-flight upload, one used within the access grace window (a client may be about to open
     * it, [inUse]), a pinned row's copy, and a dirty copy ([MountEngine.cacheDisposition]); the engine
     * re-classifies the row and the bytes under the path's hydration lock, as the budget pass does.
     */
    private suspend fun reclaimOnLastClose(path: String) {
        if (inUse(path)) return
        val row = stateDb.getEntry(path)?.takeUnless { it.isPinned } ?: return // no row is protected; a pinned row's copy stays
        // gkrost/unidrive-cli#746 finding 8: no content hash here; the locked re-check proves the bytes, once.
        if (mount.cacheDisposition(path, row, proveBytes = false) != CacheDisposition.DISPOSABLE) return
        // gkrost/unidrive-cli#452: the event changes the subscriber's view of the path, so it must
        // not go through tryEmit: with the event buffer full a tryEmit drops it before any
        // subscriber queue. emit waits for buffer room instead of losing it.
        val bytes = mount.evictCacheCopy(path, { !inUse(path) }) { stampingEvents.emit(HydrationEvent.Dehydrated(it)) }
        if (bytes != null) forgetCacheFile(path)
    }

    // ── archive#450 cache budget ───────────────────────────────────────────────────────────────────────

    /** What one [evictCache] pass found and did. */
    data class CacheEvictionReport(
        val budgetBytes: Long,
        val bytesBefore: Long,
        val bytesAfter: Long,
        val evictedFiles: Int,
    )

    // One pass per burst of triggers, scheduled [evictionDelayMs] after the first. A no-op when the cache never
    // reclaims (unlimited).
    private fun requestEviction() {
        if (!cacheReclaims) return
        if (!evictionRequested.compareAndSet(false, true)) return
        recoveryUploadScope.launch {
            try {
                if (evictionDelayMs > 0) delay(evictionDelayMs)
                // Re-arm before the walk: a trigger that arrives during it must schedule another pass.
                evictionRequested.set(false)
                evictCacheIfDue()
            } catch (_: Exception) {
                // Best effort: a failed pass leaves the cache over budget until the next trigger.
            } finally {
                evictionRequested.set(false)
            }
        }
    }

    /**
     * archive#728: the pass a trigger asks for. It walks only when the accounted cache crossed [cacheMaxBytes],
     * or when the last walk is older than [EVICTION_RECONCILE_INTERVAL_MS] (the drift safety net), and at
     * most once per [evictionMinIntervalMs] — a trigger inside that window is dropped, not queued.
     * [evictCache] itself always walks: the start sweep and the budget tests want the truth.
     */
    private suspend fun evictCacheIfDue(): CacheEvictionReport? =
        evictionMutex.withLock {
            val sinceLastWalk = msSinceLastWalk()
            if (sinceLastWalk < evictionMinIntervalMs) return@withLock null
            if (cacheBytes.get() <= cacheMaxBytes && sinceLastWalk < EVICTION_RECONCILE_INTERVAL_MS) return@withLock null
            walkAndEvictLocked()
        }

    // Milliseconds since the last walk, or Long.MAX_VALUE when this instance has not walked yet (its
    // accounting cannot vouch for anything: the first trigger reconciles).
    private fun msSinceLastWalk(): Long {
        val last = lastWalkAtMs.get()
        return if (last == 0L) Long.MAX_VALUE else System.currentTimeMillis() - last
    }

    /**
     * Daemon start: drop what a stopped daemon left behind (staging temp files of an interrupted
     * download or copy, older than an hour) and bring the cache under its budget, which also clears the
     * cache copies of synced files that were read through the mount in earlier runs.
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
                // Best-effort startup cleanup; inaccessible cache entries are left in place.
            }
        }
        return evictCache()
    }

    // archive#1071: only the exact shape of a staging name counts (`<name>.hydrating-<uuid>`, MountEngine.ensureHydratedLocked,
    // also as the short `.ud-<hex>.hydrating-<uuid>` of archive#529): a user's `report.hydrating-v2.docx` is not one.
    private fun isStagingTemp(name: String): Boolean =
        STAGING_DOWNLOAD_SUFFIX.containsMatchIn(name) || (name.startsWith(".ud-serve-") && name.endsWith(".tmp"))

    // archive#1071: whether a row names the cache file, as its cache copy. A file a row owns is a copy of a file (a
    // never-uploaded or failed-upload one is the only copy), whatever its name looks like; a lookup that fails
    // counts as named, so nothing is deleted on a guess.
    private fun namedByRow(cacheDir: Path, file: Path): Boolean {
        val logical = engineKey(cacheDir.relativize(file))
        return runCatching { stateDb.getEntry(logical) ?: stateDb.getEntryCaseInsensitive(logical) }.map { it != null }.getOrDefault(true)
    }

    /** Current size of the cache directory in bytes (every regular file, protected or not). */
    fun cacheSizeBytes(): Long = listCacheFiles().sumOf { it.size }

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
                        // archive#728: one stat per entry. The attributes answer the regular-file test, the size
                        // and both timestamps; the separate isRegularFile() call this used to make doubled
                        // the walk's filesystem calls (a third of the daemon's filesystem samples).
                        val attrs = Files.readAttributes(f, java.nio.file.attribute.BasicFileAttributes::class.java)
                        if (!attrs.isRegularFile) continue
                        val path = engineKey(dir.relativize(f))
                        val fileTime = maxOf(attrs.lastModifiedTime().toMillis(), attrs.lastAccessTime().toMillis())
                        result += CacheFile(path, f, attrs.size(), lastAccess[path] ?: fileTime)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: Exception) {
                        // A disappearing or unreadable cache file is skipped, as before.
                    }
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            // Preserve best-effort cache accounting when the directory cannot be read.
        }
        return result
    }

    // archive#728: the running size of the cache, keyed by path so repeated accounting of the same file (a warm
    // open, a close without a write) is a no-op instead of a double count. Every walk replaces the sizes
    // it observed ([reconcileAccounting]).
    private fun accountCacheFile(path: String, size: Long) {
        accountedBytes.compute(path) { _, previous ->
            if (previous == null || previous != size) cacheBytes.addAndGet(size - (previous ?: 0L))
            size
        }
    }

    private fun forgetCacheFile(path: String) {
        lastAccess.remove(path) // gkrost/unidrive-cli#746 finding 4
        accountedBytes.compute(path) { _, previous ->
            if (previous != null) cacheBytes.addAndGet(-previous)
            null
        }
    }

    // The cache file of [path] as it is on disk right now, accounted. A missing or unresolvable file
    // leaves the accounting alone: a delete site owns that, and the next walk reconciles.
    private fun accountCacheFileOnDisk(path: String) {
        val size = runCatching { Files.size(mount.resolveCachePath(path)) }.getOrNull() ?: return
        accountCacheFile(path, size)
    }

    // Everything below a folder's cache path goes with the folder (rmdir evicts the tree).
    private fun forgetCachePrefix(path: String) {
        val prefix = if (path.isEmpty() || path == "/") "/" else "$path/"
        for (key in accountedBytes.keys) {
            if (key == path || key.startsWith(prefix)) forgetCacheFile(key)
        }
        lastAccess.keys.removeIf { it == path || it.startsWith(prefix) }
    }

    // A rename moves the same bytes to the new path.
    private fun moveCacheAccounting(oldPath: String, newPath: String) {
        lastAccess.remove(oldPath)?.let { lastAccess[newPath] = it }
        val bytes = accountedBytes.remove(oldPath) ?: return
        cacheBytes.addAndGet(-bytes)
        accountCacheFile(newPath, bytes)
    }

    // The checks only this layer can make: an open handle, a queued or in-flight upload (archive#301, archive#318),
    // a download someone still waits for (gkrost/unidrive-cli#746 finding 1), and the access grace window.
    private fun inUse(path: String): Boolean =
        openSets.values.any { it.containsValue(path) } ||
            uploadSlots.containsKey(path) ||
            downloads.waiterCount(path) > 0 ||
            (lastAccess[path]?.let { System.currentTimeMillis() - it < cacheAccessGraceMs } ?: false)

    /**
     * archive#450: bring the cache directory under [cacheMaxBytes], least recently used first, copies that are
     * cheapest first. A file is evicted only if the engine
     * vouches for it ([MountEngine.cacheDisposition]: it holds nothing the cloud
     * has no local copy) and nothing here uses it: no open handle, no queued or in-flight upload
     * (also re-checked by the engine's own lock at deletion), not accessed within the grace window.
     * Files without a row (an upload target that was renamed away, archive#319), unfinished creates, failed
     * uploads, modified copies and a pinned row's copy (#404) are never touched, so the cache can stay over
     * budget. A disabled cache (below 0, #404) has no budget to stay under: the pass runs to the end of its
     * candidates, so every copy the rules let go, goes.
     *
     * archive#728: unconditional here — the start sweep and a caller that wants the truth go through it; the
     * triggered path is [evictCacheIfDue]. Candidates are classified in LRU order in batches of
     * [EVICTION_DISPOSITION_BATCH], one `alive_entries` query per batch ([StateDatabase.getEntriesByPaths])
     * instead of one per cache file, and the pass stops as soon as the budget is met: a cache that is a
     * little over budget never asks about the files it does not need. Every walk ends by reconciling the
     * accounting with what it found.
     */
    suspend fun evictCache(): CacheEvictionReport = evictionMutex.withLock { walkAndEvictLocked() }

    private suspend fun walkAndEvictLocked(): CacheEvictionReport = walkAndEvictPass().also { cloudOnlyEpoch.incrementAndGet() }

    private suspend fun walkAndEvictPass(): CacheEvictionReport {
        val job = coroutineContext[Job]
        val files = listCacheFiles { job?.ensureActive() }
        val before = files.sumOf { it.size }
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
        lastWalkAtMs.set(System.currentTimeMillis())
        reconcileAccounting(files, evicted)
        cacheSeeded = true // archive#658: only now does the running total vouch for the cache (not while the pass is still evicting)
        return CacheEvictionReport(cacheMaxBytes, before, total, evicted.size)
    }

    // Evicts the disposable copies of one classified batch in order until at least [needed] bytes are
    // freed, and returns what was freed. The row checks live here, the per-path re-check inside
    // [MountEngine.evictCacheCopy] still owns the delete: the row the batch read may be stale, so the
    // engine re-classifies the row and the bytes under the path's hydration lock.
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
            // Re-checked here as before: the pass runs for a while, so a client may have opened or started
            // editing the copy meanwhile.
            if (inUse(f.path)) continue
            if (rows[f.path]?.isPinned == true) continue // a pinned row's copy is never dropped (#404)
            if (mount.cacheDisposition(f.path, rows[f.path], proveBytes = false) != CacheDisposition.DISPOSABLE) continue // #746.8
            // gkrost/unidrive-cli#452: as in reclaimOnLastClose — the event must not be dropped
            // by a full buffer before any subscriber queue; emit waits for room instead.
            val bytes = mount.evictCacheCopy(f.path, { !inUse(f.path) }) { stampingEvents.emit(HydrationEvent.Dehydrated(it)) }
            if (bytes == null) continue
            freed += bytes
            evicted += f.path
        }
        return freed
    }

    // archive#728: after a walk the accounting is what the walk found — the size of every cache file it saw,
    // minus the copies this pass evicted — plus whatever a hydration accounted while the walk ran. A path
    // the walk did not see is gone (the enumeration's reap deletes cache copies outside this layer, a
    // crash can leave a delete half done, a user can clear the folder): the file itself decides, and the
    // next walk drops it. Drift is thus repaired at every walk, and [EVICTION_RECONCILE_INTERVAL_MS]
    // bounds how long it can persist.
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
            if (path in seen) continue
            val stillThere = runCatching { Files.exists(mount.resolveCachePath(path)) }.getOrDefault(false)
            if (!stillThere) forgetCacheFile(path)
        }
        // gkrost/unidrive-cli#746 finding 4: a path with no copy leaves the access map once its grace window has passed.
        val now = System.currentTimeMillis()
        lastAccess.entries.removeIf { (path, at) -> path !in seen && now - at >= cacheAccessGraceMs }
    }

    // ── archive#658 health numbers for daemon.status ───────────────────────────────────────────────────

    /**
     * The upload queue as `daemon.status.uploads` reports it.
     *  - [pending]: paths whose bytes are not in the cloud yet and that an upload will take: the
     *    never-uploaded (`local:`) rows plus every path holding an upload slot (a dirty overwrite of an
     *    uploaded row has none of the former). Queued, in flight and failed-awaiting-replay all count,
     *    and so do the start-up replay's own uploads. Keep-local (excluded) and out-of-scope paths do
     *    not: no upload will ever take them.
     *  - [inFlight]: transfer attempts holding a transfer permit right now (a subset of [pending]).
     *  - [failed]: pending never-uploaded rows with a failed attempt on record (a subset of [pending]).
     *  - [oldestPendingAgeMs]: how long the oldest pending path has waited, null when nothing is pending.
     *    A never-uploaded row waits since it was written; a dirty overwrite since its upload was submitted.
     *  - [retrying]: paths whose upload failed an attempt and now waits in the retry backoff for the next one (a
     *    subset of [pending], not counted in [inFlight]: a path leaves it when the backoff ends, before its retry can
     *    hold a permit). A never-uploaded row in a backoff is also in [failed] (its failed mark stays until an upload
     *    succeeds); a dirty overwrite is not.
     *  - [nextTryAtMs]: the earliest instant (epoch ms) at which one of those attempts starts, null when [retrying] is 0.
     */
    data class UploadHealth(
        val pending: Int,
        val inFlight: Int,
        val failed: Int,
        val oldestPendingAgeMs: Long?,
        val blocked: BlockedUploads = BlockedUploads(),
        // archive#747: when the snapshot was taken (epoch ms); a failing state.db keeps the last counts served for ever, so a front-end needs the stamp to tell fresh from frozen. Null when never read.
        val asOfMs: Long? = null,
        val retrying: Int = 0,
        val nextTryAtMs: Long? = null,
        val deferred: Int = 0, // live drive: pending uploads held back for space (local_space, remote_space), not failed
        val conflicts: Int = 0, // conflict copies made since this daemon started (not kept across a restart)
        val cloudOnly: Int = 0, // gkrost/unidrive-cli#706: file rows not hydrated (cloud-only placeholders), not pending transfers
        val running: RunningUploads = RunningUploads(), // archive#1200: the attempts holding a transfer permit, by name; read live, not from the cached snapshot
        val parentGone: ParentGoneUploads = ParentGoneUploads(), // gkrost/unidrive-cli#1104: uploads whose cloud folder is gone (final refusals), top folders
    )

    /**
     * The uploads under way right now (archive#1200): [count] is all of them, [items] the first [RUNNING_ITEMS_CAP] by start
     * time, [more] the rest. A path is user data: it is for the authenticated local IPC reply only.
     */
    data class RunningUploads(
        val count: Int = 0,
        val items: List<RunningItem> = emptyList(),
    ) {
        val more: Int get() = count - items.size
    }

    /** One upload under way: [bytesTotal] is null while the provider has not said how many bytes there are. */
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
     * Entries the drive refuses by their NAME (it compares the name as equal to a sibling's), whatever the bytes: the
     * entries blocked by name themselves (`similar_name`) and everything waiting for a blocked folder above it
     * (`blocked_by_parent`). They are also counted in [UploadHealth.pending] and [UploadHealth.failed] when they are files
     * with bytes to upload; this is the breakdown a front-end words as "N items not uploaded: the drive treats these names
     * as identical". [count] is all of them, [items] the first [BLOCKED_ITEMS_CAP] by path, [more] the rest.
     */
    data class BlockedUploads(
        val count: Int = 0,
        val items: List<BlockedItem> = emptyList(),
    ) {
        val more: Int get() = count - items.size
    }

    /** One blocked entry: [sibling] is set for `similar_name` when known, [parent] for `blocked_by_parent`. */
    data class BlockedItem(
        val path: String,
        val reason: String,
        val sibling: String?,
        val parent: String?,
    )

    private fun takeBlocked(): BlockedUploads = stateDb.blockedUploads(::skipsReplay)

    /** Test seam (gkrost/unidrive-cli#1080): how many times the upload queue was read from state.db into a snapshot. */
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
            if (row.lastErrorAt != null) failed++ else if (stateDb.holdsSpaceDeferral(row.path)) deferred++
            since(row.lastSynced.toEpochMilli())
        }
        // Slots without such a row: dirty overwrites. A slot of a row counted above adds nothing.
        // archive#1095: a slot whose upload waits in a retry backoff is read from memory (no lock, no database), by path like pending.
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
     * Reads state.db now and blocks while another thread holds it (an enumeration saving its result
     * does, for as long as the save takes). The daemon's status request uses [uploadHealthSnapshot]
     * instead.
     *
     * @param nowMs the clock the age is measured on (a seam for tests).
     */
    fun uploadHealth(nowMs: Long = System.currentTimeMillis()): UploadHealth = takeUploadSnapshot().health(nowMs).copy(running = takeRunningUploads())

    // gkrost/unidrive-cli#1080: the reading behind daemon.status, taken when its inputs changed (see [UploadSnapshotCache]).
    private val uploadSnapshot = UploadSnapshotCache(recoveryUploadScope, log, ::uploadInputs, ::takeUploadSnapshot)

    // Moves when an eviction pass or a dehydrate may have changed which files are cloud-only; the cache count follows it.
    private val cloudOnlyEpoch = java.util.concurrent.atomic.AtomicLong()

    private fun uploadInputs() =
        UploadInputs(
            stateDb.changeStamp(), mount.guard.ignoreGeneration, mount.guard.trackScope.hashCode(),
            cloudOnlyEpoch.get() to mount.enumerationTracker.snapshot().lastSuccessAtMs,
            uploadSlots.entries.sumOf { (p, s) -> java.util.Objects.hash(p, s.enqueuedAtMs, s.retryAtMs).toLong() },
            uploadsInFlight.get(), conflictCopies.count,
        )

    /**
     * The upload queue for `daemon.status`, without ever waiting on state.db for long: a status reply
     * must not stall behind an enumeration's save (which holds the database for as long as it takes).
     * Reads when something the reading depends on has changed, not per call ([UploadSnapshotCache]); the first reading is waited
     * for up to [waitMs], a later one only briefly, after which the previous reading is served with its age
     * carried forward to [nowMs]. Null while there has never been a reading: unknown, not "nothing pending".
     */
    suspend fun uploadHealthSnapshot(
        nowMs: Long = System.currentTimeMillis(),
        waitMs: Long = UPLOAD_SNAPSHOT_WAIT_MS,
    ): UploadHealth? = uploadSnapshot.current(waitMs)?.health(nowMs)?.copy(running = takeRunningUploads())

    /** The cache as `daemon.status.cache` reports it: [bytes] the last walk's size (null until one ran), [budgetBytes] the budget (null without one), [stats] the hydration_stats aggregate (gkrost/unidrive-cli#606, null before a reading). */
    data class CacheHealth(val bytes: Long?, val budgetBytes: Long?, val stats: HydrationStatsSummary? = null)

    /** What is known now, without touching the file system. See [requestCacheMeasurement]. */
    fun cacheHealth(): CacheHealth = CacheHealth(if (cacheSeeded) cacheBytes.get() else null, cacheMaxBytes.takeIf { it > 0 }, stats?.summary)

    /**
     * Seeds cache accounting with one off-thread walk. Later cache changes update the running total,
     * and eviction passes reconcile it periodically. Fire and forget: status answers with what it
     * has, so a large cache never delays a reply.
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
                    lastWalkAtMs.set(System.currentTimeMillis())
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

    // archive#301: whether a background upload of [path] is queued or in flight. The
    // engine's enumerate-reap consults this (via the engine's uploadInFlight hook,
    // wired by app:cli) before evicting a hydration-cache file, so a queued edit's
    // only copy is never reaped out from under its upload.
    fun hasUploadSlot(path: String): Boolean = uploadSlots.containsKey(path)

    /** The state of every read-only view for `daemon.status` (empty when the profile shows none); never asks the provider. */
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
        if (renames.blocks(path)) return HydrateResult.Failed(HydrationError.Busy) // archive#1040 M4, see openForReadAt
        touch(path)
        val entry = stateDb.getEntry(path)
        // A warm hydrate is answered here, the way openForReadAt answers a warm read: no download machinery, no history
        // row; a name the platform cannot hold resolves nowhere, and the full path answers for it, as before.
        if (entry != null && runCatching { mount.servesFromLocalCopy(entry) }.getOrDefault(false)) {
            try {
                val bytes = java.nio.file.Files.size(mount.resolveCachePath(path))
                stampingEvents.emit(HydrationEvent.Hydrating(path))
                accountCacheFile(path, bytes)
                stampingEvents.emit(HydrationEvent.Hydrated(path, bytes, fetched = false))
                // A pin brings bytes in without any handle to close, so the budget pass that a close triggers never came for it.
                requestEviction()
                return HydrateResult.Ok
            } catch (_: java.io.IOException) {
                // The copy vanished between the check and the serve: the full path answers.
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
            if (hydrated.fetched) stats?.placement(path, HydrationStats.PLACED_BY_HYDRATE) // gkrost/unidrive-cli#606: the verb's download placed the content
            // gkrost/unidrive-cli#391: a pin brings bytes in without any handle to close, so the budget pass that a close
            // triggers never came for it; a pin of a big set ran the cache over its budget until some unrelated close.
            requestEviction()
            HydrateResult.Ok
        } catch (e: CancellationException) {
            served.endDownloadFailed(e) // gkrost/unidrive-cli#80: a cancellation, not a failed hydrate
            throw e
        } catch (e: Exception) {
            val err = downloadFailureOf(e, fallback = "hydrate failed")
            served.endDownloadFailed(e)
            stampingEvents.emit(HydrationEvent.Failed(path, err))
            HydrateResult.Failed(err)
        }
    }

    // A read through a view alias waits under the real path (see [openForRead]), so the cancel resolves the alias the same way.
    override suspend fun cancelDownload(
        path: String,
        handleId: String?,
    ): Boolean =
        when (val target = views.readTarget(path)) {
            is HydrationViews.ReadTarget.Real -> downloads.cancel(target.path, handleId)
            HydrationViews.ReadTarget.Missing -> false
        }

    // gkrost/unidrive-cli#23: the download of [path] through [downloads]: joined when one runs, started otherwise. [tx] is this
    // caller's history handle; it is used only when this caller starts the download, and the download finishes it itself when
    // it fails or is cancelled (whoever started it may have stopped waiting while others still wait). A success is finished
    // by the callers, after their own checks, through the handle [SharedRead.tx] carries.
    private suspend fun awaitDownload(
        path: String,
        waiter: SharedDownloads.Waiter,
        tx: TransferHandle?,
    ): SharedDownloads.Outcome<SharedRead> =
        reportingDownloadProgress(mount, stampingEvents, downloadProgressIntervalMs, path, waiter.handleId) {
            downloads.await(path, waiter) {
                try {
                    // gkrost/unidrive-cli#746 finding 1: the fresh copy is in use before the reader registers its handle.
                    SharedRead(mount.ensureHydratedReporting(path, tx), tx).also { touch(path) }
                } catch (e: Exception) {
                    tx.endDownloadFailed(e)
                    throw e
                }
            }
        }

    // gkrost/unidrive-cli#23: this read stopped waiting for its download (hydration.cancel, or its connection closed). Not a
    // failed download: the row keeps no error, and the handle's correlation ends with the cancelled token.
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
        if (renames.blocks(path)) return DehydrateResult.Busy // archive#1040 M4: the copy has not followed its rename yet
        // gkrost/unidrive-cli#746 finding 6: stat BEFORE vetting, so a write landing meanwhile no longer matches it.
        val observed = runCatching { Transfers.statBeforeUpload(mount.resolveCachePath(path)) }.getOrNull()
        val observedKey = runCatching { fileKeyOf(mount.resolveCachePath(path)) }.getOrNull()
        val entry = stateDb.getEntry(path)
            ?: return DehydrateResult.Failed(HydrationError.UnknownPath)

        // Check the open-set across ALL connections
        val anyOpen = openSets.values.any { perConn -> perConn.containsValue(path) }
        if (anyOpen) return DehydrateResult.Busy

        // archive#301: refuse while an upload of this path is queued or in flight — the
        // FUSE handle is closed (so the open-set is empty) but the bytes have not
        // landed on the remote yet; deleting the cache here destroyed them
        // everywhere. Busy tells the client to retry once the upload's completed
        // event has arrived.
        if (uploadSlots.containsKey(path)) return DehydrateResult.Busy

        // gkrost/unidrive-cli#452: refuse while a download of the path is in flight too. Its waiter holds no
        // handle yet — openForRead registers one only after the download returns — so the open-set above does
        // not see it, and a "free up space" in that window deleted the file the client was about to be handed.
        // The delete itself then also sits under the path's hydration lock ([MountEngine.forceEvictCacheCopy]),
        // so no hydration of the same path interleaves with it either.
        if (downloads.waiterCount(path) > 0) return DehydrateResult.Busy

        // archive#301/#136: a pending upload (remoteId == null && isHydrated) has NO remote
        // copy at all — the cache is the only copy of the file. Dehydrate is
        // meaningless for it until the upload lands (which flips remoteId), so
        // refuse rather than destroy the bytes.
        if (entry.isPendingUpload) return DehydrateResult.Busy
        // The remote-backed row may also hold an edit that failed to upload.
        // Its cache is the only copy until replay succeeds or the conflict is resolved.
        if (entry.editBase != null) return DehydrateResult.Busy
        // archive#1040 M5: an edit nothing noted is still an edit: a cache copy that changed while the daemon was stopped
        // (no longer the row's baseline) or one written after the row's last sync. The replay or the next upload
        // sends it; until then this copy is the only one. The same rule as a recursive rmdir's (archive#1035).
        if (holdsUnsyncedBytes(entry)) return DehydrateResult.Busy

        return try {
            val cachePath = mount.resolveCachePath(path)
            // gkrost/unidrive-cli#452: the delete goes through the engine's locked delete: no delete in the middle
            // of a hydration of the same path, and nothing deleted that is not the copy vetted above. Null means
            // nothing was deleted; the exists-check tells a copy that was already gone (fine: the row is marked
            // not hydrated either way) from one the delete could not take (an error, or the copy changed under
            // the lock) — the old deleteIfExists answered Ok for the first and Failed for the second too.
            val freed = mount.forceEvictCacheCopy(path, observed = observed, observedKey = observedKey)
            if (freed == null && Files.exists(cachePath)) {
                // #517 review: the locked delete was refused (the copy changed while the lock was waited for,
                // or the delete errored) and the copy stays — it must stay ACCOUNTED for too. Forgetting it
                // here underreported cacheHealth.bytes and could skip the budget trigger until the periodic
                // full reconciliation put it back.
                val err = HydrationError.Generic("dehydrate failed")
                stampingEvents.emit(HydrationEvent.Failed(path, err))
                DehydrateResult.Failed(err)
            } else {
                // Success, or the copy was already gone: either way there is nothing left to account.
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

    // archive#1219: a path in a view is read as the real row it refers to, like every read verb.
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

    override suspend fun list(prefix: String): ListResult {
        // Normalise: "/" and "" both mean root; trailing slash equiv to no trailing slash.
        val normalised = prefix.trimEnd('/').let { if (it == "") "" else it }
        return try {
            val entryOf = listEntryMaker()
            // A path in a view lists the view (its references joined to the rows); the top level lists the views' roots too.
            views.listing(normalised, entryOf)?.let { return ListResult.Ok(it) }
            // gkrost/unidrive-cli#27: a folder the first scan has not brought in yet is read from the provider.
            val rows = mount.listFolderLive(normalised) ?: stateDb.listDirectChildren(normalised)
            // gkrost/unidrive-cli#445: whether these rows are the whole folder, asked after the live listing above.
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

    // gkrost/unidrive-cli#415: one row without the folder listing — the entry `list` answers for the path, read
    // from the row state.db holds. Nothing is fetched from the provider (that round trip is what the verb exists
    // to spare): a row the first scan has not brought in answers unknown_path, like lastSynced and matchesLocal.
    override suspend fun stat(path: String): StatResult =
        try {
            // A path in a view answers as the view's listing writes it: the view's own path and key, the real
            // item's attributes, where it really is. The view's root and a name the view does not list have no
            // row of their own: unknown_path.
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

    // gkrost/unidrive-cli#632: one answer per id, in request order. The state is the provider's by-id word; the rows
    // only name the path (and only decide when the provider cannot answer by id at all). One provider failure fails
    // the whole request: a partial answer would let a caller release a hold the missing ids never proved.
    override suspend fun locate(remoteIds: List<String>): LocateResult =
        try {
            LocateResult.Ok(
                remoteIds.mapBounded(LOCATE_PARALLELISM) { id -> // gkrost/unidrive-cli#746 finding 7: asks in flight at once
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

    // The wire entry of a row as `list` answers it; the blocked rows are read once, when the maker is made, and the
    // cache copies of its pending rows are stated through one containment pass (gkrost/unidrive-cli#585).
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

    // The wire entry `stat` answers with: the same fields the listing writes, but the blocked reason looked up for
    // THIS row alone — its own name block, else the nearest blocked ancestor folder for a pending row. Two indexed
    // point lookups, none of the listing's bulk read of every blocked row in the profile: a post-upload stat costs
    // the same however many name refusals other folders carry (gkrost/unidrive-cli#415).
    private fun statEntryOf(e: org.krost.unidrive.sync.model.SyncEntry): ListResult.Entry =
        entryOf(
            e,
            stateDb.nameBlock(e.path)?.reason
                ?: BLOCKED_BY_PARENT.takeIf { e.remoteId == null && stateDb.blockedAncestor(e.path) != null },
        )

    // The one field mapping of `list` and `stat`; [blocked] is the row's blocked reason as the caller looked it up.
    private fun entryOf(
        e: org.krost.unidrive.sync.model.SyncEntry,
        blocked: String?,
        pass: CachePaths.Pass? = null,
    ): ListResult.Entry {
        // Clamp to >= 0: a stale / i32-overflowed remoteSize (e.g. a multi-GB
        // folder size wrapped past Int.MAX to a negative) must never reach the
        // wire — a negative size breaks strict u64 list parsers and EIO'd the
        // FUSE co-daemon's whole directory listing.
        // archive#524: while the upload is pending the cache file is the only copy
        // and the upload sends ITS size — the row (written when the copy
        // began) often still records 0 for both remote and local size, and a
        // 0-byte file on the wire reads as data loss and invites a delete.
        // One stat per pending row; a resolve/stat failure (unreadable name,
        // no cache file) falls back to the recorded sizes.
        val pendingUpload = e.remoteId == null || uploadSlots.containsKey(e.path)
        val size = reportedSize(e, pendingUpload, pass)
        return ListResult.Entry(
            path = e.path,
            size = size,
            // Live drive: a clean cloud-backed file lists its cloud mtime, not the time its cache copy was (re-)downloaded.
            mtimeEpochMillis = e.remoteModified?.takeIf { e.remoteId != null && e.editBase == null && !pendingUpload }?.toEpochMilli()
                ?: e.localMtime ?: e.lastSynced.toEpochMilli(),
            isHydrated = e.isHydrated,
            isFolder = e.isFolder,
            remoteModifiedEpochMillis = e.remoteModified?.toEpochMilli(),
            remoteId = e.remoteId,
            // The write token (SyncEntry.writeToken): the client hands it back as the base etag of an edit.
            etag = e.writeToken,
            // gkrost/unidrive-cli#171: what names the bytes, beside the token a rename moves. A folder has no bytes.
            contentId = e.remoteContentId.takeUnless { e.isFolder },
            // toSyncEntry surfaces a `local:` synthetic remote_id as null,
            // so a null here means "never uploaded". An edit of a file that
            // already has a remote id is owed to the cloud from open_write until
            // its upload lands: that window is exactly the upload slot's lifetime.
            // last_error_at marks the last attempt as failed (cleared by a later
            // successful upload).
            // archive#136: deliberately BROADER than SyncEntry.isPendingUpload (the
            // UD-901 predicate) — this wire flag must also cover a remote-backed
            // file whose cached edit is still queued in an upload slot, which
            // the predicate (remoteId == null) cannot see.
            pendingUpload = pendingUpload,
            hasError = e.lastErrorAt != null,
            excluded = mount.isExcludedPath(e.path, e.isFolder),
            readOnly = mount.isReadOnlyPath(e.path),
            trashRoot = mount.isTrashRoot(e.path),
            backupsRoot = mount.isBackupsRoot(e.path),
            blocked = blocked, changedBy = e.changedBy, changedAtMs = e.changedAtMs, // #849: the row's own record of its last change, absent while none is known
        )
    }

    /**
     * The wire size of a listed row: the recorded sizes, except for a pending
     * upload whose cache file holds the bytes (a folder never has a cache file).
     * The recorded size is the fallback for every stat failure — [list] must not
     * fail a whole directory because one row's name will not resolve (archive#526 class).
     *
     * A row's recorded size does not prove the cache copy's (a failed or crashed edit leaves the old one, a truncate
     * moves the copy without the row), so the copy is always stated. A [pass] of the caller (a list) states it through
     * one containment walk per folder instead of one per row (gkrost/unidrive-cli#585).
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

    // gkrost/unidrive-cli#445: one run per path; a second caller of the same path waits for the first's answer.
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
            // The waiters do not share this caller's cancellation: they are told the run ended.
            mine.complete(MkdirResult.Failed(HydrationError.Cancelled))
            throw e
        } catch (e: Exception) {
            mine.complete(MkdirResult.Failed(HydrationError.Generic(e.message ?: "mkdir failed")))
            throw e
        } finally {
            mkdirFlights.remove(key, mine)
        }
    }

    // The folders above [key] first (each through its own run, so two paths under one parent make it once), then [key] itself.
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

    override suspend fun mkdir(path: String): MkdirResult {
        val normalised = path.trimEnd('/').let { if (it == "") "/" else it }
        providerRefusal(normalised)?.let { return MkdirResult.Failed(it) }
        if (refusedNewName(normalised)) return MkdirResult.Failed(HydrationError.InvalidPath)
        // Scope guard: a folder created outside the profile's sync_path set
        // would land in the cloud but never show in the mounted view (the view
        // only lists the scope). Refuse before touching the provider.
        // The read-only paths (the trash) are asked first: they lie outside a scoped profile's sync_path set, and the
        // contract answers read_only for them (archive#1074).
        if (mount.isReadOnlyPath(normalised)) return MkdirResult.Failed(HydrationError.ReadOnly)
        if (mount.isOutOfScope(normalised)) return MkdirResult.Failed(HydrationError.OutOfScope)
        // gkrost/unidrive-cli#68: a folder the ignore rules (or exclude_patterns) exclude is made here only, like any ignored
        // item: listed (marked excluded), filled locally, never created in the cloud. The event says it is kept local.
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
            // gkrost/unidrive-cli#452 (extends #438 item 9): a cancelled caller is not a failed request — the
            // cancellation goes on instead of becoming a failure reply, as unlink, rename and open_write_begin
            // already rethrow it.
            if (e is CancellationException) throw e
            // The drive refuses the folder by its name, or a folder above it: the folder is accepted here, so the client
            // can fill it, and reported as blocked; its subtree waits for it (see MountEngine.recordBlockedFolder).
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
            // gkrost/unidrive-cli#452: the provider's own answer classifies the failure, not the message text. The
            // free-text match this replaces answered parent_not_found for any message mentioning 404 or "not found"
            // — a OneDrive body embeds the response (request ids, quoted names), so a 409 or a 5xx could break
            // mkdir -p callers. RemoteErrors.isNotFound is the one rule the engine classifies absence by.
            when {
                RemoteErrors.isNotFound(e) -> {
                    stampingEvents.emit(HydrationEvent.Failed(normalised, HydrationError.Generic(msg)))
                    MkdirResult.ParentNotFound
                }
                // A 409 on a create is "the name is taken" (the rule rename's new_path_exists follows): the folder
                // is already in the cloud — adopt it, so the client answered existed can fill it at once. A file
                // holding the name is path_is_file; a probe that cannot prove a folder leaves the provider's
                // answer as the failure.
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
     * gkrost/unidrive-cli#1211: the provider ask of [mkdir] with a small bounded retry around it, so one transient provider
     * 5xx (Graph and Dropbox retry only 503 themselves) or one dropped connection no longer fails a user's FUSE mkdir. At
     * most [mkdirRetryDelaysMs] length + 1 attempts total (the default 3), [mkdirRetryDelaysMs] exponential between them;
     * [Retry-After] is not honoured because no exception type at this seam carries one ([ProviderException] states
     * [ProviderException.httpStatus] only). Retried are the statuses in [RETRYABLE_FOLDER_CREATE_STATUSES] and the
     * transport failures [HttpRetryBudget.isRetriableIoException] names. A retry is safe even when the lost attempt landed
     * provider-side: the second ask answers a conflict, and mkdir's own conflict path adopts the folder that is already in
     * the cloud, so the caller still gets the folder and a truthful answer. Every refusal that keeps the folder locally (a
     * refused name, a parent that blocks it) and every 4xx fails on the first attempt as before; this is the folder create
     * only — rename, move and delete keep their single ask (#1210).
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
     * gkrost/unidrive-cli#1211: what a failed folder create says "ask again, this attempt committed nothing" here: the
     * provider answered a server-side error of [RETRYABLE_FOLDER_CREATE_STATUSES] ([ProviderException.httpStatus], null for
     * a transport failure), or the connection died before an answer — the codebase's one TCP-level taxonomy
     * ([HttpRetryBudget.isRetriableIoException]: a connect or read timer, a reset or broken pipe, a socket closed
     * mid-response). Everything else stays a first-attempt failure: a 4xx says the provider refused the request itself, a
     * refused name arrives as [NameRefusedException] and a blocked parent as [BlockedByParentException] (both permanent,
     * kept locally), and a not-found parent keeps its [RemoteErrors.isNotFound] answer.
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
    ): UnlinkResult = unlinkRow(path, permanent).also { if (it is UnlinkResult.Ok) announceRemoved(path) }

    // archive#1199: a delete through this verb may come from the CLI (`unidrive rm`), not from the client that shows the
    // mount, and a provider whose listing lags a trash never reports it back. The subscribers learn of it here.
    // The delete is done, so the announcement may wait for a subscriber, never the reply (the mount has no deadline on a request):
    // out at once while the buffer has room, else on the scope until a subscriber moves; never dropped (gkrost/unidrive-cli#746 f8).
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
        // archive#1040 M4: a delete would evict a cache copy before it followed its rename, or leave it behind.
        if (renames.blocks(normalised)) return UnlinkResult.Busy
        val entry = stateDb.getEntry(normalised)
            ?: return UnlinkResult.Failed(HydrationError.UnknownPath)
        if (entry.isFolder) return UnlinkResult.PathIsFolder

        // WB-3 (archive#87): the file's own upload is queued or in flight — deleting the row and the cache
        // copy under it would orphan the cloud copy the upload is about to create (the row is gone when the upload lands). Answer
        // busy, as dehydrate has since archive#301; the client cancels the upload (cancelUpload) and retries, or retries later.
        if (hasUploadSlot(normalised) && !dropsWaitingUpload(entry)) return UnlinkResult.Busy

        // Never-uploaded file (remote_id is null): the file only ever existed
        // locally — created through the mount, upload not yet done. There is
        // nothing to delete cloud-side, so calling provider.delete would 404
        // and surface as EIO on `rm`. Skip the provider call entirely; drop
        // the local cache file and HARD-DELETE the row.
        //
        // Hard-delete, not markDeleted: a tombstone preserves deletion-history
        // so the reconciler can tell "existed-on-cloud-then-deleted" from
        // "never-existed". A never-uploaded row has no cloud counterpart, so a
        // tombstone carries no reconciliation value — and create/delete temp-
        // file churn through the mount (editor swap files, build artifacts)
        // would grow sync_entries unboundedly with dead tombstones. deleteEntry
        // removes the row outright, matching the pending-upload cleanup path.
        if (entry.remoteId == null) {
            // gkrost/universal-drive-core#1385: a renamed file's upload still running at this path is not this row's, but the probe
            // and the abandon below would take what it holds in the cloud for this row's.
            if (attemptRunsAt(normalised)) return UnlinkResult.Busy
            // Ghost check (see rename): a local: row whose content actually landed
            // on the cloud must be deleted remotely, not just dropped locally —
            // otherwise the cloud copy is orphaned. Probe the remote; on a hit
            // that holds this row's bytes, delete it cloud-side, else hard-delete
            // the genuinely-local row (archive#1040 M7: an item of other size or
            // content is another device's file and stays).
            //
            // gkrost/unidrive-cli#585: the probe is a provider round trip on every unlink of a never-uploaded
            // row, and a row can prove that none is owed: it records that no upload of it was ever submitted
            // (StateDatabase.markNeverSubmitted: it was made while its path was kept local, and every writer of its
            // bytes to the cloud ends that record before its first provider call), its path is kept local now, and no
            // attempt of it failed. Anything else keeps the probe: the current rules are not a history (a file can
            // upload, lose its row to a crash before it is adopted and have its path excluded at the next start), a
            // row of an older build or of another path of creation has none, and a recorded failure may have
            // landed after its answer was lost.
            val probeOwed =
                !mount.isExcludedPath(normalised) || entry.lastErrorAt != null || !stateDb.neverSubmitted(normalised)
            val ghost =
                if (!probeOwed) {
                    null
                } else {
                    try {
                        mount.ghostItemOrNull(normalised)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        // Transient remote-probe failure: fail the unlink rather than
                        // hard-delete the row and orphan a ghost's cloud copy.
                        return UnlinkResult.Failed(HydrationError.Generic(e.message ?: "remote probe failed"))
                    }
                }
            if (ghost != null && !ghost.isFolder) {
                return runCatching {
                    mount.deleteRemote(normalised, permanent)
                    // gkrost/unidrive-cli#746 finding 5: the delete committed; a cancel must not skip its cleanup.
                    withContext(NonCancellable) { discardStagedUploadBestEffort(normalised); evictCacheFile(normalised) }
                    UnlinkResult.Ok
                }.getOrElse { e ->
                    e.rethrowIfCancellation()
                    permanentRefusalOrNull(e)?.let { refusal -> return UnlinkResult.Failed(refusal) }
                    UnlinkResult.Failed(HydrationError.Generic(e.message ?: "unlink failed"))
                }
            }
            // gkrost/universal-drive-core#1385: what the given-up upload left in the cloud is the provider's to remove, before the row goes.
            if (probeOwed) abandons.refusalOf(normalised)?.let { return it }
            return runCatching {
                evictCacheFile(normalised)
                // WB-3 (archive#87): the staged encrypted copy of a failed upload is the only other copy of
                // the content — the user deleted the file, so it goes too, instead of staying in the
                // resume directory for days.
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

    // Test drive 3: paused, a never-uploaded file's upload only waits and nothing of it is in the cloud: cancelled, the file may go.
    // gkrost/universal-drive-core#1385: the cancelled workers are waited for, so a session create already on the wire is on record
    // before the delete asks the provider to abandon the upload.
    private suspend fun dropsWaitingUpload(entry: org.krost.unidrive.sync.model.SyncEntry): Boolean {
        if (entry.remoteId != null || !pause.isPaused) return false
        val workers = uploadSlots[entry.path]?.jobs?.toList().orEmpty()
        if (!cancelUpload(entry.path)) return false
        return withTimeoutOrNull(5_000) { workers.forEach { it.join() } } != null
    }

    // gkrost/universal-drive-core#1385: whether a transfer attempt of any slot is running at [path] (see [UploadSlot.attemptPath]).
    private fun attemptRunsAt(path: String): Boolean =
        uploadSlots.values.any { slot -> slot.attemptPath?.let { PathNormalizer.nfc(it) == PathNormalizer.nfc(path) } == true }

    // WB-3 (archive#87): the staged copy goes with a delete, but failing to remove it must not fail a
    // delete that already happened (the cloud copy is trashed, or the row is about to go): the
    // resume store's TTL GC is the backstop.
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
    ): RmdirResult = rmdirRow(path, recursive, permanent).also { if (it is RmdirResult.Ok) announceRemoved(path) }

    override suspend fun rmdirDiscardingLocal(path: String, permanent: Boolean): RmdirResult =
        rmdirRow(path, recursive = true, permanent, discardLocal = true).also { if (it is RmdirResult.Ok) announceRemoved(path) }

    private suspend fun rmdirRow(
        path: String,
        recursive: Boolean,
        permanent: Boolean,
        discardLocal: Boolean = false,
    ): RmdirResult {
        val normalised = path.trimEnd('/').let { if (it == "") "/" else it }
        if (mount.isReadOnlyPath(normalised)) return RmdirResult.Failed(HydrationError.ReadOnly)
        if (renames.blocks(normalised)) return RmdirResult.Busy // archive#1040 M4, see unlinkRow
        val entry = stateDb.getEntry(normalised) ?: return rmdirRowless(normalised, recursive, permanent, discardLocal)
        if (!entry.isFolder) return RmdirResult.PathIsFile

        // WB-3 (archive#87): the delete tombstones every row below the folder and evicts its cache tree.
        // An upload queued or in flight for a file below it would read its cache copy while it is
        // evicted and land its cloud copy into a trashed folder. Answer busy, as unlink does.
        val below = if (normalised == "/") "/" else "$normalised/"
        if (uploadSlots.keys.any { it.startsWith(below) }) return RmdirResult.Busy

        // archive#1035: no provider refuses a folder with children (they delete the tree), so the engine decides before any
        // provider call. A plain rmdir is strict: a folder with alive rows below is not_empty, as the protocol says.
        // "Below" is any depth: a row can lack its parent folder row (listDirectChildren, which goes one level by
        // path, would call /dir empty with only /dir/sub/file.txt in the database).
        // The recursive opt-in is the client saying it means the whole tree; it is still refused while a file below
        // holds bytes only this computer has (a never-uploaded file, an edit that failed to upload, a cache copy
        // changed while the daemon was stopped): the delete would tombstone that row and evict its cache file, the
        // only copy. The user deletes such a file on its own first, or the client says it did (discardLocal,
        // gkrost/unidrive-cli#445: "discard_local":true): then those bytes go with the tree.
        // gkrost/unidrive-cli#746 finding 3: a row made below during the provider delete, or a vetted-clean one that took
        // unsynced bytes, an upload or an open handle meanwhile, keeps its row and its copy.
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
                (row.path in vettedClean && (holdsUnsyncedBytes(row) || hasUploadSlot(row.path) || openSets.values.any { it.containsValue(row.path) }))
        }

        return runCatching {
            val kept = rmdirWindow.deleting(normalised) { mount.deleteRemote(normalised, permanent, keepBelow) }
            evictCacheTree(normalised, kept)
            RmdirResult.Ok
        }.getOrElse { e ->
            // gkrost/unidrive-cli#452 (extends #438 item 9): a cancelled caller is not a failed request — the
            // cancellation goes on instead of becoming a failure reply, as unlink, rename and open_write_begin
            // already rethrow it.
            if (e is CancellationException) throw e
            // Typed signal first: a provider that raises FolderNotEmptyException
            // (directly or as the cause of a wrapping exception) maps to ENOTEMPTY
            // without depending on the provider's message text. The substring
            // fallback covers providers that have not yet been wired to throw the
            // typed exception — their current wordings stay pinned by
            // rmdir_detects_provider_not_empty_substring.
            (e as? UnobservedChildException ?: e.cause as? UnobservedChildException)?.let {
                return@getOrElse refusedNotEmpty(log, normalised, recursive, it.reason, it.childPath)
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



    // Test drive 2: `rm -rf` of a folder whose row is gone (an rmdir that kept rows below) clears those rows as unlink does.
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

    // The enumeration's reap and refresh.run's reset ask this same question before they drop a row or its cache copy;
    // an upload in flight is answered separately (rmdir's busy), so no slot is consulted here.
    private val unsyncedGuard = RemoteEnumeration.ReapGuards(cachePathOf = { mount.resolveCachePath(it) })

    // gkrost/unidrive-cli#952: a never-uploaded file whose upload the provider refused for good (these very bytes, or the name) cannot
    // finish, and waiting for it is no reason to keep a delete from the user: its row and copy go with the tree.
    private fun refusedForGood(row: org.krost.unidrive.sync.model.SyncEntry): Boolean =
        row.isPendingUpload && (stateDb.nameBlock(row.path) != null ||
            runCatching { refusalStamp(mount.resolveCachePath(row.path)) }.getOrNull()?.let { stateDb.uploadRefusal(row.path)?.startsWith("$it|") } == true)

    /**
     * archive#1035: whether the file at [entry] may hold bytes the cloud has not seen, so that a recursive rmdir must not
     * tombstone its row and evict its cache copy. The two rules that name such a copy elsewhere:
     * - a never-uploaded row, a noted unsynced edit ([SyncEntry.editBase]) or a cache copy newer than the row's
     *   last-synced watermark ([RemoteEnumeration.ReapGuards.holdsUnsyncedEdit], the reap's rule);
     * - a cache copy that no longer matches the row's baseline (its mtime and size), as [replayPendingUploads]
     *   finds a dirty overwrite (archive#605): a write that reached the cache while the daemon was stopped leaves no
     *   editBase and no pending row, only this difference.
     * A row that is not hydrated and carries no mark has no cache copy that could differ from anything.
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

    // archive#1040 M4: the renames whose cache copy still has to follow them (see [RenameRollForward]).
    private val renames = RenameRollForward(stateDb, mount) { oldNorm, newNorm -> moveCacheFile(oldNorm, newNorm) }

    // Follow a renamed file's hydration cache from old to new path. A missing
    // cache file is tolerated (a zero-byte temp that was never written, or an
    // unhydrated placeholder). Shared by the genuinely-local and ghost rename paths.
    private fun moveCacheFile(oldNorm: String, newNorm: String) {
        val oldCache = mount.resolveCachePath(oldNorm)
        val newCache = mount.resolveCachePath(newNorm)
        try {
            org.krost.unidrive.io.ensureDirectory(newCache.parent)
            // archive#1086: a rename that only changes the case needs a name in between on a case-insensitive file system.
            moveFile(oldCache, newCache, replaceExisting = true)
            // archive#728: the same bytes under the new path.
            moveCacheAccounting(oldNorm, newNorm)
        } catch (_: NoSuchFileException) {
            // Cache file absent — nothing to move; the state.db repath suffices.
        }
    }

    // Evict a single file's hydration-cache copy after a successful unlink.
    // Idempotent: a missing cache file (never hydrated) is a no-op, and any
    // IO failure is swallowed — the cloud delete already committed, so a stale
    // cache byte is a disk-space concern, never a reason to fail the unlink.
    // archive#728: the accounting follows the delete (the copy really gone).
    private fun evictCacheFile(path: String) {
        val cachePath = runCatching { mount.resolveCachePath(path) }.getOrNull() ?: return
        runCatching { Files.deleteIfExists(cachePath) }
        if (Files.exists(cachePath)) return
        forgetCacheFile(path)
    }

    // Recursively evict a folder's hydration-cache subtree after a successful
    // rmdir. Same idempotency contract as evictCacheFile: a missing subtree is
    // a no-op and a partial failure must not abort the op (the cloud delete
    // already succeeded). Deletes children before parents so the directory
    // empties before it is removed.
    private val rmdirWindow = RmdirWindow() // gkrost/unidrive-cli#746 finding 3, live drive E3
    // gkrost/unidrive-cli#824: a strict rmdir settles rows below that only lag a folder the cloud already emptied or deleted.
    private val staleRows = RmdirStaleRowSettle(stateDb, mount, log, ::evictCacheFile, { evictCacheTree(it) }) { row ->
        holdsUnsyncedBytes(row) || hasUploadSlot(row.path) || openSets.values.any { it.containsValue(row.path) }
    }
    private val conflictCopies = ConflictCopies(stateDb, mount, log) // test drive 2: a lost edit is kept as a conflict copy
    private val refusals = UploadRefusals(this) // archive#493: the refusal checks, beside this file

    private suspend fun remakeFolderOfKeptRow(gone: String): Boolean =
        rmdirWindow.remakeIfKept(gone, { stateDb.getEntry(it) != null }) { mkdirParents(it).let { r -> r == MkdirResult.Ok || r == MkdirResult.Existed } }

    // gkrost/unidrive-cli#746 finding 3: the copies of [keep] (rows the delete left alive) stay.
    private fun evictCacheTree(path: String, keep: Set<String> = emptySet()) {
        val keepFiles = keep.mapNotNullTo(HashSet()) { runCatching { mount.resolveCachePath(it).toAbsolutePath().normalize() }.getOrNull() }
        runCatching {
            val root = mount.resolveCachePath(path)
            if (!Files.exists(root)) return
            // A junction or link below goes as the entry itself, never with what it leads to.
            LinkedEntries.deleteTree(root) { p ->
                if (p.toAbsolutePath().normalize() !in keepFiles) runCatching { Files.deleteIfExists(p) }
            }
        }
        // archive#728: the whole subtree left the accounting with the folder. (A partial failure over-counts
        // until the next walk, which finds the leftovers and reconciles them.)
        forgetCachePrefix(path)
        keep.forEach { accountCacheFileOnDisk(it) }
    }

    private fun prepareEmptyCache(path: String): java.nio.file.Path {
        val cachePath = mount.resolveCachePath(path)
        // gkrost/unidrive-cli#1080: only when missing (createDirectories on an existing folder throws and catches an exception inside the JDK).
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
        // archive#1040 M4: a truncate would empty a cache copy that has not followed its rename yet.
        if (renames.blocks(normalised)) return OpenResult.Failed(HydrationError.Busy)
        // Scope guard: same rationale as mkdir — a truncate outside the
        // profile's sync_path set would touch cloud data the view never shows.
        // Read-only before scope, as for mkdir (archive#1074).
        if (mount.isReadOnlyPath(normalised)) return OpenResult.Failed(HydrationError.ReadOnly)
        if (mount.isOutOfScope(normalised)) return OpenResult.Failed(HydrationError.OutOfScope)
        val entry = stateDb.getEntry(normalised)
            ?: return OpenResult.Failed(HydrationError.UnknownPath)
        if (entry.isFolder) return OpenResult.Failed(HydrationError.PathIsFolder)
        // archive#450: a bare truncate (handleId null) registers no open-set entry, so the
        // access-grace window of the eviction pass is the only thing standing between
        // this cache file and a concurrent budget eviction while the write runs.
        touch(normalised)
        return try {
            // archive#1070/#1069: the truncated copy is the start of an edit the cloud has not seen, noted before the
            // truncation so that a stop in between cannot leave the bytes unnoticed (a row that was never
            // hydrated has no baseline to tell them by). Both wait for a download of this path that is putting its bytes in
            // place (MountEngine.withCacheSwapLock): the download either sees the mark and drops its bytes, or has finished and
            // its copy is the one emptied here.
            val cachePath =
                mount.withCacheSwapLock(normalised) {
                    if (!stateDb.markEditedForWrite(entry)) return OpenResult.Failed(HydrationError.UnknownPath)
                    prepareEmptyCache(normalised)
                }
            // archive#728: a truncate of a cached copy frees its bytes; the accounting follows the file.
            accountCacheFileOnDisk(normalised)
            // When a live handle id is provided (O_TRUNC open), register it in
            // the connection's open-set so dehydrate/busy-checks see the file as
            // open.  One-shot callers (setattr bare-truncate) pass null → no
            // registration, matching the existing no-spurious-close_handle contract.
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
        // archive#1040 M4: a file created at the old name of a rename whose cache copy is still there would truncate it.
        if (renames.blocks(normalised)) return CreateResult.Failed(HydrationError.Busy)
        return createLocks.withLock(normalised) {
            // Scope guard: a file created outside the profile's sync_path set
            // would upload to the cloud but never show in the mounted view.
            // Read-only before scope, as for mkdir (archive#1074).
            if (mount.isReadOnlyPath(normalised)) return@withLock CreateResult.Failed(HydrationError.ReadOnly)
            if (mount.isOutOfScope(normalised)) return@withLock CreateResult.Failed(HydrationError.OutOfScope)

            if (stateDb.getEntry(normalised) != null) return@withLock CreateResult.PathExists

            // Parent must exist as a folder row (root "/" / "" is implicit and
            // always considered present).
            val parent = normalised.substringBeforeLast('/', missingDelimiterValue = "")
            if (parent.isNotEmpty()) {
                // gkrost/unidrive-cli#445: "create_parents":true makes the folders above first, as mkdir -p does.
                if (creatingParents) when (val above = makeFoldersAbove(parent)) {
                    ParentsAbove.Ready -> Unit
                    ParentsAbove.Missing -> return@withLock CreateResult.ParentNotFound
                    is ParentsAbove.Refused -> return@withLock CreateResult.Failed(above.error)
                }
                val parentEntry = stateDb.getEntry(parent)
                    ?: return@withLock CreateResult.ParentNotFound
                if (!parentEntry.isFolder) return@withLock CreateResult.ParentNotFound
            }

            // Excluded names are keep-local: the row and cache file are still
            // created (the file exists locally and must be served), but the
            // reply carries excluded so the client knows the content will never
            // reach the cloud.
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
                // gkrost/unidrive-cli#585: a row made while its path is kept local has never had an upload submitted;
                // the row says so (the row of this very create is the only history there is), so that its unlink owes
                // the cloud no probe. A row made under another rule carries no such record.
                if (excluded) stateDb.markNeverSubmitted(normalised)
                handles.register(connectionId, handleId, normalised)
                // archive#450: the bytes that follow are the only copy until the upload lands.
                touch(normalised)
                CreateResult.Ok(cachePath = cachePath, handleId = handleId, excluded = excluded)
            } catch (e: Exception) {
                CreateResult.Failed(HydrationError.Generic(e.message ?: "create failed"))
            }
        }
    }

    // gkrost/unidrive-cli#24: the client holds two files whose names are one name after NFC and uploads neither (the owner's
    // decision of 2026-10-03). Without a row here nothing said so: the file was in no count, no listing and no status. The
    // refusal is kept through the channel of the drive's own name refusals (name_block): a row that exists only here gets the
    // block; a name without a row gets one that holds no bytes (is_hydrated=0, so no pending count, replay or drop touches it).
    // A cloud row is never marked: a blocked row's delete and rename are local-only (MountEngine.remoteItemOrNull).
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
            // A row that is only the refusal goes; one with bytes in the cache (created before its twin arrived) keeps them.
            stateDb.deleteLocalEmptyRow(normalised) || stateDb.clearNameBlock(normalised)
        }
    }

    // A row the client refused for its twin (refuseName): not waiting for an upload, and never replayed while the refusal stands.
    private fun refusedForTwin(path: String): Boolean = stateDb.nameBlock(path)?.reason == HydrationError.NAME_COLLIDES_TOKEN

    override suspend fun rename(
        oldPath: String,
        newPath: String,
        replace: Boolean,
    ): RenameResult = renameAt(oldPath, newPath, replace, creatingParents = false)

    override suspend fun renameCreatingParents(
        oldPath: String,
        newPath: String,
        replace: Boolean,
    ): RenameResult = renameAt(oldPath, newPath, replace, creatingParents = true)

    // The refusal of a destination whose parent is not a folder row (null: it is, or the destination is at the root). gkrost/unidrive-cli#445:
    // "create_parents":true makes the folders above first, as mkdir -p does, so only a file in the way or a refused folder refuses.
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

        // Both cache files must lie inside the cache folder, and the destination is a name this engine creates.
        // Decided before anything is moved, in the cloud or locally.
        if (oldNorm != newNorm) providerRefusal(newNorm)?.let { return RenameResult.Failed(it) }
        if (!resolvesInsideCache(oldNorm) || refusedNewName(newNorm)) {
            return RenameResult.Failed(HydrationError.InvalidPath)
        }

        // POSIX rename(2) onto itself is a no-op success. Decided BEFORE the
        // destination-deletion step below: with replace=true the source would
        // otherwise be deleted as its own destination.
        if (oldNorm == newNorm) return RenameResult.Ok

        // The trash namespace is read-only: nothing is moved out of it, into it or within it. Asked before the scope
        // (archive#1074): the trash lies outside a scoped profile's sync_path set, and the contract answers read_only for it.
        if (mount.isReadOnlyPath(oldNorm) || mount.isReadOnlyPath(newNorm)) {
            return RenameResult.Failed(HydrationError.ReadOnly)
        }

        // Scope guard: a mounted profile shows its scope as the whole drive, so
        // only moves whose BOTH ends lie inside the sync_path set stay visible
        // in the view. A destination outside it would strand the row in cloud
        // data the mount never shows; a source outside it is data the profile
        // does not own. Either end out of scope → refuse, nothing is moved.
        if (mount.isOutOfScope(oldNorm) || mount.isOutOfScope(newNorm)) {
            return RenameResult.Failed(HydrationError.OutOfScope)
        }

        // archive#1040 M4: a recorded rename whose cache copy has not followed it yet names one of the paths (or a folder
        // around them): finished first, else busy, so that nothing moves the copy's row or path from under it.
        if (renames.blocks(oldNorm) || renames.blocks(newNorm)) return RenameResult.Failed(HydrationError.Busy)

        // Pre-flight: source must exist in state.db.
        val sourceEntry = stateDb.getEntry(oldNorm)
            ?: return RenameResult.OldPathNotFound
        if (sourceEntry.isFolder && newNorm.startsWith(oldNorm.trimEnd('/') + "/")) return RenameResult.Failed(HydrationError.InvalidPath)

        // Excluded destination (archive#461 route guard): a rename MOVES the remote
        // object. Exclusion means the sync engine never plans an action for the
        // name — the Reconciler and LocalScanner skip it on every pass — so a
        // synced file moved onto an excluded name silently leaves every sync
        // action forever while its cloud copy keeps aging there: no re-download
        // after eviction via enumeration, no conflict handling, no reaping, and
        // a later edit through the mount is keep-local (never uploaded). The
        // row itself would still list (flagged excluded) — the harm is the
        // silent, one-way exit from sync, not a vanishing view. Refused with
        // the typed `excluded` token; the row and the remote are untouched.
        // (Creating an excluded name is the other case: create/open_write_begin
        // accept it as keep-local — nothing exists in the cloud to strand. For
        // the same reason a never-uploaded source (remoteId == null) may be
        // renamed onto an excluded name: the move is purely local.) Placed after
        // the source lookup so a missing source still answers old_path_not_found,
        // and before the replace-destination deletion so a refusal destroys nothing.
        if (sourceEntry.remoteId != null && mount.isExcludedPath(newNorm)) {
            return RenameResult.Failed(HydrationError.Excluded)
        }

        // Pre-flight: destination parent must exist (or destination is at root).
        val newParent = newNorm.substringBeforeLast('/', missingDelimiterValue = "")
        newParentRefusal(newParent, creatingParents)?.let { return it }

        // Pre-flight: destination must not exist — unless replace was asked for
        // (POSIX overwrite-if-exists, the editors' safe-save: write a temp file,
        // rename it over the target). Without replace the refusal stands so
        // userland does the unlink-then-rename dance. Replace overwrites a FILE
        // destination only: no provider offers atomic folder replace, and
        // deleting a folder to move a file (or another folder) over it is not a
        // safe-save shape.
        val destEntry = stateDb.getEntry(newNorm)
        if (destEntry != null) {
            if (!replace) return RenameResult.NewPathExists
            if (destEntry.isFolder || sourceEntry.isFolder) return RenameResult.NewPathExists
            // A background upload still queued or running for the source or the destination
            // races the destination delete and the move: the temp file's upload would run
            // against a path that no longer exists (its client is told it failed) while the
            // row now at the target is never-uploaded and owned by nothing, or a stale
            // upload of the destination could land over the renamed content. Safe-save does
            // close-then-rename, so this window is the normal case, not an edge: refuse
            // with the same `busy` token dehydrate uses, and the client retries once the
            // `completed` event for its handle has arrived. Plain rename (no replace) keeps
            // its behaviour — nothing is deleted there.
            if (uploadSlots.containsKey(oldNorm) || uploadSlots.containsKey(newNorm)) {
                return RenameResult.Failed(HydrationError.Busy)
            }
            return reportedRename(log, renames, oldNorm, newNorm, sourceEntry, replace = true) { replaceOver(oldNorm, newNorm, sourceEntry, destEntry) }
        }
        return reportedRename(log, renames, oldNorm, newNorm, sourceEntry, replace = false) { moveEntry(oldNorm, newNorm, sourceEntry) } // #630
    }

    /**
     * gkrost/unidrive-cli#182 (the owner's decision of 2026-11-01, option 1): the replace-rename of [oldNorm] over the file [destEntry]
     * at [newNorm] deletes the old destination only after the source's move succeeded. The cloud refuses a move onto a name another
     * item holds (Internxt answers 409, OneDrive's move fails without a conflict behaviour), so the destination first leaves the
     * name: it is renamed aside in its own folder ([parkingPathFor]) by its id, as any rename moves an item, its row and its cache
     * copy. Nothing is deleted by that step. The source then moves onto the free name; once it is there the parked destination goes
     * through the delete path `unlink` takes (the cloud's trash, so its undo stays), and when the move failed the parked
     * destination moves back to its name and the rename answers the move's failure.
     *
     * gkrost/unidrive-cli#311: the replace is recorded in state.db before the destination is parked ([ReplaceIntent]), and the
     * record goes once the parked file is deleted or back at its name. A daemon stopped between the steps finishes the replace or
     * undoes it from the record at its next start ([settleReplaces]).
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
            // Nothing moved aside. (A move aside stopped after its cloud move keeps its rename record: the next start finishes
            // that move and then moves the file back from this record.)
            if (renames.owedByOldPath[newNorm] == null) stateDb.clearReplaceIntent(parking)
            return parked
        }
        // The cache copy of the destination could not follow it (something holds it open): the source's copy would land on it.
        // The destination goes back to its name, its copy never left it.
        renames.owedByOldPath[newNorm]?.let { owedPark ->
            if (restoreParked(parking, newNorm, owedPark)) stateDb.clearReplaceIntent(parking)
            return RenameResult.Failed(HydrationError.Busy)
        }
        val moved = moveEntry(oldNorm, newNorm, sourceEntry)
        if (moved != RenameResult.Ok) {
            // A rename stopped after its cloud move keeps its record and stands (archive#1040 M4): the name is the source's now,
            // and the next start deletes the parked file once that rename is finished.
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

    // gkrost/unidrive-cli#182: a free name beside [path] for the replaced file while the source takes its name. It says what it is,
    // as a leftover after a stopped daemon is a file the user sees.
    private fun parkingPathFor(path: String): String? =
        (0 until REPLACE_PARKING_ATTEMPTS)
            .map { n -> if (n == 0) "$path$REPLACE_PARKING_SUFFIX" else "$path$REPLACE_PARKING_SUFFIX.$n" }
            .firstOrNull { stateDb.getEntry(it) == null && !Files.exists(mount.resolveCachePath(it)) }

    // gkrost/unidrive-cli#182: the source's move failed, so the replaced file at [parking] moves back to [path]. [owedPark]: the record
    // of the move aside that still owes the move of its cache copy, which never left [path]; once the file is back it goes. A move
    // back that fails leaves the file at [parking] (and such a record in place, which brings the copy to it): nothing is deleted,
    // the log names where it is, and the replace's record keeps it for the next start. Returns whether the file is back.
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

    // gkrost/unidrive-cli#182: the source holds the name now; the replaced file at [parking] goes as `unlink` deletes a file: a cloud
    // copy to the cloud's trash (by its id), a genuinely local one with its row. A delete that fails leaves it there, named in the
    // log, and the replace's record keeps it for the next start; the rename stands. Returns whether it is gone.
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
     * gkrost/unidrive-cli#311: finishes or undoes, at the daemon's start, every replace-rename a stopped daemon left recorded
     * ([replaceOver]). Runs after the recorded renames were settled ([RenameRollForward.settleAll]), so each file is at the end of
     * its last move. A replace that cannot be settled yet keeps its record for the next start; the paths of those records come
     * back, so the replay that runs next holds its parked file (and the names it still owns) reserved.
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

    // One recorded replace; returns whether its record can go.
    // - nothing (or another file) at the parking name: the destination was never parked, or the parked file is gone already;
    // - the source at the destination's name: the replace is finished, and the parked file goes through the delete path (trash);
    // - the source still at its own name and the destination's name free: the replace is undone, the parked file moves back;
    // - anything else (the names changed hands since): the parked file stays where it is, nothing is deleted.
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

    // The undo half of a settled replace: the source had not moved when the daemon stopped, so the parked file moves back to its
    // name. Returns whether the record can go; false keeps it for the next start.
    // - a never-uploaded source (no cloud id) may have moved its cache copy onto the destination's name before the stop, between
    //   the cache move and the row's repath of its local rename — a step rename records cover since #452, so this remains for a
    //   state.db written before then (the review of #313): those bytes are the source's only copy, so the repath is finished and
    //   the replace stands, never undone over them;
    // - a cache copy at the destination's name that nothing explains is not overwritten either: it stays until the next start
    //   (or a hand) resolves whose it is, and the parked file stays parked.
    private suspend fun undoReplace(
        record: ReplaceIntent,
        atSource: org.krost.unidrive.sync.model.SyncEntry,
        parked: org.krost.unidrive.sync.model.SyncEntry,
    ): Boolean {
        // The half of a local rename a pre-#452 state.db has no record of: the source's copy went, its row did not follow.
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

    // Whether the row's cache copy is at [path] (the local half of a move looks for it where it went, not where it was).
    private fun cacheCopyPresent(path: String): Boolean = java.nio.file.Files.isRegularFile(mount.resolveCachePath(path))

    // Whether an unresolved recorded replace reserves [path] (one of its three names): asked at the moment a deferred replay
    // fires, when the records may differ from the start's reading (gkrost/unidrive-cli#311, the review of #313). A record that
    // cannot be read reserves nothing: settlement, which clears what it can, has run before the replay.
    private fun replaceReserves(path: String): Boolean =
        try {
            stateDb.replaceIntents().any { it.sourcePath == path || it.destPath == path || it.parkingPath == path }
        } catch (_: Exception) {
            false
        }

    // The move of the file or folder [sourceEntry] from [oldNorm] to the free name [newNorm]: in the cloud where it is there, its row
    // and its cache copy. The checks before it are the caller's.
    private suspend fun moveEntry(
        oldNorm: String,
        newNorm: String,
        sourceEntry: org.krost.unidrive.sync.model.SyncEntry,
    ): RenameResult {
        // Never-uploaded file (remoteId == null): the file only ever existed
        // locally — created through the mount, upload not yet done. Calling
        // provider.move would 404 (nothing exists cloud-side) and surface as
        // EIO on `mv`. Perform a purely local rename instead:
        //  1. Move the cache file from the old path to the new path. A missing
        //     cache file is tolerated — a zero-byte temp that was never written
        //     may have no cache entry yet.
        //  2. Repath the state.db row via renamePrefix (which rewrites both the
        //     root row and any descendants). remoteId stays null so the pending
        //     upload picks up the new path on the next sync pass.
        //  3. Return Ok without touching the provider.
        //
        // Mirrors the unlink remoteId==null branch above. Same rationale for
        // not leaving a tombstone: the row never reached the cloud, so there
        // is nothing to reconcile.
        //
        // Folder case: renamePrefix naturally covers a never-uploaded folder —
        // it rewrites the root row AND all descendant rows in one UPDATE, so
        // a never-uploaded folder rename is handled correctly here too. Cache
        // dirs follow from the per-file cache move logic (each child's cache
        // file is at resolveCachePath(childPath)); the folder itself has no
        // cache file. The overall folder case is safe as long as every
        // descendant also has remoteId==null (a mixed folder — some children
        // uploaded, some not — would need to be split). For now we treat the
        // whole subtree as local when the root's remoteId is null; a mixed
        // subtree in practice only occurs during an in-progress upload burst,
        // which is an unlikely race with a folder rename.
        if (sourceEntry.remoteId == null) {
            // A local: row is normally a genuinely-never-uploaded file. But a
            // "ghost" — an upload that committed cloud-side but lost its response —
            // also presents as local:, and a local-only rename would silently skip
            // the remote move (leaving the cloud copy under its old name and risking
            // a duplicate re-upload). Probe the remote: if the file is actually
            // there, treat it as a ghost — move it on the cloud and adopt its real
            // id — otherwise fall through to the genuinely-local rename. "Actually
            // there" means this row's bytes (archive#1040 M7, compare first): an item
            // of other size or content is another device's file, left where it is.
            val ghost = try {
                mount.ghostItemOrNull(oldNorm)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // Transient remote-probe failure: fail the rename rather than risk a
                // local-only rename that would silently skip a ghost's cloud move.
                return RenameResult.Failed(HydrationError.Generic(e.message ?: "remote probe failed"))
            }
            if (ghost != null && !ghost.isFolder) {
                val intent = renames.begin(oldNorm, newNorm, ghost.id, ghost = true)
                movedInCloud(intent)?.let { return it }
                return runCatching {
                    // archive#1040 M4: the row is the moved item's before its cache copy follows, which may have to wait.
                    stateDb.getEntry(newNorm)?.let { moved ->
                        stateDb.upsertEntry(
                            moved.copy(
                                remoteId = ghost.id,
                                remoteHash = ghost.hash,
                                // The probe's token is from before the move, which gave the item a new one.
                                remoteVersion = null,
                                remoteSize = ghost.size,
                                remoteModified = ghost.modified,
                                // gkrost/unidrive-cli#171: the probe proved these are the row's bytes, and a move keeps their name.
                                remoteContentId = ghost.contentId,
                                // gkrost/unidrive-cli#414: the probe's item is the authority for the row's stored object.
                                storedObject = ghost.storedObject,
                            ).stampedLocal(), // #849: the ghost is the row's own earlier upload (archive#1040 M7), adopted now
                        )
                    }
                    renames.finish(intent)
                    rekeyUploadSlot(oldNorm, newNorm)
                    RenameResult.Ok
                }.getOrElse { e ->
                    // The cloud and the row moved: the record stays, and the next request or start finishes the rest.
                    interruptedRename(intent, e)
                }
            }
            // #452: the copy moves before the row does, so a failure or a stop in between left the file's only copy at the
            // new name beside a row still at the old one — and the next start read the row as gone (its copy is not at its
            // path) and dropped it, stranding the file for good. The rename is recorded before anything moves, and the
            // record keeps the row's repath and the copy's move owed until both are done ([RenameRollForward]): the same
            // roll-forward the cloud-backed renames run on.
            val intent = renames.begin(oldNorm, newNorm, null, ghost = false)
            if (!sourceEntry.isFolder && oldNorm.equals(newNorm, ignoreCase = true)) rememberCaseRename(oldNorm, newNorm)
            return runCatching {
                moveCacheFile(oldNorm, newNorm)
                rekeyUploadSlot(oldNorm, newNorm)
                stateDb.renamePrefix(oldNorm, newNorm)
                // gkrost/unidrive-cli#584: the row was read as never uploaded, and the upload that was running may have landed its
                // item and written its row between that read and the repath above. The row then carries the item's id at the new
                // name while the item still sits at the old one: it follows the rename in the cloud, as a settled file's does.
                if (!sourceEntry.isFolder) mount.moveItemOfRepathedRow(oldNorm, newNorm)
                renames.finish(intent)
                RenameResult.Ok
            }.getOrElse { e ->
                // Whatever stopped it, the record stays: the next request or start finishes the rename.
                interruptedRename(intent, e)
            }
        }

        // Cloud-backed source: move on the provider, then bring the local state
        // along. archive#319: the cache file moves too (it previously stayed behind under
        // the old path), and a live upload slot is re-keyed so busy-checks and the
        // list pending flag keep tracking the queued upload. A queued upload for
        // the old path will find its row gone (renamePrefix repathed it) and
        // uploadFromCache now refuses to recreate rows — the bytes survive in the
        // moved cache and the co-daemon's recovery scanner replays them at the new
        // path, instead of the upload resurrecting the old remote path.
        //
        // archive#1040 M4 (the owner's decision of 2026-10-28, roll forward): the rename is recorded before the cloud move.
        // Once the cloud and the row moved it stands, even when the cache copy cannot follow at once: the record keeps that
        // move owed ([RenameRollForward]) instead of a failure whose retry could only be answered old_path_not_found.
        val intent = renames.begin(oldNorm, newNorm, sourceEntry.remoteId, ghost = false)
        movedInCloud(intent)?.let { return it }
        renames.finish(intent)
        if (sourceEntry.isFolder) adoptGhostChildren(oldNorm, newNorm)
        rekeyUploadSlot(oldNorm, newNorm)
        return RenameResult.Ok
    }

    // gkrost/unidrive-cli#746 finding 5: the rename record stays either way; a cancelled caller is not a failed request.
    private fun interruptedRename(intent: RenameIntent, e: Throwable): RenameResult {
        renames.interrupted(intent)
        if (e is CancellationException) throw e
        return RenameResult.Failed(HydrationError.Generic(e.message ?: "rename failed"))
    }

    /**
     * gkrost/unidrive-cli#76: a folder's rename has moved the folder in the cloud, and a drive takes what lies in it along. A child
     * whose upload still waits (its slot is below the old path) and failed before may be a ghost: its item landed and the answer was
     * lost, so its row is still pending while the item now sits at the new path. Its retry would create the file a second time
     * beside it, so the row adopts the item here, as the rename of a single ghost does ([rename]). Best effort: the cloud move
     * stands, so a failed probe changes nothing for the child (its retry goes on as before) and never fails the rename.
     */
    private suspend fun adoptGhostChildren(oldFolder: String, newFolder: String) {
        val below = if (oldFolder == "/") "" else "${PathNormalizer.nfc(oldFolder)}/"
        for (key in uploadSlots.keys.toList()) {
            val keyNfc = PathNormalizer.nfc(key)
            if (!keyNfc.startsWith(below)) continue
            val child = PathNormalizer.nfc(newFolder) + if (oldFolder == "/") keyNfc else keyNfc.removePrefix(PathNormalizer.nfc(oldFolder))
            val row = stateDb.getEntry(child) ?: continue
            // Only an attempt that failed can have left a ghost: a child that never failed is not probed.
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
                    ).stampedLocal(), // #849: only a failed attempt leaves a ghost: the row's own upload, adopted now
                )
                LogPath.info(log, "rename of {}: {} had landed in the cloud before; its row adopts the item", LogPath.hashed(oldFolder), LogPath.hashed(child))
            }
        }
    }

    // archive#1040 M4: the cloud move of the recorded rename [intent]. Null when the cloud and the row moved; else the failure to
    // answer, the cloud having refused (nothing moved, the record goes). A rename stopped half way keeps its record: the next
    // start asks the cloud where the item is.
    private suspend fun movedInCloud(intent: RenameIntent): RenameResult? =
        try {
            mount.renameRemote(intent.oldPath, intent.newPath)
            null
        } catch (e: CancellationException) {
            renames.interrupted(intent)
            throw e
        } catch (e: Exception) {
            renames.abandon(intent)
            // gkrost/unidrive-cli#445: a provider's 409 on a move is "the name is taken" (new_path_exists), not free text a client matches.
            nameRefusal(e) ?: if (isProviderConflict(e)) RenameResult.NewPathExists else RenameResult.Failed(HydrationError.Generic(e.message ?: "rename failed"))
        }

    private fun isProviderConflict(e: Throwable): Boolean =
        generateSequence(e) { it.cause }.take(PROVIDER_CAUSE_DEPTH).any { it is org.krost.unidrive.ProviderException && it.httpStatus == HTTP_CONFLICT }

    // archive#319: move a live upload slot from the old to the new path across a rename,
    // so dehydrate's busy check, the replace-rename refusal, and list's
    // pendingUpload flag keep tracking the queued upload under its new key. The
    // running coroutine captured the old path and old cache path: its upload fails
    // on the vanished row (uploadFromCache refuses to recreate rows) and its
    // cleanup removes the slot by identity, not by path, so the re-key cannot leak
    // it. A submitter that lands between the remove and the put creates a fresh
    // slot at the old path and cleans it up itself.
    //
    // archive#1217: a FOLDER's rename moves every slot below it with the same step, so
    // each waiting child's retry takes the row at its new path (archive#610) instead of
    // finding it gone and being given up until the next start. The same identity
    // rule holds per moved slot.
    //
    // gkrost/unidrive-cli#76: keys are compared and written in NFC, the form state.db keeps its paths in: a slot opened under
    // the decomposed spelling of a path still follows the rename that names it composed (or the reverse).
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
            // The last upload of the slot may have finished between the remove and the put: its releaseSlot then found no
            // entry to remove, and the put would keep a slot nothing owns (busy until the next start). Removed again here;
            // a finish that comes after this check removes the entry itself. gkrost/unidrive-cli#234: the removal is
            // re-decided under the bin lock like the release's — a submit for the new path that joins the slot between the
            // check and the removal raised the count again, and a plain remove would strand its upload outside the map.
            if (slot.pending.get() == 0) {
                slotRekeyWindow()
                removeDyingSlotAt(newKey, slot)
            }
        }
    }

    // gkrost/unidrive-cli#584: bounded, as the renames of a long run are; a file whose upload never ends keeps its entry until then.
    private fun rememberCaseRename(oldPath: String, newPath: String) {
        if (caseRenamedFrom.size >= CASE_RENAME_MEMORY) caseRenamedFrom.clear()
        caseRenamedFrom[PathNormalizer.nfc(newPath)] = oldPath
    }

    /**
     * gkrost/unidrive-cli#584 (the owner's decision of 2026-11-09: the user's latest spelling wins): the upload of [path] ended
     * and the file had been renamed by its case only while it was never uploaded. Only an item the upload itself landed under
     * the old spelling ([landedId], the id its landing answered) is the file's own, and goes to the cloud's trash, by the delete
     * path `unlink` takes; the spelling the user chose stays. An item of unknown origin is another file's, and stays — even
     * when its bytes match the file's. Best effort: a failed probe or delete is logged and leaves both, as before.
     */
    @Suppress("TooGenericExceptionCaught") // whatever the probe or the delete meets, the upload that ended stays ended
    private suspend fun settleStaleSpelling(
        path: String,
        landedId: String?,
    ) {
        parentBackOffers.onUploaded(path) // gkrost/unidrive-cli#951: the upload landed, so the folders above it exist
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
     * archive#610: whether an upload submitted for [path] follows a rename of its file to the new path. Only the upload of a
     * file that never reached the cloud (a pending row) with no base version does: its bytes are the file's only copy
     * wherever the row now lives, and there is no version to translate, so the upload at the new path is the same
     * upload. Given up instead (archive#319), the row at the new path waited for the next start with nothing uploading it.
     * An edit of a cloud-backed file keeps archive#319's rule: it was based on the version at the old path, and the dirty
     * replay sends it from the new one.
     */
    private fun followsRenames(
        slot: UploadSlot,
        path: String,
        baseEtag: String?,
    ): Boolean {
        if (baseEtag != null) return false
        // Renamed before this upload's turn came: the row is already at the new path.
        val entry = stateDb.getEntry(path) ?: renamedTo(slot, path)?.let { stateDb.getEntry(it) } ?: return false
        return entry.remoteId == null
    }

    /**
     * archive#610: where a rename moved [slot]'s file from [path]: the path the slot is now keyed under ([rekeyUploadSlot])
     * and its cache copy there, or null when it was not renamed, or no row lives there to upload for. The upload then
     * asks the cloud about the new path with the row there: an item the rename's ghost probe moved along is updated in
     * place (the row carries its id), never created a second time beside itself.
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

    // archive#610: the upload's path and cache copy for its next step: where [followRename] says the file went, else unchanged.
    private fun followed(
        slot: UploadSlot,
        path: String,
        cachePath: Path,
        followsRenames: Boolean,
    ): Pair<String, Path> = (if (followsRenames) followRename(slot, path) else null) ?: (path to cachePath)

    // archive#1217: the landed item is adopted at the row's new path when a rename struck mid-attempt (a failed adoption
    // throws, and the ladder — with [strayed] on record in the caller — retries it as a move). Returns the attempt's
    // final path and cache copy: the adoption's, else the ones it ran at.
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
     * archive#1217: the attempt ([outcome], null when the upload does not follow renames) landed its item after a rename had moved the row away from [path] while the attempt
     * ran (the in-flight form of archive#319). The item is moved to the row's new path by its id and the row adopts it
     * ([MountEngine.adoptLandedAfterRename]): never a second upload at the new path, never an item left at the old one.
     * Returns the new path, or null when the slot was not renamed (a delete or reap raced the upload: the next
     * enumeration decides, as before) or no pending row waits there. [retrying]: an earlier move failed, and [path]
     * is already the new one. A failed move throws, and the retry ladder retries the move.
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

    // archive#610: the path [slot] is keyed under now when a rename moved it away from [path], else null.
    private fun renamedTo(
        slot: UploadSlot,
        path: String,
    ): String? = uploadSlots.entries.firstOrNull { it.value === slot }?.key?.takeIf { PathNormalizer.nfc(it) != PathNormalizer.nfc(path) }

    override fun holdsHandles(connectionId: String): Boolean = handles.paths[connectionId]?.isNotEmpty() == true

    override fun onConnectionClosed(connectionId: String) {
        // gkrost/unidrive-cli#23: its reads and hydrates stop waiting; a download nobody else waits for stops.
        downloads.cancelConnection(connectionId)
        // archive#728: a client that wrote through the mount and died without closing its handles never
        // reaches closeHandle: pick the sizes up here, while the paths are still known.
        val released = handles.disconnect(connectionId) ?: return
        if (released.isNotEmpty()) recoveryUploadScope.launch { released.values.toSet().forEach { accountCacheFileOnDisk(it) } }
    }
}

package org.krost.unidrive.sync

import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.Os
import org.krost.unidrive.io.stagingSiblingName
import org.krost.unidrive.DownloadReceipt
import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.InsufficientLocalSpaceException
import org.krost.unidrive.InsufficientRemoteSpaceException
import org.krost.unidrive.PermanentUploadFailureException
import org.krost.unidrive.ProviderException
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.TypedDeleteProvider
import org.krost.unidrive.UnsupportedRemoteObjectDownloadException
import org.krost.unidrive.currentTransferMeter
import org.krost.unidrive.http.Priority
import org.krost.unidrive.engine.CursorState
import org.krost.unidrive.engine.EngineCoreHost
import org.krost.unidrive.engine.EnumerationEntryPoint
import org.krost.unidrive.engine.FileEventTally
import org.krost.unidrive.engine.FileEvents
import org.krost.unidrive.engine.StalePartialSweep
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.engine.MountWiring
import org.krost.unidrive.engine.NameKey
import org.krost.unidrive.engine.RemoteEnumeration
import org.krost.unidrive.engine.RemoteGather.RemoteMerge
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.engine.RemoteShrinkTrippedException
import org.krost.unidrive.engine.ScanTimings
import org.krost.unidrive.engine.ScopeState
import org.krost.unidrive.engine.localNameIssue
import org.krost.unidrive.engine.idIndex
import org.krost.unidrive.engine.loneSurrogatePathIssue
import org.krost.unidrive.engine.Transfers
import org.krost.unidrive.engine.deletedUnderTakenPath
import org.krost.unidrive.engine.expandReplacedFolders
import org.krost.unidrive.engine.provenGone
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.audit.asSink
import org.krost.unidrive.sync.model.*
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.attribute.BasicFileAttributes
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

@Suppress("LongParameterList")
open class SyncEngine(
    private val provider: CloudProvider,
    private val db: StateDatabase,
    private val syncRoot: Path,
    private val conflictPolicy: ConflictPolicy = ConflictPolicy.KEEP_BOTH,
    private val conflictOverrides: Map<String, ConflictPolicy> = emptyMap(),
    private val excludePatterns: List<String> = emptyList(),
    private val reporter: ProgressReporter = ProgressReporter.Silent,
    private val failureLogPath: Path? = null,
    private val conflictLog: ConflictLog? = null,
    private val syncPaths: List<String> = emptyList(),
    // Standing profile scope (config sync_path); controls tracking, while syncPaths controls this run's actions.
    private val standingScope: List<String> = emptyList(),
    private val syncDirection: SyncDirection = SyncDirection.BIDIRECTIONAL,
    // Only affects SyncDirection.UPLOAD; false keeps upload-only additive.
    private val propagateDeletes: Boolean = false,
    maxDeletePercentage: Int = 50,
    // 0 disables the corresponding safeguard check.
    maxDeleteAbsolute: Int = 50,
    maxDeletePerSubtreePercent: Int = 80,
    maxDeleteMajority: Boolean = true,
    private val verifyIntegrity: Boolean = false,
    private val providerId: String = "",
    private val useTrash: Boolean = true,
    private val echoSuppress: ((String) -> Unit)? = null,
    private val echoUnsuppress: ((String) -> Unit)? = null,
    private val placeholder: PlaceholderManager = PlaceholderManager(syncRoot),
    private val trashManager: TrashManager? = null,
    private val trashRetentionDays: Int = 30,
    private val versionManager: VersionManager? = null,
    private val maxVersions: Int = 5,
    private val versionRetentionDays: Int = 90,
    // Aggregate byte-rate caps across all concurrent transfers; pacing waits run before acquiring a transfer permit.
    private val bandwidthLimits: BandwidthLimits = BandwidthLimits(),
    // Optional profile cap, clamped to the provider's audited concurrency cap.
    private val maxConcurrentTransfersOverride: Int? = null,
    private val maxConcurrentLargeDownloadsOverride: Int? = null,
    private val fastBootstrap: Boolean = false,
    private val auditLog: org.krost.unidrive.sync.audit.AuditLog? = null,
    // Opt-in to clear persisted effective_scope and run full-tree bidirectional reconciliation.
    private val allowFullTreeReconciliation: Boolean = false,
    // When true, log but do not skip remote deletes under never-hydrated top-level folders.
    private val ignoreTopLevelGuard: Boolean = false,
    private val bulkReapGuard: Boolean = true,
    private val skippedOpsLogPath: Path? = null,
    private val streamingReconciliation: Boolean = false,
    // Hydration cache root (null uses XDG_CACHE_HOME or ~/.cache).
    private val cacheRoot: Path? = null,
    // Per-account cache namespace (profile name, not provider type) to avoid multi-account collisions.
    private val cacheKey: String = providerId,
    private val mountIgnore: org.krost.unidrive.sync.ignore.IgnoreSettings? = null,
    private val mirrorIgnore: org.krost.unidrive.sync.ignore.IgnoreSettings? = null,
    // Invoked after state mutations (full=false) or scope transitions (full=true); plain lambda avoids :app:hydration edge.
    private val viewInvalidationSink: (changedPaths: Set<String>, full: Boolean, moved: List<RemoteMerge.Move>) -> Unit = { _, _, _ -> },
    // Prevents enumerate-reap from evicting cache files with a queued hydration upload.
    private val uploadInFlight: (path: String) -> Boolean = { false },
    val enumerationTracker: EnumerationTracker = EnumerationTracker(),
    xdgUserDirsOverridesForTest: Map<String, String>? = null,
    private val trashNamespace: org.krost.unidrive.engine.TrashNamespace = org.krost.unidrive.engine.TrashNamespace(),
    private val viewNamespaces: org.krost.unidrive.engine.ViewNamespaces = org.krost.unidrive.engine.ViewNamespaces.NONE,
    private val backupsNamespace: org.krost.unidrive.engine.BackupsNamespace = org.krost.unidrive.engine.BackupsNamespace(),
    private val localFoldsCase: Boolean = NameKey.localFoldsCase(syncRoot),
    private val maxPendingAttempts: Int = PendingLocal.MAX_ATTEMPTS,
    // Called once after applying remote deletes so the daemon can refresh its quota snapshot.
    private val afterRemoteDeletes: suspend () -> Unit = {},
) : MountHost,
    EnumerationEntryPoint {
    private val log = LoggerFactory.getLogger(SyncEngine::class.java)
    private val deleteSafeguards = DeleteSafeguards(maxDeletePercentage, maxDeleteAbsolute, maxDeletePerSubtreePercent, maxDeleteMajority)

    private val fileTally = FileEventTally()
    private val downloadEventRetries = FileEventTally()

    // Commits finished transfer rows off-loop in batches; var lets virtual-time tests inject a dispatcher.
    internal var transferRows = StateGroupCommit(db)

    internal var offLoopDispatcher: kotlinx.coroutines.CoroutineDispatcher = Dispatchers.IO

    // Shared token buckets across Pass 2, streaming gather, and mount transfers.
    internal var bandwidth: BandwidthPacers
        get() = guard.bandwidth
        set(value) {
            guard.bandwidth = value
        }

    // Waits on the bandwidth budget before acquiring a transfer permit.
    private suspend fun <T> paced(
        action: SyncAction,
        permits: kotlinx.coroutines.sync.Semaphore,
        block: suspend () -> T,
    ): T = guard.paced(transferBytes(action), directionOf(action)) { permits.withPermit { block() } }

    internal var conflictClock: java.time.Clock = java.time.Clock.systemDefaultZone()
    internal var pass1CommitClock: () -> Long = { System.nanoTime() / 1_000_000 }
    internal var remoteChangeRowLookup: (Collection<String>) -> Map<String, SyncEntry> = { paths -> Reconciler.entriesByPathsChunked(db, paths) }
    internal var awaitingContentIdLookup: (Collection<String>) -> Map<String, SyncEntry> = { ids -> db.getEntriesByRemoteIds(ids) }
    private val effectiveExcludePatterns =
        ExcludePatterns.accepted(
            (SyncConfig.DEFAULT_EXCLUDE_PATTERNS + excludePatterns).distinct(),
        )
    private val plannedMoves by lazy { PlannedMoves(db, syncRoot) }
    private val unfinishedMoves by lazy { UnfinishedMoves(db, { NameKey.of(it, caseFolds) }, maxPendingAttempts, reporter::onWarning) }
    internal val localMoves by lazy {
        val quietly = { from: String, to: String, move: () -> Unit -> withEchoSuppression(from) { withEchoSuppression(to, move) } }
        val disk = LocalMoveDisk(placeholder, syncRoot, quietly, ::keepOccupantAside, ::removeLocally)
        val rows = LocalMoveRows(db, disk::isPresent).also { it.isLeftOut = reconciler.unappliedRemoteChanges::isLeftOut }
        LocalMoves(rows, disk, MovePlaces { NameKey.of(it, caseFolds) }, unfinishedMoves, LeftOutMoves(db, reporter::onWarning))
    }
    private val uploadOnlyNames by lazy { UploadOnlyNames(db, syncRoot, ::remoteItemIfPresent, ::moveInCloud, ::recordMoveRemote, reporter::onWarning) }
    private val waitingConflicts by lazy { WaitingConflicts(db, conflictLog, syncDirection, { item, path -> entryFromCloudItem(item, path, isHydrated = false) }, reporter::onWarning) }
    private val landedUploads by lazy { LandedUploads(db, placeholder::resolveLocal, ::holdsLocalBytes) { transferRows.upsertEntry(it) } }
    private val olderRules by lazy { OlderRulesWarning(reporter::onWarning) }
    internal val mirrorMerge by lazy { MirrorMerge(db, remoteGather, plannedMoves, ::markAwaitingContent) }
    // Current pass's unscoped remote changes for CloudCopyProof.
    @Volatile
    private var passRemoteChanges: Map<String, CloudItem> = emptyMap()

    // Set on the first remote-space refusal so remaining uploads in this pass are deferred.
    @Volatile
    private var uploadsHeldForRemoteSpace = false

    private val standInsLeft = AtomicInteger(0)

    // Conflict copies moved aside by this pass's deletes (their rows are already tombstoned).
    private val editsKeptAside = mutableListOf<String>()

    // False until this pass's listing is published so rule-file probes do not cache "absent".
    @Volatile
    private var remoteListingReady = false

    @Volatile
    private var ruleFilesBeforePlan = false

    init {
        placeholder.fileInTheWayGuard = CloudCopyProof(db, provider.hashAlgorithm()) { passRemoteChanges }
        placeholder.onFileKeptAside = { path, copy -> recordFileKeptAside(path, copy) }
        log.info(engineSettingsLine(verifyIntegrity, maxPendingAttempts, maxConcurrentLargeDownloadsOverride, bandwidthLimits))
    }

    // Built before coreHost so its guard can consult mirror rules.
    private val mirrorUploadIgnore: org.krost.unidrive.sync.ignore.UploadIgnore? =
        mirrorIgnore?.let { settings ->
            org.krost.unidrive.sync.ignore.UploadIgnore(
                org.krost.unidrive.sync.ignore.SyncRootIgnoreSource(syncRoot, ::ruleFileNotDownloaded) { !remoteListingReady },
                settings,
            )
        }

    private val localRoot = xdgUserDirsOverridesForTest?.let { LocalRootQuestions(syncRoot, it) } ?: LocalRootQuestions(syncRoot)

    private val folderPairing = FolderPairing(db, syncRoot, localRoot.xdgUserDirsOverrides, CloudFolderSource(provider), ::mayPairFolder, reporter::onWarning)
    private var pairingPass = FolderPairing.Pass(gathers = false, scoped = false, settles = false)

    private val coreHost =
        EngineCoreHost(
            provider = provider,
            db = db,
            syncPaths = syncPaths,
            standingScope = standingScope,
            excludePatterns = excludePatterns,
            verifyIntegrity = verifyIntegrity,
            providerId = providerId,
            bandwidthLimits = bandwidthLimits,
            maxConcurrentTransfersOverride = maxConcurrentTransfersOverride,
            maxConcurrentLargeDownloadsOverride = maxConcurrentLargeDownloadsOverride,
            bulkReapGuard = bulkReapGuard,
            fastBootstrap = fastBootstrap,
            mountIgnore = mountIgnore,
            guardIgnore = mirrorUploadIgnore,
            cacheRoot = cacheRoot,
            cacheKey = cacheKey,
            localRoot = syncRoot,
            localFoldsCase = localFoldsCase,
            trashNamespace = trashNamespace,
            viewNamespaces = viewNamespaces,
            backupsNamespace = backupsNamespace,
            enumerationTracker = enumerationTracker,
            viewInvalidationSink = viewInvalidationSink,
            uploadInFlight = uploadInFlight,
            auditLog = auditLog?.asSink(),
            onTransferProgress = { path, transferred, total -> reporter.onTransferProgress(path, transferred, total) },
            onScanProgress = { count -> reporter.onScanProgress("remote", count) },
            onWarning = { message -> reporter.onWarning(message) },
            onSkippedOp = { label, path, reason, dryRun -> logSkippedOp(label, path, reason, dryRun) },
            localTopAliases = { folderPairing.forMerge.localOf },
            localFolderExists = localRoot::holdsFolder,
            matchesGlob = Reconciler::matchesGlob,
            acceptExcludePatterns = ExcludePatterns::accepted,
            log = log,
        )

    /** Active ignore rules for the profile, or null when both mount and mirror ignore are off. */
    val uploadIgnore: org.krost.unidrive.sync.ignore.UploadIgnore?
        get() = coreHost.uploadIgnore ?: mirrorUploadIgnore

    private fun remotePathOf(
        path: String,
        row: SyncEntry,
    ): String {
        row.remotePath?.let { return it }
        val nfc = PathNormalizer.nfc(path)
        val (ancestor, ancestorRemote) = db.remoteAncestor(nfc) ?: return path
        return ancestorRemote + nfc.substring(ancestor.length)
    }

    private val mirrorRules: org.krost.unidrive.sync.ignore.UploadIgnore? = uploadIgnore.takeIf { mountIgnore == null }

    // With mirror rules active, built-in defaults are handled there so they remain overridable.
    private val planExcludePatterns =
        if (mirrorRules == null) {
            effectiveExcludePatterns
        } else {
            effectiveExcludePatterns.filterNot { it in SyncConfig.DEFAULT_EXCLUDE_PATTERNS }
        }

    private val scanner =
        LocalScanner(
            syncRoot, db, planExcludePatterns, provider.hashAlgorithm(), syncPaths,
            ignored = ::ignoredByRules, waits = folderPairing::waits,
        )

    private fun mayPairFolder(path: String) = planExcludePatterns.none { Reconciler.matchesGlob(path, it) } && !ignoredByRules(path, true) && !guard.isReadOnlyPath(path)

    // Unreadable rule files hold their folder back without ignoring themselves.
    private fun ignoredByRules(
        path: String,
        isDir: Boolean,
    ): Boolean {
        if (folderPairing.pairs.nameTakenHere(path)?.let { cloudPath -> planExcludePatterns.any { Reconciler.matchesGlob(cloudPath, it) } } == true) return true
        val v = mirrorRules?.explain(path, isDir) ?: return false
        if (!v.ignored) return false
        return !(v.layer == org.krost.unidrive.sync.ignore.IgnoreLayer.UNREADABLE && v.rule?.source == path.trim('/'))
    }

    private fun ruleFileNotDownloaded(path: String): Boolean {
        val row = db.getEntry(path)
        if (syncDirection == SyncDirection.UPLOAD) {
            val here = safeResolveLocalOrNull(syncRoot, path)?.takeIf(::holdsRules)
            if (here != null) return false.also { olderRules.check(path, row, passRemoteChanges[folderPairing.pairs.toCloud(path)], here) }
        }
        if (syncDirection == SyncDirection.DOWNLOAD && holdsRuleEdit(row, safeResolveLocalOrNull(syncRoot, path))) return false
        val listed = passRemoteChanges[folderPairing.pairs.toCloud(path)].takeIf { syncDirection != SyncDirection.UPLOAD }
        if (row != null) return !row.isFolder && row.remoteId != null && (!row.isHydrated || staleLocalRuleFile(row, listed, safeResolveLocalOrNull(syncRoot, path)))
        val item = passRemoteChanges[folderPairing.pairs.toCloud(path)] ?: return false
        if (item.deleted || item.isFolder) return false
        val local = safeResolveLocalOrNull(syncRoot, path) ?: return false
        return !Files.exists(local)
    }

    private val guard: org.krost.unidrive.engine.RemoteOperationGuard get() = coreHost.guard

    private val trackScope: List<String> get() = guard.trackScope

    private fun isTracked(remotePath: String): Boolean = guard.isTracked(remotePath)

    // Warn once per cloud name containing a lone UTF-16 surrogate.
    private val loneSurrogateWarned = java.util.Collections.newSetFromMap(java.util.concurrent.ConcurrentHashMap<String, Boolean>())

    private val perProviderConcurrency: Int get() = guard.maxConcurrentTransfers
    private val transferBudget: kotlinx.coroutines.sync.Semaphore get() = guard.transferBudget

    internal val caseFolds: Boolean get() = coreHost.caseFolds

    private val reconciler = Reconciler(
        db, syncRoot, conflictPolicy, conflictOverrides, planExcludePatterns,
        sameContent = { localFile, item -> HashVerifier.compare(localFile, item.hash, provider.hashAlgorithm()) },
    ).also { r ->
        r.foldCase = caseFolds
        r.folderPairs = { folderPairing.pairs }
        r.pairing = folderPairing
        r.unappliedRemoteChanges.maxPendingAttempts = maxPendingAttempts
        r.unappliedRemoteChanges.isUnfinished = { unfinishedMoves.holds(it) }
        r.isIgnored = ::ignoredByRules
        // Prevent remote folder deletes from removing locally NFC-clashed entries.
        r.isBlocked = { scanner.isUnderRefusedLocalEntry(it) }
    }

    @Volatile
    private var remoteWakeDebounceJob: kotlinx.coroutines.Job? = null

    private var fastBootstrapActive: Boolean
        get() = remoteGather.fastBootstrapActive
        set(value) {
            remoteGather.fastBootstrapActive = value
        }

    // Per-run cache of remote root children for top-level folder adoption during fast bootstrap.
    private var remoteTopLevelByName: Map<String, CloudItem>? = null
    private val remoteTopLevelMutex = kotlinx.coroutines.sync.Mutex()
    private val implicitFolders = ImplicitFolders()

    private val cursorState = CursorState(db)
    private val scopeState = ScopeState(db)
    private val scanTimings = ScanTimings(db)
    private val batchedDeletes = BatchedRemoteDeletes(provider, db)

    private val remoteGather: RemoteGather get() = coreHost.gather

    private val enumeration: RemoteEnumeration get() = coreHost.enumeration

    /** Wiring bundle shared with the mount front-end. */
    override val mountWiring: MountWiring get() = coreHost.mountWiring

    private fun markRecentlyUploaded(path: String) = remoteGather.markRecentlyUploaded(path)

    private fun reportGatheredCollisions(
        collisions: Map<String, RemoteGather.CollisionRecord>,
        dryRun: Boolean,
    ): Set<String> = remoteGather.reportCollisions(collisions, dryRun)

    // Drop remote-write actions targeting read-only trash or backups namespaces (by path or id).
    private fun dropWritesToTrash(actions: List<SyncAction>): List<SyncAction> {
        val namespaces = guard.placedNamespaces
        if (namespaces.all { it.rootPath() == null }) return actions
        fun held(
            path: String?,
            remoteId: String?,
        ) = (path != null && guard.isReadOnlyPath(path)) || namespaces.any { it.holdsId(remoteId) }
        // Untracked shell folders around items moving into a read-only namespace.
        val shells =
            actions
                .filterIsInstance<SyncAction.MoveLocal>()
                .filter { guard.isReadOnlyPath(it.path) }
                .flatMapTo(HashSet()) { move ->
                    generateSequence(move.fromPath.substringBeforeLast('/', "")) { it.substringBeforeLast('/', "") }
                        .takeWhile { it.isNotEmpty() }
                        .filter { db.getEntry(it) == null }
                        .toList()
                }
        var dropped = 0
        var first: String? = null
        val kept =
            actions.filterNot { a ->
                val hit =
                    when (a) {
                        is SyncAction.Upload -> held(a.path, a.remoteId) || held(a.remoteTarget, null)
                        is SyncAction.DeleteRemote -> held(a.path, db.getEntry(a.path)?.remoteId)
                        is SyncAction.CreateRemoteFolder -> held(a.path, null) || held(a.remoteTarget, null) || a.path in shells
                        is SyncAction.MoveRemote -> held(a.path, a.remoteId) || held(a.fromPath, null) || held(a.remoteTarget, null)
                        else -> false
                    }
                if (hit) {
                    dropped++
                    if (first == null) first = a.path
                }
                hit
            }
        if (dropped > 0) {
            LogPath.info(log, "{} planned write(s) to the read-only trash or backups dropped, e.g. {}", dropped, LogPath.hashed(first))
        }
        return kept
    }

    private suspend fun gatherRemoteChanges(readOnly: Boolean = false): Map<String, CloudItem> =
        mutableMapOf<String, CloudItem>().also {
            remoteGather.gather(readOnly = readOnly, changes = it)
            remoteGather.expandReplacedFolders(db, it)
        }

    private fun applyScopeTransition() = remoteGather.applyScopeTransition()

    private fun promotePendingCursor(applying: Boolean) = db.batch {
        folderPairing.ended(pairingPass)
        if (!applying) {
            remoteGather.promotePendingCursor()
        } else if (!cursorState.promoteRefreshed() && cursorState.pendingCursor != cursorState.deltaCursor) {
            log.info("Apply leaves the delta cursor where it is: the last refresh did not finish, so the next sync gets its changes again")
        }
    }

    private fun resolveItemPath(item: CloudItem): CloudItem? = remoteGather.resolveItemPath(item)

    private fun detectMissingAfterFullSync(
        remoteChanges: MutableMap<String, CloudItem>,
        admittedLoserIds: Set<String> = emptySet(),
        gatherStartedAt: Instant,
        unreachableIds: Set<String> = emptySet(),
    ) = remoteGather.detectMissingAfterFullSync(remoteChanges, admittedLoserIds, gatherStartedAt, unreachableIds)

    // Skip path-addressed mutations on collided paths without a remote id.
    internal fun refuseCollidedPath(action: SyncAction): Boolean {
        if (!remoteGather.isCollided(action.path)) return false
        val msg =
            "Not applying ${actionLabel(action)} for ${action.path}: two remote items share this path and " +
                "the action has no remote id to aim at. Resolve the duplicate in the cloud first."
        LogPath.warn(log, "Not applying {} for {}: two remote items share this path and the action has no remote id to aim at. Resolve the duplicate in the cloud first.", actionLabel(action), LogPath.hashed(action.path))
        reporter.onWarning("Skipped: $msg")
        logSkippedOp(action, "collided_path_no_remote_id", dryRun = false)
        return true
    }

    /** Wires the provider's remote-change hint feed into [listener], debounced by [REMOTE_WAKE_DEBOUNCE_MS]. */
    suspend fun registerRemoteWakeListener(
        scope: kotlinx.coroutines.CoroutineScope,
        listener: () -> Unit,
    ) {
        provider.onRemoteChangeHint {
            remoteWakeDebounceJob?.cancel()
            remoteWakeDebounceJob =
                scope.launch {
                    kotlinx.coroutines.delay(REMOTE_WAKE_DEBOUNCE_MS)
                    try {
                        listener()
                    } catch (e: Exception) {
                        log.warn("Remote-wake listener threw", e)
                    }
                }
        }
    }

    private inline fun <T> withEchoSuppression(
        path: String,
        block: () -> T,
    ): T {
        echoSuppress?.invoke(path)
        try {
            return block()
        } finally {
            echoUnsuppress?.invoke(path)
        }
    }

    /** Resolves a path inside the profile's hydration cache; throws [SecurityException] if it escapes. */
    fun resolveCachePath(path: String): Path = coreHost.resolveCachePath(path)

    // Delete is idempotent only on the typed signal, not a bare HTTP 404.
    private fun isAlreadyGone(e: Throwable): Boolean = org.krost.unidrive.engine.RemoteErrors.isAlreadyGone(e)

    private suspend fun remoteItemIfPresent(path: String): CloudItem? =
        try {
            provider.getMetadata(path)
        } catch (e: Exception) {
            if (org.krost.unidrive.engine.RemoteErrors.isNotFound(e)) {
                null
            } else {
                throw e
            }
        }

    /** Single-flight one-way remote→state.db refresh for view consumers (never touches sync_root). */
    override suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult = coreHost.enumerateRemoteIntoState(reset)

    override suspend fun enumerateOrJoin(reset: Boolean): EnumerateResult = coreHost.enumerateOrJoin(reset)

    // Single-thread confinement: per-pass plain collections assume callers run syncOnce without switching dispatchers.
    open suspend fun syncOnce(
        dryRun: Boolean = false,
        forceDelete: Boolean = false,
        reason: SyncReason = SyncReason.MANUAL,
        skipTransfers: Boolean = false,
        skipRemoteGather: Boolean = false,
    ) {
        if (!dryRun) withContext(Dispatchers.IO) { StalePartialSweep.sweepOnce(syncRoot) { db.getEntryByRemoteId(it) != null } }
        require(!dryRun || db.isDisposable) {
            "A dry-run needs a disposable StateDatabase (StateDatabase.snapshotOf) so it cannot change the real state."
        }
        val scanId =
            java.util.UUID
                .randomUUID()
                .toString()
                .substring(0, 8)
        withScanMdc(scanId) {
            val startTime = System.currentTimeMillis()
            log.info("Scan started scan={} reason={} dryRun={}", scanId, reason, dryRun)
            fileTally.reset()
            try {
                doSyncOnce(dryRun, forceDelete, scanId, reason, startTime, skipTransfers, skipRemoteGather)
            } finally {
                folderPairing.over()
                enumeration.settleStatus()
                val duration = System.currentTimeMillis() - startTime
                log.info("Scan ended scan={} reason={} duration={}ms", scanId, reason, duration)
                FileEvents.summary(scanId, fileTally)
            }
        }
    }

    // Use PerScanMdc/MDCContext when present so scanId survives coroutine suspension; otherwise fall back to thread MDC.
    private suspend fun <T> withScanMdc(
        scanId: String,
        block: suspend () -> T,
    ): T {
        PerScanMdc.scanContext(currentCoroutineContext(), scanId)?.let { return withContext(it) { block() } }
        val priorScanMdc = org.slf4j.MDC.get("scan")
        org.slf4j.MDC.put("scan", scanId)
        try {
            return block()
        } finally {
            if (priorScanMdc == null) {
                org.slf4j.MDC.remove("scan")
            } else {
                org.slf4j.MDC.put("scan", priorScanMdc)
            }
        }
    }

    private suspend fun leavesLocalMovesOpen(
        scope: List<String>,
        dryRun: Boolean,
    ): Boolean {
        unfinishedMoves.clear(preview = dryRun)
        localMoves.forget()
        val upload = syncDirection == SyncDirection.UPLOAD
        plannedMoves.held = isSyncRootEffectivelyEmpty()
        val mode =
            when {
                dryRun -> if (upload) LocalMoves.Mode.PREVIEW_UPLOAD else LocalMoves.Mode.PREVIEW
                else -> if (upload) LocalMoves.Mode.PARKED_ONLY else LocalMoves.Mode.ALL
            }
        if (!plannedMoves.held) localMoves.run(mode) { reconciler.unappliedRemoteChanges.skip(it, scope) }
        val renamed = upload && uploadOnlyNames.restore({ keepsCloudName(it, scope) }, reconciler.unappliedRemoteChanges::rowItem.takeIf { dryRun })
        return renamed || !unfinishedMoves.isEmpty
    }

    private fun isMoveThatFailed(action: SyncAction) = action is SyncAction.MoveLocal && localMoves.problems[action.remoteItem.id] != null

    private fun leftWaiting(action: SyncAction): Boolean {
        if (!unfinishedMoves.waits(action)) return false
        unfinishedMoves.remember(action)
        waitingConflicts.rememberDelete(action, passRemoteChanges)
        return true
    }

    private fun keepsCloudName(
        row: SyncEntry,
        scope: List<String>,
    ) = reconciler.unappliedRemoteChanges.skip(row, scope) || guard.isReadOnlyPath(row.path)

    private suspend fun doSyncOnce(
        dryRun: Boolean,
        forceDelete: Boolean,
        @Suppress("UNUSED_PARAMETER") scanId: String,
        reason: SyncReason,
        startTime: Long,
        skipTransfers: Boolean = false,
        skipRemoteGather: Boolean = false,
    ) {
        fastBootstrapActive = false
        remoteTopLevelByName = null
        remoteListingReady = false
        ruleFilesBeforePlan = !dryRun && !skipTransfers
        // Refresh namespaces so rows moved out of trash on the last pass stop being refused.
        trashNamespace.refresh(db)
        backupsNamespace.refresh(db)
        mirrorRules?.revalidate()
        val downloaded = AtomicInteger(0)
        val uploaded = AtomicInteger(0)
        val conflicts = AtomicInteger(0)
        val transferFailures = AtomicInteger(0)
        uploadsHeldForRemoteSpace = false
        val authFailure =
            java.util.concurrent.atomic
                .AtomicReference<AuthenticationException?>(null)
        // Tracks paths already dispatched by streaming gather so Pass 2 does not run them twice.
        val executedPaths =
            java.util.concurrent.ConcurrentHashMap
                .newKeySet<String>()
        val transferSemaphore = transferBudget

        // Refuse if state.db belongs to a different sync_root to avoid turning absent paths into DeleteRemote.
        val currentRoot =
            syncRoot
                .toAbsolutePath()
                .normalize()
                .toString()
        val storedRoot = scopeState.root
        if (storedRoot.isNullOrEmpty()) {
            scopeState.setRoot(currentRoot)
        } else if (!sameSyncRoot(storedRoot, currentRoot)) {
            val trip = SyncRootChangedTripped(storedRoot, currentRoot)
            reporter.onSafeguard(trip)
            throw SyncRootChangedTrippedException(trip)
        }

        // Never mutate persisted effective_scope during a dry-run.
        if (standingScope.isNotEmpty()) {
            val standing = SyncScope.normalize(standingScope)
            val outside = SyncScope.normalize(syncPaths).filter { !SyncScope.contains(it, standing) }
            if (outside.isNotEmpty()) {
                LogPath.info(log, 
                    "Sync path {} lies outside the standing scope {}: tracked for this run only; " +
                        "the next run without it stops tracking those rows (local files stay)",
                    LogPath.hashedList(outside),
                    LogPath.hashedList(standing),
                )
            }
        }
        val priorScope = loadEffectiveScope()
        // Refresh with no runtime syncPaths continues within the persisted scope without altering it.
        val runScope = if (syncPaths.isEmpty() && skipTransfers) priorScope else syncPaths
        if (allowFullTreeReconciliation) {
            if (priorScope.isNotEmpty() && !dryRun) {
                log.info(
                    "UD-256: --full-tree clears persisted effective_scope ({} entries)",
                    priorScope.size,
                )
                scopeState.setEffectiveScope("")
            } else if (priorScope.isNotEmpty() && dryRun) {
                log.info(
                    "UD-256: --full-tree --dry-run previewing whole-cloud reconciliation; persisted effective_scope ({} entries) left untouched",
                    priorScope.size,
                )
            }
        } else if (syncPaths.isNotEmpty()) {
            val unioned = (priorScope + syncPaths).distinct()
            if (unioned.size != priorScope.size && !dryRun) {
                LogPath.info(log, 
                    "UD-256: persisting effective_scope += {} (now {} entry/entries)",
                    LogPath.hashedList(syncPaths),
                    unioned.size,
                )
                scopeState.setEffectiveScope(unioned.joinToString("\t"))
            } else if (unioned.size != priorScope.size && dryRun) {
                LogPath.info(log, 
                    "UD-256: --dry-run with new --sync-path {} — would extend effective_scope to {} entries (not persisted)",
                    LogPath.hashedList(syncPaths),
                    unioned.size,
                )
            }
        } else if (priorScope.isNotEmpty() && syncDirection == SyncDirection.BIDIRECTIONAL && !skipTransfers) {
            val trip = ScopeGuardTripped(priorScope)
            if (dryRun) {
                reporter.onSafeguard(trip)
            } else {
                throw ScopeGuardTrippedException(trip)
            }
        }

        if (dryRun) {
            trashManager?.expiredCount(trashRetentionDays)?.takeIf { it > 0 }?.let {
                reporter.onWarning("Dry-run: a real run would purge $it expired trash item(s)")
            }
            versionManager?.expiredCount(versionRetentionDays)?.takeIf { it > 0 }?.let {
                reporter.onWarning("Dry-run: a real run would prune $it expired file version(s)")
            }
        } else {
            trashManager?.purge(trashRetentionDays)
            versionManager?.pruneByAge(versionRetentionDays)
        }

        // Gate on hydrated count: unhydrated rows represent pending downloads, not local deletes.
        // Download-only mode is exempt because it never propagates deletes remotely.
        val hydratedEntryCount = db.getHydratedEntryCount()
        val localDeletesAllowed = !forceDelete && syncDirection != SyncDirection.DOWNLOAD
        if (localDeletesAllowed && hydratedEntryCount > 10 && isSyncRootEffectivelyEmpty()) {
            val trip = EmptySyncRootTripped(syncRoot.toString(), hydratedEntryCount, db.getEntryCount())
            if (dryRun) {
                reporter.onSafeguard(trip)
            } else {
                throw EmptySyncRootTrippedException(trip)
            }
        }

        // Create sync_root only after the guard so an aborted run leaves no empty dir behind.
        if (dryRun) {
            if (!Files.exists(syncRoot)) {
                reporter.onWarning("Dry-run: sync_root '$syncRoot' does not exist; a real run would create it")
            }
        } else {
            java.nio.file.Files.createDirectories(syncRoot)
        }
        val movesLeft = leavesLocalMovesOpen(runScope, dryRun)

        applyScopeTransition()

        scanTimings.remoteSecs?.let {
            reporter.onScanHistoricalHint("remote", it)
        }
        scanTimings.remoteCount?.let {
            reporter.onScanCountHint("remote", it)
        }
        reporter.onScanCursorHint(
            phase = "remote",
            cursor = cursorState.deltaCursor?.ifBlank { null },
            complete = cursorState.pendingComplete.strict ?: true,
        )
        val preGatherTrackedRows = db.getEntryCount()
        val fullEnumerationExpected =
            cursorState.deltaCursor.isNullOrEmpty() || provider.deltaIsFullListing ||
                db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        // Disable streaming when the remote-shrink guard may trip so no transfer runs before checking the full listing.
        val shrinkGateMayApply = fullEnumerationExpected && preGatherTrackedRows >= ENUM_TRUST_MIN_BASELINE
        val remotePhaseStart = System.currentTimeMillis()
        reporter.onScanProgress("remote", 0)
        pairingPass = FolderPairing.Pass(gathers = !skipRemoteGather, scoped = runScope.isNotEmpty() || standingScope.isNotEmpty(), settles = syncDirection == SyncDirection.BIDIRECTIONAL && !skipTransfers && !dryRun)
        folderPairing.begin(pairingPass)
        val localChangesForStreaming: Map<String, ChangeState>?
        val streamingActions: List<SyncAction>?
        val allRemoteChanges: Map<String, CloudItem>
        // Dry-run never streams because streaming dispatches transfers during gather.
        val streamingViable = streamingReconciliation && !skipRemoteGather && !shrinkGateMayApply && !movesLeft
        // With mirror rules on, hold the local scan until the listing exists so cloud-only rule files are visible.
        val scanAfterListing = streamingViable && !dryRun && mirrorRules != null
        fun scanLocalNow(): Map<String, ChangeState> {
            scanTimings.localSecs?.let {
                reporter.onScanHistoricalHint("local", it)
            }
            scanTimings.localCount?.let {
                reporter.onScanCountHint("local", it)
            }
            val localPhaseStart = System.currentTimeMillis()
            reporter.onScanProgress("local", 0)
            val allLocalChanges =
                scanner.scan { count -> reporter.onScanProgress("local", count) }
            unfinishedMoves.warnOfStrays(scanner.parkedEntries)
            val scanned =
                if (runScope.isNotEmpty()) {
                    val ancestors = SyncScope.ancestors(runScope)
                    allLocalChanges.filterKeys { SyncScope.contains(it, runScope) || it in ancestors }
                } else {
                    allLocalChanges
                }
            reporter.onScanProgress("local", scanned.size)
            val localScanSecs = (System.currentTimeMillis() - localPhaseStart) / 1000
            scanTimings.recordLocal(localScanSecs, scanned.size)
            return scanned
        }
        if (streamingViable && !dryRun) {
            val (remoteMap, actions, scanned) =
                gatherStreamingChanges(
                    localChanges = if (scanAfterListing) null else scanLocalNow(),
                    scanLocal = if (scanAfterListing) ::scanLocalNow else null,
                    scope = runScope,
                    downloaded = downloaded,
                    uploaded = uploaded,
                    transferFailures = transferFailures,
                    authFailure = authFailure,
                    executedPaths = executedPaths,
                    transferSemaphore = transferSemaphore,
                )
            allRemoteChanges = remoteMap
            streamingActions = actions
            localChangesForStreaming = scanned
        } else {
            localChangesForStreaming = null
            streamingActions = null
            // UD-236: skipRemoteGather (apply mode) bypasses provider.delta() entirely.
            // The recovery loops in Reconciler.reconcile pick up any pending UD-225/UD-901
            // rows from a prior refresh and emit DownloadContent / Upload actions for them.
            allRemoteChanges =
                if (skipRemoteGather) {
                    log.info("Apply mode: skipping remote gather; recovery loops will surface pending entries")
                    emptyMap()
                } else {
                    gatherRemoteChanges(readOnly = dryRun)
                }
        }

        passRemoteChanges = allRemoteChanges
        remoteListingReady = true
        // Non-streaming has not scanned yet: a cloud-only rule file downloaded now applies to this pass's scan and plan.
        // The streaming gather did the same when it published its listing.
        if (localChangesForStreaming == null) downloadCloudOnlyRuleFiles(allRemoteChanges, runScope)
        // A probe that ran before this assignment (streaming slices already asked with the listing in hand)
        // must not keep a fail-open answer. Non-streaming has not scanned yet: this is before its first explain.
        mirrorRules?.revalidate()
        val remoteChanges =
            if (runScope.isNotEmpty()) {
                allRemoteChanges.filterKeys { SyncScope.contains(folderPairing.pairs.toLocal(it), runScope) }
            } else {
                allRemoteChanges
            }
        reporter.onScanProgress("remote", remoteChanges.size)
        logRemoteChangeEvents(remoteChanges, remoteChangeRowLookup, fileTally)
        // UD-747 / UD-748: persist the wall-clock + final count for next
        // run's ETA computation.
        val remoteScanSecs = (System.currentTimeMillis() - remotePhaseStart) / 1000
        scanTimings.recordRemote(remoteScanSecs, remoteChanges.size)

        // Abort a full, unscoped enumeration that observed far fewer live items than the baseline.
        val actualFullEnumeration =
            cursorState.lastGatherFull.strict ?: fullEnumerationExpected
        val remoteShrink =
            if (actualFullEnumeration && runScope.isEmpty() && !skipRemoteGather) {
                val observedAlive = allRemoteChanges.values.count { !it.deleted }
                RemoteGather.remoteShrinkOrNull(observedAlive, remoteGather.outsideRoot.baseline(preGatherTrackedRows))
            } else {
                null
            }
        if (remoteShrink != null) {
            if (dryRun) {
                reporter.onSafeguard(remoteShrink)
            } else {
                throw RemoteShrinkTrippedException(remoteShrink)
            }
        }
        remoteGather.settleRecoveryLatch(
            scoped = runScope.isNotEmpty() || skipRemoteGather,
            shrinkWarning = remoteShrink?.message,
            fullListingFallback = fullEnumerationExpected,
        )

        // Persist sentinel so future runs default to streaming when CLI/TOML omit an override.
        if (streamingReconciliation && !skipRemoteGather &&
            cursorState.pendingComplete.ignoringCase == true
        ) {
            db.setSyncState(SyncConfig.STREAMING_RECONCILIATION_SENTINEL_KEY, "true")
        }

        val localChanges: Map<String, ChangeState> = localChangesForStreaming ?: scanLocalNow()
        folderPairing.scanned(scoped = pairingPass.scoped)

        val enumerationComplete =
            skipRemoteGather || (cursorState.pendingComplete.strict ?: true)
        val reconciledActionsAll =
            if (streamingActions != null) {
                reconciler.finalizeStreaming(streamingActions, remoteChanges, localChanges, runScope,
                    downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                    enumerationComplete = enumerationComplete)
            } else {
                reconciler.reconcile(remoteChanges, localChanges, reporter, runScope,
                    downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                    enumerationComplete = enumerationComplete)
            }
        StaleTombstoneSweep(db, log).afterPass(reconciler.ignoredTombstones, dryRun, cursorState)
        // Skip cloud items with lone UTF-16 surrogates (cannot be represented locally).
        val reconciledActionsNamed =
            reconciledActionsAll.filterNot { a ->
                val issue = loneSurrogatePathIssue(a.path) ?: return@filterNot false
                if (loneSurrogateWarned.add(a.path)) LogPath.warn(log, "Skipping cloud item {}: {}", LogPath.hashed(a.path), LogPath.atDebug(issue))
                true
            }
        // Skip actions touching entries refused by the local scan (NFC clashes, bad names, folder links).
        val reconciledActions =
            if (scanner.nfcCollisionKeys.isEmpty() && scanner.skippedEntryKeys.isEmpty()) {
                reconciledActionsNamed
            } else {
                reconciledActionsNamed.filterNot { a ->
                    scanner.isUnderRefusedLocalEntry(a.path) ||
                        (a is SyncAction.MoveRemote && scanner.isUnderRefusedLocalEntry(a.fromPath)) ||
                        (a is SyncAction.MoveLocal && scanner.isUnderRefusedLocalEntry(a.fromPath))
                }.also { kept -> if (kept.size < reconciledActionsNamed.size) log.warn("#503/#582/#583: {} planned action(s) under refused local entries skipped", reconciledActionsNamed.size - kept.size) }
            }
        logUnhydratedFolderSkips(dryRun)
        val reconciledActionsWritable = dropWritesToTrash(reconciledActions)

        mirrorMerge.run(
            allRemoteChanges.filterKeys { isTracked(it) && loneSurrogatePathIssue(it) == null },
            rowsAwaitingContent(reconciledActionsWritable),
            reconciledActionsWritable,
            GoneProof({ remoteGather.provenGone(db, it, allRemoteChanges, complete = cursorState.pendingComplete.strict == true) }, { remoteGather.deletedUnderTakenPath(it, allRemoteChanges) }),
        )
        val movesHere = syncDirection != SyncDirection.UPLOAD && !plannedMoves.held
        if (movesHere && !dryRun) localMoves.begin { unfinishedMoves.holds(it) || reconciler.unappliedRemoteChanges.skip(it, runScope) }
        val reconciledActionsFollowed = if (movesHere && plannedMoves.movedRows) db.followRows(reconciledActionsWritable, plannedMoves, remoteChanges) { scanner.isUnderRefusedLocalEntry(it.path) || reconciler.unappliedRemoteChanges.skip(it, runScope) } else reconciledActionsWritable

        val allActions =
            if (forceDelete) {
                reconciledActionsFollowed
            } else {
                applyTopLevelHydrationGuard(reconciledActionsFollowed, dryRun)
            }

        var actions = if (syncDirection == SyncDirection.BIDIRECTIONAL) allActions else allActions.filter { syncDirection.applies(it, propagateDeletes) }
        if (syncDirection == SyncDirection.UPLOAD) actions = uploadOnlyNames.withoutWaiting(actions) { keepsCloudName(it, runScope) }
        actions = db.withoutActionsBelowFiles(unfinishedMoves.withoutWaiting(actions))
        actions = waitingConflicts.leaveFrom(allActions, actions, allRemoteChanges, { settlesHere(it) || (!dryRun && !skipTransfers && landedUploads.mayBe(it)) }, skipTransfers, dryRun)

        // UD-201: pass both pre-filter (reconciler verdict) and post-filter
        // (executor input) counts so reporters can distinguish "reconciler
        // decided N actions" from "executor will run M after --upload-only
        // / --download-only filtering." Behaviour unchanged; only the
        // signal passed to the reporter is richer.
        val filterReason: String? =
            if (actions.size != allActions.size) {
                when (syncDirection) {
                    SyncDirection.UPLOAD -> "--upload-only"
                    SyncDirection.DOWNLOAD -> "--download-only"
                    SyncDirection.BIDIRECTIONAL -> null
                }
            } else {
                null
            }
        reporter.onActionCount(actions.size, allActions.size, filterReason)
        if (scanner.lastScopeSkipped > 0) reporter.onScopeSkipped(scanner.lastScopeSkipped)

        if (actions.isEmpty() && !localMoves.hasWork) {
            // UD-260: promote pending cursor (best-effort semantic on incomplete gathers: see promotePendingCursor).
            promotePendingCursor(applying = skipRemoteGather)
            val duration = System.currentTimeMillis() - startTime
            reporter.onSyncComplete(0, 0, 0, duration, waitingConflicts.addTo(emptyMap()))
            return
        }

        // In daemon mode defer deletes instead of throwing so uploads and downloads keep progressing.
        var deferDeletes = false
        if (!forceDelete) {
            val daemonMode = reason == SyncReason.WATCH_POLL || reason == SyncReason.BOOT
            for (trip in deleteSafeguards.trips(actions, db, syncRoot.toString())) {
                when {
                    dryRun -> reporter.onSafeguard(trip, deferred = false)
                    daemonMode -> {
                        deferDeletes = true
                        reporter.onSafeguard(trip, deferred = true)
                    }
                    else -> throw SafeguardTrippedException(trip)
                }
            }
        }

        if (deferDeletes) actions = withoutDeferredDeletes(actions)

        if (dryRun) {
            val counts =
                tallyDryRun(actions, ::actionLabel, downloaded, uploaded, conflicts) { index, label, action ->
                    reporter.onActionProgress(index, actions.size, label, displayPath(action))
                }
            promotePendingCursor(applying = skipRemoteGather)
            val duration = System.currentTimeMillis() - startTime
            reporter.onSyncComplete(downloaded.get(), uploaded.get(), conflicts.get(), duration, waitingConflicts.addTo(counts))
            return
        }

        log.info(
            "Pass 2 transfer semaphore: provider={} maxConcurrentTransfers={}",
            providerId.ifBlank { "<unknown>" },
            perProviderConcurrency,
        )

        var consecutiveFailures = 0
        val completedActions = AtomicInteger(0)
        val passOneFailures = AtomicInteger(0)
        val appliedCounts = java.util.concurrent.ConcurrentHashMap<String, Int>()
        val remoteDeletedPaths = mutableSetOf<String>()
        // Remote folder deletes must not run after a move out of that folder failed.
        val failedMoveSources = mutableListOf<String>()

        // Pass 1 actions that transfer bytes run in Pass 2 so they are paced and permitted.
        val bytesInPassTwo = actions.filterTo(HashSet()) { movesBytesInPassTwo(it) }
        val sequentialActions =
            topologicalApplyOrder(
                actions.filter {
                    it !is SyncAction.DownloadContent && it !is SyncAction.Upload && it !in bytesInPassTwo
                },
            )
        implicitFolders.plan(provider, actions, skipTransfers)
        val localMoveSteps = LocalMoveSteps(localMoves, sequentialActions)
        db.beginBatch()
        var batchCommitted = false
        // gkrost/unidrive-cli#439: the batch is committed between actions once PASS1_COMMIT_INTERVAL_MS have passed
        // since the last commit, or PASS1_COMMIT_MAX_ACTIONS actions have gone into it. A pass that dies without
        // unwinding (an Error, a killed process) then loses at most that much, not every row since beginBatch.
        var lastCommitAt = pass1CommitClock()
        var uncommittedActions = 0
        // gkrost/unidrive-cli#1402: one settled row of a stopped pass, applied exactly as the loop would have — the single-item
        // path's tombstone + audit for what the provider already deleted, or the refusal's audit + the journal line its catch
        // would have left. No streak, no counters: the stop is decided, and a settled outcome must not restart or extend it.
        suspend fun settleDispatchedDelete(action: SyncAction.DeleteRemote, idx: Int) {
            try {
                applyDeleteRemote(action, sequentialActions, idx, failedMoveSources)
            } catch (e: Exception) {
                logFailure(action, e)
            }
        }
        try {
            withContext(Priority.Foreground) {
                // A copy kept aside on an earlier pass must not defer this pass's folder deletes.
                editsKeptAside.clear()
                // archive#123: process a maximal contiguous run of CreateRemoteFolder
                // actions with bounded concurrency instead of one blocking
                // round-trip each. topologicalApplyOrder has already placed any
                // MoveRemote a create depends on before the run, so a run's
                // external deps are satisfied; parent→child WITHIN the run is
                // preserved by createFolderBatch's depth-barrier semantics.
                var idx = 0
                while (idx < sequentialActions.size || localMoveSteps.areDue(idx)) {
                    if (localMoveSteps.areDue(idx)) {
                        // #1753: not in the batch: a parking place must be committed before a name is taken again.
                        db.commitBatch()
                        batchCommitted = true
                        localMoveSteps.runBefore(idx)
                        db.beginBatch()
                        batchCommitted = false
                        lastCommitAt = pass1CommitClock()
                        uncommittedActions = 0
                        continue
                    }
                    // Only here, between actions: never inside a create-folder run, whose coroutines share the batch.
                    if (uncommittedActions > 0) {
                        val now = pass1CommitClock()
                        if (uncommittedActions >= PASS1_COMMIT_MAX_ACTIONS || now - lastCommitAt >= PASS1_COMMIT_INTERVAL_MS) {
                            // A failed commit leaves batchCommitted false, so the rollback below runs; once it went
                            // through, a failure to reopen must not roll back an already closed transaction.
                            db.commitBatch()
                            batchCommitted = true
                            db.beginBatch()
                            batchCommitted = false
                            lastCommitAt = now
                            uncommittedActions = 0
                        }
                    }
                    val head = sequentialActions[idx]
                    if (head is SyncAction.CreateRemoteFolder) {
                        var end = idx
                        while (end < sequentialActions.size &&
                            sequentialActions[end] is SyncAction.CreateRemoteFolder
                        ) {
                            end++
                        }
                        @Suppress("UNCHECKED_CAST")
                        val run = sequentialActions.subList(idx, end) as List<SyncAction.CreateRemoteFolder>
                        val failures =
                            applyCreateRemoteFolderRun(
                                run = run,
                                concurrency = perProviderConcurrency,
                                passOneFailures = passOneFailures,
                                completedActions = completedActions,
                                totalActions = actions.size,
                            )
                        // Fold the run outcome into consecutiveFailures: a wholly
                        // failed run signals an outage (trips the hard cap below),
                        // any success resets the streak. Mirrors the single-action
                        // path's reset-on-success / increment-on-failure semantic.
                        if (run.size > failures) appliedCounts.merge("mkdir-remote", run.size - failures, Int::plus)
                        if (failures >= run.size) {
                            consecutiveFailures += failures
                            if (consecutiveFailures >= CONSECUTIVE_SYNC_FAILURE_HARD_CAP) {
                                log.error(
                                    "Stopping sync pass: {} consecutive action failures " +
                                        "(last run: {} create-folder failures) — treating as upstream outage",
                                    consecutiveFailures,
                                    failures,
                                )
                                throw ProviderException(
                                    "Stopping sync after $consecutiveFailures consecutive failures",
                                )
                            }
                            if (failures > 0) delay(minOf(2_000L * consecutiveFailures, 10_000L))
                        } else {
                            consecutiveFailures = 0
                        }
                        idx = end
                        uncommittedActions += run.size
                        continue
                    }
                    val action = head
                    val label = actionLabel(action)
                    if (!isMoveThatFailed(action) && leftWaiting(action)) {
                        idx++
                        continue
                    }
                    // #742 finding 5: the needs-bytes check of the plan ran before Pass 1. A placeholder whose local file
                    // changed since then and that has to download now goes to Pass 2 as well, paced and permitted.
                    if (action is SyncAction.CreatePlaceholder && movesBytesInPassTwo(action)) {
                        bytesInPassTwo += action
                        idx++
                        continue
                    }
                    try {
                        var applied = true
                        when (action) {
                            is SyncAction.CreatePlaceholder -> {
                                applyCreatePlaceholder(action)
                                if (action.shouldHydrate) downloaded.incrementAndGet()
                            }
                            is SyncAction.UpdatePlaceholder -> {
                                applyUpdatePlaceholder(action)
                                if (action.wasHydrated) downloaded.incrementAndGet()
                            }
                            is SyncAction.TouchMetadata -> applyTouchMetadata(action)
                            is SyncAction.MoveRemote -> applyMoveRemote(action)
                            is SyncAction.MoveLocal -> applyMoveLocal(action)
                            is SyncAction.DeleteLocal -> applyDeleteLocal(action)
                            is SyncAction.DeleteRemote ->
                                if (!deleteBlockedByFailedMove(action, failedMoveSources)) {
                                    if (applyDeleteRemote(action, sequentialActions, idx, failedMoveSources)) remoteDeletedPaths += action.path
                                } else {
                                    applied = false
                                }
                            is SyncAction.Conflict -> {
                                applyConflict(action)
                                conflicts.incrementAndGet()
                            }
                            is SyncAction.RemoveEntry -> applyRemoveEntry(action)
                            else -> {}
                        }
                        if (applied) appliedCounts.merge(label, 1, Int::plus)
                        consecutiveFailures = 0
                    } catch (e: AuthenticationException) {
                        // UD-253: auth failures log the exception class, and the full stack at DEBUG.
                        // UD-203: append `requestId=<id>` when the provider's exception
                        // carries one, so the ERROR log line points at a Graph / S3 /
                        // Internxt support trace.
                        LogPath.error(log, "Authentication failed, stopping sync: {}: {}{}", e.nameAndStatus(), LogPath.atDebug(e.message), org.krost.unidrive.requestIdSuffix(e), LogPath.atDebug(e))
                        throw e
                    } catch (e: CancellationException) {
                        // A stop is not a failure of this action: no failure count, log line or failure-log entry.
                        throw e
                    } catch (e: Exception) {
                        consecutiveFailures++
                        passOneFailures.incrementAndGet()
                        if (action is SyncAction.MoveRemote && moveSourceStillRemote(action.fromPath)) {
                            failedMoveSources.add(action.fromPath)
                        }
                        // A local move of a remote rename. The folder delete is later in this pass and would
                        // take the renamed item with the subtree. Record both ends: a rename into the folder
                        // has its source outside it, and a rename inside it has its destination under it.
                        if (action is SyncAction.MoveLocal) {
                            failedMoveSources.add(action.fromPath)
                            failedMoveSources.add(action.path)
                        }
                        // archive#530: one WARN line with the item, the class and the message at DEBUG (the
                        // console appender's threshold is WARN — a throwable here printed the
                        // full JVM stack trace for every expected per-file failure); the
                        // stack trace lives on a DEBUG event, which the file appender takes
                        // and the console drops. UD-203: requestIdSuffix(e) renders
                        // ` requestId=<id>` when the caught exception is a ProviderException
                        // with a non-null id, empty string otherwise.
                        LogPath.warn(
                            log, "Action failed for {} ({} consecutive): {}: {}{}",
                            LogPath.hashed(action.path),
                            consecutiveFailures,
                            e.javaClass.simpleName,
                            LogPath.atDebug(e.message),
                            org.krost.unidrive.requestIdSuffix(e),
                            LogPath.atDebug(e),
                        )
                        reporter.onWarning("Failed: ${action.path} - ${e.message}")
                        logFailure(action, e)
                        rememberUnappliedRemoteChange(action)
                        // UD-248: a failing action is skipped and the pass goes on; only an outage (CONSECUTIVE_SYNC_FAILURE_HARD_CAP) stops it.
                        if (consecutiveFailures >= CONSECUTIVE_SYNC_FAILURE_HARD_CAP) {
                            LogPath.error(
                                log, "Stopping sync pass: {} consecutive action failures " +
                                    "(last: {} on {}) — treating as upstream outage",
                                consecutiveFailures,
                                e.javaClass.simpleName,
                                LogPath.hashed(action.path),
                            )
                            throw ProviderException(
                                "Stopping sync after $consecutiveFailures consecutive failures",
                                e,
                            )
                        }
                        // Exponential backoff capped at 10s so the pass doesn't
                        // stall indefinitely on a failure cluster.
                        delay(minOf(2_000L * consecutiveFailures, 10_000L))
                    }
                    reporter.onActionProgress(completedActions.incrementAndGet(), actions.size, actionLabel(action), displayPath(action))
                    idx++
                    uncommittedActions++
                }
            }
            db.commitBatch().also { batchCommitted = true }
        } catch (e: Exception) {
            // The pass stops early (the failure cap, an auth failure, a stop). The actions applied so far already
            // changed the cloud and the disk, so their rows are kept: a rollback would leave state.db describing the
            // world before them, and the next pass would re-derive every one as a new, moved or conflicting item.
            // The failed action's own writes are no different from those of a failure the pass continues past.
            // gkrost/unidrive-cli#1402: the stop leaves dispatched answers unreplayed — the provider already deleted those
            // files; settle each through the single-item path, into the transaction the commit below keeps.
            runCatching { batchedDeletes.settlePending(sequentialActions, ::settleDispatchedDelete) }.onFailure { e.addSuppressed(it) }
            runCatching { db.commitBatch() }.onSuccess { batchCommitted = true }.onFailure { e.addSuppressed(it) }
            if (!e.isCancellation() && remoteDeletedPaths.isNotEmpty()) afterRemoteDeletes() // #1319: the deletes the pass sent before it stopped changed the account's usage all the same; a cancelled pass fires nothing (a stop is no event)
            throw e
        } finally {
            // An Error (out of memory, stack overflow), or a commit that failed, rolls the transaction back.
            if (!batchCommitted) db.rollbackBatch()
            batchedDeletes.endPass() // gkrost/unidrive-cli#1402: no pass's apply list or cached answers outlive it, batching provider or not
        }
        if (remoteDeletedPaths.isNotEmpty()) afterRemoteDeletes() // #1319: the pass's remote deletes changed the account's usage; the daemon refreshes its snapshot

        // Keep Pass 1 changes committed even on early stop so state.db matches already-applied remote/disk mutations.
        if (skipTransfers) {
            if (!deferDeletes) cursorState.confirmRefreshed()
            completeRefresh(actions, bytesInPassTwo, conflicts.get(), passOneFailures.get(), startTime)
            return
        }

        // UD-222: Pass 2 now carries all hydration for new/modified remote files. Failures are
        // tracked so we (a) rethrow AuthenticationException after the scope exits cleanly, and
        // (b) skip cursor promotion when any transfer failed — otherwise Graph's delta would
        // advance past the failed items and they'd never retry.
        val transferActions =
            actions.filter {
                it is SyncAction.DownloadContent || it is SyncAction.Upload || it in bytesInPassTwo
            }
        // Shared with the streaming-gather executor (both counters are declared at the top of doSyncOnce).
        // The Pass 1 actions run here (bytesInPassTwo) keep Pass 1's stop rule; Pass 1's streak carries over.
        val deferredStreak = DeferredFailureStreak(consecutiveFailures, CONSECUTIVE_SYNC_FAILURE_HARD_CAP)
        try {
            coroutineScope {
                // A pool of perProviderConcurrency workers takes the transfers in plan order, instead of one coroutine
                // per planned transfer parked on the transfer budget: a first sync of 200 000 files holds that many
                // coroutines, not 200 000. The loop waits for a free worker before it hands over the next one.
                val workers = BoundedLauncher(this, perProviderConcurrency)
                for (action in transferActions) {
                    // The streaming gather may have run this transfer already.
                    if (action.path in executedPaths || leftWaiting(action)) continue
                    when (action) {
                        is SyncAction.DownloadContent, is SyncAction.Upload, in bytesInPassTwo -> {
                            workers.launch {
                                withContext(Priority.Foreground) {
                                    // The wait for the line runs while no permit is held (see [BandwidthPacer]).
                                    paced(action, transferSemaphore) {
                                        try {
                                            runTransfer(
                                                action = action,
                                                streaming = false,
                                                succeeded = passTwoCounter(action, uploaded, downloaded, conflicts),
                                                transferFailures = transferFailures,
                                                authFailure = authFailure,
                                                stopPass = { this@coroutineScope.cancel() },
                                                // A Pass 1 action run here is reported with the other Pass 1 actions, by label.
                                                applied = {
                                                    if (action in bytesInPassTwo) {
                                                        appliedCounts.merge(actionLabel(action), 1, Int::plus)
                                                        deferredStreak.succeeded()
                                                    }
                                                },
                                                failed = {
                                                    if (action in bytesInPassTwo && deferredStreak.failed()) {
                                                        LogPath.error(log, "Stopping sync pass: {} (last on {}) — treating as upstream outage", deferredStreak.failure?.message, LogPath.hashed(action.path))
                                                        this@coroutineScope.cancel()
                                                    }
                                                },
                                            )
                                        } finally {
                                            reporter.onActionProgress(
                                                completedActions.incrementAndGet(),
                                                actions.size,
                                                actionLabel(action),
                                                displayPath(action),
                                            )
                                        }
                                    }
                                }
                            }
                        }
                        else -> {}
                    }
                }
                workers.close()
            }
        } catch (e: CancellationException) {
            // Scope cancelled by an AuthenticationException in a child job — the rethrow happens
            // just below so callers see the auth failure, not the cancellation.
            if (authFailure.get() == null && deferredStreak.failure == null) throw e
        }

        implicitFolders.finish(provider, db, placeholder)
        // UD-222: AuthenticationException trumps everything — surface it to the caller so token
        // refresh / re-auth flows trigger instead of a silent "0 downloaded, many failed" result.
        authFailure.get()?.let { throw it }
        deferredStreak.failure?.let { throw it }

        // Promote cursor even after transfer failures because recovery loops re-plan pending rows;
        // hold it when deletes were deferred so tombstones replay next cycle.
        if (deferDeletes) {
            log.warn("#108: holding delta cursor this cycle (deletes deferred); tombstones replay next sync")
        } else {
            promotePendingCursor(applying = skipRemoteGather)
        }

        implicitFolders.keepEmptied(provider, actions, db, placeholder)
        reapEmptyRemoteDirs(actions, remoteDeletedPaths)

        val duration = System.currentTimeMillis() - startTime
        standInsLeft.getAndSet(0).takeIf { it > 0 }?.let { appliedCounts.merge("stand-in", it, Int::plus) }
        reporter.onSyncComplete(
            downloaded.get(),
            uploaded.get(),
            conflicts.get(),
            duration,
            actionCounts = waitingConflicts.addTo(appliedCounts),
            failed = passOneFailures.get() + transferFailures.get(),
        )
    }

    // Delete empty remote ancestor shells of files deleted this pass; verify empty via live listChildren first.
    private suspend fun reapEmptyRemoteDirs(
        actions: List<SyncAction>,
        alreadyDeleted: Set<String>,
    ) {
        val deletedRemoteFiles =
            actions.filterIsInstance<SyncAction.DeleteRemote>().map { it.path }
        if (deletedRemoteFiles.isEmpty()) return
        val candidates =
            deletedRemoteFiles
                .flatMap { ancestorDirsToSyncRoot(it) }
                .distinct()
                // Never reap ancestors outside the active sync scope (could cascade-delete unenumerated siblings).
                .filter { SyncScope.contains(it, syncPaths) }
                .filterNot { it in alreadyDeleted }
                .sortedByDescending { it.count { ch -> ch == '/' } }
        for (dir in candidates) {
            if (Files.isDirectory(placeholder.resolveLocal(dir))) {
                log.debug("Not reaping {}: the folder still exists locally", dir)
                continue
            }
            try {
                val children = provider.listChildren(dir).filterNot { it.deleted }
                if (children.isNotEmpty()) continue
                provider.delete(dir)
                db.getEntry(dir)?.let { db.deleteEntry(dir) }
                log.debug("Reaped empty remote directory: {}", dir)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (isRemoteNotFound(e)) {
                    log.debug("Remote directory already gone, nothing to reap: {}", dir)
                } else {
                    LogPath.warn(log, "Failed to reap empty remote directory {}: {}", LogPath.hashed(dir), LogPath.atDebug(e.message))
                }
            }
        }
    }

    private fun isRemoteNotFound(e: Throwable): Boolean = org.krost.unidrive.engine.RemoteErrors.isNotFound(e)

    private fun ancestorDirsToSyncRoot(filePath: String): List<String> {
        val out = mutableListOf<String>()
        var current = filePath
        while (true) {
            val slash = current.lastIndexOf('/')
            if (slash <= 0) break
            current = current.substring(0, slash)
            out += current
        }
        return out
    }

    private suspend fun dispatchStreamingTransfer(
        action: SyncAction,
        succeeded: AtomicInteger,
        transferFailures: AtomicInteger,
        authFailure: java.util.concurrent.atomic.AtomicReference<AuthenticationException?>,
        executedPaths: MutableSet<String>,
        gatherScope: kotlinx.coroutines.CoroutineScope,
        transferSemaphore: kotlinx.coroutines.sync.Semaphore,
    ) {
        withContext(Priority.Foreground) {
            // The wait for the line runs while no permit is held (see [BandwidthPacer]).
            paced(action, transferSemaphore) {
                runTransfer(
                    action = action,
                    streaming = true,
                    succeeded = succeeded,
                    transferFailures = transferFailures,
                    authFailure = authFailure,
                    stopPass = { gatherScope.cancel() },
                    // UD-225 / UD-901: recovery picks a failed transfer up on the next pass; marking it executed
                    // keeps Pass 2 of *this* run from dispatching it a second time. A cancelled one is not marked.
                    settled = { executedPaths.add(action.path) },
                )
            }
        }
    }

    // Shared catch ladder for Pass 2 and streaming transfers; cancels restore placeholders and skip settled().
    private suspend fun runTransfer(
        action: SyncAction,
        streaming: Boolean,
        succeeded: AtomicInteger,
        transferFailures: AtomicInteger,
        authFailure: java.util.concurrent.atomic.AtomicReference<AuthenticationException?>,
        stopPass: () -> Unit,
        settled: () -> Unit = {},
        applied: () -> Unit = {},
        // A failure that is no auth failure and no cancel.
        failed: () -> Unit = {},
    ) {
        val download = action as? SyncAction.DownloadContent
        val upload = action as? SyncAction.Upload
        require(download != null || upload != null || movesBytesInPassTwo(action)) { "not a transfer: ${action::class.simpleName}" }
        val what =
            (if (streaming) "streaming " else "") +
                when {
                    download != null -> "download"
                    upload != null -> "upload"
                    else -> actionLabel(action)
                }
        if (upload != null && uploadsHeldForRemoteSpace) {
            LogPath.info(log, "Upload of {} deferred: the cloud storage is full; it is retried on the next pass", LogPath.hashed(action.path))
            settled()
            return
        }
        try {
            when (action) {
                is SyncAction.DownloadContent -> applyDownload(action)
                is SyncAction.Upload -> applyUpload(action)
                is SyncAction.Conflict -> if (adoptedOrLeft(action)) return settled() else applyConflict(action)
                is SyncAction.CreatePlaceholder -> applyCreatePlaceholder(action)
                is SyncAction.UpdatePlaceholder -> applyUpdatePlaceholder(action)
                else -> error("not a transfer: ${action::class.simpleName}")
            }
            succeeded.incrementAndGet()
            applied()
            settled()
        } catch (e: AuthenticationException) {
            LogPath.error(log, "Authentication failed during {} of {}: {}: {}", what, LogPath.hashed(action.path), e.javaClass.simpleName, LogPath.atDebug(e.message), LogPath.atDebug(e))
            download?.let { restoreToPlaceholder(it.path, it.remoteItem) }
            transferFailures.incrementAndGet()
            settled()
            authFailure.compareAndSet(null, e)
            stopPass()
        } catch (e: TransferWithdrawn) {
            throw e // the item was superseded: no placeholder to put back
        } catch (e: CancellationException) {
            download?.let { restoreToPlaceholder(it.path, it.remoteItem) }
            throw e
        } catch (e: InsufficientRemoteSpaceException) {
            deferForSpace(action, e)
            settled()
        } catch (e: InsufficientLocalSpaceException) {
            deferForSpace(action, e)
            settled()
        } catch (e: PermanentDownloadFailureException) {
            if (download != null) handlePermanentDownloadFailure(download, e) else transferFailed(action, what, e)
            transferFailures.incrementAndGet()
            settled()
            failed()
        } catch (e: PermanentUploadFailureException) {
            if (upload != null) handlePermanentUploadFailure(upload, e) else transferFailed(action, what, e)
            transferFailures.incrementAndGet()
            settled()
            failed()
        } catch (e: Exception) {
            transferFailed(action, what, e)
            transferFailures.incrementAndGet()
            settled()
            failed()
        }
    }

    // Deferred to the next pass (not counted or journalled as a failure).
    private fun deferForSpace(
        action: SyncAction,
        e: ProviderException,
    ) {
        if (action is SyncAction.DownloadContent) restoreToPlaceholder(action.path, action.remoteItem)
        val reason =
            when {
                e is InsufficientLocalSpaceException ->
                    "not enough local space (${e.requiredBytes} bytes needed, ${e.usableBytes} free)"
                !uploadsHeldForRemoteSpace -> {
                    uploadsHeldForRemoteSpace = true
                    "no space left in the cloud storage; no further uploads start in this pass"
                }
                else -> "no space left in the cloud storage"
            }
        // Exception's detail is path-free by contract.
        val figures = (e as? InsufficientRemoteSpaceException)?.detail
        log.warn("Deferred {} to the next pass: {}{} ({})", LogPath.of(action.path), reason, figures?.let { "; $it" } ?: "", e.javaClass.simpleName)
        log.debug("Deferred {} to the next pass: {} ({})", action.path, reason, e.message)
        reporter.onWarning("Deferred: ${action.path} - $reason; retried on the next pass")
    }

    private fun transferFailed(
        action: SyncAction,
        what: String,
        e: Exception,
    ) {
        val text = what.replaceFirstChar { it.uppercaseChar() } + " failed for {}: {}: {}"
        val standIn = action is SyncAction.DownloadContent && restoreToPlaceholder(action.path, action.remoteItem)
        LogPath.warn(log, if (standIn) "$text — left a 0-byte stand-in at the path; the next pass retries" else text, LogPath.hashed(action.path), e.nameAndStatus(), LogPath.atDebug(e.message), LogPath.atDebug(e))
        reporter.onWarning("Failed: ${action.path} - ${e.message}")
        logFailure(action, e)
    }

    private suspend fun publishPassListing(
        listing: Map<String, CloudItem>,
        scope: List<String>,
    ) {
        passRemoteChanges = HashMap(listing)
        remoteListingReady = true
        downloadCloudOnlyRuleFiles(listing, scope)
        // Drop a probe cached as absent before this listing existed, so the scan and the slice ask again.
        mirrorRules?.revalidate()
    }

    // Downloads cloud-only rule files before scan/plan so their rules apply in this pass (fail-closed if unavailable).
    private suspend fun downloadCloudOnlyRuleFiles(
        listing: Map<String, CloudItem>,
        scope: List<String>,
    ) {
        val rules = mirrorRules ?: return
        if (!ruleFilesBeforePlan || syncDirection == SyncDirection.UPLOAD) return
        listing
            .mapKeys { (cloudPath, _) -> folderPairing.pairs.toLocal(cloudPath) }
            .filter { (path, item) ->
                !item.deleted && !item.isFolder && rules.isRuleFile(path) && (scope.isEmpty() || SyncScope.contains(path, scope))
            }
            // A folder's rules decide whether a rule file below it is ignored: the shallower ones come first.
            .entries
            .sortedBy { (path, _) -> path.count { it == '/' } }
            .forEach { (path, item) ->
                val local = ruleFileToDownload(path, item, rules.settings.maxRuleFileBytes)
                if (local != null && downloadRuleFile(path, item, local)) rules.revalidate()
            }
    }

    private fun ruleFileToDownload(
        path: String,
        item: CloudItem,
        maxBytes: Long,
    ): Path? {
        if (!ruleFileNotDownloaded(path) || item.size < 0L || item.size > maxBytes) return null
        val local = safeResolveLocalOrNull(syncRoot, path) ?: return null
        if (Files.exists(local, java.nio.file.LinkOption.NOFOLLOW_LINKS) && db.getEntry(path)?.isHydrated != true) return null
        if (planExcludePatterns.any { Reconciler.matchesGlob(path, it) } || guard.isReadOnlyPath(path)) return null
        // Check the folder rather than the file itself to avoid probing a rule file not yet present.
        val folder = path.substringBeforeLast('/', "")
        if (folder.isNotEmpty() && ignoredByRules(folder, true)) return null
        return local
    }

    @Suppress("TooGenericExceptionCaught")
    private suspend fun downloadRuleFile(
        path: String,
        item: CloudItem,
        local: Path,
    ): Boolean {
        val transfers = guard.ruleFileTransfers
        if (transfers.isPaused) return false
        val previous = RuleFileBefore.of(db.getEntry(path), local)
        try {
            local.parent?.let { Files.createDirectories(it) }
            // Runner holds the rule-file permit so pacing wait holds none.
            val transfer = transfers.runner(path)
            guard.paced(item.size, PacedDirection.DOWNLOAD) { transfer { applyDownload(SyncAction.DownloadContent(path, item)) } }
        } catch (e: CancellationException) {
            throw e
        } catch (e: AuthenticationException) {
            throw e
        } catch (e: Exception) {
            LogPath.warn(log, "ignore rule file {} cannot be downloaded before the plan ({}): its folder waits for it", LogPath.hashed(path), LogPath.atDebug(e.toString()))
            return false
        }
        if (!offLoop { HashVerifier.verify(local, item.hash, provider.hashAlgorithm()) }) {
            // Not the cloud's copy: it is not read as the rules, and what was here before is put back. The plan downloads it again.
            previous.restore(db, path, local)
            LogPath.warn(log, "ignore rule file {} does not match the cloud copy after its download: its folder waits for it", LogPath.hashed(path))
            return false
        }
        LogPath.info(log, "ignore rule file {} downloaded before the plan, so its rules apply in this pass ({} bytes)", LogPath.hashed(path), item.size)
        return true
    }

    private suspend fun gatherStreamingChanges(
        localChanges: Map<String, ChangeState>?,
        // Non-null only when [localChanges] is null: the mirror's scan waits until this pass's listing is
        // published, then runs before the first slice. Null keeps the historical scan-then-gather order.
        scanLocal: (() -> Map<String, ChangeState>)?,
        scope: List<String>,
        downloaded: AtomicInteger,
        uploaded: AtomicInteger,
        transferFailures: AtomicInteger,
        authFailure: java.util.concurrent.atomic.AtomicReference<AuthenticationException?>,
        executedPaths: MutableSet<String>,
        transferSemaphore: kotlinx.coroutines.sync.Semaphore,
    ): Triple<Map<String, CloudItem>, List<SyncAction>, Map<String, ChangeState>> = withContext(Priority.Background) {
        val resolvedLocal = java.util.concurrent.atomic.AtomicReference(localChanges ?: emptyMap())
        val deferUntilListing = localChanges == null
        val retryIncompleteEnumeration =
            db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        // Drop a checkpoint from an incomplete incremental delta before the
        // recovery full listing, whose provider resume marker has different semantics.
        if (retryIncompleteEnumeration && cursorState.lastGatherFull.strict == false) {
            db.getSyncState(StateDatabase.SCAN_IN_PROGRESS_ID)?.let(db::completeScan)
        }
        val storedCursor = if (retryIncompleteEnumeration) null else cursorState.deltaCursor
        val cursor = storedCursor?.ifEmpty { null }
        val isFullSync = cursor == null || provider.deltaIsFullListing
        // Absence sweep defers deletions for rows written after this instant.
        val gatherStartedAt = Instant.now()
        val changes = mutableMapOf<String, CloudItem>()
        val keyToPath = HashMap<String, String>()
        val collisions = HashMap<String, RemoteGather.CollisionRecord>()
        val withdrawals = StreamingWithdrawals()
        val latestOfId = remoteGather.idIndex(changes, keyToPath, collisions, withdrawals::offer)
        remoteGather.loadTwins()
        val buffer = StreamingReconcileBuffer()
        val safeAccumulator = mutableListOf<SyncAction>()
        // Deduplicate identical actions across pages; local-only changes are planned in finalizeStreaming.
        val accumulatedOnce = HashSet<SyncAction>()
        // Claim path before dispatch so repeated pages cannot double-send a transfer (Pass 2 uses executedPaths).
        val sentToExecutor =
            java.util.concurrent.ConcurrentHashMap
                .newKeySet<String>()

        // Fast-bootstrap adopts the cursor with zero enumeration, so fall through to the map-only path.
        val canFastBootstrap =
            fastBootstrap && cursor == null && !retryIncompleteEnumeration &&
                Capability.FastBootstrap in provider.capabilities()
        if (canFastBootstrap) {
            when (val result = provider.deltaFromLatest()) {
                is CapabilityResult.Success -> {
                    val page = result.value
                    for (item in page.items) {
                        val resolved = resolveItemPath(item) ?: continue
                        changes[resolved.path] = resolved
                    }
                    cursorState.adoptBootstrapCursor(page.cursor)
                    // Stale scan offsets index a different result set than cursor=now.
                    db.getSyncState(StateDatabase.SCAN_IN_PROGRESS_ID)?.let { staleScanId ->
                        LogPath.info(log, 
                            "UD-223 fast-bootstrap: invalidating stale scan checkpoint scan={} marker={}",
                            staleScanId,
                            LogPath.atDebug(db.getSyncState(StateDatabase.SCAN_IN_PROGRESS_MARKER)),
                        )
                        db.completeScan(staleScanId)
                    }
                    val stamp = Instant.now().toString()
                    val msg =
                        "UD-223 fast-bootstrap: adopted remote cursor as of $stamp. " +
                            "Items that already exist on the remote will stay invisible until they next mutate. " +
                            "Upload-direction sync is unaffected."
                    log.warn(msg)
                    fastBootstrapActive = true
                    if (deferUntilListing) {
                        publishPassListing(changes, scope)
                        resolvedLocal.set(scanLocal!!.invoke())
                    }
                    return@withContext Triple(changes, emptyList(), resolvedLocal.get())
                }
                is CapabilityResult.Unsupported -> {
                    log.warn(
                        "UD-223 fast-bootstrap requested but provider '{}' does not support it ({}). " +
                            "Falling back to streaming first-sync enumeration.",
                        providerId,
                        result.reason,
                    )
                }
            }
        }

        val onPageProgress: (Int) -> Unit = { itemsSoFar ->
            reporter.onScanProgress("remote", itemsSoFar)
        }

        var allComplete = true
        val unreachable = org.krost.unidrive.engine.GatheredUnreachable()
        val skippedPaths = LinkedHashSet<String>()
        val activeScan = db.getActiveScan(staleThreshold = java.time.Duration.ofHours(SCAN_CHECKPOINT_STALE_HOURS)).also { unreachable.startedAt = remoteGather.listingStartedAt(gatherStartedAt, it) }
        val scanId =
            activeScan?.scanId
                ?: db.beginScan(initialMarker = null)
        val resumedItems: Iterable<CloudItem> =
            if (activeScan != null) db.stagedRowsSnapshot(scanId) else emptyList()
        if (activeScan != null) {
            LogPath.info(log, "Resuming streaming-reconciliation scan id={} marker={}", scanId, LogPath.atDebug(activeScan.marker))
        }
        val scanContext =
            org.krost.unidrive.ScanContext(
                resumeMarker = activeScan?.marker,
                resumedItems = resumedItems,
                persistPage = { items, marker -> db.persistScanPage(scanId, items, marker) },
                scopeRoots = trackScope,
                creatableRoots = remoteGather.creatableScopeRoots(),
                stagedPage = { after, limit -> db.loadStagedPage(scanId, after, limit) },
                backups = backupsNamespace.enabled,
            )

        suspend fun nextPage(c: String?): DeltaPage {
            val page = provider.delta(c, onPageProgress, scanContext)
            log.debug("Delta (streaming): {} items, hasMore={}", page.items.size, page.hasMore)
            if (!page.complete) {
                allComplete = false
            }
            val placed = remoteGather.placeTrashed(page)
            unreachable.add(placed)
            skippedPaths.addAll(page.skippedPaths)
            return placed
        }

        fun persistPendingCursor(cursor: String) {
            cursorState.setPendingCursor(cursor)
            cursorState.setPendingComplete(allComplete)
            cursorState.setSkippedPaths(
                if (allComplete) "" else skippedPaths.take(RemoteGather.SKIPPED_PATHS_KEPT).joinToString("\n"),
            )
        }

        // Bounded 1-page rename-coalescing lookahead channel: backpressure pauses delta().
        data class HeldItem(val resolved: CloudItem, val originalId: String)
        data class PageSlice(
            val slice: Map<String, CloudItem>,
            val ids: List<String>,
            val withdrawn: List<CloudItem>,
        )

        val pageChannel =
            kotlinx.coroutines.channels
                .Channel<PageSlice>(capacity = STREAMING_RECONCILE_CHANNEL_CAPACITY)

        val executorChannel =
            kotlinx.coroutines.channels
                .Channel<SyncAction>(capacity = STREAMING_RECONCILE_CHANNEL_CAPACITY)
        // Populated only when the local scan is deferred until the listing is published.
        val deferredSlices = mutableListOf<PageSlice>()

        try {
            coroutineScope {
                // Dispatch jobs launch into this outer scope so auth failure cancels consumer and producer too.
                val gatherScope = this

                val consumerJob =
                    launch {
                        val movedFolders = HashSet<String>()
                        for (pageSlice in pageChannel) {
                            withdrawals.apply(pageSlice.withdrawn, pageSlice.slice, safeAccumulator, accumulatedOnce, sentToExecutor, buffer) { reconciler.remoteToLocal(it) }
                            if (pageSlice.slice.isEmpty()) continue
                            val pageLocal = resolvedLocal.get()
                            val pageActions =
                                reconciler.resolveSlice(
                                    pageSlice.slice,
                                    pageLocal,
                                    scope,
                                    downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                                    landedRemoteId = buffer,
                                )
                            val safeNow = buffer.classify(pageActions)
                            safeNow.filterTo(safeAccumulator) { accumulatedOnce.add(it) }
                            for (action in db.withoutActionsBelowFiles(streamableNow(safeNow, movedFolders, buffer.taken))) {
                                if ((action is SyncAction.DownloadContent || action is SyncAction.Upload) && syncDirection.applies(action, propagateDeletes)) {
                                    // Defer NEW-local uploads until enumeration completeness is known in finalizeStreaming.
                                    if (action is SyncAction.Upload && pageLocal[action.path] == ChangeState.NEW) continue
                                    // Key downloads by metadata so a fresher version on a later page is not dropped.
                                    val claimKey =
                                        when (action) {
                                            is SyncAction.DownloadContent ->
                                                "${action.path}|${action.remoteItem.hash}|${action.remoteItem.modified}"
                                            else -> action.path
                                        }
                                    if (!sentToExecutor.add(claimKey)) continue
                                    executorChannel.send(action)
                                }
                            }
                            if (pageSlice.ids.isNotEmpty()) {
                                db.markStagedReconciled(scanId, pageSlice.ids)
                            }
                        }
                        executorChannel.close()
                    }

                // Unbounded queue so slow transfers never back-pressure enumeration.
                val workers = BoundedLauncher(gatherScope, perProviderConcurrency, kotlinx.coroutines.channels.Channel.UNLIMITED)
                val executorJob =
                    launch {
                        // Serialize transfers targeting the same path in page order so a later edit wins.
                        val lastJobPerPath = HashMap<String, kotlinx.coroutines.Job>()
                        for (action in executorChannel) {
                            val prior = lastJobPerPath[action.path]
                            when (action) {
                                is SyncAction.DownloadContent, is SyncAction.Upload ->
                                    lastJobPerPath[action.path] =
                                        workers.launch {
                                            prior?.join()
                                            withdrawals.run(action) {
                                                dispatchStreamingTransfer(
                                                    action = action,
                                                    succeeded = if (action is SyncAction.Upload) uploaded else downloaded,
                                                    transferFailures = transferFailures,
                                                    authFailure = authFailure,
                                                    executedPaths = executedPaths,
                                                    gatherScope = gatherScope,
                                                    transferSemaphore = transferSemaphore,
                                                )
                                            }
                                        }
                                else -> Unit // defensive: classify() surfaces only Download/Upload; a future variant must not crash
                            }
                        }
                    }
                // However the executor ends, no more items come: the workers finish what is queued and end.
                executorJob.invokeOnCompletion { workers.close() }

                // Producer: page-fetch loop with 1-page rename-coalescing lookahead.
                launch {
                    var heldItems: MutableMap<String, HeldItem>? = null

                    suspend fun flushHeld() {
                        val held = heldItems ?: LinkedHashMap()
                        heldItems = null
                        if (held.isEmpty() && !withdrawals.hasPending()) return
                        val slice = LinkedHashMap<String, CloudItem>()
                        val ids = mutableListOf<String>()
                        for ((_, item) in held) {
                            ids.add(item.originalId)
                            // Refuse lone-surrogate cloud names before reconciliation; keep id in unreachable so it is not reaped.
                            val surrogateIssue = loneSurrogatePathIssue(item.resolved.path)
                            if (surrogateIssue != null) {
                                unreachable.ids.add(item.originalId)
                                if (loneSurrogateWarned.add(item.resolved.path)) LogPath.warn(log, "Skipping cloud item {}: {}", LogPath.hashed(item.resolved.path), LogPath.atDebug(surrogateIssue))
                                continue
                            }
                            val winner = latestOfId.admitLatest(item.resolved)
                            if (winner.id == item.resolved.id && !remoteGather.isKeptTwin(item.resolved)) {
                                slice[winner.path] = winner
                            }
                        }
                        reporter.onScanProgress("remote", changes.size)
                        val page = PageSlice(slice, ids, withdrawals.take())
                        if (deferUntilListing) deferredSlices.add(page) else pageChannel.send(page)
                    }

                    suspend fun ingestPage(page: DeltaPage) {
                        persistPendingCursor(page.cursor)

                        // Key by remote id, or path when id is empty (e.g. Dropbox tombstones).
                        val newItems = LinkedHashMap<String, HeldItem>()
                        for (item in page.items) {
                            val resolved = resolveItemPath(item) ?: run { latestOfId.unplacedTombstone(item, heldItems, newItems); continue }
                            newItems[resolved.id.ifEmpty { resolved.path }] = HeldItem(resolved, resolved.id)
                        }

                        // Later page's path wins for matching non-empty ids.
                        val held = heldItems
                        if (held != null) {
                            for ((id, item) in newItems) {
                                val priorHeld = held[id]?.takeIf { item.originalId.isNotEmpty() } ?: continue
                                held[id] =
                                    HeldItem(
                                        resolved =
                                            priorHeld.resolved.copy(
                                                path = item.resolved.path,
                                                name = item.resolved.name,
                                            ),
                                        originalId = priorHeld.originalId,
                                    )
                            }
                        }

                        // Release the held page for reconciliation (now with any
                        // merged paths applied) and replace it with the new page.
                        flushHeld()
                        heldItems = newItems
                    }

                    try {
                        var page = nextPage(cursor)
                        ingestPage(page)
                        while (page.hasMore) {
                            page = nextPage(page.cursor)
                            ingestPage(page)
                        }
                        // Final flush of whatever's still held after the last page.
                        flushHeld()
                        if (deferUntilListing) {
                            publishPassListing(changes, scope)
                            resolvedLocal.set(scanLocal!!.invoke())
                            for (page in deferredSlices) pageChannel.send(page)
                        }
                    } finally {
                        pageChannel.close()
                    }
                }

                consumerJob.join()
                // Explicit although scope-exit waits too: the consumer closed executorChannel, so the executor drains and exits.
                executorJob.join()
            }
        } catch (e: CancellationException) {
            // An AuthenticationException in the executor cancelled the scope: surface
            // the latched failure, not the cancellation — the shape Pass 2 has below.
            if (authFailure.get() == null) throw e
        }
        authFailure.get()?.let { throw it }
        withdrawals.removeFinished(buffer, executedPaths, { db.getEntry(it) != null }) { Files.deleteIfExists(placeholder.resolveLocal(it)) }
        withdrawals.repeatBelowTaken(buffer.taken.keys, executedPaths, ::dropStreamedCopy)

        if (allComplete) {
            db.completeScan(scanId)
        }

        // Re-keyed twins need any plan created under the old key dropped and re-resolved.
        val keyedBefore = HashMap(changes)
        remoteGather.placeTwins(changes, collisions, isFullSync)
        val rekeyed = changes.filter { (key, item) -> keyedBefore[key]?.id != item.id || remoteGather.isKeptTwin(item) }
        if (rekeyed.isNotEmpty()) {
            dropPlansOfRekeyed(safeAccumulator, keyedBefore, changes, { reconciler.remoteToLocal(it) }, buffer, executedPaths) { path, id -> (db.getEntry(path)?.remoteId == id).also { if (it) dropStreamedCopy(path) } }
            val rekeyedActions =
                reconciler.resolveSlice(
                    rekeyed,
                    resolvedLocal.get().filterKeys { it in rekeyed },
                    scope,
                    downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                )
            safeAccumulator.addAll(buffer.classify(rekeyedActions))
        }

        // Report suppressed twins before the absence sweep so their ids are excluded from reaping.
        val collisionLoserIds = reportGatheredCollisions(collisions, dryRun = false).also { unreachable.twins = it }

        val listedKeys = HashSet(changes.keys)
        if (isFullSync && allComplete) {
            detectMissingAfterFullSync(changes, collisionLoserIds, remoteGather.listingStartedAt(gatherStartedAt, activeScan), unreachable.held)
        } else if (isFullSync) {
            val msg =
                "UD-360: at least one delta page returned complete=false; " +
                    "skipping detectMissingAfterFullSync to avoid spurious del-local actions. " +
                    "The missing inventory will be picked up on the next sync run."
            log.warn(msg)
            reporter.onWarning(msg)
        }
        remoteGather.recordUnreachable(unreachable, isFullSync)
        remoteGather.expandReplacedFolders(db, changes)
        // Plan absence-sweep tombstones here since no listing page carried them.
        val sweepTombstones = changes.filterKeys { it !in listedKeys }
        if (sweepTombstones.isNotEmpty()) {
            val sweepLocalPaths =
                sweepTombstones.values.mapNotNullTo(HashSet()) { db.getEntryByRemoteId(it.id)?.path }
            val sweepActions =
                reconciler.resolveSlice(
                    sweepTombstones,
                    resolvedLocal.get().filterKeys { it in sweepLocalPaths },
                    scope,
                    downloadOnly = syncDirection == SyncDirection.DOWNLOAD,
                )
            safeAccumulator.addAll(buffer.classify(sweepActions))
        }
        // Record the gather's full-enumeration verdict.
        cursorState.setLastGatherFull(isFullSync)
        if (!allComplete) {
            db.setSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY, "true")
        }

        val deferred = buffer.drainDeferred()
        Triple(changes, safeAccumulator + deferred, resolvedLocal.get())
    }

    private fun dropStreamedCopy(path: String) {
        val row = db.getEntry(path) ?: return
        val local = placeholder.resolveLocal(path)
        if (!editedSinceScan(local, row)) withEchoSuppression(path) { Files.deleteIfExists(local) }
        db.deleteEntry(path)
    }

    private suspend fun keepFileWhereFolderGoes(
        action: SyncAction.CreatePlaceholder,
        localPath: Path,
    ) {
        if (action.remoteItem.isFolder && Files.isRegularFile(localPath)) keepAppearedFileAside(action.path, localPath, "is a folder in the cloud now")
    }

    private val foldersNamed = HashSet<String>()

    private fun waitsForFolder(
        path: String,
        localPath: Path,
    ): Boolean {
        val warning = db.folderInTheWay(path, localPath) ?: return false
        if (foldersNamed.add(warning)) reporter.onWarning(warning)
        return true
    }

    internal suspend fun applyCreatePlaceholder(
        action: SyncAction.CreatePlaceholder,
        // Cloud won the conflict, so local bytes are not the remote's even if sizes match.
        localBytesLost: Boolean = false,
        // (mtime, size) backed up to conflict log; only later edits are kept aside.
        lostBytesBackedUp: Pair<Long, Long>? = null,
    ) {
        // Quarantine names the local filesystem cannot represent instead of retrying forever.
        localNameIssue(action.path)?.let { issue ->
            LogPath.warn(log, "Cannot represent '{}' on the local filesystem ({}) — quarantining row", LogPath.hashed(action.path), LogPath.atDebug(issue))
            reporter.onWarning("Permanent failure: ${action.path} - cannot represent on the local filesystem: $issue")
            val remoteId = action.remoteItem.id
            if (remoteId.isNotEmpty()) {
                db.setDownloadQuarantine(remoteId, Instant.now())
            }
            return
        }
        if (quarantineForCloudName(action.path, action.remoteItem.id)) return
        val item = action.remoteItem
        val localPath = placeholder.resolveLocal(action.path)
        val sizeMatch = !item.isFolder && Files.isRegularFile(localPath) && Files.size(localPath) == item.size
        val hasRealContent = sizeMatch && !localBytesLost && !placeholder.isSparse(localPath, item.size)
        val shouldDownload = !item.isFolder && item.size > 0 && !hasRealContent
        var downloadReceipt: DownloadReceipt? = null
        var downloadedHash: String? = null
        // Keep unvouched or edited local bytes aside as a conflict-local copy before replacing.
        val replacesLocal = !item.isFolder && (shouldDownload || !sizeMatch)
        val keepNow = replacesLocal && lostBytesBackedUp == null && differsFromSyncedState(action.path, localPath, item)
        if (keepNow && !shouldDownload) {
            keepAppearedFileAside(action.path, localPath, "was not in its synced state when its empty cloud file was placed")
        }
        var keptLocalEdit: String? = null
        val placementGuard = if (shouldDownload) placementGuard(action.path, localPath, keepNow, lostBytesBackedUp) else null
        val before = if (shouldDownload) db.getEntry(action.path) else null

        keepFileWhereFolderGoes(action, localPath)
        withEchoSuppression(action.path) {
            if (item.isFolder) {
                placeholder.createFolder(action.path, item.modified)
            } else if (shouldDownload) {
                // No stub first: a failed download leaving a stub would read as a local edit.
                placeholder.prepareParent(action.path)
            } else if (!sizeMatch) {
                placeholder.createPlaceholder(action.path, item.size, item.modified)
            }

            if (shouldDownload) {
                try {
                    // Prefer id-based download; remote source uses provider's spelling, local dest uses action.path.
                    val (receipt, keptAtPlacement) =
                        downloadByIdOrPathWithHash(item, remoteGather.cloudPathOf(item), localPath, item.modified?.toEpochMilli(), placementGuard, before?.uploadDigest)
                    downloadReceipt = receipt
                    keptLocalEdit = keptAtPlacement
                    downloadedHash = stagedLocalHash(localPath, receipt)
                    if (!receipt.mtimeAppliedBeforePlacement) placeholder.restoreMtime(action.path, item.modified)
                } catch (e: Exception) {
                    markWaitingForContent(action.path, item)
                    throw e
                }
            }
        }

        val isHydrated = hasRealContent || item.size == 0L || shouldDownload
        val entry = entryFromCloudItem(item, action.path, isHydrated)
        if (shouldDownload) {
            transferRows.upsertEntry(withDownloadedHash(entry, checkNotNull(downloadReceipt), downloadedHash, before)) { db.recordHydrationPlacement(action.path, PLACED_BY_SYNC) }
        } else {
            db.upsertEntry(entry)
        }
        if (item.isFolder) plannedMoves.landed(action.path)
        keptLocalEdit?.takeIf { syncDirection != SyncDirection.DOWNLOAD }?.let { uploadKeptLocalEdit(it, item.path.substringBeforeLast('/')) }
    }

    private suspend fun applyUpdatePlaceholder(action: SyncAction.UpdatePlaceholder) {
        val item = action.remoteItem
        if (action.wasHydrated && !item.isFolder) {
            val localPath = placeholder.resolveLocal(action.path)
            keepLocalEditAsideIfEditedSinceScan(action.path, localPath) ?: keepUnbaselinedFileAside(action.path, localPath, item)
        }
        if (versionManager != null && action.wasHydrated && !item.isFolder) snapshotVersion(action.path, placeholder.resolveLocal(action.path))
        var downloadReceipt: DownloadReceipt? = null
        var downloadedHash: String? = null
        val before = db.getEntry(action.path)
        withEchoSuppression(action.path) {
            if (action.wasHydrated && !item.isFolder) {
                try {
                    val localPath = placeholder.resolveLocal(action.path)
                    val receipt = downloadByIdOrPathWithHash(item, remoteGather.cloudPathOf(item), localPath, item.modified?.toEpochMilli(), uploadDigest = before?.uploadDigest).first
                    downloadReceipt = receipt
                    downloadedHash = stagedLocalHash(localPath, receipt)
                    if (!receipt.mtimeAppliedBeforePlacement) placeholder.restoreMtime(action.path, item.modified)
                } catch (e: Exception) {
                    restoreToPlaceholder(action.path, item)
                    throw e
                }
            } else if (!item.isFolder) {
                placeholder.updatePlaceholderMetadata(action.path, item.size, item.modified)
            }
        }

        val entry = entryFromCloudItem(item, action.path, action.wasHydrated)
        if (action.wasHydrated && !item.isFolder) {
            transferRows.upsertEntry(withDownloadedHash(entry, checkNotNull(downloadReceipt), downloadedHash, before)) { db.recordHydrationPlacement(action.path, PLACED_BY_SYNC) }
        } else {
            db.upsertEntry(entry)
        }
    }

    // Metadata-only remote change; keeps pin, hydration, and quarantine marks.
    internal fun applyTouchMetadata(action: SyncAction.TouchMetadata) {
        val item = action.remoteItem
        val row = db.getEntry(action.path) ?: return
        val localPath = placeholder.resolveLocal(action.path)
        // Skip if edited since scan so a same-size rewrite is not masked by the mtime reset.
        if (!Files.isRegularFile(localPath) || editedSinceScan(localPath, row)) return
        placeholder.restoreMtime(action.path, item.modified)
        db.upsertEntry(
            row.copy(
                remoteId = item.id,
                remoteHash = item.hash,
                remoteVersion = item.version,
                remoteContentId = item.contentId ?: row.remoteContentId,
                storedObject = item.storedObject ?: row.storedObject,
                remoteSize = item.size,
                remoteModified = item.modified,
                localMtime = item.modified?.toEpochMilli() ?: row.localMtime,
            ),
            keepMarks = true,
        )
    }

    internal suspend fun downloadByIdOrPath(
        item: CloudItem,
        remotePath: String,
        destination: java.nio.file.Path,
    ): Long = Transfers.downloadByIdOrPath(provider, item, remotePath, destination)

    private suspend fun downloadByIdOrPathWithHash(
        item: CloudItem,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
        guard: PreTransferGuard? = null,
        uploadDigest: UploadDigest? = null,
    ): Pair<DownloadReceipt, String?> {
        // Stage and verify before replacing the local copy.
        Files.createDirectories(destination.parent)
        val staging = destination.resolveSibling(stagingSiblingName(destination.fileName.toString(), ".mirror${org.krost.unidrive.FrozenNames.STAGING_SUFFIX}"))
        try {
            val receipt = Transfers.downloadByIdOrPathWithHash(provider, item, remotePath, staging, targetMtimeMillis, fileTally, downloadEventRetries)
            requireCompleteDownload(remotePath, item, receipt)
            Transfers.uploadDigestRefusal(remotePath, uploadDigest, Transfers.readVersionKey(item, receipt), receipt, provider.hashAlgorithm())?.let { throw it }
            // Keep any file that appeared or changed mid-transfer aside before replacing destination.
            val keptMidTransfer =
                guard?.let { checked ->
                    if (checked.absent) {
                        keepAppearedFileAside(checked.path, destination)
                    } else {
                        keepLocalEditAsideIfEditedSinceScan(
                            checked.path,
                            destination,
                            baselineMtime = checked.stats?.first,
                            baselineSize = checked.stats?.second,
                        )
                    }
                }
            Files.move(staging, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
            return receipt to keptMidTransfer
        } finally {
            // Report partial bytes written on failure/cancel so pacing reservations are not refunded whole.
            reportStagedBytesCrossed(staging)
            Files.deleteIfExists(staging)
        }
    }

    private suspend fun reportStagedBytesCrossed(staging: Path) {
        val meter = currentTransferMeter() ?: return
        val staged =
            try {
                Files.size(staging)
            } catch (_: java.io.IOException) {
                return
            }
        if (staged > 0) meter.movedTotal(staged)
    }

    internal suspend fun applyDownload(action: SyncAction.DownloadContent) {
        log.debug("Download: {} ({} bytes)", action.path, action.remoteItem.size)
        localNameIssue(action.path)?.let { issue ->
            throw UnsupportedRemoteObjectDownloadException(
                "cannot represent '${action.path}' on the local filesystem: $issue",
                reason = "its name cannot exist in the local file system",
            )
        }
        // Return instead of throwing so handlePermanentDownloadFailure cannot materialise a forbidden placeholder name.
        if (quarantineForCloudName(action.path, action.remoteItem.id)) return
        val localPath = placeholder.resolveLocal(action.path)
        if (waitsForFolder(action.path, localPath)) return
        // Move aside local edits or unbaselined files before replacing with remote bytes.
        val keptLocalEdit =
            keepLocalEditAsideIfEditedSinceScan(action.path, localPath) ?: keepUnbaselinedFileAside(action.path, localPath, action.remoteItem)
        val preTransferStats = statBeforeUpload(localPath)
        val preTransferGuard =
            PreTransferGuard(
                action.path,
                preTransferStats,
                absent = preTransferStats == null && !Files.exists(localPath, java.nio.file.LinkOption.NOFOLLOW_LINKS),
            )
        snapshotVersion(action.path, localPath)
        val before = db.getEntry(action.path)
        val prevHash = before?.remoteHash
        try {
            var downloadReceipt: DownloadReceipt? = null
            var downloadedHash: String? = null
            var keptMidTransfer: String? = null
            withEchoSuppression(action.path) {
                val (receipt, midTransferEdit) = downloadByIdOrPathWithHash(
                    action.remoteItem,
                    remoteGather.cloudPathOf(action.remoteItem),
                    localPath,
                    action.remoteItem.modified?.toEpochMilli(),
                    guard = preTransferGuard,
                    uploadDigest = before?.uploadDigest,
                )
                downloadReceipt = receipt
                currentTransferMeter()?.movedTotal(receipt.bytesWritten)
                downloadedHash = stagedLocalHash(localPath, receipt)
                keptMidTransfer = midTransferEdit
                if (!receipt.mtimeAppliedBeforePlacement) placeholder.restoreMtime(action.path, action.remoteItem.modified)
            }

            if (verifyIntegrity) {
                val verified =
                    offLoop { HashVerifier.verify(localPath, action.remoteItem.hash, algorithm = provider.hashAlgorithm()) }
                if (!verified) {
                    reporter.onWarning("Integrity check failed: ${action.path}")
                }
            }

            val entry = entryFromCloudItem(action.remoteItem, action.path, isHydrated = true)
            transferRows.upsertEntry(withDownloadedHash(entry, checkNotNull(downloadReceipt), downloadedHash, before)) { db.recordHydrationPlacement(action.path, PLACED_BY_SYNC) }
            if (db.pendingLocalMarkAt(action.path)?.let { PendingLocal.moveFrom(it) } != null) plannedMoves.landed(action.path)
            auditLog?.emit(
                action = "Download",
                path = action.path,
                size = action.remoteItem.size,
                oldHash = prevHash,
                newHash = action.remoteItem.hash,
                result = "success",
            )
            // Upload kept edits in this pass because the plan predated them.
            if (syncDirection != SyncDirection.DOWNLOAD) {
                listOfNotNull(keptLocalEdit, keptMidTransfer).forEach { kept ->
                    uploadKeptLocalEdit(kept, action.remoteItem.path.substringBeforeLast('/'))
                }
            }
        } catch (e: Exception) {
            auditLog?.emit(
                action = "Download",
                path = action.path,
                size = action.remoteItem.size,
                oldHash = prevHash,
                result = "failed:${e.javaClass.simpleName}: ${e.message}",
            )
            throw e
        }
    }

    // Best-effort upload of a conflict-local copy; cancellation and auth failures propagate.
    private suspend fun uploadKeptLocalEdit(
        keptLocalEdit: String,
        canonicalRemoteParent: String,
    ) {
        val canonicalCopy = canonicalRemoteParent + "/" + keptLocalEdit.substringAfterLast('/')
        val copyTarget = if (canonicalCopy != keptLocalEdit) canonicalCopy else null
        val upload = SyncAction.Upload(keptLocalEdit, remoteTarget = copyTarget)
        if (db.withoutActionsBelowFiles(listOf(upload)).isEmpty()) return
        try {
            applyUpload(upload, resolveRefusal = false)
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: AuthenticationException) {
            throw e
        } catch (e: Exception) {
            LogPath.warn(log, "Conflict copy {} was kept locally but not uploaded yet: {}: {}", LogPath.hashed(keptLocalEdit), e.nameAndStatus(), LogPath.atDebug(e.message))
        }
    }

    // Moves localPath aside if its stats differ from the baseline; returns the copy's path or null.
    private suspend fun keepLocalEditAsideIfEditedSinceScan(
        path: String,
        localPath: Path,
        plannedFor: String = "download",
        remoteState: ChangeState = ChangeState.MODIFIED,
        baselineMtime: Long? = null,
        baselineSize: Long? = null,
        copyBeside: String = path,
    ): String? {
        if (!Files.isRegularFile(localPath)) return null
        val row = db.getEntry(path) ?: return null
        if (!editedSinceScan(localPath, row, baselineMtime, baselineSize)) return null
        return keepAppearedFileAside(copyBeside, localPath, "was edited after the scan planned its $plannedFor", remoteState)
    }

    private suspend fun differsFromSyncedState(
        path: String,
        localPath: Path,
        remote: CloudItem,
    ): Boolean =
        holdsUnvouchedBytes(localPath, db.getEntry(path), remote.size) {
            offLoop { HashVerifier.compare(localPath, remote.hash, provider.hashAlgorithm()) }
        }

    private suspend fun keepUnbaselinedFileAside(
        path: String,
        localPath: Path,
        remote: CloudItem,
    ): String? =
        if (isLocalFileWithoutBaseline(db.getEntry(path), localPath, remote.size) {
                offLoop { HashVerifier.compare(localPath, remote.hash, provider.hashAlgorithm()) }
            }
        ) {
            keepAppearedFileAside(path, localPath, "already existed locally when its download started")
        } else {
            null
        }

    private suspend fun keepAppearedFileAside(
        path: String,
        localPath: Path,
        circumstance: String = "appeared during the download that was cleared for its empty destination",
        remoteState: ChangeState = ChangeState.MODIFIED,
    ): String? {
        val conflictPath =
            placeholder.keepAsideAsConflictCopy(path, localPath, db, conflictLog, conflictClock, remoteState) { copy, move -> withEchoSuppression(copy, move) }
                ?: return null
        reporter.onWarning("Conflict: $path $circumstance; the file is kept as $conflictPath")
        return conflictPath
    }

    private suspend fun applyUpload(
        action: SyncAction.Upload,
        // Cloud version this write replaces when not the row's own (e.g. last-writer-wins loser).
        replaces: CloudItem? = null,
        // A refused write is resolved once; follow-up writes do not recurse.
        resolveRefusal: Boolean = true,
    ) {
        val localPath = placeholder.resolveLocal(action.path)
        val remotePath = action.remoteTarget ?: action.path
        val sizeForLog = if (Files.isRegularFile(localPath)) Files.size(localPath) else -1L
        log.debug("Upload: {} -> {} ({} bytes)", action.path, remotePath, sizeForLog)
        val row = db.getEntry(action.path)
        val prevHash = row?.remoteHash
        // Guard modifies with the version the row (or replaces) records so concurrent remote edits are refused.
        val ifMatch = if (action.remoteId == null) null else writeGuard(replaces, row)
        val sent = statBeforeUpload(localPath)
        val uploadStartNs = System.nanoTime()
        val remoteTag = if (remotePath != action.path) listOf("remote" to remotePath) else emptyList()
        FileEvents.event(
            FileEvents.Phase.UPLOAD_START,
            action.path,
            bytes = sizeForLog.takeIf { it >= 0 },
            retries = fileTally.attemptsFailed(action.path),
            tally = fileTally,
            extra = remoteTag,
        )

        fun auditFailureEntry(e: Exception) =
            auditLog?.emit(
                action = "Upload",
                path = action.path,
                size = if (sizeForLog >= 0) sizeForLog else null,
                oldHash = prevHash,
                result = "failed:${e.javaClass.simpleName}: ${e.message}",
            )

        fun auditFailure(e: Exception) {
            fileTally.noteFailure(action.path)
            FileEvents.event(
                FileEvents.Phase.UPLOAD_FAILED,
                action.path,
                bytes = sizeForLog.takeIf { it >= 0 },
                ms = (System.nanoTime() - uploadStartNs) / 1_000_000,
                retries = fileTally.attemptsFailed(action.path),
                tally = fileTally,
                extra = listOf("error" to e.javaClass.simpleName),
            )
            auditFailureEntry(e)
        }
        var traceStep = 0L
        val meter = currentTransferMeter()
        val result =
            try {
                provider.upload(localPath, remotePath, existingRemoteId = action.remoteId, ifMatchETag = ifMatch) { transferred, total ->
                    meter?.movedTotal(transferred)
                    reporter.onTransferProgress(action.path, transferred, total)
                    if (FileEvents.traceEnabled() && (transferred / FILE_TRACE_STEP_BYTES > traceStep || transferred >= total)) {
                        traceStep = transferred / FILE_TRACE_STEP_BYTES
                        FileEvents.trace(FileEvents.Phase.UPLOAD_PROGRESS, action.path, transferred, listOf("total" to total))
                    }
                }
            } catch (e: RemoteConflictException) {
                auditFailure(e)
                if (!resolveRefusal) throw e
                resolveRefusedUpload(action, remotePath, localPath, e)
                return
            } catch (e: Exception) {
                auditFailure(e)
                throw e
            }
        // A provider that reports no progress is charged once, for the file it has sent.
        if (sizeForLog > 0) meter?.movedTotal(sizeForLog)
        FileEvents.event(
            FileEvents.Phase.UPLOAD_DONE,
            action.path,
            bytes = sizeForLog.takeIf { it >= 0 },
            ms = (System.nanoTime() - uploadStartNs) / 1_000_000,
            retries = fileTally.attemptsFailed(action.path),
            tally = fileTally,
            extra = remoteTag,
        )
        fileTally.noteSuccess(action.path)
        // Mark by remote path so an eventually-consistent delta feed does not reap the fresh upload.
        markRecentlyUploaded(remotePath)
        // Record pre-upload stats so an edit made in flight stays visible to the next scan.
        val afterUpload = statBeforeUpload(localPath)
        if (afterUpload != null && sent != null && afterUpload != sent) {
            log.debug(
                "Upload: {} changed while it was being uploaded; keeping the pre-upload watermark so the next scan re-plans it",
                action.path,
            )
        }
        val mtime = sent?.first ?: afterUpload?.first ?: Files.getLastModifiedTime(localPath).toMillis()
        val size = sent?.second ?: afterUpload?.second ?: Files.size(localPath)
        transferRows.upsertEntry(
            row?.takeIf { result.keptBoth && action.remoteId != null }?.let { keptBesideCopy(action.path, it, result, mtime, size) }
                ?: uploadedEntry(action, result, mtime, size).let { withSentHash(it, localPath, sent, result.sentSha256) },
        ) { db.noteHydrationAccesses(mapOf(action.path to System.currentTimeMillis())).also { db.clearDeleteMark(action.path) } }
        FileEvents.event(
            FileEvents.Phase.UPLOAD_CONFIRMED,
            action.path,
            bytes = result.size,
            tally = fileTally,
            extra = listOf("kept_both" to result.keptBoth),
        )
        auditLog?.emit(
            action = "Upload",
            path = action.path,
            size = size,
            oldHash = prevHash,
            newHash = result.hash,
            result = "success",
        )
    }

    private fun writeGuard(
        replaces: CloudItem?,
        row: SyncEntry?,
    ): String? =
        if (replaces != null && (replaces.version != null || replaces.hash != null)) {
            replaces.version ?: replaces.hash?.takeUnless { provider.reportsItemVersions }
        } else {
            row?.ifMatchFor(row.writeToken, provider.reportsItemVersions)
        }

    private fun uploadedEntry(
        action: SyncAction.Upload,
        result: CloudItem,
        mtime: Long,
        size: Long,
    ) = SyncEntry(
        path = action.path,
        // Persist canonical remote path so aliased rows match future deltas.
        remotePath = action.remoteTarget,
        remoteId = result.id,
        remoteHash = result.hash,
        remoteVersion = result.version,
        remoteSize = result.size,
        remoteModified = result.modified,
        localMtime = mtime,
        localSize = size,
        isFolder = false,
        isPinned = false,
        isHydrated = true,
        lastSynced = Instant.now(),
        storedObject = result.storedObject,
    )

    // Keep the row's prior remote identity when the provider kept both copies, so the next pass fetches the newer version.
    private fun keptBesideCopy(
        path: String,
        row: SyncEntry,
        result: CloudItem,
        mtime: Long,
        size: Long,
    ): SyncEntry {
        LogPath.warn(log, "Upload of {} refused: the cloud item changed since the plan; the provider kept both as {}", LogPath.hashed(path), LogPath.hashed(result.path))
        return row.copy(localMtime = mtime, localSize = size, localHash = null, lastSynced = Instant.now())
    }

    // Resolves a refused guarded write by adopting matching bytes or falling back to keep-both.
    private suspend fun resolveRefusedUpload(
        action: SyncAction.Upload,
        remotePath: String,
        localPath: Path,
        refusal: RemoteConflictException,
    ) {
        val current = currentItemOrNull(remotePath)
        if (current == null || current.isFolder || current.deleted) throw refusal
        if (holdsLocalBytes(current, localPath)) {
            LogPath.info(log, "Upload of {} refused: the cloud holds the same bytes already; adopted", LogPath.hashed(action.path))
            applyCreatePlaceholder(SyncAction.CreatePlaceholder(action.path, current, shouldHydrate = false))
            return
        }
        LogPath.warn(log, "Upload of {} refused: the cloud item changed since the plan; keeping both", LogPath.hashed(action.path))
        val localState = if (action.remoteId == null) ChangeState.NEW else ChangeState.MODIFIED
        applyConflict(
            SyncAction.Conflict(action.path, localState, ChangeState.MODIFIED, current, conflictPolicyFor(conflictOverrides, action.path, conflictPolicy)),
        )
    }

    private suspend fun currentItemOrNull(remotePath: String): CloudItem? =
        try {
            provider.getMetadata(remotePath)
        } catch (e: CancellationException) {
            throw e
        } catch (e: AuthenticationException) {
            throw e
        } catch (e: Exception) {
            log.debug("The item at {} cannot be looked up: {}", remotePath, e.message)
            null
        }

    private suspend fun holdsLocalBytes(
        item: CloudItem,
        localPath: Path,
    ): Boolean =
        try {
            offLoop { HashVerifier.matches(localPath, item.hash, provider.hashAlgorithm()) } ||
                provider.contentMatchesLocal(item.id, item.path, localPath)?.same == true
        } catch (e: CancellationException) {
            throw e
        } catch (e: AuthenticationException) {
            throw e
        } catch (e: Exception) {
            log.debug("Content of {} could not be compared: {}", item.path, e.message)
            false
        }

    private suspend fun applyMoveRemote(action: SyncAction.MoveRemote) {
        val oldEntry = db.getEntry(action.fromPath)
        recordMoveRemote(action, oldEntry, moveInCloud(action, oldEntry))
    }

    private suspend fun moveInCloud(
        action: SyncAction.MoveRemote,
        oldEntry: SyncEntry?,
    ): CloudItem {
        val remoteFrom = oldEntry?.remotePath ?: action.fromPath
        val remoteTo = action.remoteTarget ?: action.path
        log.debug("Move: {} -> {} (remote {} -> {})", action.fromPath, action.path, remoteFrom, remoteTo)
        return try {
            provider.moveById(action.remoteId, remoteFrom, remoteTo, oldEntry?.moveToken)
        } catch (e: Exception) {
            (e as? org.krost.unidrive.NameRefusedException)?.let { db.markNameBlocked(action.fromPath, it.reason, it.sibling) }
            auditLog?.emit(action = "Move", path = action.path, fromPath = action.fromPath, result = "failed:${e.javaClass.simpleName}: ${e.message}")
            throw e
        }
    }

    private fun recordMoveRemote(
        action: SyncAction.MoveRemote,
        oldEntry: SyncEntry?,
        result: CloudItem,
    ) {
        val isFolder = oldEntry?.isFolder ?: false
        val localPath = placeholder.resolveLocal(action.path)
        val mtime = if (Files.exists(localPath)) Files.getLastModifiedTime(localPath).toMillis() else 0L
        val size =
            if (isFolder) {
                0L
            } else if (Files.exists(localPath)) {
                Files.size(localPath)
            } else {
                oldEntry?.remoteSize ?: 0L
            }
        // Keep the source baseline so a file paired with the wrong delete is uploaded on the next scan.
        val baseline = oldEntry?.takeIf { !isFolder }
        db.deleteEntry(action.fromPath)
        // renamePrefix() must run before upsert because it clears colliding rows at the destination prefix.
        if (isFolder) {
            db.renamePrefix(action.fromPath, action.path)
        }
        db.upsertEntry(
            SyncEntry(
                path = action.path,
                remotePath = action.remoteTarget,
                remoteId = result.id,
                remoteHash = result.hash,
                remoteVersion = result.version,
                remoteSize = oldEntry?.remoteSize ?: result.size,
                remoteModified = result.modified,
                localMtime = baseline?.localMtime ?: mtime,
                localSize = baseline?.localSize ?: size,
                isFolder = isFolder,
                isPinned = false,
                isHydrated = oldEntry?.isHydrated ?: true,
                lastSynced = Instant.now(),
                localHash = oldEntry?.localHash,
            ),
        )
        auditLog?.emit(
            action = "Move",
            path = action.path,
            fromPath = action.fromPath,
            oldHash = oldEntry?.remoteHash,
            newHash = result.hash,
            result = "success",
        )
    }

    private fun applyMoveLocal(action: SyncAction.MoveLocal) {
        if (plannedMoves.keeps(action.path)) return
        localMoves.problems[action.remoteItem.id]?.let { throw it }
        val newLocal = placeholder.resolveLocal(action.path)
        if (org.krost.unidrive.engine.PlacedNamespace.isRootId(action.remoteItem.id)) {
            moveNamespaceRoot(action, newLocal)
        } else if (!Files.exists(newLocal, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            withEchoSuppression(action.path) {
                Files.createDirectories(newLocal.parent)
                if (action.remoteItem.isFolder) {
                    Files.createDirectories(newLocal)
                } else {
                    placeholder.createPlaceholder(action.path, action.remoteItem.size, action.remoteItem.modified)
                }
            }
            db.upsertEntry(entryFromCloudItem(action.remoteItem, action.path, isHydrated = false))
            db.clearPendingLocal(action.path)
        }
        if (guard.isReadOnlyPath(action.path)) pruneUntrackedShell(action.fromPath)
        // A remote rename into a name the provider's clients refuse is marked again, so it is reported on this pass and not on a later delivery.
        provider.existingNameIssue(action.path)?.let { db.markNameBlocked(action.path, it, null) }
    }

    // A namespace root (the trash's, the backups') moved aside: the merge moved its rows, all of them, and what is at its
    // old place now is the live folder that took its name.
    private fun moveNamespaceRoot(
        action: SyncAction.MoveLocal,
        newLocal: Path,
    ) {
        val oldLocal = placeholder.resolveLocal(action.fromPath)
        withEchoSuppression(action.fromPath) {
            withEchoSuppression(action.path) {
                Files.createDirectories(newLocal.parent)
                if (Files.exists(oldLocal)) moveKeepingOccupant(action.path, oldLocal, newLocal) else Files.createDirectories(newLocal)
            }
            if (db.getEntry(action.fromPath)?.isFolder == true && !Files.exists(oldLocal)) Files.createDirectories(oldLocal)
        }
        db.clearPendingLocal(action.path)
    }

    // Moves oldLocal to newLocal without overwriting an existing file; non-empty folders cannot be replaced.
    private fun moveKeepingOccupant(
        path: String,
        oldLocal: Path,
        newLocal: Path,
    ): Boolean {
        val noFollow = java.nio.file.LinkOption.NOFOLLOW_LINKS
        val occupied =
            Files.exists(newLocal, noFollow) &&
                !Files.isDirectory(newLocal, noFollow) &&
                !runCatching { Files.isSameFile(oldLocal, newLocal) }.getOrDefault(false)
        if (occupied) keepOccupantAside(path, newLocal)
        placeholder.moveLocal(oldLocal, newLocal, replaceExisting = Files.isDirectory(newLocal, noFollow))
        return occupied
    }

    private fun keepOccupantAside(
        path: String,
        occupant: Path,
    ) {
        val copyPath =
            keepBothCopyPath(path, conflictStamp()) { candidate ->
                Files.exists(placeholder.resolveLocal(candidate), java.nio.file.LinkOption.NOFOLLOW_LINKS) || db.getEntry(candidate) != null
            }
        withEchoSuppression(copyPath) { Files.move(occupant, placeholder.resolveLocal(copyPath)) }
        reporter.onWarning("Conflict: $path was renamed in the cloud onto a file that is here; that file is kept as $copyPath")
        conflictLog?.record(
            path = path,
            localState = ChangeState.NEW.name,
            remoteState = ChangeState.NEW.name,
            policy = "KEEP_BOTH",
            loserFile = null,
        )
    }

    // Remove empty untracked ancestor shells left behind after moving an item into the trash namespace.
    private fun pruneUntrackedShell(fromPath: String) {
        var logical = fromPath.substringBeforeLast('/', "")
        while (logical.isNotEmpty() && db.getEntry(logical) == null) {
            val dir = placeholder.resolveLocal(logical)
            val empty =
                try {
                    Files.isDirectory(dir, java.nio.file.LinkOption.NOFOLLOW_LINKS) && Files.newDirectoryStream(dir).use { !it.iterator().hasNext() }
                } catch (_: java.io.IOException) {
                    false
                }
            if (!empty) return
            try {
                withEchoSuppression(logical) { Files.delete(dir) }
            } catch (_: java.io.IOException) {
                return
            }
            logical = logical.substringBeforeLast('/', "")
        }
    }

    private suspend fun applyDeleteLocal(
        action: SyncAction.DeleteLocal,
        // Stats a last-writer-wins decision already compared. Null uses the row's scan baseline.
        observedMtime: Long? = null,
        observedSize: Long? = null,
    ) {
        val row = db.getEntry(action.path)
        val at = if (row == null) action.path else localMoves.placeOf(row)
        if (at == null) return tombstone(action.path, row)
        val localPath = placeholder.resolveLocal(at)
        // Re-check local edits made after the scan so they are kept aside rather than deleted.
        val keptLocalEdit =
            if (row != null && row.isFolder) {
                if (folderHoldsEditSinceScan(action.path) || keptEditUnder(action.path)) {
                    LogPath.warn(
                        log, "Not deleting {}: a file below it was edited after the scan planned its delete; the delete is retried on the next sync",
                        LogPath.hashed(action.path),
                    )
                    reporter.onWarning("Skipped delete of ${action.path}: a file in it was edited after the scan")
                    // The cursor will not replay this tombstone; the row remembers the delete the way a
                    // failed one is remembered, so the next pass plans it against a fresh scan.
                    rememberUnappliedRemoteChange(action)
                    return
                }
                null
            } else {
                keepLocalEditAsideIfEditedSinceScan(
                    action.path,
                    localPath,
                    plannedFor = "delete",
                    remoteState = ChangeState.DELETED,
                    baselineMtime = observedMtime,
                    baselineSize = observedSize,
                    copyBeside = at,
                )?.also { editsKeptAside.add(it) }
            }
        if (keptLocalEdit == null && Files.isDirectory(localPath)) {
            // Re-walk the folder so entries created or unreadable since the scan hold the delete.
            val unreported = firstUnreportedLocalEntry(syncRoot, at, trackedRowsUnder(action.path), ::skippedByScan)
            if (unreported != null) {
                if (unreported == at) {
                    LogPath.warn(log, "Not deleting {}: the folder cannot be walked; the delete is retried on the next sync", LogPath.hashed(action.path))
                } else {
                    LogPath.warn(log, "Not deleting {}: {} below it is not tracked; the delete is retried on the next sync", LogPath.hashed(action.path), LogPath.hashed(unreported))
                }
                reporter.onWarning("Skipped delete of ${action.path}: it holds content the plan does not track")
                rememberUnappliedRemoteChange(action)
                return
            }
        }
        if (keptLocalEdit == null) removeLocally(at)
        tombstone(action.path, row)
        if (keptLocalEdit != null && at == action.path && syncDirection != SyncDirection.DOWNLOAD) {
            uploadKeptLocalEdit(keptLocalEdit, (row?.remotePath ?: action.path).substringBeforeLast('/'))
        }
    }

    private fun removeLocally(path: String) =
        withEchoSuppression(path) {
            if (trashManager != null) {
                trashManager.trash(path)
            } else if (useTrash) {
                Trash.trash(placeholder.resolveLocal(path))
            } else {
                placeholder.deleteLocal(path)
            }
        }

    private fun tombstone(
        path: String,
        row: SyncEntry?,
    ) {
        val remoteId = row?.remoteId
        if (remoteId != null) {
            db.setStatusTrashed(remoteId)
        } else {
            db.deleteEntry(path)
        }
        // Cascade to descendants so providers reporting only the deleted folder do not plan spurious DeleteRemotes.
        if (row?.isFolder == true) {
            db.markDescendantsDeleted(path)
        }
    }

    private fun folderHoldsEditSinceScan(folderPath: String): Boolean {
        for (child in db.getEntriesByPrefix(folderPath.trimEnd('/') + "/")) {
            if (child.isFolder || child.remoteId == null) continue
            val childLocal = placeholder.resolveLocal(localMoves.placeOf(child) ?: continue)
            if (Files.isRegularFile(childLocal) && editedSinceScan(childLocal, child)) return true
        }
        return false
    }

    private fun trackedRowsUnder(folderPath: String): Set<String> =
        db.getEntriesByPrefix(folderPath.trimEnd('/') + "/")
            .filter { it.remoteId != null && it.status == EntryStatus.EXISTS }
            .mapNotNullTo(HashSet()) { localMoves.placeOf(it) }

    private fun skippedByScan(
        path: String,
        isDir: Boolean,
    ): Boolean =
        planExcludePatterns.any { Reconciler.matchesGlob(path, it) } ||
            ignoredByRules(path, isDir) ||
            scanner.isUnderRefusedLocalEntry(path)

    private fun keptEditUnder(folderPath: String): Boolean {
        val prefix = folderPath.trimEnd('/') + "/"
        return editsKeptAside.any { it == folderPath || it.startsWith(prefix) }
    }

    // Fail-closed: keep guarding the folder delete if the remote probe fails.
    private suspend fun moveSourceStillRemote(fromPath: String): Boolean =
        try {
            remoteItemIfPresent(fromPath) != null
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.debug(
                "#421: probing the move source {} failed ({}); guarding the delete anyway",
                fromPath,
                e.message ?: e.javaClass.simpleName,
            )
            true
        }

    private fun deleteBlockedByFailedMove(
        action: SyncAction.DeleteRemote,
        failedMoveSources: List<String>,
    ): Boolean {
        val blockedBy =
            failedMoveSources.firstOrNull { it == action.path || it.startsWith(action.path + "/") }
                ?: return false
        LogPath.warn(log, "Not deleting {}: the move of {} out of it failed; both are retried on the next sync", LogPath.hashed(action.path), LogPath.hashed(blockedBy))
        reporter.onWarning("Skipped delete of ${action.path}: moving $blockedBy out of it failed")
        return true
    }

    private suspend fun applyDeleteRemote(action: SyncAction.DeleteRemote, pass1: List<SyncAction>, idx: Int, failedMoves: List<String>): Boolean {
        val priorEntry = db.getEntry(action.path)
        val remotePath = priorEntry?.remotePath ?: action.path
        val remoteId = priorEntry?.remoteId
        log.debug("Delete: {} (remote {})", action.path, remotePath)
        var auditResult = "success"
        if (priorEntry?.isFolder == true && folderHoldsUnprovenRemoteContent(remotePath)) return false
        try {
            if (remoteId != null) {
                batchedDeletes.delete(pass1, idx, failedMoves, remoteId, remotePath, priorEntry.isFolder)
            } else {
                if (refuseCollidedPath(action)) return false
                provider.delete(remotePath)
            }
        } catch (e: ProviderException) {
            // Only an already-gone signal may tombstone; transient errors must re-throw so DeleteRemote retries.
            if (!isAlreadyGone(e)) {
                auditLog?.emit(
                    action = "Delete",
                    path = action.path,
                    size = priorEntry?.remoteSize,
                    oldHash = priorEntry?.remoteHash,
                    result = "failed:${e.javaClass.simpleName}: ${e.message}",
                )
                throw e
            }
            log.debug("DeleteRemote skipped for ${action.path}: ${e.message}")
            auditResult = "skipped:${e.message}"
        } catch (e: Exception) {
            auditLog?.emit(
                action = "Delete",
                path = action.path,
                size = priorEntry?.remoteSize,
                oldHash = priorEntry?.remoteHash,
                result = "failed:${e.javaClass.simpleName}: ${e.message}",
            )
            throw e
        }
        if (remoteId != null) {
            db.setStatusTrashed(remoteId)
        } else {
            db.deleteEntry(action.path)
        }
        auditLog?.emit(
            action = "Delete",
            path = action.path,
            size = priorEntry?.remoteSize,
            oldHash = priorEntry?.remoteHash,
            result = auditResult,
        )
        return true
    }

    // List the folder live because the delta omits unchanged items; refuse delete if any child is untracked or changed.
    private suspend fun folderHoldsUnprovenRemoteContent(remoteFolder: String): Boolean {
        val unproven =
            try {
                firstUnprovenRemoteItem(remoteFolder)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (isRemoteNotFound(e)) return false
                LogPath.warn(log, "Not deleting {}: its live content cannot be listed ({}); the delete is retried on the next sync", LogPath.hashed(remoteFolder), LogPath.atDebug(e.message))
                return true
            } ?: return false
        LogPath.warn(log, "Not deleting {}: {} below it is not tracked and unchanged; the folder is left to the empty-directory check", LogPath.hashed(remoteFolder), LogPath.hashed(unproven))
        reporter.onWarning("Skipped delete of $remoteFolder: it holds content the sync does not track")
        return true
    }

    private suspend fun firstUnprovenRemoteItem(folder: String): String? {
        for (child in provider.listChildren(folder)) {
            if (child.deleted) continue
            val row = db.getEntryByRemoteId(child.id)
            val proven =
                row != null &&
                    row.status == EntryStatus.EXISTS &&
                    !skippedByScan(row.path, child.isFolder) &&
                    (child.isFolder || (row.remoteSize == child.size && (row.remoteHash == null || child.hash == null || row.remoteHash == child.hash)))
            if (!proven) return child.path
            if (child.isFolder) firstUnprovenRemoteItem(child.path)?.let { return it }
        }
        return null
    }

    private fun applyRemoveEntry(action: SyncAction.RemoveEntry) {
        val entry = db.getEntry(action.path)
        val remoteId = entry?.remoteId
        if (remoteId != null) {
            db.setStatusTrashed(remoteId)
        } else {
            db.deleteEntry(action.path)
        }
    }

    // Top-level-only adopt-on-name-match under fast-bootstrap to avoid 409 on existing root folders.
    private suspend fun adoptExistingTopLevelFolder(
        action: SyncAction.CreateRemoteFolder,
        remotePath: String,
    ): Boolean {
        val name = topLevelFolderName(remotePath) ?: return false
        val existing = populateRemoteTopLevel()[name] ?: return false
        db.upsertEntry(
            SyncEntry(
                path = action.path,
                remotePath = action.remoteTarget,
                remoteId = existing.id,
                remoteHash = null,
                remoteSize = 0,
                remoteModified = existing.modified,
                localMtime = Files.getLastModifiedTime(placeholder.resolveLocal(action.path)).toMillis(),
                localSize = 0,
                isFolder = true,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.now(),
                parentUuid = existing.parentId,
            ),
        )
        LogPath.info(
            log, "#116 fast-bootstrap: adopted existing remote folder {} (remoteId={}) instead of mkdir",
            LogPath.hashed(action.path),
            existing.id,
        )
        auditLog?.emit(
            action = "CreateRemoteFolder",
            path = action.path,
            result = "adopted",
        )
        return true
    }

    private fun topLevelFolderName(remotePath: String): String? {
        val trimmed = remotePath.trim('/')
        if (trimmed.isEmpty() || trimmed.contains('/')) return null
        return trimmed
    }

    // Lazily list root child folders once per run; cache empty on failure to fall back to mkdir.
    private suspend fun populateRemoteTopLevel(): Map<String, CloudItem> {
        remoteTopLevelByName?.let { return it }
        return remoteTopLevelMutex.withLock {
            remoteTopLevelByName?.let { return@withLock it }
            val byName =
                try {
                    provider
                        .listChildren("/")
                        .filter { it.isFolder && !it.deleted }
                        .associateBy { it.name }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(
                        log,
                        "#116 fast-bootstrap: root-children listing failed ({}: {}); " +
                            "matching top-level folders will fall back to mkdir (may 409).",
                        e.nameAndStatus(),
                        LogPath.atDebug(e.message),
                    )
                    emptyMap()
                }
            remoteTopLevelByName = byName
            byName
        }
    }

    private suspend fun applyCreateRemoteFolder(action: SyncAction.CreateRemoteFolder) {
        val remotePath = action.remoteTarget ?: action.path
        if (fastBootstrapActive && adoptExistingTopLevelFolder(action, remotePath)) {
            return
        }
        if (implicitFolders.defer(action)) return
        val result =
            try {
                provider.createFolder(remotePath)
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                // If the folder already exists remotely (e.g. under fast-bootstrap), adopt its identity.
                val existing =
                    try {
                        provider.getMetadata(remotePath).takeIf { it.isFolder }
                    } catch (ce: CancellationException) {
                        throw ce
                    } catch (_: Exception) {
                        null
                    }
                if (existing != null) {
                    LogPath.info(
                        log, "#531: adopted existing remote folder {} (remoteId={}) instead of mkdir",
                        LogPath.hashed(action.path),
                        existing.id,
                    )
                    auditLog?.emit(
                        action = "CreateRemoteFolder",
                        path = action.path,
                        result = "adopted-existing",
                    )
                    db.upsertEntry(
                        SyncEntry(
                            path = action.path,
                            remotePath = action.remoteTarget,
                            remoteId = existing.id,
                            remoteHash = null,
                            remoteSize = 0,
                            remoteModified = existing.modified,
                            localMtime = Files.getLastModifiedTime(placeholder.resolveLocal(action.path)).toMillis(),
                            localSize = 0,
                            isFolder = true,
                            isPinned = false,
                            isHydrated = true,
                            lastSynced = Instant.now(),
                            parentUuid = existing.parentId,
                        ),
                    )
                    // Clear any deferred delete mark carried over from the reused remote id.
                    db.clearPendingLocal(action.path)
                    return
                }
                auditLog?.emit(
                    action = "CreateRemoteFolder",
                    path = action.path,
                    result = "failed:${e.javaClass.simpleName}: ${e.message}",
                )
                throw e
            }
        db.upsertEntry(
            SyncEntry(
                path = action.path,
                remotePath = action.remoteTarget,
                remoteId = result.id,
                remoteHash = null,
                remoteSize = 0,
                remoteModified = result.modified,
                localMtime = Files.getLastModifiedTime(placeholder.resolveLocal(action.path)).toMillis(),
                localSize = 0,
                isFolder = true,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.now(),
            ),
        )
        db.clearPendingLocal(action.path)
        auditLog?.emit(
            action = "CreateRemoteFolder",
            path = action.path,
            result = "success",
        )
    }

    // Runs contiguous CreateRemoteFolder actions in depth-ordered batches; skips children of failed parents.
    private suspend fun applyCreateRemoteFolderRun(
        run: List<SyncAction.CreateRemoteFolder>,
        concurrency: Int,
        passOneFailures: AtomicInteger,
        completedActions: AtomicInteger,
        totalActions: Int,
    ): Int {
        val failedPaths = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()
        val failures = AtomicInteger(0)
        val semaphore = kotlinx.coroutines.sync.Semaphore(concurrency.coerceAtLeast(1))
        for (batch in createFolderBatches(run)) {
            coroutineScope {
                for (action in batch) {
                    launch {
                        // Skip when a parent create failed earlier in this run: the
                        // provider would reject the child with "parent not found".
                        val parent = parentOfTracked(action.path, failedPaths)
                        if (parent != null) {
                            LogPath.warn(
                                log, "Skipping create-folder {} — parent create failed ({})",
                                LogPath.hashed(action.path),
                                LogPath.hashed(parent),
                            )
                            failedPaths.add(normalizeTrackedPath(action.path))
                            failures.incrementAndGet()
                            passOneFailures.incrementAndGet()
                            reporter.onActionProgress(
                                completedActions.incrementAndGet(),
                                totalActions,
                                actionLabel(action),
                                displayPath(action),
                            )
                            return@launch
                        }
                        try {
                            semaphore.withPermit { applyCreateRemoteFolder(action) }
                        } catch (e: AuthenticationException) {
                            LogPath.error(log, "Authentication failed, stopping sync: {}: {}{}", e.nameAndStatus(), LogPath.atDebug(e.message), org.krost.unidrive.requestIdSuffix(e), LogPath.atDebug(e))
                            throw e
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            failedPaths.add(normalizeTrackedPath(action.path))
                            failures.incrementAndGet()
                            passOneFailures.incrementAndGet()
                            LogPath.warn(
                                log, "Action failed for {}: {}: {}{}",
                                LogPath.hashed(action.path),
                                e.javaClass.simpleName,
                                LogPath.atDebug(e.message),
                                org.krost.unidrive.requestIdSuffix(e),
                                LogPath.atDebug(e),
                            )
                            reporter.onWarning("Failed: ${action.path} - ${e.message}")
                            logFailure(action, e)
                        } finally {
                            reporter.onActionProgress(
                                completedActions.incrementAndGet(),
                                totalActions,
                                actionLabel(action),
                                displayPath(action),
                            )
                        }
                    }
                }
            }
        }
        return failures.get()
    }

    // Returns the nearest ancestor path that already failed its create in this run, or null.
    private fun parentOfTracked(
        path: String,
        failedPaths: Set<String>,
    ): String? {
        var anc = normalizeTrackedPath(path)
        val cut = anc.lastIndexOf('/')
        anc = if (cut <= 0) "" else anc.substring(0, cut)
        while (anc.isNotEmpty()) {
            if (anc in failedPaths) return anc
            val i = anc.lastIndexOf('/')
            anc = if (i <= 0) "" else anc.substring(0, i)
        }
        return null
    }

    internal suspend fun applyConflict(action: SyncAction.Conflict) {
        LogPath.warn(log, "Conflict on {}: local={}, remote={}", LogPath.hashed(action.path), action.localState, action.remoteState)

        // Refused case collision: do not transfer under either policy.
        if (action.remoteItem == null && action.localState == ChangeState.NEW && action.remoteState == ChangeState.UNCHANGED) {
            conflictLog?.record(
                path = action.path,
                localState = action.localState.name,
                remoteState = action.remoteState.name,
                policy = action.policy.name,
                loserFile = null,
            )
            return
        }

        val local = localFileOf(action)
        val cloudWins = cloudWins(action, local)
        if (!syncDirection.settles(action, cloudWins)) {
            waitingConflicts.leave(listOf(action))
            return
        }
        when (action.policy) {
            ConflictPolicy.KEEP_BOTH -> {
                applyKeepBoth(action)
                conflictLog?.record(
                    path = action.path,
                    localState = action.localState.name,
                    remoteState = action.remoteState.name,
                    policy = "KEEP_BOTH",
                    loserFile = null,
                )
            }
            ConflictPolicy.LAST_WRITER_WINS -> applyLastWriterWins(action, local, cloudWins)
        }
    }

    private fun settlesHere(conflict: SyncAction.Conflict): Boolean = syncDirection.settles(conflict, cloudWins(conflict, localFileOf(conflict)))

    private suspend fun adoptedOrLeft(conflict: SyncAction.Conflict): Boolean {
        if (!landedUploads.mayBe(conflict)) return false
        if (landedUploads.adopt(conflict)) {
            LogPath.info(log, "{} is in the cloud with the same bytes already; adopted", LogPath.hashed(conflict.path))
            return true
        }
        if (settlesHere(conflict)) return false
        waitingConflicts.leave(listOf(conflict))
        return true
    }

    private fun localFileOf(action: SyncAction.Conflict): BasicFileAttributes? =
        placeholder.resolveLocal(action.path).takeIf { action.localState != ChangeState.DELETED && Files.exists(it) }?.let { Files.readAttributes(it, BasicFileAttributes::class.java) }

    private fun cloudWins(
        action: SyncAction.Conflict,
        local: BasicFileAttributes?,
    ): Boolean = local == null || action.remoteItem?.modified?.isAfter(local.lastModifiedTime().toInstant()) == true

    private fun conflictStamp(): String = conflictStamp(conflictClock)

    private suspend fun applyKeepBoth(action: SyncAction.Conflict) {
        val timestamp = conflictStamp()

        val localPath = placeholder.resolveLocal(action.path)
        // Side copy holds the user's edit so a later remote delete of canonical cannot reap it.
        if (action.remoteItem != null && !action.remoteItem.deleted) {
            var keptCopyPath: String? = null
            val differs = Files.exists(localPath) && !(action.remoteItem.isFolder && Files.isDirectory(localPath))
            if (differs && (action.localState == ChangeState.NEW || action.localState == ChangeState.MODIFIED)) {
                val conflictPath =
                    keepBothCopyPath(action.path, timestamp) { candidate ->
                        val p = placeholder.resolveLocal(candidate)
                        Files.exists(p, java.nio.file.LinkOption.NOFOLLOW_LINKS) || db.getEntry(candidate) != null
                    }
                val conflictLocal = placeholder.resolveLocal(conflictPath)
                // No REPLACE_EXISTING: fail rather than overwrite an existing target.
                withEchoSuppression(conflictPath) {
                    Files.move(localPath, conflictLocal)
                }
                keptCopyPath = conflictPath
            }
            applyCreatePlaceholder(
                SyncAction.CreatePlaceholder(action.path, action.remoteItem, shouldHydrate = !action.remoteItem.isFolder),
            )
            // Best-effort upload in this pass; failure leaves it local-only for the next scan.
            if (keptCopyPath != null && syncDirection != SyncDirection.DOWNLOAD) {
                val canonicalCopy =
                    action.remoteItem.path.substringBeforeLast('/') + "/" + keptCopyPath.substringAfterLast('/')
                val copyTarget = if (canonicalCopy != keptCopyPath) canonicalCopy else null
                try {
                    applyUpload(SyncAction.Upload(keptCopyPath, remoteTarget = copyTarget), resolveRefusal = false)
                } catch (e: kotlinx.coroutines.CancellationException) {
                    throw e
                } catch (e: AuthenticationException) {
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(log, "Conflict copy {} was kept locally but not uploaded yet: {}", LogPath.hashed(keptCopyPath), LogPath.atDebug(e.message))
                }
            }
        } else if (action.localState == ChangeState.DELETED && action.remoteItem != null) {
            applyCreatePlaceholder(
                SyncAction.CreatePlaceholder(action.path, action.remoteItem, shouldHydrate = !action.remoteItem.isFolder),
            )
        } else if (action.remoteState == ChangeState.DELETED && Files.exists(localPath)) {
            val canonicalTarget =
                db.getEntry(action.path)?.let { row ->
                    remotePathOf(action.path, row).takeIf { it != action.path }
                }
            applyUpload(SyncAction.Upload(action.path, remoteTarget = canonicalTarget), resolveRefusal = false)
        }
    }

    private suspend fun applyLastWriterWins(
        action: SyncAction.Conflict,
        attrs: BasicFileAttributes?,
        remoteWins: Boolean,
    ) {
        val localPath = placeholder.resolveLocal(action.path)
        val loserFile = if (remoteWins && attrs != null && Files.exists(localPath)) localPath else null
        val backedUp =
            if (conflictLog != null && loserFile != null) attrs?.takeIf { it.isRegularFile }?.let { it.lastModifiedTime().toMillis() to it.size() } else null
        conflictLog?.record(
            path = action.path,
            localState = action.localState.name,
            remoteState = action.remoteState.name,
            policy = "LAST_WRITER_WINS",
            loserFile = loserFile,
        )

        if (remoteWins && action.remoteItem != null && !action.remoteItem.deleted) {
            // Force download even when sizes match because local bytes lost the conflict.
            applyCreatePlaceholder(
                SyncAction.CreatePlaceholder(action.path, action.remoteItem, shouldHydrate = true),
                localBytesLost = true,
                lostBytesBackedUp = backedUp,
            )
        } else if (remoteWins && action.remoteItem?.deleted == true) {
            if (Files.exists(localPath)) {
                // Pass judged stats so the edit that lost is not kept aside as a conflict copy.
                val judged = attrs?.takeIf { it.isRegularFile }?.let { it.lastModifiedTime().toMillis() to it.size() }
                applyDeleteLocal(SyncAction.DeleteLocal(action.path), judged?.first, judged?.second)
            } else {
                val row = db.getEntry(action.path)
                val remoteId = row?.remoteId
                if (remoteId != null) db.setStatusTrashed(remoteId) else db.deleteEntry(action.path)
            }
        } else if (!remoteWins && Files.exists(localPath)) {
            val replacedRemote = action.remoteItem?.takeUnless { it.deleted }
            applyUpload(
                SyncAction.Upload(action.path, remoteId = replacedRemote?.id, remoteTarget = folderPairing.pairs.toCloud(action.path).takeIf { it != action.path }),
                replaces = replacedRemote,
                resolveRefusal = false,
            )
        }
    }

    private fun entryFromCloudItem(
        item: CloudItem,
        path: String,
        isHydrated: Boolean,
    ) = SyncEntry(
        path = path,
        remotePath = if (item.path != path) item.path else null,
        remoteId = item.id,
        remoteHash = item.hash,
        remoteVersion = item.version,
        remoteSize = item.size,
        remoteModified = item.modified,
        localMtime = placeholder.localMtime(path),
        localSize = placeholder.localSize(path),
        isFolder = item.isFolder,
        isPinned = false,
        isHydrated = isHydrated,
        lastSynced = Instant.now(),
    )

    // Record local SHA-256 for hashless providers so mtime-only bumps do not trigger re-upload.
    private suspend fun withLocalHash(entry: SyncEntry): SyncEntry {
        if ((provider.hashAlgorithm() != null && !entry.remoteHash.isNullOrEmpty()) || entry.isFolder) return entry
        val mtime = entry.localMtime ?: return entry
        val size = entry.localSize ?: return entry
        return offLoop { withLocalHash(entry, placeholder.resolveLocal(entry.path), mtime, size) }
    }

    // Run full-file reads off the event loop; non-cancellable so the follow-up row write still runs.
    private suspend fun <T> offLoop(block: () -> T): T = withContext(NonCancellable + offLoopDispatcher) { block() }

    private val versionSnapshotLock = Any()

    private suspend fun snapshotVersion(
        path: String,
        localPath: Path,
    ) {
        val versions = versionManager ?: return
        offLoop {
            synchronized(versionSnapshotLock) {
                if (Files.isRegularFile(localPath) && Files.size(localPath) > 0) {
                    versions.snapshot(path)
                    versions.pruneByCount(path, maxVersions)
                }
            }
        }
    }

    private suspend fun withDownloadedHash(
        entry: SyncEntry,
        receipt: DownloadReceipt,
        streamedHash: String?,
        before: SyncEntry?,
    ): SyncEntry =
        if (receipt.plaintextSha256 != null) {
            if ((provider.hashAlgorithm() == null || entry.remoteHash.isNullOrEmpty()) && !entry.isFolder) {
                entry.sizedByDownload(receipt).copy(
                    localHash = streamedHash,
                    localMtime = receipt.stagedMtimeMillis,
                    localSize = receipt.stagedSize,
                )
            } else {
                entry.sizedByDownload(receipt)
            }
        } else {
            withLocalHash(entry.sizedByDownload(receipt))
        }.keepingUploadDigestOf(before)

    internal fun withLocalHash(
        entry: SyncEntry,
        local: Path,
        mtime: Long,
        size: Long,
    ): SyncEntry = Transfers.withLocalHash(entry, local, mtime to size, provider.hashAlgorithm(), log)

    private fun statBeforeUpload(local: Path): Pair<Long, Long>? = Transfers.statBeforeUpload(local)

    private suspend fun withSentHash(
        entry: SyncEntry,
        local: Path,
        sent: Pair<Long, Long>?,
        sentSha256: String? = null,
    ): SyncEntry {
        // Nothing to read when there are no stats to guard with, the provider hashed the bytes it sent, or the row carries the
        // provider's own hash: that is no file read, so no hop either.
        val readsFile =
            sent != null && sentSha256 == null && !entry.isFolder &&
                (provider.hashAlgorithm() == null || entry.remoteHash.isNullOrEmpty())
        return if (readsFile) offLoop { hashSent(entry, local, sent, sentSha256) } else hashSent(entry, local, sent, sentSha256)
    }

    private fun hashSent(
        entry: SyncEntry,
        local: Path,
        sent: Pair<Long, Long>?,
        sentSha256: String?,
    ): SyncEntry =
        Transfers.withSentHash(entry, local, sent, provider.hashAlgorithm(), log, sentSha256) { fromProvider, ms ->
            FileEvents.event(
                FileEvents.Phase.HASH_DONE,
                entry.path,
                bytes = sent?.second,
                ms = ms,
                tally = fileTally,
                extra = listOf("via" to if (fromProvider) "provider" else "file"),
            )
        }

    // Rows whose local bytes are about to be replaced by a planned download or conflict.
    private fun rowsAwaitingContent(actions: List<SyncAction>): List<Pair<SyncEntry, CloudItem>> {
        val fetching =
            actions.mapNotNull { action ->
                val item =
                    when (action) {
                        is SyncAction.DownloadContent -> action.remoteItem
                        is SyncAction.Conflict -> action.remoteItem
                        else -> null
                    }
                if (item == null || item.isFolder || item.deleted) null else Triple(action.path, item, action is SyncAction.Conflict)
            }
        if (fetching.isEmpty()) return emptyList()
        val byPath = Reconciler.entriesByPathsChunked(db, fetching.map { it.first })
        // A renamed file has no row at its new path yet: its row is the one that carries its id.
        val missedIds = fetching.mapNotNullTo(LinkedHashSet()) { (path, item) -> item.id.takeIf { it.isNotEmpty() && byPath[path]?.remoteId != it } }
        val byId = if (missedIds.isEmpty()) emptyMap() else awaitingContentIdLookup(missedIds)
        return fetching.mapNotNull { (path, item, conflict) ->
            val row = byId[item.id] ?: byPath[path]
            if (row != null && holdsBytesTheCloudDoesNot(row, conflict) && differsFromCloud(row, item)) row to item else null
        }
    }

    private fun holdsBytesTheCloudDoesNot(
        row: SyncEntry,
        conflict: Boolean,
    ): Boolean = (row.isHydrated && !row.isFolder && row.remoteId != null) || (conflict && row.isPendingUpload)

    private fun markAwaitingContent(rows: List<Pair<SyncEntry, CloudItem>>) {
        var marked = 0
        for ((before, item) in rows) {
            val merged =
                item.id.takeIf { it.isNotEmpty() }?.let { db.getEntryByRemoteId(it) } ?: db.getEntry(before.path) ?: continue
            if (!merged.isHydrated || differsFromCloud(merged, item)) continue
            val waiting = merged.copy(isHydrated = false)
            db.upsertEntry(if (before.isPendingUpload) waiting.copy(localMtime = null, localSize = null) else waiting)
            marked++
        }
        if (marked > 0) log.debug("#1043: {} hydrated row(s) wait for the content the cloud now holds", marked)
    }

    private fun differsFromCloud(
        row: SyncEntry,
        item: CloudItem,
    ): Boolean =
        row.remoteHash != item.hash || row.remoteSize != item.size || row.remoteModified != item.modified ||
            (row.remoteVersion != null && item.version != null && row.remoteVersion != item.version)

    private fun actionLabel(action: SyncAction): String = actionLabelOf(action, placeholder)

    private fun transferBytes(action: SyncAction): Long = transferBytesOf(action, placeholder)

    private fun withoutDeferredDeletes(actions: List<SyncAction>): List<SyncAction> {
        val kept = actions.filterNot { it is SyncAction.DeleteRemote || it is SyncAction.DeleteLocal }
        log.warn("#108: deferred {} delete action(s) this cycle (daemon-mode safeguard); re-evaluated next sync", actions.size - kept.size)
        return kept
    }

    private fun completeRefresh(
        actions: List<SyncAction>,
        bytesInPassTwo: Set<SyncAction>,
        conflicts: Int,
        failed: Int,
        startTime: Long,
    ) {
        val pendingTransfers = actions.count { it is SyncAction.DownloadContent || it is SyncAction.Upload || it in bytesInPassTwo }
        log.info("Refresh mode: skipping Pass 2; {} pending transfer(s) deferred (downloads + uploads)", pendingTransfers)
        reporter.onSyncComplete(
            downloaded = 0,
            uploaded = 0,
            conflicts = conflicts,
            durationMs = System.currentTimeMillis() - startTime,
            actionCounts = waitingConflicts.addTo(actions.groupingBy { actionLabel(it) }.eachCount()),
            failed = failed,
        )
    }

    private fun movesBytesInPassTwo(action: SyncAction): Boolean = movesBytesInPassTwo(action, placeholder)

    private fun recordFileKeptAside(
        path: String,
        copy: String,
    ) {
        reporter.onWarning("Conflict: $path was a file where the remote has a folder; its bytes are kept as $copy")
        val row = db.getEntry(path)
        if (row != null && row.isPendingUpload) db.deleteEntry(path)
        conflictLog?.record(
            path = path,
            localState = if (row?.remoteId == null) ChangeState.NEW.name else ChangeState.MODIFIED.name,
            remoteState = ChangeState.NEW.name,
            policy = "KEEP_BOTH",
            loserFile = null,
        )
    }

    // Keep local actions from a delta the cursor will not replay. Transfers have their own recovery loops.
    private fun rememberUnappliedRemoteChange(action: SyncAction) {
        if (isMoveThatFailed(action)) return
        try {
            val (path, mark) =
                when (action) {
                    is SyncAction.DeleteLocal -> action.path to PendingLocal.DELETE
                    is SyncAction.MoveLocal -> {
                        val path =
                            db.getEntry(action.path)?.path
                                ?: db.getEntryByRemoteId(action.remoteItem.id)?.path
                                ?: action.path
                        path to PendingLocal.move(action.fromPath)
                    }
                    is SyncAction.CreatePlaceholder -> {
                        if (!action.remoteItem.isFolder) return
                        action.path to PendingLocal.MKDIR
                    }
                    else -> return
                }
            val previous = db.pendingLocalMarkAt(path)
            val attempt = if (previous != null && PendingLocal.base(previous) == mark) PendingLocal.attempts(previous) + 1 else 1
            if (action is SyncAction.MoveLocal) {
                unfinishedMoves.failedInPlan(action.remoteItem.id, action.remoteItem.isFolder, attempt, action.fromPath, action.path)
            } else if (attempt == maxPendingAttempts) {
                LogPath.warn(log, "{} failed {} times; it is not retried again", LogPath.hashed(action.path), attempt)
            }
            if (!db.setPendingLocal(path, PendingLocal.withAttempts(mark, attempt))) {
                LogPath.warn(log, "Could not mark {} for a later retry: no alive row", LogPath.hashed(action.path))
            }
        } catch (e: Exception) {
            LogPath.warn(log, "Could not mark {} for a later retry: {}: {}", LogPath.hashed(action.path), e.javaClass.simpleName, LogPath.atDebug(e.message))
        }
    }

    private fun markWaitingForContent(
        path: String,
        item: CloudItem,
    ) {
        try {
            val row = db.getEntry(path)
            db.upsertEntry(
                row?.copy(isHydrated = false, remoteHash = item.hash, remoteVersion = item.version, remoteSize = item.size, remoteModified = item.modified)
                    ?: entryFromCloudItem(item, path, isHydrated = false),
            )
        } catch (e: Exception) {
            LogPath.warn(log, "Could not mark {} as waiting for its content: {}: {}", LogPath.hashed(path), e.javaClass.simpleName, LogPath.atDebug(e.message))
        }
    }

    private fun restoreToPlaceholder(
        remotePath: String,
        item: CloudItem,
    ): Boolean {
        try {
            // A failed download placed nothing: a file at the path still holds the bytes it had, the only good copy
            // when the row was hydrated, and stays. A stub only goes where there is no file.
            val wroteStub = !Files.exists(placeholder.resolveLocal(remotePath), java.nio.file.LinkOption.NOFOLLOW_LINKS)
            if (wroteStub) {
                withEchoSuppression(remotePath) { placeholder.createPlaceholder(remotePath, item.size, item.modified) }
                standInsLeft.incrementAndGet()
            }
            restoreRowToPlaceholder(remotePath, item)
            return wroteStub
        } catch (e: Exception) {
            LogPath.warn(
                log, "Could not restore placeholder for {} after cancel: {}: {}",
                LogPath.hashed(remotePath),
                e.javaClass.simpleName,
                LogPath.atDebug(e.message),
                LogPath.atDebug(e),
            )
            return false
        }
    }

    // DB-only half of restoreToPlaceholder; used when writing a stub would materialise a refused name.
    private fun restoreRowToPlaceholder(
        remotePath: String,
        item: CloudItem,
    ) {
        try {
            val entry = db.getEntry(remotePath)
            val next =
                entry?.copy(isHydrated = false, remoteSize = item.size, remoteModified = item.modified)
                // Leave local stats null on new rows so retries do not treat pre-existing bytes as synced.
                ?: entryFromCloudItem(item, remotePath, isHydrated = false).copy(localMtime = null, localSize = null)
            db.upsertEntry(next)
        } catch (e: Exception) {
            LogPath.warn(
                log, "Could not restore the row of {} after a failed download: {}: {}",
                LogPath.hashed(remotePath),
                e.javaClass.simpleName,
                LogPath.atDebug(e.message),
            )
        }
    }

    // Fail if a provider returns fewer bytes than advertised (unless the live remote size matches).
    private suspend fun requireCompleteDownload(
        path: String,
        item: CloudItem,
        receipt: DownloadReceipt,
    ) {
        if (item.isFolder || item.size <= 0L || receipt.bytesWritten == item.size) return
        if (confirmsDownloadedSize(provider, path, receipt.bytesWritten)) return
        throw java.io.IOException(
            "Download of $path wrote ${receipt.bytesWritten} of ${item.size} bytes — placing it as synced would keep a truncated copy; failing the download to retry it",
        )
    }

    private fun loadEffectiveScope(): List<String> {
        val raw = scopeState.effectiveScope ?: return emptyList()
        if (raw.isEmpty()) return emptyList()
        return raw.split("\t").filter { it.isNotEmpty() }
    }

    // Drops DeleteRemote under top-level folders that have never been locally hydrated unless overridden.
    private fun applyTopLevelHydrationGuard(
        actions: List<SyncAction>,
        dryRun: Boolean,
    ): List<SyncAction> {
        if (actions.none { it is SyncAction.DeleteRemote }) return actions
        val hydrationCache = mutableMapOf<String, Boolean>()
        val kept = mutableListOf<SyncAction>()
        var skipped = 0
        var audited = 0
        for (action in actions) {
            if (action !is SyncAction.DeleteRemote) {
                kept.add(action)
                continue
            }
            val top = topLevelOf(action.path)
            if (top == null) {
                kept.add(action)
                continue
            }
            val everHydrated =
                hydrationCache.getOrPut(top) {
                    db.hasHydratedDescendant(top)
                }
            if (everHydrated) {
                kept.add(action)
            } else {
                // Log to skipped-ops.jsonl regardless of opt-out — operators
                // need the audit trail either way.
                logSkippedOp(action, "top_level_never_hydrated", dryRun)
                audited++
                if (ignoreTopLevelGuard) {
                    // Opt-out: keep the action in the plan (still logged).
                    kept.add(action)
                } else {
                    skipped++
                    LogPath.warn(
                        log, "UD-264: skipping del-remote for {} — top-level '{}' has never had a hydrated descendant",
                        LogPath.hashed(action.path),
                        LogPath.hashed(top),
                    )
                }
            }
        }
        if (dryRun && audited > 0) {
            reporter.onWarning(
                "Dry-run: $audited del-remote action(s) hit the never-hydrated top-level guard " +
                    "(a real run records them in skipped-ops.jsonl)",
            )
        }
        if (skipped > 0) {
            log.warn(
                "UD-264: skipped {} del-remote action(s) for never-hydrated top-level subtrees " +
                    "(see skipped-ops.jsonl). Pass --ignore-top-level-guard to override.",
                skipped,
            )
        }
        return kept
    }

    private fun handlePermanentDownloadFailure(
        action: SyncAction.DownloadContent,
        e: PermanentDownloadFailureException,
    ) {
        val reason = if (e is org.krost.unidrive.RemoteContentRefusedDownloadException) e.reason else e.javaClass.simpleName
        log.warn("Permanent download failure for {}: {}${if (reason == org.krost.unidrive.RemoteContentRefusedDownloadException.INSECURE_SHARD_URL_REASON) " — the row is retried on the next pass" else " — quarantining row"}", LogPath.of(action.path), reason)
        log.debug("Permanent download failure for {}: {}: {}", action.path, e.javaClass.simpleName, e.message)
        reporter.onWarning("Permanent failure: ${action.path} - ${e.message}")
        logFailure(action, e)
        // Insecure-shard refusals are retried (not quarantined); other permanent refusals skip writing a stand-in.
        if (reason == org.krost.unidrive.RemoteContentRefusedDownloadException.INSECURE_SHARD_URL_REASON) restoreToPlaceholder(action.path, action.remoteItem) else restoreRowToPlaceholder(action.path, action.remoteItem)
        val remoteId = action.remoteItem.id
        if (reason != org.krost.unidrive.RemoteContentRefusedDownloadException.INSECURE_SHARD_URL_REASON && remoteId.isNotEmpty()) db.setDownloadQuarantine(remoteId, Instant.now())
    }

    // Quarantines names refused by the provider's strict-name rules without materialising them locally.
    private fun quarantineForCloudName(
        path: String,
        remoteId: String?,
    ): Boolean {
        val reason = provider.existingNameIssue(path) ?: return false
        LogPath.warn(log, "Not materialising '{}': the official clients would not accept the name ({}) — quarantining row", LogPath.hashed(path), LogPath.atDebug(reason))
        reporter.onWarning("Quarantined: ${path} - ${reason}")
        if (!remoteId.isNullOrEmpty()) {
            db.setDownloadQuarantine(remoteId, Instant.now())
        }
        db.markNameBlocked(path, reason, null)
        return true
    }

    private fun handlePermanentUploadFailure(
        action: SyncAction.Upload,
        e: PermanentUploadFailureException,
    ) {
        val localPath = placeholder.resolveLocal(action.path)
        val attrs = runCatching { Files.readAttributes(localPath, java.nio.file.attribute.BasicFileAttributes::class.java) }.getOrNull()
        val planLimit = e is org.krost.unidrive.PlanLimitException
        val reason = if (planLimit) "${System.currentTimeMillis() + PLAN_REFUSAL_DELAY_MS}|$PLAN_REFUSAL_TOKEN" else if (e is org.krost.unidrive.InsecureShardUrlUploadException) "${System.currentTimeMillis() + PLAN_REFUSAL_DELAY_MS}|${org.krost.unidrive.InsecureShardUrlUploadException.REASON}" else e.message.orEmpty()
        val stamp = "${attrs?.lastModifiedTime()?.toMillis()}|${attrs?.size()}|$reason"
        val recorded = db.markUploadRefused(action.path, stamp, keepCloudBaseline = (planLimit || e is org.krost.unidrive.InsecureShardUrlUploadException) && db.getEntry(action.path)?.remoteId != null)
        // A refusal by the name itself (strict names, a too-similar sibling) is also a name block: the folder list
        // and `uploads.blocked` report the row, and the local file is not sent again until its name or the mode changes.
        if (e is org.krost.unidrive.NameRefusedException) {
            val existingRemoteId = db.getEntry(action.path)?.remoteId
            if (existingRemoteId == null || existingRemoteId.startsWith("local:")) {
                db.markNameBlocked(action.path, e.reason, e.sibling, requireNoRemoteId = true)
            } else {
                LogPath.warn(log, "Name refusal for {} ({}) not recorded as name_block because the row already has a remote id", LogPath.hashed(action.path), e.reason)
            }
        }
        val warnReason = if (e is org.krost.unidrive.NameRefusedException) e.reason else e.javaClass.simpleName
        val suffix = if (recorded) " — will skip unchanged content" else " — could not persist refusal"
        log.warn("Permanent upload refusal for {}: {}{}", LogPath.of(action.path), warnReason, suffix)
        log.debug("Permanent upload refusal for {}: {}{}", action.path, e.message, suffix)
        reporter.onWarning("Upload refused: ${action.path} - ${e.message}")
        logFailure(action, e)
    }

    private fun logUnhydratedFolderSkips(dryRun: Boolean) {
        val skipped = reconciler.lastUnhydratedFolderDeletes
        if (skipped.isEmpty()) return
        for (path in skipped) {
            logSkippedOp(SyncAction.DeleteRemote(path), "unhydrated_folder", dryRun)
        }
        if (dryRun) {
            reporter.onWarning(
                "Dry-run: ${skipped.size} del-remote action(s) for unhydrated folder rows would be skipped " +
                    "(a real run records them in skipped-ops.jsonl)",
            )
        }
        log.warn(
            "skipped {} del-remote action(s) for unhydrated folder rows (see skipped-ops.jsonl)",
            skipped.size,
        )
    }

    private fun logSkippedOp(
        action: SyncAction,
        reason: String,
        dryRun: Boolean,
    ) {
        logSkippedOp(actionLabel(action), action.path, reason, dryRun)
    }

    private fun logSkippedOp(
        label: String,
        path: String,
        reason: String,
        dryRun: Boolean,
    ) {
        if (dryRun) return
        val logPath = skippedOpsLogPath ?: return
        val line = formatSkippedOpJson(label, path, reason, Instant.now())
        appendJournalLine(logPath, line, "skipped-ops journal")
    }

    private fun isSyncRootEffectivelyEmpty(): Boolean {
        if (!Files.exists(syncRoot)) return true
        if (!Files.isDirectory(syncRoot)) return true
        return Files.newDirectoryStream(syncRoot).use { !it.iterator().hasNext() }
    }

    private fun sameSyncRoot(
        a: String,
        b: String,
    ): Boolean {
        return if (Os.isWindows()) a.equals(b, ignoreCase = true) else a == b
    }

    private fun logFailure(
        action: SyncAction,
        error: Exception,
    ) {
        val path = failureLogPath ?: return
        val line = formatFailureJson(actionLabel(action), action, error, Instant.now())
        appendJournalLine(path, line, "failure journal")
    }

    companion object {
        private const val FILE_TRACE_STEP_BYTES = 4L * 1024 * 1024

        const val CONSECUTIVE_SYNC_FAILURE_HARD_CAP: Int = 20

        internal const val PASS1_COMMIT_INTERVAL_MS: Long = 300L

        internal const val PASS1_COMMIT_MAX_ACTIONS: Int = 1_000

        const val ENUMERATE_FAILURE_STREAK_KEY: String = RemoteEnumeration.FAILURE_STREAK_KEY
        const val BULK_REAP_ABSOLUTE: Int = RemoteEnumeration.BULK_REAP_ABSOLUTE
        const val BULK_REAP_FRACTION: Double = RemoteEnumeration.BULK_REAP_FRACTION

        const val ENUM_TRUST_MIN_FRACTION: Double = RemoteGather.ENUM_TRUST_MIN_FRACTION
        const val ENUM_TRUST_MIN_BASELINE: Int = RemoteGather.ENUM_TRUST_MIN_BASELINE

        internal fun remoteShrinkWarningOrNull(observedAlive: Int, baseline: Int): String? =
            RemoteGather.remoteShrinkWarningOrNull(observedAlive, baseline)

        @JvmField
        val RECENT_UPLOAD_REAP_GRACE: java.time.Duration = RemoteGather.RECENT_UPLOAD_REAP_GRACE

        const val SCAN_CHECKPOINT_STALE_HOURS: Long = RemoteGather.SCAN_CHECKPOINT_STALE_HOURS

        const val REMOTE_WAKE_DEBOUNCE_MS: Long = 5_000L

        const val STREAMING_RECONCILE_CHANNEL_CAPACITY: Int = 4

        const val REMOTE_COLLISIONS_KEY: String = RemoteGather.REMOTE_COLLISIONS_KEY
        const val REMOTE_COLLISION_PATHS_KEY: String = RemoteGather.REMOTE_COLLISION_PATHS_KEY
        const val COLLISION_PATHS_STATUS_LIMIT: Int = RemoteGather.COLLISION_PATHS_STATUS_LIMIT

        const val FULL_ENUMERATION_ITEMS_KEY: String = RemoteEnumeration.FULL_ENUMERATION_ITEMS_KEY
        const val FULL_ENUMERATION_FOLDERS_KEY: String = RemoteEnumeration.FULL_ENUMERATION_FOLDERS_KEY
        const val FULL_ENUMERATION_MS_KEY: String = RemoteEnumeration.FULL_ENUMERATION_MS_KEY

        fun defaultHydrationCacheRoot(): Path = HydrationCacheLayout.defaultHydrationCacheRoot()

        fun hydrationCacheRoot(cacheRoot: Path, cacheKey: String): Path = HydrationCacheLayout.hydrationCacheRoot(cacheRoot, cacheKey)

        fun ignoreRuleFilesRoot(cacheRoot: Path, cacheKey: String): Path = HydrationCacheLayout.ignoreRuleFilesRoot(cacheRoot, cacheKey)

        fun migrateLegacyHydrationCacheRoot(cacheRoot: Path, cacheKey: String) {
            HydrationCacheLayout.migrateLegacyHydrationCacheRoot(cacheRoot, cacheKey)
        }
    }
}
